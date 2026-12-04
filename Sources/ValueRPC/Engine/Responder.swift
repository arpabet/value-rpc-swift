//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// What a responder needs from the client or session that owns it.
protocol ResponderHost: AnyObject, Sendable {
    /// The identity the server's authenticator gave the session; "" when none.
    var principal: String { get }
    /// The other end, for handlers to call back.
    var peer: (any Peer)? { get }
    func protocolError(_ message: Envelope, _ problem: String)
    /// A handler failed with an error that carries no code of its own.
    func handlerFailure(_ place: String, _ error: Error)
}

/// The requests one end serves: it runs their handlers, each in a task of its
/// own, and carries their streams with credit. One implementation serves both
/// ends; the differences of Go's two copies that are visible on the wire
/// (texts, checks, limits) follow `Setup.accepting`. Go's `servingRequest`
/// (server) and `clientServingRequest` (client).
///
/// A handler runs to completion, where a Go stream handler returns a channel
/// at once: `StreamReady` is sent at its first read or send (or
/// `establish()`), or when it returns, so a handler that throws before that
/// refuses the stream as a Go handler that returns an error does.
final class Responder: @unchecked Sendable {
    struct Setup: Sendable {
        /// A server (positive ids, Go's server texts and checks); a client otherwise.
        let accepting: Bool
        let dialect: WireDialect
        let registry: HandlerRegistry
        let metrics: any VRPCMetrics
        let timers: TimerQueue
        /// Handlers that may run at once (0: no limit). A server counts every
        /// request until it is established; a client counts unary calls only.
        let maxRequests: Int
        /// Streams that may be open at once (0: no limit).
        let maxStreams: Int
        /// The receive window of a stream.
        let window: Int
        /// Wraps the handlers of requests that carry metadata (a server's).
        var metadataExtractor: MetadataExtractor? = nil
    }

    let setup: Setup
    private weak var hostRef: (any ResponderHost)?
    let lock = Lock()
    private var servings: [Int64: Serving] = [:]
    private var inFlight = 0
    private var liveStreams = 0

    init(_ setup: Setup, host: any ResponderHost) {
        self.setup = setup
        hostRef = host
    }

    /// Go's function type number: 0 unary, 1 outgoing, 2 incoming, 3 chat.
    static func pattern(_ kind: MessageType) -> Int {
        switch kind {
        case .functionRequest: return 0
        case .getStreamRequest: return 1
        case .putStreamRequest: return 2
        default: return 3
        }
    }

    static func place(_ kind: MessageType, _ name: String) -> String {
        switch kind {
        case .functionRequest: return "function " + name
        case .getStreamRequest: return "out stream " + name
        case .putStreamRequest: return "in stream " + name
        default: return "chat " + name
        }
    }

    /// The number of requests being served.
    var serving: Int {
        lock.withLock { servings.count }
    }

    func owns(_ id: Int64) -> Bool {
        lock.withLock { servings[id] != nil }
    }

    private func protocolError(_ env: Envelope, _ problem: String) {
        hostRef?.protocolError(env, problem)
    }

    // MARK: - New requests

    /// A request that opens a new serving: unary, get, put or chat.
    func open(_ env: Envelope, _ type: MessageType, _ idNumber: Number, on conn: MessageConnection) {
        let counts = setup.accepting || type == .functionRequest
        let s = Serving(self, env, type, idNumber, conn)
        lock.lock()
        if counts {
            if setup.maxRequests > 0 && inFlight >= setup.maxRequests {
                lock.unlock()
                conn.trySend(.functionError(requestId: idNumber, code: .resourceExhausted, message: setup.accepting
                    ? "server busy: too many concurrent requests (max \(setup.maxRequests))"
                    : "client busy: too many concurrent reverse calls (max \(setup.maxRequests))"))
                return
            }
            inFlight += 1
            s.slot = true
        }
        servings[s.id] = s
        lock.unlock()
        setup.metrics.requestBegin(s.name)
        let task = Task {
            await self.serve(s)
        }
        let cancelNow: Bool = lock.withLock {
            if s.cancelTold {
                return true
            }
            s.task = task
            return false
        }
        if cancelNow {
            task.cancel()
        }
    }

    private func serve(_ s: Serving) async {
        if lock.withLock({ s.cancelled }) {
            _ = retire(s, .canceled)
            return
        }
        guard s.env.string(.functionName) != nil else {
            refuse(s, .invalidArgument, "function name field not found")
            return
        }
        let name = s.name
        guard let fn = setup.registry.get(name) else {
            refuse(s, .notFound, "function not found \(name)")
            return
        }
        let args = s.env.raw(.arguments)
        if setup.accepting {
            if !fn.args.verify(args) {
                refuse(s, .invalidArgument, "function '\(name)' invalid args")
                return
            }
            if fn.kind != s.kind {
                refuse(s, .invalidArgument,
                       "function wrong type \(name), expected \(fn.pattern), actual \(Responder.pattern(s.kind))")
                return
            }
        } else {
            if fn.kind != s.kind {
                refuse(s, .invalidArgument, s.kind == .functionRequest
                    ? "function '\(name)' is not unary" : "function '\(name)' wrong stream type")
                return
            }
            if !fn.args.verify(args) {
                refuse(s, .invalidArgument, s.kind == .functionRequest
                    ? "function '\(name)' invalid args" : "stream '\(name)' invalid args")
                return
            }
        }
        let host = hostRef
        let metadata = MetadataCodec.decode(s.env.raw(.metadata))
        let ctx = RequestContext(requestId: s.id, method: name, metadata: metadata ?? [:],
                                 principal: host?.principal ?? "", peer: host?.peer,
                                 connection: s.conn.info, state: s)
        if s.kind == .functionRequest {
            await call(s, fn, args ?? .null, ctx, metadata)
        } else {
            await stream(s, fn, args ?? .null, ctx, metadata)
        }
    }

    /// Runs a handler as its request's context says: `RequestContext.current`
    /// bound, inside the metadata extractor when the request has metadata.
    private func run<T>(_ ctx: RequestContext, _ metadata: Metadata?,
                        _ handler: () async throws -> T) async throws -> T {
        try await RequestContext.$current.withValue(ctx) {
            guard let metadata, let extract = setup.metadataExtractor else {
                return try await handler()
            }
            var result: T?
            try await extract(metadata) {
                result = try await handler()
            }
            guard let result else {
                throw VRPCError(.internal, "the metadata extractor did not run the handler")
            }
            return result
        }
    }

    private func call(_ s: Serving, _ fn: HandlerRegistry.Entry, _ args: Value, _ ctx: RequestContext,
                      _ metadata: Metadata?) async {
        guard case .unary(let handler) = fn.handler else {
            return
        }
        let sla = setup.accepting ? (s.env.number(.timeout)?.int64Value ?? 0) : 0
        if sla > 0 {
            let at = TimerQueue.now() &+ UInt64(min(sla, Int64.max / 1_000_000)) &* 1_000_000
            lock.withLock { s.deadlineAt = at }
            let timer = setup.timers.schedule(at: at) { [weak self] in
                self?.cancel(s, quiet: false, byDeadline: true)
            }
            lock.withLock {
                if s.retired {
                    setup.timers.cancel(timer)
                } else {
                    s.timer = timer
                }
            }
        }
        var result: Value = .null
        var thrown: Error?
        do {
            result = try await run(ctx, metadata) {
                try await handler(ctx, args)
            }
        } catch {
            thrown = error
        }
        let answer: OutboundEnvelope
        let code: VRPCError.Code
        if let thrown {
            (answer, code) = failure(s, thrown)
        } else if !fn.result.verify(result.isNull ? nil : result) {
            answer = .functionError(requestId: s.idNumber, code: .internal, message: "function '\(s.name)"
                + (setup.accepting ? "' invalid results" : "' invalid result"))
            code = .internal
        } else {
            answer = .functionResult(requestId: s.idNumber, result: result.isNull ? nil : result)
            code = .ok
        }
        if retire(s, code) && !lock.withLock({ s.quiet }) {
            _ = try? await s.conn.send(answer, cancellable: false)
        }
    }

    private func stream(_ s: Serving, _ fn: HandlerRegistry.Entry, _ args: Value, _ ctx: RequestContext,
                        _ metadata: Metadata?) async {
        let room: Bool = lock.withLock {
            if s.retired {
                return true
            }
            if setup.maxStreams > 0 && liveStreams >= setup.maxStreams {
                return false
            }
            liveStreams += 1
            s.counted = true
            return true
        }
        if !room {
            refuse(s, .resourceExhausted, "server busy: too many concurrent streams (max \(setup.maxStreams))")
            return
        }
        if s.input != nil && !lock.withLock({ s.retired }) {
            s.conn.trySend(.streamCredit(requestId: s.idNumber, credit: Int64(setup.window)))
        }
        var thrown: Error?
        do {
            try await run(ctx, metadata) {
                switch fn.handler {
                case .outgoing(let h):
                    try await h(ctx, args, ValueSink(s, counted: false))
                case .incoming(let h):
                    try await h(ctx, args, ValueStream(s, counted: false))
                case .chat(let h):
                    try await h(ctx, args, ValueStream(s, counted: false), ValueSink(s, counted: false))
                case .unary:
                    break
                }
            }
        } catch {
            thrown = error
        }
        if let thrown {
            let (answer, code) = failure(s, thrown)
            if retire(s, code) {
                if !lock.withLock({ s.quiet }) {
                    s.conn.trySend(answer)
                }
                drop(s)
            }
            return
        }
        ready(s)
        if s.kind == .putStreamRequest {
            giveUp(s, .ok)
        } else {
            endOut(s)
        }
    }

    /// The answer to a handler's failure, and its code.
    private func failure(_ s: Serving, _ error: Error) -> (OutboundEnvelope, VRPCError.Code) {
        var (code, message) = HandlerFailure.describe(error)
        let chosen = (error as? VRPCError).map { $0.code != .unknown } ?? false
        if !chosen && error is CancellationError && lock.withLock({ s.deadlinePassed }) {
            code = .deadlineExceeded
            message = "context deadline exceeded"
        }
        if code == .internal && !chosen {
            hostRef?.handlerFailure(s.place, error)
        }
        return (.functionError(requestId: s.idNumber, code: code, message: s.place + ": " + message), code)
    }

    // MARK: - Running requests

    /// A message for a request being served.
    func received(_ env: Envelope, _ type: MessageType?, _ id: Int64) {
        guard let s = lock.withLock({ servings[id] }) else {
            if type != .cancelRequest {
                protocolError(env, "request not found")
            }
            return
        }
        guard let type else {
            protocolError(env, "unknown message type")
            return
        }
        switch type {
        case .cancelRequest:
            if s.kind == .functionRequest {
                cancel(s, quiet: true, byDeadline: false)
            } else if retire(s, .canceled, reason: VRPCError(.canceled, "request \(id) canceled by peer")) {
                cancel(s, quiet: true, byDeadline: false)
                drop(s)
            }
        case .streamValue:
            guard let input = s.input else {
                protocolError(env, "a value for a request that takes none")
                return
            }
            guard let v = env.raw(.value), !v.isNull else {
                return
            }
            switch input.offer(v) {
            case .accepted:
                setup.metrics.streamValue(s.name)
            case .overflow:
                let e = VRPCError(.resourceExhausted, "inbound stream \(id) truncated: "
                    + (setup.accepting ? "client" : "peer") + " exceeded flow-control credit")
                if retire(s, .resourceExhausted, reason: e) {
                    s.conn.trySend(.functionError(requestId: s.idNumber, code: .resourceExhausted, message: e.message))
                    cancel(s, quiet: true, byDeadline: false)
                    drop(s)
                }
            case .closed:
                break
            }
        case .streamEnd:
            guard let input = s.input else {
                protocolError(env, "an end for a request that takes no values")
                return
            }
            if let v = env.raw(.value), !v.isNull, input.offer(v) == .accepted {
                setup.metrics.streamValue(s.name)
            }
            if s.kind == .putStreamRequest {
                _ = retire(s, .ok)
            }
            input.end()
        case .streamCredit:
            if let n = env.number(.credit) {
                s.output?.grant(n.int64Value)
            }
        default:
            protocolError(env, "unknown message type")
        }
    }

    /// The connection of these requests is gone: their handlers are
    /// cancelled, and nothing more is sent for them.
    func lost(_ conn: MessageConnection, _ reason: String) {
        let list: [Serving] = lock.withLock { servings.values.filter { $0.conn === conn } }
        for s in list {
            abandon(s, reason)
        }
    }

    /// Ends every request being served.
    func closeAll(_ reason: String) {
        let list: [Serving] = lock.withLock { Array(servings.values) }
        for s in list {
            abandon(s, reason)
        }
    }

    private func abandon(_ s: Serving, _ reason: String) {
        let isStream = s.kind != .functionRequest
        if !isStream {
            // Out of the routing at once: a request the peer sends again with
            // the same id (a replay after a reconnect) is a new one. The call
            // keeps its slot, and ends in the metrics, when its handler returns.
            lock.withLock {
                if servings[s.id] === s {
                    servings[s.id] = nil
                }
            }
        }
        let retired = isStream && retire(s, .unavailable, reason: VRPCError(.unavailable, reason))
        cancel(s, quiet: true, byDeadline: false)
        if retired {
            drop(s)
        }
    }

    // MARK: - Serving state changes

    private func retire(_ s: Serving, _ code: VRPCError.Code, reason: VRPCError? = nil) -> Bool {
        lock.lock()
        if s.retired {
            lock.unlock()
            return false
        }
        s.retired = true
        if let reason {
            s.error = reason
            s.quiet = true
            s.cancelled = true
        }
        if servings[s.id] === s {
            servings[s.id] = nil
        }
        if s.slot {
            s.slot = false
            inFlight -= 1
        }
        if s.counted {
            s.counted = false
            liveStreams -= 1
        }
        let t = s.timer
        s.timer = nil
        lock.unlock()
        setup.timers.cancel(t)
        setup.metrics.requestEnd(s.name, code: code, elapsed: Double(TimerQueue.now() &- s.start) / 1e9)
        return true
    }

    private func refuse(_ s: Serving, _ code: VRPCError.Code, _ text: String) {
        if retire(s, code) {
            s.conn.trySend(.functionError(requestId: s.idNumber, code: code, message: text))
        }
    }

    fileprivate func cancel(_ s: Serving, quiet: Bool, byDeadline: Bool) {
        let task: Task<Void, Never>? = lock.withLock {
            if quiet {
                s.quiet = true
            }
            if s.cancelTold {
                return nil
            }
            s.cancelTold = true
            if !s.cancelled {
                s.deadlinePassed = byDeadline
                s.cancelled = true
            }
            return s.task
        }
        task?.cancel()
    }

    private func drop(_ s: Serving) {
        s.input?.stop(lock.withLock { s.error })
        s.output?.close()
    }

    /// Tells the peer the stream is taken, once.
    fileprivate func ready(_ s: Serving) {
        let send: Bool = lock.withLock {
            if s.established {
                return false
            }
            s.established = true
            if s.slot {
                s.slot = false
                inFlight -= 1
            }
            return !s.retired
        }
        if send {
            s.conn.trySend(.streamReady(requestId: s.idNumber))
        }
    }

    /// The handler's end of its values: `StreamEnd`, which ends the stream.
    fileprivate func endOut(_ s: Serving) {
        let first: Bool = lock.withLock {
            if s.outEnded {
                return false
            }
            s.outEnded = true
            return true
        }
        if !first {
            return
        }
        ready(s)
        if retire(s, .ok) {
            s.conn.trySend(.streamEnd(requestId: s.idNumber, value: nil))
            drop(s)
        }
    }

    /// The handler stopped taking values before their end: the peer is told.
    fileprivate func giveUp(_ s: Serving, _ code: VRPCError.Code) {
        if retire(s, code) {
            s.conn.trySend(.cancel(requestId: s.idNumber))
            drop(s)
        }
    }

    fileprivate func streamGone(_ s: Serving) -> Error {
        if let e = lock.withLock({ s.error }) {
            return e
        }
        if Task.isCancelled {
            return CancellationError()
        }
        return VRPCError(.canceled, "stream \(s.id) is closed")
    }

    fileprivate func take(_ s: Serving) async throws -> Value? {
        guard let input = s.input else {
            throw VRPCError(.invalidArgument, "stream \(s.id) receives nothing")
        }
        ready(s)
        let v = try await input.next()
        if v == nil, let e = lock.withLock({ s.error }) {
            throw e
        }
        return v
    }

    fileprivate func send(_ s: Serving, _ value: Value) async throws {
        guard let output = s.output else {
            throw VRPCError(.invalidArgument, "stream \(s.id) sends nothing")
        }
        if value.isNull {
            throw VRPCError(.invalidArgument, "a stream does not carry null")
        }
        ready(s)
        if lock.withLock({ s.outEnded || s.retired }) {
            throw streamGone(s)
        }
        if !(await output.acquire()) {
            throw streamGone(s)
        }
        if lock.withLock({ s.retired }) {
            throw streamGone(s)
        }
        if !(try await s.conn.send(.streamValue(requestId: s.idNumber, value: value))) {
            throw streamGone(s)
        }
        setup.metrics.streamValue(s.name)
    }
}

/// One request being served. Its mutable state is guarded by the responder's lock.
final class Serving: ServingState, StreamCore, @unchecked Sendable {
    let responder: Responder
    let env: Envelope
    let kind: MessageType
    let id: Int64
    let idNumber: Number
    let name: String
    let place: String
    let conn: MessageConnection
    let start = TimerQueue.now()
    private(set) var input: StreamBuffer?
    let output: CreditGate?

    var task: Task<Void, Never>?
    var retired = false
    var slot = false
    var counted = false
    var cancelled = false
    var cancelTold = false
    var quiet = false
    var deadlinePassed = false
    var established = false
    var outEnded = false
    var error: VRPCError?
    var deadlineAt: UInt64?
    var timer: TimerQueue.Timer?

    init(_ responder: Responder, _ env: Envelope, _ kind: MessageType, _ idNumber: Number, _ conn: MessageConnection) {
        self.responder = responder
        self.env = env
        self.kind = kind
        self.idNumber = idNumber
        id = idNumber.int64Value
        name = env.string(.functionName)?.utf8 ?? ""
        place = Responder.place(kind, name)
        self.conn = conn
        output = kind == .getStreamRequest || kind == .chatRequest ? CreditGate() : nil
        if kind == .putStreamRequest || kind == .chatRequest {
            let window = responder.setup.window
            input = StreamBuffer(window: window) { [weak self] n in
                guard let self else {
                    return
                }
                if !self.responder.lock.withLock({ self.retired }) {
                    self.conn.trySend(.streamCredit(requestId: self.idNumber, credit: n))
                }
            }
        }
    }

    var deadline: UInt64? {
        responder.lock.withLock { deadlineAt }
    }

    var isCancelled: Bool {
        responder.lock.withLock { cancelled }
    }

    func closeConnection() {
        conn.close(error: TransportError("closed by a handler"))
    }

    var requestId: Int64 {
        id
    }

    func next() async throws -> Value? {
        try await responder.take(self)
    }

    func send(_ value: Value) async throws {
        try await responder.send(self, value)
    }

    func finish() async throws {
        if output != nil {
            responder.endOut(self)
        }
    }

    func cancel() {
        responder.giveUp(self, .canceled)
    }

    func establish() {
        responder.ready(self)
    }

    func handle(_ retained: Bool) {}
}

/// Routes the messages of an established connection to the initiator or the
/// responder of its end. The sign of a request id says whose it is: a
/// client's requests are positive, a server's negative.
enum Router {
    /// Routes a message to the request it belongs to, as Go does on each
    /// side. A server first looks for a request of its own (a reverse one,
    /// negative), then for one it serves; anything else must open a request
    /// with a positive id, or is refused with `InvalidArgument "client-initiated
    /// request id must be positive"` (Go's processRequest). A client takes
    /// what opens a request first, by its type, and drops one whose id is not
    /// negative ("server-initiated request must use a negative request id",
    /// Go's serveInboundCall); the rest belongs to its own requests (positive
    /// ids) or to those it serves. What belongs to nothing is dropped, as the
    /// Java port does.
    static func route(_ env: Envelope, on conn: MessageConnection, accepting: Bool,
                      initiator: Initiator, responder: Responder,
                      protocolError: (Envelope, String) -> Void) {
        guard let typeNumber = env.typeNumber else {
            protocolError(env, "empty message type")
            return
        }
        guard let idNumber = env.requestIdNumber else {
            protocolError(env, "request id not found")
            return
        }
        let id = idNumber.int64Value
        guard let type = MessageType(rawValue: typeNumber) else {
            if responder.owns(id) {
                responder.received(env, nil, id)
            } else {
                protocolError(env, "unknown message type")
            }
            return
        }
        let opens = type == .functionRequest || type == .getStreamRequest || type == .putStreamRequest
            || type == .chatRequest
        if accepting {
            if id < 0 && initiator.owns(id) {
                initiator.received(env, type, id)
                return
            }
            if type == .functionResponse || type == .errorResponse {
                return // a late answer to a reverse request that is over
            }
            if responder.owns(id) {
                responder.received(env, type, id)
                return
            }
            if type == .cancelRequest {
                return // for a request that is over
            }
            guard opens else {
                protocolError(env, "request not found")
                return
            }
            if id <= 0 {
                conn.trySend(.functionError(requestId: idNumber, code: .invalidArgument,
                                            message: "client-initiated request id must be positive"))
                protocolError(env, "client request id must be positive")
                return
            }
            responder.open(env, type, idNumber, on: conn)
            return
        }
        if opens {
            if responder.owns(id) {
                responder.received(env, type, id)
                return
            }
            if id >= 0 {
                protocolError(env, "server-initiated request must use a negative request id")
                return
            }
            responder.open(env, type, idNumber, on: conn)
            return
        }
        if id > 0 {
            if initiator.owns(id) {
                initiator.received(env, type, id)
            } else if type != .functionResponse && type != .errorResponse && type != .cancelRequest {
                protocolError(env, "request not found")
            }
            return
        }
        if responder.owns(id) {
            responder.received(env, type, id)
            return
        }
        if type != .cancelRequest {
            protocolError(env, "request not found")
        }
    }
}
