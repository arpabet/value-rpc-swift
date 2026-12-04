//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// What an initiator needs from the client or session that owns it.
protocol InitiatorHost: AnyObject, Sendable {
    /// The connection to send a new request on; a client connects first,
    /// waiting until `deadline` (monotonic nanoseconds) at most, when there
    /// is one.
    func connectionForRequest(until deadline: UInt64?) async throws -> MessageConnection
    /// The error of a request when the owner is closed; nil while it is open.
    var closedError: VRPCError? { get }
    func protocolError(_ message: Envelope, _ problem: String)
    /// A stream failed on the peer's word: its error, or too much sent.
    func streamError(_ requestId: Int64, _ error: VRPCError)
}

extension InitiatorHost {
    func streamError(_ requestId: Int64, _ error: VRPCError) {}
}

/// The requests one end initiates: unary calls and the three stream patterns,
/// with their timeouts, credit, cancellation and failure. One implementation
/// serves both ends: a client numbers its requests 1, 2, 3, …, a server the
/// calls back to its client −1, −2, −3, … Go's `rpcRequestCtx` (client) and
/// `clientStream` / `pendingCalls` (server).
final class Initiator: @unchecked Sendable {
    struct Setup: Sendable {
        /// A client (positive ids, `sla` and `args` always sent); a server otherwise.
        let dialing: Bool
        let dialect: WireDialect
        let metrics: any VRPCMetrics
        let timers: TimerQueue
        /// The receive window of a stream.
        let window: Int
        /// A client's timeout (seconds) when a call names none.
        let defaultTimeout: @Sendable () -> Double
        /// A server's time to establish a stream when a call names none.
        let establishTimeout: Double
        /// A client's metadata of every request.
        let metadata: (@Sendable () -> Metadata?)?
    }

    let setup: Setup
    private weak var hostRef: (any InitiatorHost)?
    private let lock = Lock()
    private var pending: [Int64: Pending] = [:]
    private var lastRequest: Int64 = 0
    /// What every request fails with once the owner closed (`failAll`).
    private var closedFailure: Error?

    init(_ setup: Setup, host: any InitiatorHost) {
        self.setup = setup
        hostRef = host
    }

    private func connection(until deadline: UInt64?) async throws -> MessageConnection {
        guard let host = hostRef else {
            throw VRPCError.clientClosed
        }
        return try await host.connectionForRequest(until: deadline)
    }

    /// The number of requests made so far.
    var requests: Int64 {
        lock.withLock { lastRequest }
    }

    /// The number of requests in flight.
    var inFlight: Int {
        lock.withLock { pending.count }
    }

    /// One request in flight. Its mutable state is guarded by the initiator's lock.
    final class Pending: @unchecked Sendable {
        let id: Int64
        let idNumber: Number
        let name: String
        let kind: MessageType
        let start = TimerQueue.now()
        let request: OutboundEnvelope
        var connection: MessageConnection?
        var timer: TimerQueue.Timer?
        var failure: Error?
        var outEnded = false
        var handles = 0
        let answer: Promise<Value>?
        let ready: Promise<Bool>?
        var incoming: StreamBuffer?
        let outgoing: CreditGate?

        init(id: Int64, name: String, kind: MessageType, request: OutboundEnvelope) {
            self.id = id
            idNumber = .long(id)
            self.name = name
            self.kind = kind
            self.request = request
            if kind == .functionRequest {
                answer = Promise()
                ready = nil
                outgoing = nil
            } else {
                answer = nil
                ready = Promise()
                outgoing = kind == .getStreamRequest ? nil : CreditGate()
            }
        }
    }

    // MARK: - Calls

    func call(_ name: String, _ args: Value, _ options: CallOptions) async throws -> Value {
        if Task.isCancelled {
            throw CancellationError()
        }
        let end = ownDeadline(options, stream: false)
        let p = try await openOnCurrent(.functionRequest, name, args, options, end)
        return try await p.answer!.wait { [weak self] in
            self?.cancel(p, CancellationError())
        }
    }

    /// Opens a request on the current connection. One taken out of use
    /// between handing it out and registering the request had its requests
    /// failed or set aside for replay without this one, which was not sent:
    /// it goes on the next connection instead.
    private func openOnCurrent(_ kind: MessageType, _ name: String, _ args: Value, _ options: CallOptions,
                               _ end: UInt64?) async throws -> Pending {
        var attempts = 0
        while true {
            let conn = try await connection(until: end)
            if let p = try await open(kind, name, args, options, conn, end) {
                return p
            }
            attempts += 1
            if attempts >= 3 {
                throw lost()
            }
        }
    }

    func getStream(_ name: String, _ args: Value, _ options: CallOptions) async throws -> ValueStream {
        let p = try await openStream(.getStreamRequest, name, args, options)
        return ValueStream(StreamHandle(self, p), counted: true)
    }

    func putStream(_ name: String, _ args: Value, _ options: CallOptions) async throws -> ValueSink {
        let p = try await openStream(.putStreamRequest, name, args, options)
        return ValueSink(StreamHandle(self, p), counted: true)
    }

    func chat(_ name: String, _ args: Value, _ options: CallOptions) async throws -> ChatStream {
        let p = try await openStream(.chatRequest, name, args, options)
        let h = StreamHandle(self, p)
        return ChatStream(incoming: ValueStream(h, counted: true), outgoing: ValueSink(h, counted: true))
    }

    /// How long a request may take, in seconds: the call's own timeout, or
    /// else the default of this end; 0 for no limit.
    private func timeout(_ options: CallOptions, stream: Bool) -> Double {
        Initiator.limit(options.timeout
            ?? (setup.dialing ? setup.defaultTimeout() : (stream ? setup.establishTimeout : 0)))
    }

    /// When a call that gave a timeout of its own must be done (monotonic
    /// nanoseconds), counted from now: it bounds connecting too, as the
    /// deadline of a Go call's context does. Nil for a call that gave none,
    /// or no limit: the default of the end counts from when the request is
    /// sent, as Go's client timer does, and the connection has its dial
    /// timeout.
    private func ownDeadline(_ options: CallOptions, stream: Bool) -> UInt64? {
        guard options.timeout != nil else {
            return nil
        }
        let t = timeout(options, stream: stream)
        return t > 0 ? TimerQueue.now() &+ TimerQueue.nanoseconds(t) : nil
    }

    /// The longest limit, in seconds: Go's longest duration (about 292
    /// years) to the millisecond, so that a Go server can turn the SLA into
    /// a deadline (it multiplies the milliseconds into nanoseconds).
    static let longestTimeout = 9_223_372_036.854

    /// `seconds` as a limit: 0 (none) for zero, less, not a number or
    /// infinity; at most `longestTimeout`.
    static func limit(_ seconds: Double) -> Double {
        guard seconds > 0, seconds.isFinite else {
            return 0
        }
        return min(seconds, longestTimeout)
    }

    private func metadata(_ options: CallOptions, stream: Bool) -> Metadata? {
        if !setup.dialing {
            return stream || options.metadata.isEmpty ? nil : options.metadata
        }
        var md = setup.metadata?() ?? [:]
        for (k, v) in options.metadata {
            md[k] = v
        }
        return md.isEmpty ? nil : md
    }

    /// Registers a request, arms its timer and sends it; nil, with nothing
    /// sent, when `conn` was taken out of use first. `end` is the deadline of
    /// a call that gave its own timeout (`ownDeadline`), which may have
    /// passed while connecting.
    private func open(_ kind: MessageType, _ name: String, _ args: Value, _ options: CallOptions,
                      _ conn: MessageConnection, _ end: UInt64?) async throws -> Pending? {
        let stream = kind != .functionRequest
        let t = timeout(options, stream: stream)
        if let end, TimerQueue.now() >= end {
            throw Initiator.timeoutError
        }
        let id: Int64 = lock.withLock {
            lastRequest += 1
            return setup.dialing ? lastRequest : -lastRequest
        }
        let request: OutboundEnvelope
        if setup.dialing {
            let ms = t > 0 ? max(1, Int64((t * 1000).rounded())) : 0
            request = .clientRequest(kind, requestId: id, function: name, arguments: args, timeoutMillis: ms,
                                     metadata: metadata(options, stream: stream))
        } else {
            var e = OutboundEnvelope.request(kind, requestId: id, function: name, arguments: args.isNull ? nil : args)
            e.metadata = MetadataCodec.encode(metadata(options, stream: stream))
            request = e
        }
        let p = Pending(id: id, name: name, kind: kind, request: request)
        if kind != .putStreamRequest && kind != .functionRequest {
            p.incoming = StreamBuffer(window: setup.window) { [weak self, weak p] n in
                if let self, let p {
                    self.grant(p, n)
                }
            }
        }
        // Registered only on a connection still in use, under the lock that
        // taking one out of use holds: either this request is among those
        // failed or set aside then, or it is not registered at all.
        let registered: Result<Bool, Error> = lock.withLock {
            if let e = closedFailure {
                return .failure(e)
            }
            if conn.retiredFromRequests {
                return .success(false)
            }
            p.connection = conn
            pending[id] = p
            return .success(true)
        }
        guard try registered.get() else {
            return nil
        }
        setup.metrics.requestBegin(name)
        if t > 0 {
            let at = end ?? TimerQueue.now() &+ TimerQueue.nanoseconds(t)
            let timer = setup.timers.schedule(at: at) { [weak self, weak p] in
                if let self, let p {
                    self.timedOut(p)
                }
            }
            lock.withLock {
                if pending[id] === p {
                    p.timer = timer
                } else {
                    setup.timers.cancel(timer)
                }
            }
        }
        let sent: Bool
        do {
            sent = try await conn.send(request)
        } catch {
            // Cancelled while waiting for room: nothing went out.
            if retire(p, .canceled, failure: error) {
                failed(p, error)
            }
            throw error
        }
        // Not sent: the connection closed. Unless a reconnect set the
        // request aside for replay meanwhile, it fails.
        if !sent && lock.withLock({ p.connection === conn }) {
            fail(p, lost())
        }
        return p
    }

    private func openStream(_ kind: MessageType, _ name: String, _ args: Value,
                            _ options: CallOptions) async throws -> Pending {
        if Task.isCancelled {
            throw CancellationError()
        }
        let end = ownDeadline(options, stream: true)
        let p = try await openOnCurrent(kind, name, args, options, end)
        _ = try await p.ready!.wait { [weak self] in
            self?.cancel(p, CancellationError())
        }
        let timer: TimerQueue.Timer? = lock.withLock {
            let t = p.timer
            p.timer = nil
            return t
        }
        setup.timers.cancel(timer)
        if p.incoming != nil {
            grant(p, Int64(setup.window))
        }
        return p
    }

    // MARK: - Retirement

    private func lost() -> VRPCError {
        hostRef?.closedError ?? (setup.dialing ? .connectionLost
            : VRPCError(.unavailable, "connection lost; reverse request cannot complete"))
    }

    /// Takes a request out of flight, once: false when it was already.
    private func retire(_ p: Pending, _ code: VRPCError.Code, failure: Error? = nil) -> Bool {
        lock.lock()
        guard pending[p.id] === p else {
            lock.unlock()
            return false
        }
        pending[p.id] = nil
        if let failure {
            p.failure = failure
        }
        let t = p.timer
        p.timer = nil
        lock.unlock()
        setup.timers.cancel(t)
        setup.metrics.requestEnd(p.name, code: code, elapsed: Double(TimerQueue.now() &- p.start) / 1e9)
        return true
    }

    /// Wakes whoever waits on a request that failed.
    private func failed(_ p: Pending, _ error: Error) {
        p.answer?.resolve(.failure(error))
        p.ready?.resolve(.failure(error))
        p.incoming?.stop(error)
        p.outgoing?.close()
    }

    private func fail(_ p: Pending, _ error: Error) {
        if retire(p, Initiator.code(of: error), failure: error) {
            failed(p, error)
        }
    }

    /// What a request fails with when its time is up: Go's client's
    /// `ErrTimeoutError`, with the code of a deadline.
    static let timeoutError = VRPCError(.deadlineExceeded, "timeout error")

    static func code(of error: Error) -> VRPCError.Code {
        if error is CancellationError {
            return .canceled
        }
        return VRPCError.code(of: error)
    }

    /// Ends a request on our side and tells the peer.
    private func cancel(_ p: Pending, _ reason: Error) {
        if retire(p, Initiator.code(of: reason), failure: reason) {
            tellCancel(p)
            failed(p, reason)
        }
    }

    private func timedOut(_ p: Pending) {
        if p.ready?.isResolved == true {
            return // established: the timeout bounded only that
        }
        let error = setup.dialing || p.kind == .functionRequest ? Initiator.timeoutError
            : VRPCError(.deadlineExceeded, "reverse stream \(p.id): client did not ack")
        if retire(p, .deadlineExceeded, failure: error) {
            tellCancel(p)
            failed(p, error)
        }
    }

    private func tellCancel(_ p: Pending) {
        let c = lock.withLock { p.connection }
        c?.trySend(.cancel(requestId: p.idNumber))
    }

    private func grant(_ p: Pending, _ n: Int64) {
        let c: MessageConnection? = lock.withLock {
            pending[p.id] === p ? p.connection : nil
        }
        c?.trySend(.streamCredit(requestId: p.idNumber, credit: n))
    }

    // MARK: - Inbound

    /// Whether `id` is a request of ours in flight.
    func owns(_ id: Int64) -> Bool {
        lock.withLock { pending[id] != nil }
    }

    /// A message for a request of ours.
    func received(_ env: Envelope, _ type: MessageType, _ id: Int64) {
        guard let p = lock.withLock({ pending[id] }) else {
            hostRef?.protocolError(env, "request not found")
            return
        }
        if p.kind == .functionRequest {
            switch type {
            case .functionResponse:
                if retire(p, .ok) {
                    p.answer!.resolve(.success(env.raw(.result) ?? .null))
                }
            case .errorResponse:
                let e = env.vrpcError
                if retire(p, e.code, failure: e) {
                    failed(p, e)
                }
            case .cancelRequest:
                fail(p, VRPCError(.canceled, "request \(id) canceled by peer"))
            default:
                hostRef?.protocolError(env, "message type not supported")
            }
            return
        }
        switch type {
        case .streamReady:
            p.ready!.resolve(.success(true))
        case .streamValue:
            guard let incoming = p.incoming else {
                hostRef?.protocolError(env, "message type not supported")
                return
            }
            guard let v = env.raw(.value), !v.isNull else {
                return
            }
            switch incoming.offer(v) {
            case .accepted:
                setup.metrics.streamValue(p.name)
            case .overflow:
                let e = VRPCError(.resourceExhausted, setup.dialing
                    ? "stream \(id) truncated: server exceeded flow-control credit"
                    : "reverse stream \(id) truncated: peer exceeded flow-control credit")
                if retire(p, .resourceExhausted, failure: e) {
                    tellCancel(p)
                    failed(p, e)
                    hostRef?.streamError(id, e)
                }
            case .closed:
                break
            }
        case .streamEnd:
            if let incoming = p.incoming, let v = env.raw(.value), !v.isNull,
               incoming.offer(v) == .accepted {
                setup.metrics.streamValue(p.name)
            }
            if retire(p, .ok) {
                p.ready!.resolve(.success(true))
                p.incoming?.end()
                p.outgoing?.close()
            }
        case .streamCredit:
            if let n = env.number(.credit) {
                p.outgoing?.grant(n.int64Value)
            }
        case .errorResponse:
            let e = env.vrpcError
            fail(p, e)
            hostRef?.streamError(id, e)
        case .cancelRequest:
            fail(p, VRPCError(.canceled, "request \(id) canceled by peer"))
        default:
            hostRef?.protocolError(env, "message type not supported")
        }
    }

    // MARK: - Connection loss and close

    /// Fails the requests sent on a connection that is gone.
    func failOn(_ conn: MessageConnection, _ error: VRPCError? = nil) {
        let list: [Pending] = lock.withLock {
            conn.retiredFromRequests = true
            return pending.values.filter { $0.connection === conn }
        }
        let e = error ?? lost()
        for p in list {
            fail(p, e)
        }
    }

    /// Fails every request in flight.
    func failAll(_ error: Error) {
        let list: [Pending] = lock.withLock {
            closedFailure = error
            return Array(pending.values)
        }
        for p in list {
            fail(p, error)
        }
    }

    /// Takes the unary calls that `replay` accepts off a lost connection to
    /// send again on the next; fails the rest of that connection's requests.
    func detach(_ conn: MessageConnection, replay: (String) -> Bool) -> [Pending] {
        var keep: [Pending] = []
        var drop: [Pending] = []
        lock.withLock {
            conn.retiredFromRequests = true
            for p in pending.values where p.connection === conn {
                if p.kind == .functionRequest && replay(p.name) {
                    p.connection = nil
                    keep.append(p)
                } else {
                    drop.append(p)
                }
            }
        }
        let e = lost()
        for p in drop {
            fail(p, e)
        }
        return keep
    }

    /// Sends detached calls again on a new connection, or fails them when there is none.
    func replay(_ list: [Pending], on conn: MessageConnection?) {
        for p in list {
            guard let conn else {
                fail(p, hostRef?.closedError ?? .connectionLost)
                continue
            }
            // On a connection taken out of use meanwhile (a reconnect after
            // this one), whose requests were failed or set aside without
            // this one, it fails.
            let still: Bool? = lock.withLock {
                guard pending[p.id] === p else {
                    return nil
                }
                if conn.retiredFromRequests {
                    return false
                }
                p.connection = conn
                return true
            }
            if still == false || (still == true && !conn.trySend(p.request)) {
                fail(p, lost())
            }
        }
    }

    // MARK: - Streams

    fileprivate func next(_ p: Pending) async throws -> Value? {
        guard let incoming = p.incoming else {
            throw VRPCError(.invalidArgument, "stream \(p.id) receives nothing")
        }
        return try await incoming.next()
    }

    private func gone(_ p: Pending) -> Error {
        lock.withLock { p.failure } ?? VRPCError(.canceled, "stream \(p.id) is closed")
    }

    fileprivate func send(_ p: Pending, _ value: Value) async throws {
        guard let outgoing = p.outgoing else {
            throw VRPCError(.invalidArgument, "stream \(p.id) sends nothing")
        }
        if value.isNull {
            throw VRPCError(.invalidArgument, "a stream does not carry null")
        }
        if lock.withLock({ p.outEnded }) {
            throw gone(p)
        }
        if !(await outgoing.acquire()) {
            if Task.isCancelled {
                throw CancellationError()
            }
            throw gone(p)
        }
        let conn: MessageConnection? = lock.withLock { pending[p.id] === p ? p.connection : nil }
        guard let conn else {
            throw gone(p)
        }
        if !(try await conn.send(.streamValue(requestId: p.idNumber, value: value))) {
            fail(p, lost())
            throw gone(p)
        }
        setup.metrics.streamValue(p.name)
    }

    fileprivate func finish(_ p: Pending) async throws {
        if p.outgoing == nil {
            return
        }
        let (active, conn, failure): (Bool, MessageConnection?, Error?) = lock.withLock {
            let was = p.outEnded
            p.outEnded = true
            return (!was && pending[p.id] === p, p.connection, p.failure)
        }
        guard active, let conn else {
            if let failure {
                throw failure
            }
            return
        }
        if !(try await conn.send(.streamEnd(requestId: p.idNumber, value: nil))) {
            fail(p, lost())
            throw gone(p)
        }
        if p.kind == .putStreamRequest && retire(p, .ok) {
            p.outgoing?.close()
        }
    }

    fileprivate func cancelStream(_ p: Pending) {
        cancel(p, VRPCError(.canceled, "request \(p.id) canceled"))
    }

    fileprivate func handle(_ p: Pending, _ retained: Bool) {
        let abandoned: Bool = lock.withLock {
            p.handles += retained ? 1 : -1
            return p.handles == 0 && pending[p.id] === p
        }
        if abandoned {
            cancelStream(p)
        }
    }
}

/// The application's handle of a stream it opened.
private final class StreamHandle: StreamCore, @unchecked Sendable {
    let initiator: Initiator
    let p: Initiator.Pending

    init(_ initiator: Initiator, _ p: Initiator.Pending) {
        self.initiator = initiator
        self.p = p
    }

    var requestId: Int64 {
        p.id
    }

    func next() async throws -> Value? {
        try await initiator.next(p)
    }

    func send(_ value: Value) async throws {
        try await initiator.send(p, value)
    }

    func finish() async throws {
        try await initiator.finish(p)
    }

    func cancel() {
        initiator.cancelStream(p)
    }

    func establish() {}

    func handle(_ retained: Bool) {
        initiator.handle(p, retained)
    }
}
