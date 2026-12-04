//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Dispatch

/// A vRPC client: calls a server, and serves the calls its server makes back
/// (register them with the `Registrar` methods).
///
/// ```swift
/// let client = try VRPCClient(address: "localhost:9000")
/// let sum = try await client.call("add", [1, 2])
/// ```
///
/// It connects on the first call (or `connect()`), and after a dropped
/// connection it reconnects and resumes its session, which proves its
/// identity with the next link of a hash chain. Go's `valueclient`.
public final class VRPCClient: Peer, Registrar, @unchecked Sendable {
    /// The id of this client in its server's session registry.
    public let clientId: Int64
    let options: ClientOptions
    let dialer: any Dialer
    let wire: WireDialect
    let timers = TimerQueue(label: "vrpc.client.timers")
    let registry = HandlerRegistry(replaces: true)
    let log: Log
    private var initiatorRef: Initiator?
    private var responderRef: Responder?
    private var invoker: UnaryInvoker?

    private let lock = Lock()
    private var connectionRef: MessageConnection?
    private var connecting: SharedDial?
    private var handshakes: [ObjectIdentifier: Promise<Bool>] = [:]
    private var closed = false
    private var established = false
    private var chain: HashChain?
    private var credentialValue: Value?
    private var timeoutSeconds: Double
    private var reconnectTask: Task<Void, Never>?
    private var reconnectCount: Int64 = 0

    /// A client of the server at `address`: `host:port`, `tcp://host:port`,
    /// `unix:///path`, `mem://name`.
    public convenience init(address: String, options: ClientOptions = ClientOptions()) throws {
        self.init(dialer: AddressDialer(address: try VRPCAddress(parsing: address)), options: options)
    }

    /// A client of the server at `address`.
    public convenience init(address: VRPCAddress, options: ClientOptions = ClientOptions()) {
        self.init(dialer: AddressDialer(address: address), options: options)
    }

    init(dialer: any Dialer, options: ClientOptions) {
        self.dialer = dialer
        self.options = options
        wire = WireDialect(options.dialect)
        log = Log(options.logger)
        clientId = options.clientId ?? Int64.random(in: 0...Int64.max)
        credentialValue = options.credential
        timeoutSeconds = options.timeout
        let initiator = Initiator(Initiator.Setup(
            dialing: true, dialect: wire, metrics: options.metrics, timers: timers,
            window: max(1, options.streamWindow),
            defaultTimeout: { [weak self] in self?.timeout ?? 0 },
            establishTimeout: 0, metadata: options.metadata), host: self)
        initiatorRef = initiator
        responderRef = Responder(Responder.Setup(
            accepting: false, dialect: wire, registry: registry, metrics: options.metrics, timers: timers,
            maxRequests: max(0, options.maxConcurrentReverseCalls), maxStreams: 0,
            window: max(1, options.streamWindow)), host: self)
        invoker = chainInterceptors({ method, args, callOptions in
            try await initiator.call(method, args, callOptions)
        }, options.interceptors)
    }

    deinit {
        close()
    }

    var initiator: Initiator {
        initiatorRef!
    }

    var responder: Responder {
        responderRef!
    }

    /// The default time a call may take, in seconds (`ClientOptions.timeout`);
    /// zero or less, infinity or not a number for none.
    public var timeout: Double {
        get { lock.withLock { timeoutSeconds } }
        set { lock.withLock { timeoutSeconds = newValue } }
    }

    /// Sets the credential of the next handshakes.
    public func setCredential(_ credential: Value?) {
        lock.withLock { credentialValue = credential }
    }

    /// Whether a connection is established.
    public var isConnected: Bool {
        lock.withLock { connectionRef != nil }
    }

    /// The number of reconnections so far.
    public var reconnects: Int64 {
        lock.withLock { reconnectCount }
    }

    /// The number of requests made so far.
    public var requests: Int64 {
        initiator.requests
    }

    // MARK: - Peer

    public func call(_ function: String, _ args: Value, options: CallOptions) async throws -> Value {
        try await invoker!(function, args, options)
    }

    public func getStream(_ function: String, _ args: Value, options: CallOptions) async throws -> ValueStream {
        try await initiator.getStream(function, args, options)
    }

    public func putStream(_ function: String, _ args: Value, options: CallOptions) async throws -> ValueSink {
        try await initiator.putStream(function, args, options)
    }

    public func chat(_ function: String, _ args: Value, options: CallOptions) async throws -> ChatStream {
        try await initiator.chat(function, args, options)
    }

    // MARK: - Registrar (calls from the server)

    public func addFunction(_ name: String, args: TypeDef, result: TypeDef, _ handler: @escaping UnaryHandler) throws {
        try registry.addFunction(name, args: args, result: result, handler)
    }

    public func addOutgoingStream(_ name: String, args: TypeDef, _ handler: @escaping OutgoingStreamHandler) throws {
        try registry.addOutgoingStream(name, args: args, handler)
    }

    public func addIncomingStream(_ name: String, args: TypeDef, _ handler: @escaping IncomingStreamHandler) throws {
        try registry.addIncomingStream(name, args: args, handler)
    }

    public func addChat(_ name: String, args: TypeDef, _ handler: @escaping ChatHandler) throws {
        try registry.addChat(name, args: args, handler)
    }

    // MARK: - Connecting

    /// Connects now rather than at the first call; a no-op when connected.
    public func connect() async throws {
        _ = try await connection()
    }

    /// The established connection, connecting when there is none: one dial
    /// at a time, whoever asks. A caller whose task is cancelled stops
    /// waiting with `CancellationError`, and one with a `deadline`
    /// (monotonic nanoseconds) when it passes, failing as its call would
    /// time out; the dial goes on while someone else waits for it, and is
    /// cancelled when no one does (Go's `ConnectContext` with a context that
    /// is done).
    func connection(until deadline: UInt64? = nil) async throws -> MessageConnection {
        lock.lock()
        if closed {
            lock.unlock()
            throw VRPCError.clientClosed
        }
        if let c = connectionRef {
            lock.unlock()
            return c
        }
        if Task.isCancelled {
            lock.unlock()
            throw CancellationError()
        }
        if let d = connecting, !d.isAbandoned {
            lock.unlock()
            return try await d.wait(until: deadline)
        }
        let d = SharedDial(timers)
        connecting = d
        lock.unlock()
        d.start { try await self.dial(d) }
        return try await d.wait(until: deadline)
    }

    /// The link of the hash chain the next handshake presents: the anchor
    /// until a handshake is first acknowledged, then a new link each time.
    private func handshakeToken() throws -> String {
        try lock.withLock {
            if chain == nil {
                chain = HashChain()
            }
            if !established {
                return chain!.anchor
            }
            let token = chain!.nextLink()
            if token.isEmpty {
                throw VRPCError(.unavailable,
                                "session resumption chain exhausted; close this client and reconnect as a new one")
            }
            return token
        }
    }

    private func dial(_ d: SharedDial) async throws -> MessageConnection {
        do {
            let c = try await dialAndHandshake()
            let (late, current): (Bool, MessageConnection?) = lock.withLock {
                if connecting === d {
                    connecting = nil
                }
                if closed {
                    return (true, nil)
                }
                if let other = connectionRef {
                    // An abandoned dial that finished after another one.
                    return (false, other)
                }
                connectionRef = c
                return (false, nil)
            }
            if late {
                c.close()
                throw VRPCError.clientClosed
            }
            if let current {
                c.close()
                return current
            }
            log(.debug, "connected to \(c.info)")
            options.onConnect?()
            return c
        } catch {
            lock.withLock {
                if connecting === d {
                    connecting = nil
                }
            }
            throw error
        }
    }

    private func dialAndHandshake() async throws -> MessageConnection {
        let token = try handshakeToken()
        let settings = DialSettings(dialect: wire, capacity: max(1, options.sendQueueCapacity),
                                    writeTimeout: options.writeTimeout, maxFrameSize: options.maxFrameSize,
                                    keepAlive: options.keepAlive, wireCodec: options.wireCodec, tls: options.tls)
        let started = TimerQueue.now()
        let conn = try await dialer.dial(timeout: options.dialTimeout, settings)
        let done = Promise<Bool>()
        let key = ObjectIdentifier(conn)
        let credential: Value? = lock.withLock {
            handshakes[key] = done
            return credentialValue
        }
        defer {
            lock.withLock { handshakes[key] = nil }
        }
        conn.start(self)
        conn.trySend(.handshakeRequest(clientId: clientId, token: token, auth: credential, wire))
        var timer: TimerQueue.Timer?
        if options.dialTimeout > 0 {
            let left = options.dialTimeout - Double(TimerQueue.now() &- started) / 1e9
            timer = timers.schedule(after: max(0, left)) {
                if done.resolve(.failure(VRPCError(.deadlineExceeded, "handshake: i/o timeout"))) {
                    conn.close()
                }
            }
        }
        do {
            _ = try await done.wait {
                if done.resolve(.failure(CancellationError())) {
                    conn.close()
                }
            }
            timers.cancel(timer)
        } catch {
            timers.cancel(timer)
            conn.close()
            throw error
        }
        return conn
    }

    /// Closes the client: requests in flight fail with `.unavailable "client
    /// closed"`, handlers of the server's calls are cancelled.
    public func close() {
        lock.lock()
        if closed {
            lock.unlock()
            return
        }
        closed = true
        let c = connectionRef
        connectionRef = nil
        let dialing = connecting
        connecting = nil
        let retry = reconnectTask
        reconnectTask = nil
        let pendingHandshakes = Array(handshakes.values)
        lock.unlock()
        initiatorRef?.failAll(VRPCError.clientClosed)
        responderRef?.closeAll("client closed")
        for h in pendingHandshakes {
            h.resolve(.failure(VRPCError.clientClosed))
        }
        dialing?.cancel(VRPCError.clientClosed)
        retry?.cancel()
        c?.close()
        timers.close()
    }

    // MARK: - Reconnecting

    /// Drops the connection and makes a new one, resuming the session, as
    /// when the connection is lost: requests in flight on it fail with
    /// `connectionLost` but for the idempotent unary calls the reconnect
    /// policy replays, which are sent again before this returns; the
    /// server's calls on it are cancelled. Callers at once share one dial.
    /// Without a connection, connects. Throws what the dial throws (the
    /// calls to replay fail then). Go's `Reconnect`.
    public func reconnect() async throws {
        let conn: MessageConnection? = try lock.withLock {
            if closed {
                throw VRPCError.clientClosed
            }
            return connectionRef
        }
        var replay: [Initiator.Pending] = []
        if let conn, take(conn) {
            replay = retire(conn)
            conn.close()
        }
        do {
            let c = try await connection()
            initiator.replay(replay, on: c)
        } catch {
            initiator.replay(replay, on: nil)
            throw error
        }
    }

    /// Takes the connection out of use, once: false when it is not the
    /// current one (or the client closed).
    private func take(_ conn: MessageConnection) -> Bool {
        lock.withLock {
            if connectionRef === conn {
                connectionRef = nil
                return !closed
            }
            return false
        }
    }

    /// Ends a connection taken out of use: counts the reconnect, cancels the
    /// server's calls on it, fails its requests but those to replay (returned).
    private func retire(_ conn: MessageConnection) -> [Initiator.Pending] {
        lock.withLock { reconnectCount += 1 }
        options.metrics.reconnect()
        responder.lost(conn, "connection lost")
        return initiator.detach(conn, replay: options.reconnect.replayUnary ?? { _ in false })
    }

    /// A connection was lost: its requests fail or are replayed, the
    /// server's calls on it are cancelled, and one reconnect is made (more
    /// as the policy says). Go's `BadConnection` / `Reconnect`.
    private func lost(_ conn: MessageConnection, _ error: Error?) {
        guard take(conn) else {
            return
        }
        log(.warning, "bad connection, reconnecting: \(error.map { String(describing: $0) } ?? "closed")")
        options.errorHandler?.badConnection(error)
        let replay = retire(conn)
        let policy = options.reconnect
        let task = Task { [weak self] in
            guard let self else {
                return
            }
            do {
                let c = try await self.connection()
                self.initiator.replay(replay, on: c)
            } catch {
                self.initiator.replay(replay, on: nil)
                self.log(.error, "reconnect failed: \(error)")
                await self.retry(policy)
            }
        }
        lock.withLock {
            if closed {
                task.cancel()
            } else {
                reconnectTask = task
            }
        }
    }

    /// More attempts with back-off, as the policy allows.
    private func retry(_ policy: ReconnectPolicy) async {
        if policy.maxAttempts == 0 {
            return
        }
        var delay = policy.initialBackoff > 0 ? policy.initialBackoff : 0.1
        let maxDelay = policy.maxBackoff > 0 ? policy.maxBackoff : 30
        var attempt = 1
        while policy.maxAttempts < 0 || attempt <= policy.maxAttempts {
            var d = delay
            if policy.jitter {
                d = d / 2 + Double.random(in: 0...(d / 2))
            }
            do {
                try await Task.sleep(nanoseconds: TimerQueue.nanoseconds(d))
            } catch {
                return
            }
            if lock.withLock({ closed }) {
                return
            }
            lock.withLock { reconnectCount += 1 }
            options.metrics.reconnect()
            do {
                _ = try await connection()
                log(.info, "reconnected after backoff, attempt \(attempt)")
                return
            } catch {
                log(.warning, "reconnect attempt \(attempt) failed: \(error)")
            }
            delay = min(delay * 2, maxDelay)
            attempt += 1
        }
        log(.error, "giving up reconnect after \(policy.maxAttempts) attempts")
    }
}

extension VRPCClient: ConnectionReceiver {
    func received(_ message: Envelope, on connection: MessageConnection) {
        let env = message
        let type = env.type
        if type == .handshakeResponse {
            let h: Promise<Bool>? = lock.withLock {
                established = true
                return handshakes[ObjectIdentifier(connection)]
            }
            h?.resolve(.success(true))
            return
        }
        if type == .errorResponse && env.requestId == wire.dialect.handshakeRequestId {
            if let h = lock.withLock({ handshakes[ObjectIdentifier(connection)] }) {
                let e = env.vrpcError
                h.resolve(.failure(VRPCError(e.code, "handshake: " + e.message)))
                return
            }
        }
        Router.route(env, on: connection, accepting: false, initiator: initiator, responder: responder,
                     protocolError: protocolError)
    }

    func closed(_ connection: MessageConnection, error: Error?) {
        if let h = lock.withLock({ handshakes[ObjectIdentifier(connection)] }) {
            h.resolve(.failure(VRPCError(.unavailable, "handshake: \(error.map { String(describing: $0) } ?? "closed")")))
        }
        lost(connection, error)
    }
}

extension VRPCClient: InitiatorHost {
    func connectionForRequest(until deadline: UInt64?) async throws -> MessageConnection {
        try await connection(until: deadline)
    }

    var closedError: VRPCError? {
        lock.withLock { closed ? VRPCError.clientClosed : nil }
    }

    func protocolError(_ message: Envelope, _ problem: String) {
        log(.warning, "protocol error: \(problem): \(message.map)")
        options.errorHandler?.protocolError(message.map, problem)
    }

    func streamError(_ requestId: Int64, _ error: VRPCError) {
        log(.warning, "stream error, request \(requestId): \(error)")
        options.errorHandler?.streamError(requestId, error)
    }
}

extension VRPCClient: ResponderHost {
    var principal: String {
        ""
    }

    var peer: (any Peer)? {
        self
    }

    func handlerFailure(_ place: String, _ error: Error) {
        log(.error, "\(place) failed: \(error)")
    }
}

/// One dial that every caller waiting for a connection shares. A caller
/// whose task is cancelled, or whose deadline passes, stops waiting; the dial
/// is cancelled when no one waits for it any more, or by `cancel`.
final class SharedDial: @unchecked Sendable {
    private struct Waiter {
        let id: UInt64
        let continuation: UnsafeContinuation<MessageConnection, Error>
        var timer: TimerQueue.Timer?
    }

    private let lock = Lock()
    /// The clock and the timers of the deadlines of those waiting.
    private let timers: TimerQueue
    private var result: Result<MessageConnection, Error>?
    private var waiters: [Waiter] = []
    private var nextId: UInt64 = 0
    private var task: Task<Void, Never>?
    private var abandoned = false

    init(_ timers: TimerQueue) {
        self.timers = timers
    }

    /// Whether no one waits for it any more: a new caller dials again.
    var isAbandoned: Bool {
        lock.withLock { abandoned }
    }

    func start(_ body: @escaping @Sendable () async throws -> MessageConnection) {
        let t = Task {
            do {
                finish(.success(try await body()))
            } catch {
                finish(.failure(error))
            }
        }
        let cancelNow: Bool = lock.withLock {
            task = t
            return abandoned
        }
        if cancelNow {
            t.cancel()
        }
    }

    /// The connection, or the dial's error; `CancellationError` when the
    /// caller's task is cancelled first, and the timeout of a call when
    /// `deadline` (monotonic nanoseconds) passes first.
    func wait(until deadline: UInt64? = nil) async throws -> MessageConnection {
        let id: UInt64 = lock.withLock {
            nextId &+= 1
            return nextId
        }
        return try await withTaskCancellationHandler {
            try await withUnsafeThrowingContinuation { (c: UnsafeContinuation<MessageConnection, Error>) in
                lock.lock()
                if let r = result {
                    lock.unlock()
                    c.resume(with: r)
                    return
                }
                if Task.isCancelled {
                    let t = abandonIfUnwaited()
                    lock.unlock()
                    t?.cancel()
                    c.resume(throwing: CancellationError())
                    return
                }
                var waiter = Waiter(id: id, continuation: c)
                if let deadline {
                    // The queue runs its actions outside its own lock, so it
                    // is armed under this one.
                    waiter.timer = timers.schedule(at: deadline) { [weak self] in
                        self?.leave(id, Initiator.timeoutError)
                    }
                }
                waiters.append(waiter)
                lock.unlock()
            }
        } onCancel: {
            self.leave(id, CancellationError())
        }
    }

    /// Stops the dial; those waiting get `error`.
    func cancel(_ error: Error) {
        lock.lock()
        if result == nil {
            result = .failure(error)
        }
        abandoned = true
        let ws = waiters
        waiters = []
        let t = task
        lock.unlock()
        t?.cancel()
        for w in ws {
            timers.cancel(w.timer)
            w.continuation.resume(throwing: error)
        }
    }

    /// One caller stops waiting, failing with `error`.
    private func leave(_ id: UInt64, _ error: Error) {
        lock.lock()
        guard let i = waiters.firstIndex(where: { $0.id == id }) else {
            lock.unlock()
            return
        }
        let w = waiters.remove(at: i)
        let t = abandonIfUnwaited()
        lock.unlock()
        t?.cancel()
        timers.cancel(w.timer)
        w.continuation.resume(throwing: error)
    }

    /// Under the lock: the task to cancel when no one waits any more.
    private func abandonIfUnwaited() -> Task<Void, Never>? {
        guard waiters.isEmpty, result == nil else {
            return nil
        }
        abandoned = true
        return task
    }

    private func finish(_ r: Result<MessageConnection, Error>) {
        lock.lock()
        if result == nil {
            result = r
        }
        let final = result!
        let ws = waiters
        waiters = []
        lock.unlock()
        for w in ws {
            timers.cancel(w.timer)
            w.continuation.resume(with: final)
        }
        // A connection no one took is closed by the client's own bookkeeping
        // (dial() stores it, or closes it when the client closed).
    }
}
