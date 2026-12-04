//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Dispatch

/// A vRPC server: register functions, `listen` on one or more addresses,
/// `close()` at the end.
///
/// ```swift
/// let server = VRPCServer()
/// try server.addFunction("add") { _, args in
///     .number(.long((args.list?.value(at: 0).number?.int64Value ?? 0) + (args.list?.value(at: 1).number?.int64Value ?? 0)))
/// }
/// let address = try server.listen("127.0.0.1:9000")
/// ```
///
/// Each client has a session that outlives its connection for
/// `ServerOptions.sessionRetention`, so a client that reconnects resumes it,
/// proving it is the same client with the next link of its hash chain. A
/// handler reaches its client through `RequestContext.peer`. Go's `valueserver`.
public final class VRPCServer: Registrar, @unchecked Sendable {
    let options: ServerOptions
    let wire: WireDialect
    let registry = HandlerRegistry(replaces: false)
    let timers = TimerQueue(label: "vrpc.server.timers")
    let log: Log
    private let lock = Lock()
    private var sessions: [Int64: Session] = [:]
    private var connections: [ObjectIdentifier: PendingConnection] = [:]
    private var socketListeners: [any ChannelListener] = []
    private var memListeners: [MemListener] = []
    private var customListeners: [VRPCListener] = []
    private var webSocketListeners: [WebSocketListener] = []
    private var closed = false
    private var authorizer: ConnectAuthorizer?
    private var authenticator: Authenticator?

    public init(options: ServerOptions = ServerOptions()) {
        self.options = options
        wire = WireDialect(options.dialect)
        log = Log(options.logger)
        authorizer = options.connectAuthorizer
        authenticator = options.authenticator
    }

    deinit {
        closeNow()
    }

    /// Sets the hook that decides whether a connection is served. Go's `SetConnectAuthorizer`.
    public func setConnectAuthorizer(_ authorizer: ConnectAuthorizer?) {
        lock.withLock { self.authorizer = authorizer }
    }

    /// Sets the hook that checks handshake credentials. Go's `SetAuthenticator`.
    public func setAuthenticator(_ authenticator: Authenticator?) {
        lock.withLock { self.authenticator = authenticator }
    }

    /// The number of client sessions, connected or waiting to be resumed.
    public var sessionCount: Int {
        lock.withLock { sessions.count }
    }

    /// The number of open connections.
    public var connectionCount: Int {
        lock.withLock { connections.count }
    }

    private var serverName: String {
        options.name ?? lock.withLock { socketListeners.first?.address ?? memListeners.first.map { "mem://" + $0.name } }
            ?? "server"
    }

    // MARK: - Registrar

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

    // MARK: - Listening

    /// Listens on `address` and serves the connections it accepts:
    /// `host:port` or `tcp://host:port` (port 0 picks a free one),
    /// `unix:///path`, `mem://name`, `ws://host:port/path`. Returns the
    /// address bound, which a client can dial: `127.0.0.1:53124`,
    /// `unix:///tmp/s.sock`, `mem://name`, `ws://127.0.0.1:53124/rpc`.
    @discardableResult
    public func listen(_ address: String) throws -> String {
        try listen(VRPCAddress(parsing: address))
    }

    @discardableResult
    public func listen(_ address: VRPCAddress) throws -> String {
        if lock.withLock({ closed }) {
            throw VRPCError(.unavailable, "server closed")
        }
        switch address {
        case .tcp(let host, let port):
            let l = try SocketListener.tcp(host: host, port: port)
            try serve(l)
            return l.address
        case .unix(let path):
            let l = try SocketListener.unix(path: path)
            try serve(l)
            return "unix://" + path
        case .mem(let name):
            let l = MemListener(name: name, capacity: max(1, options.sendQueueCapacity), writeTimeout: options.writeTimeout)
            try MemRegistry.shared.register(name, l)
            lock.withLock { memListeners.append(l) }
            l.start { [weak self] conn in
                self?.accepted(conn)
            }
            return "mem://" + name
        case .webSocket(let url):
            let u = try WebSocketURL(url)
            var config = WebSocketServerConfig()
            config.path = u.path
            config.codecs = options.wireCodecs
            config.originPatterns = options.webSocketOrigins
            let channels: any ChannelListener = u.secure
                ? try tlsListener(host: u.host, port: u.port, scheme: "wss")
                : try SocketListener.tcp(host: u.host, port: u.port)
            let l = WebSocketListener(socket: channels, secure: u.secure, config: config)
            try serve(l)
            return l.address
        case .tls(let host, let port):
            let l = try tlsListener(host: host, port: port, scheme: "tls")
            try serve(l)
            return "tls://" + l.address
        }
    }

    /// A TLS listener whose failed handshakes are logged as Go logs them.
    private func tlsListener(host: String, port: UInt16, scheme: String) throws -> any ChannelListener {
        let l = try Transports.listenTLS(host: host, port: port, tls: options.tls, keepAlive: options.keepAlive,
                                         handshakeTimeout: options.handshakeTimeout, scheme: scheme)
        #if canImport(Network)
        if let n = l as? NWTLSListener {
            n.handshakeFailed = { [weak self] remote, error in
                guard let self else {
                    return
                }
                self.log(.error, "connection failed, server \(self.serverName), from \(remote): \(error)")
            }
        }
        #endif
        return l
    }

    private func serve(_ l: any ChannelListener) throws {
        let stop: Bool = lock.withLock {
            if closed {
                return true
            }
            socketListeners.append(l)
            return false
        }
        if stop {
            l.close()
            throw VRPCError(.unavailable, "server closed")
        }
        log(.info, "start vRPC server on \(l.address)")
        l.acceptChannels(keepAlive: options.keepAlive, accepted: { [weak self] channel in
            guard let self else {
                channel.close()
                return
            }
            self.accepted(FramedConnection(channel, dialect: self.wire, capacity: max(1, self.options.sendQueueCapacity),
                                           writeTimeout: self.options.writeTimeout,
                                           maxFrameSize: self.options.maxFrameSize))
        }, failed: { [weak self] error, backoff in
            self?.log(.warning, "error on accept connection; retrying in \(backoff)s: \(error)")
        })
    }

    private func serve(_ l: WebSocketListener) throws {
        let stop: Bool = lock.withLock {
            if closed {
                return true
            }
            webSocketListeners.append(l)
            return false
        }
        if stop {
            l.close()
            throw VRPCError(.unavailable, "server closed")
        }
        log(.info, "start vRPC server on \(l.address)")
        let o = options
        let wire = self.wire
        l.start(keepAlive: o.keepAlive, handshakeTimeout: o.handshakeTimeout, make: { channel in
            WebSocketConnection(channel, role: .server, codec: .msgpack, dialect: wire,
                                capacity: max(1, o.sendQueueCapacity), writeTimeout: o.writeTimeout,
                                readLimit: o.maxFrameSize, keepAlive: o.keepAlive)
        }, upgraded: { [weak self] conn in
            guard let self else {
                conn.close()
                return
            }
            self.accepted(conn)
        }, failed: { [weak self] error, backoff in
            self?.log(.warning, "error on accept connection; retrying in \(backoff)s: \(error)")
        })
    }

    /// A new connection: counted, authorized, then given its handshake.
    func accepted(_ conn: MessageConnection) {
        let pending = PendingConnection(self, conn)
        let (refused, authorize): (String?, ConnectAuthorizer?) = lock.withLock {
            if closed {
                return ("server closed", nil)
            }
            if options.maxConnections > 0 && connections.count >= options.maxConnections {
                return ("connection rejected: max connections reached (max \(options.maxConnections))", nil)
            }
            connections[ObjectIdentifier(conn)] = pending
            return (nil, authorizer)
        }
        if let refused {
            log(.warning, "\(refused), from \(conn.info.remoteAddress)")
            conn.close()
            return
        }
        log(.info, "connection open, server \(serverName), from \(conn.info.remoteAddress)")
        guard let authorize else {
            begin(pending)
            return
        }
        Task {
            do {
                try await authorize(conn.info)
            } catch {
                conn.close()
                self.connectionClosed(pending, TransportError("connection rejected by authorizer: \(error)"))
                return
            }
            self.begin(pending)
        }
    }

    /// Reads the handshake. The handshake timeout bounds the wait for its
    /// message only, as Go's read deadline does: not the authorizer before,
    /// not the authenticator after.
    private func begin(_ pending: PendingConnection) {
        if options.handshakeTimeout > 0 {
            pending.timer = timers.schedule(after: options.handshakeTimeout) { [weak pending] in
                pending?.expire()
            }
        }
        pending.conn.start(pending)
    }

    func forget(_ conn: MessageConnection) {
        lock.withLock {
            connections[ObjectIdentifier(conn)] = nil
        }
    }

    /// Validates a handshake, authenticates it, and attaches the connection
    /// to a new or resumed session. Go's `handshake`.
    func handshake(_ env: Envelope, _ pending: PendingConnection) async {
        let conn = pending.conn
        // Before the peer proves it speaks the dialect it gets no answer, so a
        // probe cannot fingerprint the service.
        guard env.typeNumber != nil else {
            silent(pending, "on handshake, empty message type")
            return
        }
        guard env.type == .handshakeRequest else {
            silent(pending, "on handshake, wrong message type")
            return
        }
        guard validMagicAndVersion(env) else {
            silent(pending, "on handshake, unsupported client version")
            return
        }
        var principal = ""
        if let authenticate = lock.withLock({ authenticator }) {
            do {
                principal = try await authenticate(conn.info, env.raw(.auth))
            } catch {
                await reject(pending, .unauthenticated, "authentication failed",
                             "on handshake, authentication failed: \(error)")
                return
            }
        }
        guard let clientId = env.number(.clientId)?.int64Value else {
            await reject(pending, .invalidArgument, "malformed handshake", "on handshake, no client id")
            return
        }
        let token = env.string(.sessionToken)?.utf8 ?? ""
        let session: Session
        do {
            session = try attach(clientId, token, principal, conn)
        } catch {
            await reject(pending, .unauthenticated, "session resume rejected",
                         (error as? VRPCError)?.message ?? "\(error)")
            return
        }
        conn.trySend(.handshakeResponse(token: "", wire))
        pending.attached(session)
    }

    private func validMagicAndVersion(_ env: Envelope) -> Bool {
        guard let magic = env.string(.magic), magic.utf8 == wire.dialect.magic else {
            return false
        }
        guard let version = env.number(.version) else {
            return false
        }
        return !(version.doubleValue > wire.dialect.version)
    }

    /// Closes without a word: the end of the connection is logged as `why`.
    private func silent(_ pending: PendingConnection, _ why: String) {
        let failure = TransportError(why)
        if pending.refuse(failure) {
            pending.conn.close(error: failure)
        }
    }

    /// Tells the peer why its handshake was refused (a generic text only),
    /// then closes; the end of the connection is logged with the detail.
    private func reject(_ pending: PendingConnection, _ code: VRPCError.Code, _ text: String, _ detail: String) async {
        let failure = TransportError(detail)
        guard pending.refuse(failure) else {
            return
        }
        let conn = pending.conn
        conn.trySend(.functionError(requestId: .long(wire.dialect.handshakeRequestId), code: code, message: text))
        _ = await conn.flush(timeout: 1)
        conn.close(error: failure)
    }

    /// The session for a handshake: a new one, or the client's own resumed
    /// when the principal is the same and the link hashes forward to the last
    /// one accepted. Go's `createOrUpdateServingClient`.
    private func attach(_ clientId: Int64, _ token: String, _ principal: String,
                        _ conn: MessageConnection) throws -> Session {
        let (existing, fresh): (Session?, Session?) = try lock.withLock {
            if closed {
                throw VRPCError(.unavailable, "server closed")
            }
            if let s = sessions[clientId] {
                return (s, nil)
            }
            let s = Session(self, clientId: clientId, token: token, principal: principal, conn: conn)
            sessions[clientId] = s
            return (nil, s)
        }
        if let fresh {
            return fresh
        }
        let s = existing!
        // The principal first, so a probe of another principal cannot advance the chain.
        if s.principal != principal {
            throw VRPCError(.unauthenticated, "handshake rejected: principal mismatch for client \(clientId)")
        }
        try s.authorizeResume(token)
        if !s.replace(conn) {
            throw VRPCError(.unavailable, "handshake rejected: session for client \(clientId) was reaped; reconnect")
        }
        return s
    }

    /// A connection ended, logged as Go's `handleConnection` does: a peer
    /// that hung up at Info ("connection closed"), anything else at Error
    /// ("connection failed") so that a real failure cannot hide among the
    /// closes, and the ends the shutdown makes at Debug.
    func connectionClosed(_ pending: PendingConnection, _ error: Error?) {
        forget(pending.conn)
        timers.cancel(pending.timer)
        let at = "server \(serverName), from \(pending.conn.info.remoteAddress)"
        if lock.withLock({ closed }) {
            log(.debug, "connection closed on shutdown, \(at)" + (error.map { ": \($0)" } ?? ""))
        } else if let error, !(error is EndOfStream) {
            if VRPCServer.isClientClose(error) {
                log(.info, "connection closed, \(at): \(error)")
            } else {
                log(.error, "connection failed, \(at): \(error)")
            }
        } else {
            log(.info, "connection closed, \(at)")
        }
    }

    /// Whether the end of a connection means the peer hung up (Go's
    /// `isClientClose`): the end of the stream, a WebSocket close frame, a
    /// reset, a broken pipe, a socket closed under the reader. Anything else
    /// is a failure.
    static func isClientClose(_ error: Error) -> Bool {
        if error is EndOfStream {
            return true
        }
        let text = String(describing: error)
        return ["received close frame", "connection reset by peer", "broken pipe",
                "use of closed network connection"].contains { text.contains($0) }
    }

    /// Drops a session that was reaped, if it is still the registered one.
    func remove(_ session: Session) {
        lock.withLock {
            if sessions[session.clientId] === session {
                sessions[session.clientId] = nil
            }
        }
        log(.debug, "reaped idle session \(session.clientId)")
    }

    // MARK: - Closing

    /// Stops listening, writes what is queued for the clients (the answers of
    /// handlers that finished; at most `closeFlushTimeout`), then cancels the
    /// handlers still running and closes every connection and session.
    public func close() async {
        guard let (stop, flush) = beginClose() else {
            return
        }
        log(.info, "shutdown vRPC server")
        stop()
        let timeout = options.closeFlushTimeout
        if timeout > 0 {
            let name = serverName
            log(.debug, "write the queued messages before the connections close, server \(name), timeout \(timeout)s")
            let deadline = TimerQueue.now() &+ TimerQueue.nanoseconds(timeout)
            await withTaskGroup(of: Void.self) { group in
                for s in flush {
                    group.addTask {
                        // Only the time running out is worth a word: a
                        // connection that closed has nothing left to write.
                        let written = await s.flush(timeout: timeout)
                        if !written && TimerQueue.now() >= deadline {
                            self.log(.warning, "messages queued for a client were not written before the close, "
                                + "server \(name), client \(s.clientId), timeout \(timeout)s")
                        }
                    }
                }
            }
        }
        finishClose()
    }

    /// Closes at once, dropping what is queued.
    public func closeNow() {
        guard let (stop, _) = beginClose() else {
            return
        }
        log(.info, "shutdown vRPC server")
        stop()
        finishClose()
    }

    /// Keeps a listener of the application's own, to close it with the server.
    func register(_ listener: VRPCListener) -> Bool {
        lock.withLock {
            if closed {
                return false
            }
            customListeners.append(listener)
            return true
        }
    }

    /// Marks the server closed; what stops its listeners, and its sessions.
    private func beginClose() -> (() -> Void, [Session])? {
        lock.withLock {
            if closed {
                return nil
            }
            closed = true
            let l = socketListeners
            socketListeners = []
            let m = memListeners
            memListeners = []
            let c = customListeners
            customListeners = []
            let w = webSocketListeners
            webSocketListeners = []
            let stop = {
                for x in w {
                    x.close()
                }
                for x in l {
                    x.close()
                }
                for x in m {
                    x.close()
                }
                for x in c {
                    x.close()
                }
            }
            return (stop, Array(sessions.values))
        }
    }

    private func finishClose() {
        let (all, conns): ([Session], [PendingConnection]) = lock.withLock {
            let s = Array(sessions.values)
            sessions = [:]
            let c = Array(connections.values)
            return (s, c)
        }
        for s in all {
            s.close()
        }
        for c in conns {
            c.conn.close()
        }
        timers.close()
    }
}

/// A connection before and after its handshake: it holds the messages that
/// come while the handshake is checked, then hands everything to the session.
/// Its end is logged once: a connection that ends while its handshake is
/// checked is logged when the handshake settles, as the refusal if it was
/// refused (as Go, where the handshake's error is the connection's).
final class PendingConnection: ConnectionReceiver, @unchecked Sendable {
    enum State {
        /// The handshake message is awaited (the handshake timeout runs).
        case waiting
        /// The handshake is checked; what comes meanwhile is held.
        case handshaking
        /// Accepted: the held messages go to the session.
        case attaching
        case attached(Session)
        /// The handshake was refused: the end of the connection is this failure.
        case refused(Error)
        case gone
    }

    /// How a connection that ended while its handshake was checked ended.
    private struct Ended {
        let error: Error?
    }

    unowned let server: VRPCServer
    let conn: MessageConnection
    /// Set before the connection starts.
    var timer: TimerQueue.Timer?
    private let lock = Lock()
    private var state = State.waiting
    private var held: [Envelope] = []
    private var ended: Ended?

    init(_ server: VRPCServer, _ conn: MessageConnection) {
        self.server = server
        self.conn = conn
    }

    func received(_ message: Envelope, on connection: MessageConnection) {
        lock.lock()
        switch state {
        case .waiting:
            state = .handshaking
            lock.unlock()
            Task {
                await self.server.handshake(message, self)
            }
        case .handshaking, .attaching:
            held.append(message)
            lock.unlock()
        case .attached(let s):
            lock.unlock()
            s.received(message, on: connection)
        case .refused, .gone:
            lock.unlock()
        }
    }

    /// The handshake succeeded: what came meanwhile goes to the session, in order.
    func attached(_ session: Session) {
        server.timers.cancel(timer)
        lock.withLock { state = .attaching }
        while true {
            let (batch, end): ([Envelope], Ended?) = lock.withLock {
                if !held.isEmpty {
                    let b = held
                    held = []
                    return (b, nil)
                }
                if let e = ended {
                    state = .gone
                    return ([], e)
                }
                state = .attached(session)
                return ([], nil)
            }
            if batch.isEmpty {
                if let end {
                    server.connectionClosed(self, end.error)
                    session.closed(conn, error: end.error)
                }
                return
            }
            for m in batch {
                session.received(m, on: conn)
            }
        }
    }

    /// The handshake was refused: the end of the connection is logged as
    /// `failure`. False when the connection has already ended (logged now).
    func refuse(_ failure: Error) -> Bool {
        let over: Bool = lock.withLock {
            if ended != nil {
                state = .gone
                return true
            }
            if case .gone = state {
                return false
            }
            state = .refused(failure)
            return false
        }
        if over {
            server.connectionClosed(self, failure)
            return false
        }
        return conn.isOpen
    }

    /// The handshake message did not come in time.
    func expire() {
        let waiting: Bool = lock.withLock {
            if case .waiting = state {
                return true
            }
            return false
        }
        if waiting {
            conn.close(error: TransportError("handshake timeout"))
        }
    }

    func closed(_ connection: MessageConnection, error: Error?) {
        enum Next {
            case none
            case log(Error?)
            case session(Session)
        }
        let next: Next = lock.withLock {
            switch state {
            case .waiting:
                state = .gone
                return .log(error)
            case .handshaking, .attaching:
                // The handshake settles it.
                ended = Ended(error: error)
                return .none
            case .attached(let s):
                state = .gone
                return .session(s)
            case .refused(let failure):
                state = .gone
                return .log(failure)
            case .gone:
                return .none
            }
        }
        switch next {
        case .none:
            break
        case .log(let why):
            server.connectionClosed(self, why)
        case .session(let s):
            server.connectionClosed(self, error)
            s.closed(connection, error: error)
        }
    }
}
