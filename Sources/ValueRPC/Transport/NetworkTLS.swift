//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Network)
import Foundation
@preconcurrency import Network
@preconcurrency import Security

// Network.framework: the dialer and the listener of `tls://` and `wss://`,
// the dialer of plain TCP on iOS, tvOS, watchOS and visionOS (where a BSD
// socket does not bring up the cellular radio or a VPN on demand), and the
// byte channel over an `NWConnection` they make. The framing and the
// WebSocket above are the library's own, as over a socket.

/// A byte channel over an established `NWConnection`. Its receives are
/// scheduled one at a time on the connection's serial queue, so `onRead`
/// runs there, in order; while paused none is scheduled, and `resume` hands
/// the reader an empty chunk to go on with what it kept.
final class NWChannel: ByteChannel, @unchecked Sendable {
    static let receiveSize = 64 * 1024

    let connection: NWConnection
    let info: ConnectionInfo
    let queue: DispatchQueue
    private let lock = Lock()
    private var onRead: (@Sendable (UnsafeRawBufferPointer) -> Void)?
    private var onClose: (@Sendable (Error?) -> Void)?
    private var paused = false
    private var closed = false
    private var finished = false

    init(_ connection: NWConnection, queue: DispatchQueue, info: ConnectionInfo) {
        self.connection = connection
        self.queue = queue
        self.info = info
    }

    func start(onRead: @escaping @Sendable (UnsafeRawBufferPointer) -> Void,
               onClose: @escaping @Sendable (Error?) -> Void) {
        let open: Bool = lock.withLock {
            self.onRead = onRead
            self.onClose = onClose
            return !closed
        }
        if open {
            queue.async { self.receive() }
        }
    }

    /// Schedules the next receive, unless paused or closed.
    private func receive() {
        guard lock.withLock({ !closed && !paused }) else {
            return
        }
        connection.receive(minimumIncompleteLength: 1, maximumLength: NWChannel.receiveSize) {
            [self] data, _, isComplete, error in
            if let data, !data.isEmpty, let handler = lock.withLock({ closed ? nil : onRead }) {
                data.withUnsafeBytes { handler($0) }
            }
            if let error {
                // The peer's close_notify ends the stream as Go's io.EOF.
                if case .tls(let status) = error, status == errSSLClosedGraceful {
                    finish(nil)
                } else {
                    finish(NetworkTLS.failure(error, "read"))
                }
            } else if isComplete {
                finish(nil)
            } else {
                receive()
            }
        }
    }

    func pause() {
        lock.withLock {
            if !closed {
                paused = true
            }
        }
    }

    func resume() {
        queue.async { [self] in
            let handler: (@Sendable (UnsafeRawBufferPointer) -> Void)? = lock.withLock {
                if closed || !paused {
                    return nil
                }
                paused = false
                return onRead
            }
            guard let handler else {
                return
            }
            // What arrived before the pause and was not read yet.
            handler(UnsafeRawBufferPointer(start: nil, count: 0))
            receive()
        }
    }

    func write(_ bytes: [UInt8], completion: @escaping @Sendable (Error?) -> Void) {
        if lock.withLock({ closed }) {
            completion(TransportError("connection closed"))
            return
        }
        connection.send(content: Data(bytes), completion: .contentProcessed { error in
            completion(error.map { NetworkTLS.failure($0, "write") })
        })
    }

    func close() {
        let first: Bool = lock.withLock {
            if closed {
                return false
            }
            closed = true
            return true
        }
        if first {
            connection.cancel()
            finish(nil)
        }
    }

    /// The end, told once; the connection is let go.
    private func finish(_ error: Error?) {
        let handler: (@Sendable (Error?) -> Void)? = lock.withLock {
            if finished {
                return nil
            }
            finished = true
            closed = true
            let h = onClose
            onClose = nil
            onRead = nil
            return h
        }
        connection.cancel()
        handler?(error)
    }
}

/// A TLS listener on Network.framework. Each connection is handed over once
/// its TLS handshake is done, which has the handshake timeout to finish;
/// one that fails it is told to `handshakeFailed`, as Go logs it.
final class NWTLSListener: ChannelListener, @unchecked Sendable {
    let listener: NWListener
    let host: String
    let port: UInt16
    let handshakeTimeout: Double
    private let queue: DispatchQueue
    private let lock = Lock()
    private var closed = false
    private var accepted: (@Sendable (any ByteChannel) -> Void)?
    private var early: [NWConnection] = []
    private var handshaking: [ObjectIdentifier: NWConnection] = [:]
    /// A connection whose TLS handshake failed: its remote address and why.
    var handshakeFailed: (@Sendable (String, Error) -> Void)?

    private init(_ listener: NWListener, host: String, port: UInt16, handshakeTimeout: Double, queue: DispatchQueue) {
        self.listener = listener
        self.host = host
        self.port = port
        self.handshakeTimeout = handshakeTimeout
        self.queue = queue
    }

    var address: String {
        VRPCAddress.joinHostPort(host, port)
    }

    /// Listens on `host:port` (port 0 picks a free one), ready when it returns.
    static func bind(host: String, port: UInt16, tls: VRPCTLS, keepAlive: Double,
                     handshakeTimeout: Double) throws -> NWTLSListener {
        let queue = DispatchQueue(label: "vrpc.tls.listener")
        let parameters = NWParameters(tls: try NetworkTLS.serverOptions(tls, queue: queue),
                                      tcp: NetworkTLS.tcpOptions(keepAlive))
        parameters.allowLocalEndpointReuse = true
        let wanted = NWEndpoint.Port(rawValue: port) ?? .any
        let listener: NWListener
        if host.isEmpty {
            listener = try NWListener(using: parameters, on: wanted)
        } else {
            parameters.requiredLocalEndpoint = .hostPort(host: NWEndpoint.Host(host), port: wanted)
            listener = try NWListener(using: parameters)
        }
        let state = ListenState()
        // Connections that come before `acceptChannels` wait for it.
        let holder = Holder()
        listener.newConnectionHandler = { conn in
            holder.listener?.incoming(conn) ?? conn.cancel()
        }
        listener.stateUpdateHandler = { s in
            switch s {
            case .ready:
                state.settle(nil)
            case .failed(let e), .waiting(let e):
                state.settle(NetworkTLS.failure(e, "listen tcp \(VRPCAddress.joinHostPort(host, port))"))
            default:
                break
            }
        }
        listener.start(queue: queue)
        if let error = state.wait(seconds: 10) {
            listener.cancel()
            throw error
        }
        let bound = listener.port?.rawValue ?? port
        let l = NWTLSListener(listener, host: host, port: bound, handshakeTimeout: handshakeTimeout, queue: queue)
        holder.listener = l
        listener.stateUpdateHandler = nil
        return l
    }

    func acceptChannels(keepAlive: Double, accepted: @escaping @Sendable (any ByteChannel) -> Void,
                        failed: @escaping @Sendable (Error, Double) -> Void) {
        let waiting: [NWConnection] = lock.withLock {
            self.accepted = accepted
            let w = early
            early = []
            return w
        }
        for c in waiting {
            incoming(c)
        }
    }

    /// A new connection: its handshake, then the server's.
    fileprivate func incoming(_ conn: NWConnection) {
        let id = ObjectIdentifier(conn)
        let go: Bool = lock.withLock {
            if closed {
                return false
            }
            if accepted == nil {
                early.append(conn)
                return false
            }
            handshaking[id] = conn
            return true
        }
        guard go else {
            if lock.withLock({ closed }) {
                conn.cancel()
            }
            return
        }
        let settled = Settled()
        let remote = NetworkTLS.describe(conn.endpoint)
        let timer: TimerQueue.Timer? = handshakeTimeout <= 0 ? nil
            : Transport.timers.schedule(after: handshakeTimeout) { [weak self] in
                if settled.take() {
                    self?.drop(conn, remote, TransportError("tls handshake: i/o timeout"))
                }
            }
        let connQueue = DispatchQueue(label: "vrpc.tls.connection")
        conn.stateUpdateHandler = { [weak self] state in
            switch state {
            case .ready:
                if settled.take() {
                    Transport.timers.cancel(timer)
                    self?.ready(conn, connQueue)
                }
            case .failed(let e), .waiting(let e):
                if settled.take() {
                    Transport.timers.cancel(timer)
                    self?.drop(conn, remote, NetworkTLS.failure(e, "tls handshake"))
                }
            default:
                break
            }
        }
        conn.start(queue: connQueue)
    }

    private func ready(_ conn: NWConnection, _ queue: DispatchQueue) {
        conn.stateUpdateHandler = nil
        let handler: (@Sendable (any ByteChannel) -> Void)? = lock.withLock {
            handshaking[ObjectIdentifier(conn)] = nil
            return closed ? nil : accepted
        }
        guard let handler else {
            conn.cancel()
            return
        }
        let info = ConnectionInfo(transport: "tls", localAddress: NetworkTLS.describe(conn.currentPath?.localEndpoint),
                                  remoteAddress: NetworkTLS.describe(conn.endpoint),
                                  peerCertificates: NetworkTLS.clientCertificates(conn))
        handler(NWChannel(conn, queue: queue, info: info))
    }

    private func drop(_ conn: NWConnection, _ remote: String, _ error: Error) {
        conn.stateUpdateHandler = nil
        conn.cancel()
        let open: Bool = lock.withLock {
            handshaking[ObjectIdentifier(conn)] = nil
            return !closed
        }
        if open {
            handshakeFailed?(remote, error)
        }
    }

    func close() {
        let pending: [NWConnection] = lock.withLock {
            if closed {
                return []
            }
            closed = true
            let p = Array(handshaking.values) + early
            handshaking = [:]
            early = []
            return p
        }
        listener.newConnectionHandler = nil
        listener.cancel()
        for c in pending {
            c.cancel()
        }
    }

    /// What the new-connection handler reaches the listener by.
    private final class Holder: @unchecked Sendable {
        private let lock = Lock()
        private weak var value: NWTLSListener?

        var listener: NWTLSListener? {
            get { lock.withLock { value } }
            set { lock.withLock { value = newValue } }
        }
    }

    /// The outcome of starting to listen.
    private final class ListenState: @unchecked Sendable {
        private let lock = Lock()
        private var done = false
        private var error: Error?
        private let semaphore = DispatchSemaphore(value: 0)

        func settle(_ e: Error?) {
            let first: Bool = lock.withLock {
                if done {
                    return false
                }
                done = true
                error = e
                return true
            }
            if first {
                semaphore.signal()
            }
        }

        /// Waits on the listener's own queue's word, never a cooperative thread's.
        func wait(seconds: Double) -> Error? {
            if semaphore.wait(timeout: .now() + seconds) == .timedOut {
                return TransportError("listen: the listener did not start in \(seconds)s")
            }
            return lock.withLock { error }
        }
    }
}

/// True once.
private final class Settled: @unchecked Sendable {
    private let lock = Lock()
    private var done = false

    func take() -> Bool {
        lock.withLock {
            if done {
                return false
            }
            done = true
            return true
        }
    }
}

enum NetworkTLS {
    /// TCP as the sockets have it: no delay, keepalive every `keepAlive` seconds.
    static func tcpOptions(_ keepAlive: Double) -> NWProtocolTCP.Options {
        let tcp = NWProtocolTCP.Options()
        tcp.noDelay = true
        if keepAlive > 0 {
            let secs = Int(max(1, min(keepAlive.rounded(), 86_400)))
            tcp.enableKeepalive = true
            tcp.keepaliveIdle = secs
            tcp.keepaliveInterval = secs
        }
        return tcp
    }

    private static func version(_ v: VRPCTLS.Version) -> tls_protocol_version_t {
        v == .v1_3 ? .TLSv13 : .TLSv12
    }

    private static func certificates(_ der: [[UInt8]]) throws -> [SecCertificate] {
        try der.map { d in
            guard let c = SecCertificateCreateWithData(nil, Data(d) as CFData) else {
                throw TransportError("tls: a trusted root is not a DER certificate")
            }
            return c
        }
    }

    private static func identity(_ id: VRPCIdentity) -> sec_identity_t? {
        id.chain.isEmpty ? sec_identity_create(id.secIdentity)
            : sec_identity_create_with_certificates(id.secIdentity, id.chain as CFArray)
    }

    /// Evaluates a peer's chain under `policy`, with `roots` as the only
    /// anchors when there are any; why it failed goes to `note`.
    private static func verify(_ trust: sec_trust_t, _ policy: SecPolicy, _ roots: [SecCertificate],
                               _ note: TrustNote?) -> Bool {
        let t = sec_trust_copy_ref(trust).takeRetainedValue()
        SecTrustSetPolicies(t, policy)
        if !roots.isEmpty {
            SecTrustSetAnchorCertificates(t, roots as CFArray)
            SecTrustSetAnchorCertificatesOnly(t, true)
        }
        var error: CFError?
        if SecTrustEvaluateWithError(t, &error) {
            return true
        }
        note?.set(error.map { CFErrorCopyDescription($0) as String } ?? "not trusted")
        return false
    }

    /// The chain of a peer's trust object, DER, its own certificate first.
    private static func chain(_ trust: sec_trust_t) -> [[UInt8]] {
        let t = sec_trust_copy_ref(trust).takeRetainedValue()
        if #available(macOS 12.0, iOS 15.0, tvOS 15.0, watchOS 8.0, *) {
            let certificates = (SecTrustCopyCertificateChain(t) as? [SecCertificate]) ?? []
            return certificates.map { Array(SecCertificateCopyData($0) as Data) }
        }
        return (0..<SecTrustGetCertificateCount(t)).compactMap { i in
            SecTrustGetCertificateAtIndex(t, i).map { Array(SecCertificateCopyData($0) as Data) }
        }
    }

    /// The whole verification of a peer: the system's, unless skipped, and
    /// then the caller's own check of the chain, when there is one.
    private static func accept(_ trust: sec_trust_t, _ policy: SecPolicy, _ roots: [SecCertificate], skip: Bool,
                               check: (@Sendable ([[UInt8]]) -> Bool)?, _ note: TrustNote?) -> Bool {
        guard skip || verify(trust, policy, roots, note) else {
            return false
        }
        if let check, !check(chain(trust)) {
            note?.set("refused by verifyPeerCertificate")
            return false
        }
        return true
    }

    /// Why a dial's verification of the server failed, for its error.
    final class TrustNote: @unchecked Sendable {
        private let lock = Lock()
        private var text: String?

        func set(_ reason: String) {
            lock.withLock { text = reason }
        }

        var reason: String? {
            lock.withLock { text }
        }
    }

    /// The certificates the server of a dial showed in its handshake, as they
    /// came: kept by the verify block, for the connection's `ConnectionInfo`.
    final class PeerChain: @unchecked Sendable {
        private let lock = Lock()
        private var der: [[UInt8]] = []

        func set(_ chain: [[UInt8]]) {
            lock.withLock { der = chain }
        }

        var certificates: [[UInt8]] {
            lock.withLock { der }
        }
    }

    /// A client's TLS to `host`: Go's verification of the server, against
    /// the system's roots or the given ones, by the server name or the host.
    /// What the server shows is left in `shown` once it is accepted.
    static func clientOptions(_ tls: VRPCTLS?, host: String, queue: DispatchQueue,
                              note: TrustNote? = nil, shown: PeerChain? = nil) throws -> NWProtocolTLS.Options {
        let tls = tls ?? VRPCTLS()
        let options = NWProtocolTLS.Options()
        let sec = options.securityProtocolOptions
        sec_protocol_options_set_min_tls_protocol_version(sec, version(tls.minimumVersion))
        // Every handshake is a whole one. A server shows no certificate for
        // a resumed session, and the system does not run the verify block
        // below for one: the caller's check would not be asked, and nothing
        // would be left in `shown`. With resumption off the system also
        // keeps no session ticket, and a ticket is what it rebuilds a
        // connection's metadata for after the handshake (see the block).
        sec_protocol_options_set_tls_resumption_enabled(sec, false)
        let name = tls.serverName ?? host
        // No SNI for an address (RFC 6066); its certificate is still checked for it.
        if IPv4Address(name) == nil && IPv6Address(name) == nil {
            sec_protocol_options_set_tls_server_name(sec, name)
        }
        if let id = tls.identity, let identity = identity(id) {
            sec_protocol_options_set_local_identity(sec, identity)
        }
        let roots = try certificates(tls.trustedRoots)
        let skip = tls.insecureSkipVerify
        let check = tls.verifyPeerCertificate
        sec_protocol_options_set_verify_block(sec, { metadata, trust, complete in
            // The server's certificates are read here and nowhere else, before
            // the block is completed: the handshake waits for it, and nothing
            // writes the metadata meanwhile. Afterwards the system rebuilds
            // the metadata on a queue of its own, with no lock a reader could
            // take: when the handshake ends, and again for each session
            // ticket it keeps of a TLS 1.3 server, which a Go server sends
            // with its first flight, so as the connection becomes ready. A
            // chain read from the connection then is read while it is freed.
            let sent = shown == nil ? [] : certificates(in: metadata)
            let accepted = accept(trust, SecPolicyCreateSSL(true, name as CFString), roots, skip: skip, check: check, note)
            if accepted, let shown {
                // A system that has not filled the metadata this early (none
                // was seen: macOS 15 and iOS 26 have) leaves the chain of
                // the trust, which may end with the authority it was
                // chained to.
                shown.set(sent.isEmpty ? chain(trust) : sent)
            }
            complete(accepted)
        }, queue)
        return options
    }

    /// A server's TLS: its certificate, and the client's when required.
    static func serverOptions(_ tls: VRPCTLS, queue: DispatchQueue) throws -> NWProtocolTLS.Options {
        guard let id = tls.identity, let identity = identity(id) else {
            throw TransportError("tls: a server needs a certificate (VRPCTLS.identity)")
        }
        let options = NWProtocolTLS.Options()
        let sec = options.securityProtocolOptions
        sec_protocol_options_set_min_tls_protocol_version(sec, version(tls.minimumVersion))
        sec_protocol_options_set_local_identity(sec, identity)
        if tls.clientAuthentication == .require {
            sec_protocol_options_set_peer_authentication_required(sec, true)
            let roots = try certificates(tls.trustedRoots)
            let skip = tls.insecureSkipVerify
            let check = tls.verifyPeerCertificate
            sec_protocol_options_set_verify_block(sec, { _, trust, complete in
                complete(accept(trust, SecPolicyCreateSSL(false, nil), roots, skip: skip, check: check, nil))
            }, queue)
        }
        return options
    }

    /// Connects to `host:port` and makes the TLS handshake (`secure`, with
    /// `tls`), or not (plain TCP), within `timeout` (0 for none); `what`
    /// names the dial in errors ("dial tls host:port", "dial tcp host:port").
    static func connect(host: String, port: UInt16, tls: VRPCTLS?, secure: Bool = true, timeout: Double,
                        keepAlive: Double, transport: String, what: String) async throws -> NWChannel {
        guard let p = NWEndpoint.Port(rawValue: port), port != 0 else {
            throw TransportError("\(what): invalid port")
        }
        let queue = DispatchQueue(label: secure ? "vrpc.tls.connection" : "vrpc.tcp.connection")
        let note = TrustNote()
        let shown = PeerChain()
        let parameters = NWParameters(tls: secure ? try clientOptions(tls, host: host, queue: queue, note: note,
                                                                      shown: shown) : nil,
                                      tcp: tcpOptions(keepAlive))
        let conn = NWConnection(host: NWEndpoint.Host(host), port: p, using: parameters)
        let outcome = DialOutcome(conn)
        try await withTaskCancellationHandler {
            try await withUnsafeThrowingContinuation { (c: UnsafeContinuation<Void, Error>) in
                outcome.wait(c)
                conn.stateUpdateHandler = { state in
                    switch state {
                    case .ready:
                        outcome.settle(nil)
                    case .failed(let e), .waiting(let e):
                        if let reason = note.reason {
                            // Go: "tls: failed to verify certificate: x509: …".
                            outcome.settle(TransportError("\(what): tls: failed to verify certificate: \(reason)"))
                        } else {
                            outcome.settle(failure(e, what, connecting: true))
                        }
                    case .cancelled:
                        outcome.settle(CancellationError())
                    default:
                        break
                    }
                }
                conn.start(queue: queue)
                if timeout > 0 {
                    outcome.timer = Transport.timers.schedule(after: timeout) {
                        outcome.settle(TransportError("\(what): i/o timeout"))
                    }
                }
            }
        } onCancel: {
            outcome.settle(CancellationError())
        }
        conn.stateUpdateHandler = nil
        // The server's certificates as the verify block kept them: the
        // connection's metadata is not read here (see `clientOptions`).
        let info = ConnectionInfo(transport: transport, localAddress: describe(conn.currentPath?.localEndpoint),
                                  remoteAddress: describe(conn.currentPath?.remoteEndpoint ?? conn.endpoint),
                                  peerCertificates: shown.certificates)
        return NWChannel(conn, queue: queue, info: info)
    }

    /// The end of a dial, once: the connection is cancelled on a failure.
    private final class DialOutcome: @unchecked Sendable {
        private let lock = Lock()
        private let conn: NWConnection
        private var continuation: UnsafeContinuation<Void, Error>?
        private var result: Error??
        var timer: TimerQueue.Timer? {
            get { lock.withLock { timerValue } }
            set {
                let late: Bool = lock.withLock {
                    timerValue = newValue
                    return result != nil
                }
                if late {
                    Transport.timers.cancel(newValue)
                }
            }
        }
        private var timerValue: TimerQueue.Timer?

        init(_ conn: NWConnection) {
            self.conn = conn
        }

        func wait(_ c: UnsafeContinuation<Void, Error>) {
            let done: Error?? = lock.withLock {
                if result == nil {
                    continuation = c
                }
                return result
            }
            if let done {
                if let e = done {
                    c.resume(throwing: e)
                } else {
                    c.resume()
                }
            }
        }

        func settle(_ error: Error?) {
            let (c, t, first): (UnsafeContinuation<Void, Error>?, TimerQueue.Timer?, Bool) = lock.withLock {
                if result != nil {
                    return (nil, nil, false)
                }
                result = .some(error)
                let c = continuation
                continuation = nil
                return (c, timerValue, true)
            }
            guard first else {
                return
            }
            Transport.timers.cancel(t)
            if error != nil {
                conn.stateUpdateHandler = nil
                conn.cancel()
            }
            if let c {
                if let error {
                    c.resume(throwing: error)
                } else {
                    c.resume()
                }
            }
        }
    }

    /// The chain a peer showed, DER, its own first, as a handshake's
    /// `metadata` holds it. The system reads the metadata without a lock and
    /// rebuilds it without one, so this is for a moment at which the system
    /// is not writing it: the verify block, which the handshake waits for.
    static func certificates(in metadata: sec_protocol_metadata_t) -> [[UInt8]] {
        let chain = Chain()
        _ = sec_protocol_metadata_access_peer_certificate_chain(metadata) { certificate in
            let c = sec_certificate_copy_ref(certificate).takeRetainedValue()
            chain.append(Array(SecCertificateCopyData(c) as Data))
        }
        return chain.all
    }

    /// The verified chain a client showed, DER, its own first: a server's
    /// read of a connection it accepted, once it is ready. Not for a
    /// connection that was dialed, whose metadata the system rebuilds after
    /// the handshake, for the server's session tickets (`clientOptions`); a
    /// server is sent none, and its handshake's last write of the metadata
    /// comes before the connection is ready.
    static func clientCertificates(_ conn: NWConnection) -> [[UInt8]] {
        guard let metadata = conn.metadata(definition: NWProtocolTLS.definition) as? NWProtocolTLS.Metadata else {
            return []
        }
        return certificates(in: metadata.securityProtocolMetadata)
    }

    private final class Chain: @unchecked Sendable {
        private let lock = Lock()
        private var items: [[UInt8]] = []

        func append(_ der: [UInt8]) {
            lock.withLock { items.append(der) }
        }

        var all: [[UInt8]] {
            lock.withLock { items }
        }
    }

    /// `host:port` of an endpoint as Go's net package writes it
    /// (`Sys.hostPort`), with an IPv6 address's interface as its zone.
    static func describe(_ endpoint: NWEndpoint?) -> String {
        guard let endpoint else {
            return ""
        }
        guard case .hostPort(let host, let port) = endpoint else {
            return "\(endpoint)"
        }
        switch host {
        case .ipv4(let a):
            return Sys.hostPort(ip: Array(a.rawValue), zone: "", port: port.rawValue)
        case .ipv6(let a):
            return Sys.hostPort(ip: Array(a.rawValue), zone: a.interface?.name ?? "", port: port.rawValue)
        case .name(let n, _):
            return VRPCAddress.joinHostPort(n, port.rawValue)
        @unknown default:
            return VRPCAddress.joinHostPort("\(host)", port.rawValue)
        }
    }

    /// A Network.framework error as the sockets word theirs ("read:
    /// connection reset by peer"), TLS ones with Security's text.
    static func failure(_ error: NWError, _ what: String, connecting: Bool = false) -> Error {
        switch error {
        case .posix(let code):
            return SocketError(connecting ? what + ": connect" : what, code.rawValue)
        case .tls(let status):
            return TransportError("\(what): tls: \(TLSText.status(status))")
        case .dns(let code):
            return TransportError("\(what): lookup: DNS error \(code)")
        default:
            return TransportError("\(what): \(error)")
        }
    }
}
#endif
