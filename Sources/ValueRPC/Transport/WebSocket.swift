//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Dispatch

// WebSocket (RFC 6455) for vRPC, client and server, over any byte channel.
// Each vRPC message is one WebSocket message: MessagePack in a binary one,
// or JSON in a text one, as the subprotocol agreed at the opening handshake
// says (`vrpc.msgpack`, `vrpc.json`); no length prefix. The handshake checks
// and their texts are those of the Go implementation (coder/websocket under
// valuerpc/transport_ws.go). No extensions are negotiated.

/// The constants and frame helpers of RFC 6455.
enum WebSocketFrame {
    static let guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    static let continuation: UInt8 = 0x0
    static let text: UInt8 = 0x1
    static let binary: UInt8 = 0x2
    static let close: UInt8 = 0x8
    static let ping: UInt8 = 0x9
    static let pong: UInt8 = 0xA

    static let normalClosure: UInt16 = 1000
    static let protocolError: UInt16 = 1002
    static let messageTooBig: UInt16 = 1009

    /// The `Sec-WebSocket-Accept` of a key.
    static func acceptKey(_ key: String) -> String {
        Base64.encode(Digest.sha1(Array((key + guid).utf8)))
    }

    /// Appends a final frame's header; with `mask`, its masking key follows.
    static func appendHeader(_ out: inout [UInt8], opcode: UInt8, length: Int, mask: UInt32?) {
        out.append(0x80 | opcode)
        let m: UInt8 = mask == nil ? 0 : 0x80
        if length < 126 {
            out.append(m | UInt8(length))
        } else if length <= 0xFFFF {
            out.append(m | 126)
            out.append(UInt8(length >> 8))
            out.append(UInt8(length & 0xFF))
        } else {
            out.append(m | 127)
            let n = UInt64(length)
            for shift in stride(from: 56, through: 0, by: -8) {
                out.append(UInt8(truncatingIfNeeded: n >> UInt64(shift)))
            }
        }
        if let mask {
            out.append(UInt8(truncatingIfNeeded: mask >> 24))
            out.append(UInt8(truncatingIfNeeded: mask >> 16))
            out.append(UInt8(truncatingIfNeeded: mask >> 8))
            out.append(UInt8(truncatingIfNeeded: mask))
        }
    }

    /// XORs `bytes[range]` with a masking key (its first byte the key's
    /// most significant), eight bytes at a time.
    static func applyMask(_ bytes: inout [UInt8], _ range: Range<Int>, key: UInt32) {
        let k: [UInt8] = [UInt8(truncatingIfNeeded: key >> 24), UInt8(truncatingIfNeeded: key >> 16),
                          UInt8(truncatingIfNeeded: key >> 8), UInt8(truncatingIfNeeded: key)]
        var pattern: UInt64 = 0
        withUnsafeMutableBytes(of: &pattern) { p in
            for i in 0..<8 {
                p[i] = k[i & 3]
            }
        }
        bytes.withUnsafeMutableBytes { raw in
            guard let base = raw.baseAddress, !range.isEmpty else {
                return
            }
            let p = base + range.lowerBound
            let n = range.count
            var i = 0
            while i + 8 <= n {
                let w = (p + i).loadUnaligned(as: UInt64.self) ^ pattern
                (p + i).storeBytes(of: w, as: UInt64.self)
                i += 8
            }
            while i < n {
                let b = p.load(fromByteOffset: i, as: UInt8.self) ^ k[i & 3]
                p.storeBytes(of: b, toByteOffset: i, as: UInt8.self)
                i += 1
            }
        }
    }
}

/// A `ws://` or `wss://` URL in its parts.
struct WebSocketURL: Sendable {
    var secure: Bool
    var host: String
    var port: UInt16
    /// The path and query, "/" at least.
    var target: String

    /// The path without the query.
    var path: String {
        if let q = target.firstIndex(of: "?") {
            return String(target[..<q])
        }
        return target
    }

    /// The `Host` header: host and port as in the URL.
    var authority: String

    init(_ url: String) throws {
        let rest: Substring
        if url.hasPrefix("ws://") {
            secure = false
            rest = url.dropFirst(5)
        } else if url.hasPrefix("wss://") {
            secure = true
            rest = url.dropFirst(6)
        } else {
            throw TransportError("\(url): not a ws:// or wss:// URL")
        }
        let slash = rest.firstIndex(where: { $0 == "/" || $0 == "?" }) ?? rest.endIndex
        var auth = rest[..<slash]
        if let at = auth.lastIndex(of: "@") {
            auth = auth[auth.index(after: at)...]
        }
        authority = String(auth)
        var t = String(rest[slash...])
        if t.isEmpty {
            t = "/"
        } else if t.hasPrefix("?") {
            t = "/" + t
        }
        if let hash = t.firstIndex(of: "#") {
            t = String(t[..<hash])
        }
        target = t
        let defaultPort: UInt16 = secure ? 443 : 80
        if auth.hasPrefix("[") {
            if auth.hasSuffix("]") {
                host = String(auth.dropFirst().dropLast())
                port = defaultPort
            } else {
                (host, port) = try VRPCAddress.splitHostPort(String(auth), url)
            }
        } else if auth.contains(":") {
            (host, port) = try VRPCAddress.splitHostPort(String(auth), url)
        } else {
            host = String(auth)
            port = defaultPort
        }
    }
}

/// What a WebSocket server accepts.
struct WebSocketServerConfig: Sendable {
    /// The path served; one ending in "/" serves everything under it (Go's
    /// `ServeMux` pattern).
    var path: String = "/"
    /// The codecs enabled, in order of preference; empty for both.
    var codecs: [WireCodec] = []
    /// Origins a browser may connect from besides the same origin, as host
    /// patterns ("*" for any).
    var originPatterns: [String] = []
    /// The longest request head accepted.
    var maxHeadBytes = 64 * 1024

    func routes(_ requestPath: String) -> Bool {
        if path.hasSuffix("/") {
            return requestPath.hasPrefix(path)
        }
        return requestPath == path
    }
}

/// Writes one buffer at a time to a channel, in order: the messages of the
/// connection and its control frames.
final class SerialWriter: @unchecked Sendable {
    private let channel: any ByteChannel
    private let lock = Lock()
    private var busy = false
    private var queue: [(bytes: [UInt8], completion: (@Sendable (Error?) -> Void)?)] = []
    private var failure: Error?
    private var idle: [@Sendable () -> Void] = []

    init(_ channel: any ByteChannel) {
        self.channel = channel
    }

    /// Writes `bytes` after what is queued. A `droppable` write (a pong) is
    /// dropped when much is queued already.
    func write(_ bytes: [UInt8], droppable: Bool = false, _ completion: (@Sendable (Error?) -> Void)? = nil) {
        lock.lock()
        if let f = failure {
            lock.unlock()
            completion?(f)
            return
        }
        if busy {
            if droppable && queue.count >= 8 {
                lock.unlock()
                completion?(nil)
                return
            }
            queue.append((bytes, completion))
            lock.unlock()
            return
        }
        busy = true
        lock.unlock()
        run(bytes, completion)
    }

    /// Runs `action` once what is queued is written (or has failed).
    func whenIdle(_ action: @escaping @Sendable () -> Void) {
        lock.lock()
        if !busy {
            lock.unlock()
            action()
            return
        }
        idle.append(action)
        lock.unlock()
    }

    private func run(_ bytes: [UInt8], _ completion: (@Sendable (Error?) -> Void)?) {
        channel.write(bytes) { [self] error in
            completion?(error)
            lock.lock()
            if let error, failure == nil {
                failure = error
            }
            var failed: [(bytes: [UInt8], completion: (@Sendable (Error?) -> Void)?)] = []
            if failure != nil {
                failed = queue
                queue = []
            }
            var next: (bytes: [UInt8], completion: (@Sendable (Error?) -> Void)?)?
            if !queue.isEmpty {
                next = queue.removeFirst()
            }
            var actions: [@Sendable () -> Void] = []
            if next == nil {
                busy = false
                actions = idle
                idle = []
            }
            let f = failure
            lock.unlock()
            for w in failed {
                w.completion?(f)
            }
            for a in actions {
                a()
            }
            if let next {
                run(next.bytes, next.completion)
            }
        }
    }
}

/// A vRPC connection over WebSocket.
final class WebSocketConnection: MessageConnection, @unchecked Sendable {
    enum Role {
        case client
        case server
    }

    private enum Phase {
        case handshake
        case upgraded
        case open
        case closed
    }

    let channel: any ByteChannel
    let role: Role
    /// The largest message read, in bytes; 0 or less for no limit.
    let readLimit: Int
    /// The ping period, in seconds; 0 or less for none.
    let keepAlive: Double
    private let limits: Limits
    private let writer: SerialWriter
    /// Agreed at the handshake, before the connection is used.
    private(set) var codec: WireCodec

    // The read side, on the channel's read thread.
    private var inbound: [UInt8] = []
    private var head = 0
    private var fragments: [UInt8] = []
    private var fragmentOpcode: UInt8 = 0

    // The write side, on the write queue (one batch at a time).
    private var buffer: [UInt8] = []
    private var payload: [UInt8] = []
    private var masks: SplitMix64

    private let wsLock = Lock()
    private var phase = Phase.handshake
    private var closeSent = false
    private var closeCode = WebSocketFrame.normalClosure
    private var pongDue = false
    private var pingTimer: TimerQueue.Timer?
    private var handshakeTimer: TimerQueue.Timer?
    private var clientWaiter: CheckedContinuation<Void, Error>?
    private var clientKey = ""
    private var serverConfig = WebSocketServerConfig()
    private var serverUpgraded: (@Sendable (WebSocketConnection) -> Void)?
    private var serverFailed: (@Sendable () -> Void)?

    init(_ channel: any ByteChannel, role: Role, codec: WireCodec, dialect: WireDialect, capacity: Int,
         writeTimeout: Double, readLimit: Int, keepAlive: Double, limits: Limits = .default) {
        self.channel = channel
        self.role = role
        self.codec = codec
        self.readLimit = readLimit
        self.keepAlive = keepAlive
        self.limits = limits
        writer = SerialWriter(channel)
        var seed = SystemRandomNumberGenerator()
        masks = SplitMix64(seed: seed.next())
        var info = channel.info
        info.transport = channel.info.transport == "tls" ? "wss" : "ws"
        info.wireCodec = codec
        super.init(info: info, dialect: dialect, capacity: capacity, writeTimeout: writeTimeout)
    }

    // MARK: - Opening handshake

    /// The client's handshake: sends the upgrade request for `target` on
    /// `authority` and waits for the server to accept it, at most `timeout`
    /// seconds (0 for no limit).
    func clientHandshake(authority: String, target: String, timeout: Double) async throws {
        var key = [UInt8](repeating: 0, count: 16)
        var rng = SystemRandomNumberGenerator()
        for i in 0..<16 {
            key[i] = rng.next()
        }
        let encoded = Base64.encode(key)
        var request = HTTPHead(line: ["GET", target, "HTTP/1.1"])
        request.headers = [
            ("Host", authority),
            ("User-Agent", "value-rpc-swift"),
            ("Connection", "Upgrade"),
            ("Upgrade", "websocket"),
            ("Sec-WebSocket-Version", "13"),
            ("Sec-WebSocket-Key", encoded),
            ("Sec-WebSocket-Protocol", codec.subprotocol),
        ]
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (c: CheckedContinuation<Void, Error>) in
                let waiting: Bool = wsLock.withLock {
                    if phase != .handshake {
                        return false
                    }
                    clientWaiter = c
                    clientKey = encoded
                    return true
                }
                guard waiting else {
                    c.resume(throwing: Task.isCancelled ? CancellationError() as Error
                                                        : TransportError("failed to WebSocket dial: connection closed"))
                    return
                }
                if timeout > 0 {
                    let t = Transport.timers.schedule(after: timeout) { [weak self] in
                        self?.failHandshake(TransportError("failed to WebSocket dial: i/o timeout"))
                    }
                    wsLock.withLock { handshakeTimer = t }
                }
                channel.start(onRead: { [self] bytes in
                    read(bytes)
                }, onClose: { [self] error in
                    channelClosed(error)
                })
                writer.write(request.serialized())
            }
        } onCancel: {
            self.failHandshake(CancellationError())
        }
    }

    /// The server's handshake: reads the upgrade request, answers it, and
    /// hands the connection to `upgraded` when it is accepted (it is closed
    /// otherwise).
    func serverHandshake(_ config: WebSocketServerConfig, timeout: Double,
                         upgraded: @escaping @Sendable (WebSocketConnection) -> Void,
                         failed: @escaping @Sendable () -> Void) {
        wsLock.withLock {
            serverConfig = config
            serverUpgraded = upgraded
            serverFailed = failed
        }
        if timeout > 0 {
            let t = Transport.timers.schedule(after: timeout) { [weak self] in
                self?.failHandshake(TransportError("websocket handshake: i/o timeout"))
            }
            wsLock.withLock { handshakeTimer = t }
        }
        channel.start(onRead: { [self] bytes in
            read(bytes)
        }, onClose: { [self] error in
            channelClosed(error)
        })
    }

    private func failHandshake(_ error: Error) {
        let (inHandshake, waiter, failed, timer): (Bool, CheckedContinuation<Void, Error>?, (@Sendable () -> Void)?,
                                                   TimerQueue.Timer?) = wsLock.withLock {
            guard phase == .handshake else {
                return (false, nil, nil, nil)
            }
            let w = clientWaiter
            clientWaiter = nil
            serverUpgraded = nil
            let f = serverFailed
            serverFailed = nil
            let t = handshakeTimer
            handshakeTimer = nil
            return (true, w, f, t)
        }
        guard inHandshake else {
            return
        }
        Transport.timers.cancel(timer)
        close(error: error)
        waiter?.resume(throwing: error)
        failed?()
    }

    /// The head of the handshake is in: the request (server) or the response
    /// (client).
    private func handshakeBytes() {
        let available = inbound[head...]
        guard let end = HTTPHead.end(of: available) else {
            let limit = wsLock.withLock { serverConfig.maxHeadBytes }
            if available.count > limit {
                if role == .server {
                    writer.write(HTTPHead.errorResponse(431, "431 Request Header Fields Too Large"))
                }
                failHandshake(TransportError("websocket handshake: head too large"))
            }
            return
        }
        let parsed: HTTPHead
        do {
            parsed = try HTTPHead.parse(inbound[head..<end])
        } catch {
            if role == .server {
                writer.write(HTTPHead.errorResponse(400, "400 Bad Request"))
            }
            failHandshake(error)
            return
        }
        head = end
        switch role {
        case .server:
            acceptUpgrade(parsed)
        case .client:
            completeUpgrade(parsed)
        }
    }

    /// The server's side: Go's `http.ServeMux` routing, then coder/websocket's
    /// `verifyClientRequest`, `authenticateOrigin` and `selectSubprotocol`.
    private func acceptUpgrade(_ request: HTTPHead) {
        let config = wsLock.withLock { serverConfig }
        func refuse(_ status: Int, _ message: String, _ extra: [(name: String, value: String)] = []) {
            writer.write(HTTPHead.errorResponse(status, message, extra: extra))
            failHandshake(TransportError("websocket handshake refused (\(status)): \(message)"))
        }
        guard request.line.count == 3, request.line[2].hasPrefix("HTTP/") else {
            refuse(400, "400 Bad Request")
            return
        }
        let method = request.line[0]
        let target = request.line[1]
        let version = request.line[2]
        guard version == "HTTP/1.1" || version == "HTTP/1.0" else {
            refuse(400, "400 Bad Request: malformed HTTP version \(goQuote(version))")
            return
        }
        let host = request.value("Host")
        if version == "HTTP/1.1" && request.values("Host").isEmpty {
            refuse(400, "400 Bad Request: missing required Host header")
            return
        }
        var path = target
        if let q = path.firstIndex(of: "?") {
            path = String(path[..<q])
        }
        guard config.routes(path) else {
            refuse(404, "404 page not found")
            return
        }
        let upgradeHeaders: [(name: String, value: String)] = [("Connection", "Upgrade"), ("Upgrade", "websocket")]
        if version == "HTTP/1.0" {
            refuse(426, "WebSocket protocol violation: handshake request must be at least HTTP/1.1: \(goQuote(version))")
            return
        }
        if !request.hasToken("Connection", "Upgrade") {
            refuse(426, "WebSocket protocol violation: Connection header \(goQuote(request.value("Connection"))) does not contain Upgrade",
                   upgradeHeaders)
            return
        }
        if !request.hasToken("Upgrade", "websocket") {
            refuse(426, "WebSocket protocol violation: Upgrade header \(goQuote(request.value("Upgrade"))) does not contain websocket",
                   upgradeHeaders)
            return
        }
        if method != "GET" {
            refuse(405, "WebSocket protocol violation: handshake request method is not GET but \(goQuote(method))")
            return
        }
        if request.value("Sec-WebSocket-Version") != "13" {
            refuse(400, "unsupported WebSocket protocol version (only 13 is supported): \(goQuote(request.value("Sec-WebSocket-Version")))",
                   [("Sec-WebSocket-Version", "13")])
            return
        }
        let keys = request.values("Sec-WebSocket-Key")
        if keys.isEmpty {
            refuse(400, "WebSocket protocol violation: missing Sec-WebSocket-Key")
            return
        }
        if keys.count > 1 {
            refuse(400, "WebSocket protocol violation: multiple Sec-WebSocket-Key headers")
            return
        }
        let key = HTTPHead.trim(Substring(keys[0]))
        guard let raw = Base64.decode(key), raw.count == 16 else {
            refuse(400, "WebSocket protocol violation: invalid Sec-WebSocket-Key \(goQuote(key)), must be a 16 byte base64 encoded string")
            return
        }
        if let problem = WebSocketConnection.authenticateOrigin(request.value("Origin"), host: host,
                                                                patterns: config.originPatterns) {
            refuse(403, problem)
            return
        }
        let enabled = config.codecs.isEmpty ? [WireCodec.msgpack, .json] : config.codecs
        let offered = request.tokens("Sec-WebSocket-Protocol")
        var selected = ""
        search: for c in enabled {
            for o in offered where o.lowercased() == c.subprotocol.lowercased() {
                selected = o
                break search
            }
        }
        let agreed = WireCodec.forSubprotocol(selected, enabled: config.codecs)
        var response = HTTPHead(line: ["HTTP/1.1", "101", "Switching Protocols"])
        response.headers = [
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Accept", WebSocketFrame.acceptKey(key)),
        ]
        if !selected.isEmpty {
            response.headers.append(("Sec-WebSocket-Protocol", selected))
        }
        codec = agreed
        info.wireCodec = agreed
        let (go, timer): ((@Sendable (WebSocketConnection) -> Void)?, TimerQueue.Timer?) = wsLock.withLock {
            guard phase == .handshake else {
                return (nil, nil)
            }
            phase = .upgraded
            let g = serverUpgraded
            serverUpgraded = nil
            serverFailed = nil
            let t = handshakeTimer
            handshakeTimer = nil
            return (g, t)
        }
        Transport.timers.cancel(timer)
        guard let go else {
            return
        }
        writer.write(response.serialized())
        // The frames that came with the request wait for `startReading`.
        channel.pause()
        go(self)
    }

    /// The client's side: coder/websocket's `verifyServerResponse`, then
    /// vRPC's own check that the codec was agreed.
    private func completeUpgrade(_ response: HTTPHead) {
        let key = wsLock.withLock { clientKey }
        let status = response.line.count >= 2 ? Int(response.line[1]) ?? 0 : 0
        func fail(_ message: String) {
            failHandshake(TransportError(message))
        }
        if status != 101 {
            fail("failed to WebSocket dial: expected handshake response status code 101 but got \(status)")
            return
        }
        if !response.hasToken("Connection", "Upgrade") {
            fail("failed to WebSocket dial: WebSocket protocol violation: Connection header \(goQuote(response.value("Connection"))) does not contain Upgrade")
            return
        }
        if !response.hasToken("Upgrade", "websocket") {
            fail("failed to WebSocket dial: WebSocket protocol violation: Upgrade header \(goQuote(response.value("Upgrade"))) does not contain websocket")
            return
        }
        let accept = response.value("Sec-WebSocket-Accept")
        if accept != WebSocketFrame.acceptKey(key) {
            fail("failed to WebSocket dial: WebSocket protocol violation: invalid Sec-WebSocket-Accept \(goQuote(accept)), key \(goQuote(key))")
            return
        }
        let proto = response.value("Sec-WebSocket-Protocol")
        if !proto.isEmpty && proto.lowercased() != codec.subprotocol.lowercased() {
            fail("failed to WebSocket dial: WebSocket protocol violation: unexpected Sec-WebSocket-Protocol from server: \(goQuote(proto))")
            return
        }
        let extensions = response.value("Sec-WebSocket-Extensions")
        if !extensions.isEmpty {
            fail("failed to WebSocket dial: WebSocket protocol violation: unexpected Sec-WebSocket-Extensions from server: \(goQuote(extensions))")
            return
        }
        if proto != codec.subprotocol {
            failClosed(WebSocketFrame.protocolError, "codec not negotiated", TransportError(
                "server did not negotiate wire codec \(goQuote(codec.subprotocol)) (got subprotocol \(goQuote(proto))); it predates the codec negotiation or does not enable this codec"))
            return
        }
        let (waiter, timer): (CheckedContinuation<Void, Error>?, TimerQueue.Timer?) = wsLock.withLock {
            guard phase == .handshake else {
                return (nil, nil)
            }
            phase = .upgraded
            let w = clientWaiter
            clientWaiter = nil
            let t = handshakeTimer
            handshakeTimer = nil
            return (w, t)
        }
        Transport.timers.cancel(timer)
        channel.pause()
        waiter?.resume()
    }

    /// coder/websocket's `authenticateOrigin`: nil when the origin may
    /// connect, else why not.
    static func authenticateOrigin(_ origin: String, host: String, patterns: [String]) -> String? {
        if origin.isEmpty {
            return nil
        }
        var originHost = ""
        if let r = origin.range(of: "://") {
            var rest = origin[r.upperBound...]
            if let end = rest.firstIndex(where: { $0 == "/" || $0 == "?" || $0 == "#" }) {
                rest = rest[..<end]
            }
            if let at = rest.lastIndex(of: "@") {
                rest = rest[rest.index(after: at)...]
            }
            originHost = String(rest)
        }
        if host.lowercased() == originHost.lowercased() {
            return nil
        }
        for p in patterns {
            guard let matched = globMatch(p.lowercased(), originHost.lowercased()) else {
                return "Forbidden"
            }
            if matched {
                return nil
            }
        }
        if originHost.isEmpty {
            return "request Origin \(goQuote(origin)) is not a valid URL with a host"
        }
        return "request Origin \(goQuote(origin)) is not authorized for Host \(goQuote(host))"
    }

    // MARK: - Reading

    override func startReading() {
        let go: Bool = wsLock.withLock {
            guard phase == .upgraded else {
                return false
            }
            phase = .open
            return true
        }
        guard go else {
            return
        }
        schedulePing()
        // What came after the handshake is read on the empty chunk this
        // delivers.
        channel.resume()
    }

    private func read(_ bytes: UnsafeRawBufferPointer) {
        if bytes.count > 0 {
            if head > 0 && head == inbound.count {
                inbound.removeAll(keepingCapacity: true)
                head = 0
            }
            inbound.append(contentsOf: bytes)
        }
        let p = wsLock.withLock { phase }
        switch p {
        case .handshake:
            handshakeBytes()
        case .open:
            ReadBatch.run { frames() }
        case .upgraded, .closed:
            break
        }
    }

    private func channelClosed(_ error: Error?) {
        let p = wsLock.withLock { phase }
        if p == .handshake {
            failHandshake(error ?? TransportError("failed to WebSocket dial: unexpected EOF"))
            return
        }
        close(error: error ?? EndOfStream())
    }

    /// Reads the frames received, delivering each message; stops when the
    /// outbox is full (until `resume`) or the connection fails.
    private func frames() {
        while true {
            let available = inbound.count - head
            if available < 2 {
                break
            }
            let b0 = inbound[head]
            let b1 = inbound[head + 1]
            let fin = b0 & 0x80 != 0
            let opcode = b0 & 0x0F
            let masked = b1 & 0x80 != 0
            var length = Int(b1 & 0x7F)
            var headerLength = 2
            if length == 126 {
                headerLength = 4
            } else if length == 127 {
                headerLength = 10
            }
            if masked {
                headerLength += 4
            }
            if available < headerLength {
                break
            }
            if length == 126 {
                length = Int(inbound[head + 2]) << 8 | Int(inbound[head + 3])
            } else if length == 127 {
                var n: UInt64 = 0
                for i in 0..<8 {
                    n = n << 8 | UInt64(inbound[head + 2 + i])
                }
                if n > UInt64(Int.max / 2) {
                    protocolFailure("frame length overflows")
                    return
                }
                length = Int(n)
            }
            if b0 & 0x70 != 0 {
                protocolFailure("received a frame with reserved bits set")
                return
            }
            switch role {
            case .server where !masked:
                protocolFailure("received an unmasked frame from the client")
                return
            case .client where masked:
                protocolFailure("received a masked frame from the server")
                return
            default:
                break
            }
            let control = opcode & 0x8 != 0
            if control {
                if !fin {
                    protocolFailure("received a fragmented control frame")
                    return
                }
                if length > 125 {
                    protocolFailure("received a control frame longer than 125 bytes")
                    return
                }
            } else {
                switch opcode {
                case WebSocketFrame.continuation:
                    if fragmentOpcode == 0 {
                        protocolFailure("received a continuation frame without a message")
                        return
                    }
                case WebSocketFrame.text, WebSocketFrame.binary:
                    if fragmentOpcode != 0 {
                        protocolFailure("received a new message in the middle of a fragmented one")
                        return
                    }
                default:
                    protocolFailure("received a frame of unknown opcode \(opcode)")
                    return
                }
                if readLimit > 0 && fragments.count + length > readLimit {
                    failClosed(WebSocketFrame.messageTooBig, "read limited at \(readLimit + 1) bytes",
                               TransportError("failed to read: read limited at \(readLimit + 1) bytes"))
                    return
                }
            }
            if available < headerLength + length {
                break
            }
            let start = head + headerLength
            let end = start + length
            if masked {
                var key: UInt32 = 0
                for i in 0..<4 {
                    key = key << 8 | UInt32(inbound[head + headerLength - 4 + i])
                }
                WebSocketFrame.applyMask(&inbound, start..<end, key: key)
            }
            head = end
            if control {
                if !controlFrame(opcode, start..<end) {
                    return
                }
                continue
            }
            if opcode != WebSocketFrame.continuation && fin {
                // A whole message in one frame: decoded where it lies.
                if !message(opcode, inbound[start..<end]) {
                    return
                }
            } else {
                if opcode != WebSocketFrame.continuation {
                    fragmentOpcode = opcode
                }
                fragments.append(contentsOf: inbound[start..<end])
                if fin {
                    let op = fragmentOpcode
                    let whole = fragments
                    fragments = []
                    fragmentOpcode = 0
                    if !message(op, whole[...]) {
                        return
                    }
                }
            }
            if pauseIfFull({ [self] in channel.resume() }) {
                channel.pause()
                compact()
                return
            }
        }
        compact()
    }

    private func compact() {
        if head == inbound.count {
            inbound.removeAll(keepingCapacity: inbound.capacity <= 1 << 20)
            head = 0
        } else if head > 64 * 1024 && head > inbound.count / 2 {
            inbound.removeSubrange(0..<head)
            head = 0
        }
    }

    /// A whole message: one envelope. False when the connection failed.
    private func message(_ opcode: UInt8, _ data: ArraySlice<UInt8>) -> Bool {
        if codec.textFrames && opcode != WebSocketFrame.text {
            close(error: TransportError("expected a text websocket frame for the json codec, got MessageBinary"))
            return false
        }
        if !codec.textFrames && opcode != WebSocketFrame.binary {
            close(error: TransportError(
                "expected a binary websocket frame, got MessageText; JSON codec not negotiated (offer subprotocol \"vrpc.json\")"))
            return false
        }
        do {
            deliver(try codec.decodeEnvelope(data, dialect, limits: limits))
            return true
        } catch {
            close(error: error)
            return false
        }
    }

    /// A ping, a pong or a close. False when the connection is closing.
    private func controlFrame(_ opcode: UInt8, _ range: Range<Int>) -> Bool {
        switch opcode {
        case WebSocketFrame.ping:
            let data = Array(inbound[range])
            writer.write(frame(WebSocketFrame.pong, data), droppable: true)
            return true
        case WebSocketFrame.pong:
            wsLock.withLock { pongDue = false }
            return true
        case WebSocketFrame.close:
            let data = inbound[range]
            if data.count == 1 {
                protocolFailure("received a close frame with a one-byte payload")
                return false
            }
            var code: UInt16 = 1005
            var reason = ""
            if data.count >= 2 {
                code = UInt16(data[data.startIndex]) << 8 | UInt16(data[data.startIndex + 1])
                reason = String(decoding: data.dropFirst(2), as: UTF8.self)
                if !WebSocketConnection.validCloseCode(code) {
                    protocolFailure("received an invalid close status \(code)")
                    return false
                }
            }
            let reply: Bool = wsLock.withLock {
                if closeSent {
                    return false
                }
                closeSent = true
                return true
            }
            if reply {
                var echo: [UInt8] = []
                if code != 1005 {
                    echo = [UInt8(code >> 8), UInt8(code & 0xFF)]
                }
                writer.write(frame(WebSocketFrame.close, echo))
            }
            if code == 1005 || code == WebSocketFrame.normalClosure || code == 1001 {
                close(error: EndOfStream())
            } else {
                close(error: TransportError("failed to read: received close frame: status = \(code) and reason = \(goQuote(reason))"))
            }
            return false
        default:
            protocolFailure("received a frame of unknown opcode \(opcode)")
            return false
        }
    }

    static func validCloseCode(_ code: UInt16) -> Bool {
        switch code {
        case 1000...1003, 1007...1014:
            return true
        case 3000...4999:
            return true
        default:
            return false
        }
    }

    private func protocolFailure(_ problem: String) {
        failClosed(WebSocketFrame.protocolError, problem,
                   TransportError("failed to read: WebSocket protocol violation: \(problem)"))
    }

    /// Closes with a status of its own, telling the peer why.
    private func failClosed(_ code: UInt16, _ reason: String, _ error: Error) {
        let send: Bool = wsLock.withLock {
            if closeSent {
                return false
            }
            closeSent = true
            return true
        }
        if send {
            var data = [UInt8(code >> 8), UInt8(code & 0xFF)]
            data += Array(reason.utf8.prefix(123))
            writer.write(frame(WebSocketFrame.close, data))
        }
        let p = wsLock.withLock { phase }
        if p == .handshake {
            failHandshake(error)
        } else {
            close(error: error)
        }
    }

    // MARK: - Keepalive

    private func schedulePing() {
        guard keepAlive > 0 else {
            return
        }
        let t = Transport.timers.schedule(after: keepAlive) { [weak self] in
            self?.pingTick()
        }
        let keep: Bool = wsLock.withLock {
            if phase != .open {
                return false
            }
            pingTimer = t
            return true
        }
        if !keep {
            Transport.timers.cancel(t)
        }
    }

    /// Pings the peer; one that did not answer the last ping is gone.
    private func pingTick() {
        let action: Int = wsLock.withLock {
            if phase != .open {
                return 0
            }
            if pongDue {
                return 1
            }
            pongDue = true
            return 2
        }
        switch action {
        case 1:
            close(error: TransportError("failed to ping: no pong within \(keepAlive)s"))
        case 2:
            writer.write(frame(WebSocketFrame.ping, []))
            schedulePing()
        default:
            break
        }
    }

    // MARK: - Writing

    /// A control frame (masked by a client).
    private func frame(_ opcode: UInt8, _ data: [UInt8]) -> [UInt8] {
        var out: [UInt8] = []
        out.reserveCapacity(data.count + 14)
        let mask: UInt32? = role == .client ? UInt32.random(in: 0...UInt32.max) : nil
        WebSocketFrame.appendHeader(&out, opcode: opcode, length: data.count, mask: mask)
        let start = out.count
        out += data
        if let mask {
            WebSocketFrame.applyMask(&out, start..<out.count, key: mask)
        }
        return out
    }

    override func write(_ batch: [OutboundEnvelope], completion: @escaping @Sendable (Error?) -> Void) {
        buffer.removeAll(keepingCapacity: buffer.capacity <= Framing.reusableWriteBufferCapacity)
        let opcode = codec.textFrames ? WebSocketFrame.text : WebSocketFrame.binary
        for e in batch {
            switch codec {
            case .msgpack:
                payload.removeAll(keepingCapacity: payload.capacity <= Framing.reusableWriteBufferCapacity)
                e.encode(into: &payload, dialect)
                append(opcode, payload)
            case .json:
                append(opcode, Array(Value.map(e.mapValue(dialect)).jsonify().utf8))
            }
        }
        writer.write(buffer, completion)
    }

    private func append(_ opcode: UInt8, _ data: [UInt8]) {
        let mask: UInt32? = role == .client ? UInt32(truncatingIfNeeded: masks.next()) : nil
        WebSocketFrame.appendHeader(&buffer, opcode: opcode, length: data.count, mask: mask)
        let start = buffer.count
        buffer.append(contentsOf: data)
        if let mask {
            WebSocketFrame.applyMask(&buffer, start..<buffer.count, key: mask)
        }
    }

    // MARK: - Closing

    override func closeTransport() {
        let (send, code, timers): (Bool, UInt16, [TimerQueue.Timer?]) = wsLock.withLock {
            let p = phase
            phase = .closed
            let ts = [pingTimer, handshakeTimer]
            pingTimer = nil
            handshakeTimer = nil
            let s = !closeSent && (p == .open || p == .upgraded)
            closeSent = true
            return (s, closeCode, ts)
        }
        for t in timers {
            Transport.timers.cancel(t)
        }
        if send {
            writer.write(frame(WebSocketFrame.close, [UInt8(code >> 8), UInt8(code & 0xFF)]))
        }
        let channel = self.channel
        writer.whenIdle {
            channel.close()
        }
        // A peer that does not read must not keep the socket open.
        Transport.timers.schedule(after: 2) {
            channel.close()
        }
    }
}

/// A small fast generator for masking keys (SplitMix64).
struct SplitMix64 {
    private var state: UInt64

    init(seed: UInt64) {
        state = seed
    }

    mutating func next() -> UInt64 {
        state &+= 0x9E37_79B9_7F4A_7C15
        var z = state
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }
}

/// A WebSocket server's listening socket: upgrades the connections it
/// accepts and hands those that complete the handshake on.
final class WebSocketListener: @unchecked Sendable {
    let socket: any ChannelListener
    let config: WebSocketServerConfig
    /// `wss` over a TLS listener.
    let secure: Bool
    private let lock = Lock()
    private var closed = false
    private var upgrading: [ObjectIdentifier: WebSocketConnection] = [:]

    init(socket: any ChannelListener, secure: Bool = false, config: WebSocketServerConfig) {
        self.socket = socket
        self.secure = secure
        self.config = config
    }

    /// `ws://host:port/path` (`wss://`).
    var address: String {
        (secure ? "wss://" : "ws://") + socket.address + config.path
    }

    func start(keepAlive: Double, handshakeTimeout: Double,
               make: @escaping @Sendable (any ByteChannel) -> WebSocketConnection,
               upgraded: @escaping @Sendable (WebSocketConnection) -> Void,
               failed: @escaping @Sendable (Error, Double) -> Void) {
        socket.acceptChannels(keepAlive: keepAlive, accepted: { [weak self] channel in
            guard let self else {
                channel.close()
                return
            }
            let conn = make(channel)
            let id = ObjectIdentifier(conn)
            let open: Bool = self.lock.withLock {
                if self.closed {
                    return false
                }
                self.upgrading[id] = conn
                return true
            }
            guard open else {
                channel.close()
                return
            }
            conn.serverHandshake(self.config, timeout: handshakeTimeout, upgraded: { [weak self] c in
                let keep: Bool = self?.lock.withLock {
                    self?.upgrading[id] = nil
                    return !(self?.closed ?? true)
                } ?? false
                if keep {
                    upgraded(c)
                } else {
                    c.close()
                }
            }, failed: { [weak self] in
                self?.lock.withLock {
                    self?.upgrading[id] = nil
                }
            })
        }, failed: failed)
    }

    func close() {
        let pending: [WebSocketConnection] = lock.withLock {
            closed = true
            let p = Array(upgrading.values)
            upgrading = [:]
            return p
        }
        socket.close()
        for c in pending {
            c.close()
        }
    }
}
