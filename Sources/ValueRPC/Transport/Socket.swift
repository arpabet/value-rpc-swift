//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import Dispatch
#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

/// A failure of a system call.
public struct SocketError: Error, Sendable, CustomStringConvertible {
    public let operation: String
    public let code: Int32

    init(_ operation: String, _ code: Int32 = errno) {
        self.operation = operation
        self.code = code
    }

    public var description: String {
        "\(operation): \(Sys.errorText(code))"
    }
}

enum Sys {
    #if canImport(Glibc)
    // Glibc's socket types are an enum, its protocols and flags anonymous
    // enums (Int); musl's are plain macros (Int32).
    static let stream = Int32(SOCK_STREAM.rawValue)
    static let tcp = Int32(IPPROTO_TCP)
    static let noSignal = Int32(MSG_NOSIGNAL)
    #elseif canImport(Musl)
    static let stream = SOCK_STREAM
    static let tcp = Int32(IPPROTO_TCP)
    static let noSignal = Int32(MSG_NOSIGNAL)
    #else
    static let stream = SOCK_STREAM
    static let tcp = IPPROTO_TCP
    static let noSignal: Int32 = 0
    #endif

    static func setOption(_ fd: Int32, _ level: Int32, _ name: Int32, _ value: Int32) {
        var v = value
        _ = setsockopt(fd, level, name, &v, socklen_t(MemoryLayout<Int32>.size))
    }

    /// Non-blocking, close-on-exec, and no SIGPIPE where a socket option says so.
    static func prepare(_ fd: Int32) {
        let flags = fcntl(fd, F_GETFL, 0)
        _ = fcntl(fd, F_SETFL, flags | O_NONBLOCK)
        _ = fcntl(fd, F_SETFD, FD_CLOEXEC)
        #if canImport(Darwin)
        setOption(fd, SOL_SOCKET, SO_NOSIGPIPE, 1)
        #endif
    }

    /// TCP_NODELAY (as Go's net package sets it) and keepalive probes every
    /// `keepAlive` seconds after as long idle (0: off).
    static func tune(_ fd: Int32, keepAlive: Double) {
        setOption(fd, tcp, TCP_NODELAY, 1)
        if keepAlive > 0 {
            let secs = Int32(max(1, min(keepAlive.rounded(), 86_400)))
            setOption(fd, SOL_SOCKET, SO_KEEPALIVE, 1)
            #if canImport(Darwin)
            setOption(fd, tcp, TCP_KEEPALIVE, secs)
            #else
            setOption(fd, tcp, TCP_KEEPIDLE, secs)
            #endif
            setOption(fd, tcp, TCP_KEEPINTVL, secs)
        }
    }

    static func closeFD(_ fd: Int32) {
        #if canImport(Darwin)
        _ = Darwin.close(fd)
        #elseif canImport(Glibc)
        _ = Glibc.close(fd)
        #else
        _ = Musl.close(fd)
        #endif
    }

    /// "host:port" of a socket address as Go's net package writes it
    /// (`hostPort`), or the path of a Unix one.
    static func describe(_ storage: UnsafePointer<sockaddr>, _ length: socklen_t) -> String {
        switch Int32(storage.pointee.sa_family) {
        case AF_INET:
            return storage.withMemoryRebound(to: sockaddr_in.self, capacity: 1) { sin in
                hostPort(ip: withUnsafeBytes(of: sin.pointee.sin_addr) { Array($0) }, zone: "",
                         port: UInt16(bigEndian: sin.pointee.sin_port))
            }
        case AF_INET6:
            return storage.withMemoryRebound(to: sockaddr_in6.self, capacity: 1) { sin6 in
                hostPort(ip: withUnsafeBytes(of: sin6.pointee.sin6_addr) { Array($0) },
                         zone: zoneName(sin6.pointee.sin6_scope_id),
                         port: UInt16(bigEndian: sin6.pointee.sin6_port))
            }
        case AF_UNIX:
            return storage.withMemoryRebound(to: sockaddr_un.self, capacity: 1) { sun in
                withUnsafePointer(to: sun.pointee.sun_path) { p in
                    p.withMemoryRebound(to: CChar.self, capacity: MemoryLayout.size(ofValue: sun.pointee.sun_path)) {
                        String(cString: $0)
                    }
                }
            }
        default:
            return ""
        }
    }

    /// "host:port" as Go's `net.TCPAddr` writes it, for an IPv4 (4 bytes) or
    /// IPv6 (16 bytes) address and the zone of a scoped one: `127.0.0.1:80`,
    /// `[2001:db8::1]:80`, `[fe80::1%en0]:80`. An IPv4 address mapped into
    /// IPv6, as a dual-stack socket sees an IPv4 peer, is written as IPv4.
    static func hostPort(ip: [UInt8], zone: String, port: UInt16) -> String {
        let host = ipText(ip)
        return VRPCAddress.joinHostPort(zone.isEmpty ? host : host + "%" + zone, port)
    }

    /// An IP address as Go's `net.IP` writes it: IPv4, and IPv4 mapped into
    /// IPv6 (`::ffff:a.b.c.d`), dotted; other IPv6 as RFC 5952 has it, in
    /// lowercase hex with the first longest run of two or more zero groups as
    /// "::", and no dotted tail (which inet_ntop(3) gives `::a.b.c.d`).
    static func ipText(_ ip: [UInt8]) -> String {
        if ip.count == 16 && ip[..<10].allSatisfy({ $0 == 0 }) && ip[10] == 0xff && ip[11] == 0xff {
            return ipText(Array(ip[12...]))
        }
        if ip.count == 4 {
            return "\(ip[0]).\(ip[1]).\(ip[2]).\(ip[3])"
        }
        guard ip.count == 16 else {
            return ""
        }
        let groups = (0..<8).map { UInt16(ip[2 * $0]) << 8 | UInt16(ip[2 * $0 + 1]) }
        // The zeros "::" stands for: the first longest run of two groups or
        // more (start 8 while there is none).
        var zeros = (start: 8, count: 1)
        var i = 0
        while i < 8 {
            var j = i
            while j < 8 && groups[j] == 0 {
                j += 1
            }
            if j - i > zeros.count {
                zeros = (i, j - i)
            }
            i = j + 1
        }
        var text = ""
        i = 0
        while i < 8 {
            if i == zeros.start {
                text += "::"
                i += zeros.count
                if i == 8 {
                    break
                }
            } else if i > 0 {
                text += ":"
            }
            text += String(groups[i], radix: 16)
            i += 1
        }
        return text
    }

    /// The zone of a scoped IPv6 address as Go names it: its interface's
    /// name, or the index when no interface has it; none for scope 0.
    static func zoneName(_ scope: UInt32) -> String {
        guard scope != 0 else {
            return ""
        }
        var name = [CChar](repeating: 0, count: Int(IF_NAMESIZE))
        return if_indextoname(scope, &name) != nil ? text(name) : String(scope)
    }

    /// The text of an errno as Go writes it: "connection refused".
    static func errorText(_ code: Int32) -> String {
        guard let p = strerror(code) else {
            return "errno \(code)"
        }
        var t = String(cString: p)
        if let first = t.first, first.isUppercase {
            t = first.lowercased() + t.dropFirst()
        }
        return t
    }

    /// The text of a NUL-terminated C buffer.
    static func text(_ buffer: [CChar]) -> String {
        let bytes = buffer.prefix { $0 != 0 }.map { UInt8(bitPattern: $0) }
        return String(decoding: bytes, as: UTF8.self)
    }

    static func localAddress(_ fd: Int32) -> String {
        var storage = sockaddr_storage()
        var length = socklen_t(MemoryLayout<sockaddr_storage>.size)
        return withUnsafeMutablePointer(to: &storage) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
                getsockname(fd, sa, &length) == 0 ? describe(sa, length) : ""
            }
        }
    }

    static func remoteAddress(_ fd: Int32) -> String {
        var storage = sockaddr_storage()
        var length = socklen_t(MemoryLayout<sockaddr_storage>.size)
        return withUnsafeMutablePointer(to: &storage) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
                getpeername(fd, sa, &length) == 0 ? describe(sa, length) : ""
            }
        }
    }

    /// The kernel's word on the process at the other end of a Unix socket.
    static func peerCredentials(_ fd: Int32) -> PeerCredentials? {
        #if canImport(Darwin)
        var uid: uid_t = 0
        var gid: gid_t = 0
        guard getpeereid(fd, &uid, &gid) == 0 else {
            return nil
        }
        var pid: pid_t = 0
        var length = socklen_t(MemoryLayout<pid_t>.size)
        let hasPid = getsockopt(fd, SOL_LOCAL, LOCAL_PEERPID, &pid, &length) == 0
        return PeerCredentials(uid: uid, gid: gid, pid: hasPid ? pid : nil)
        #else
        // `struct ucred`: pid, uid and gid, 32 bits each. Glibc declares it
        // only under _GNU_SOURCE, so Swift does not see it.
        var cred: (pid: Int32, uid: UInt32, gid: UInt32) = (0, 0, 0)
        var length = socklen_t(MemoryLayout<(Int32, UInt32, UInt32)>.size)
        guard getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &length) == 0 else {
            return nil
        }
        return PeerCredentials(uid: cred.uid, gid: cred.gid, pid: cred.pid)
        #endif
    }

    /// A `sockaddr_un` for `path`.
    static func unixAddress(_ path: String) throws -> (sockaddr_un, socklen_t) {
        var addr = sockaddr_un()
        addr.sun_family = sa_family_t(AF_UNIX)
        let bytes = Array(path.utf8)
        let capacity = MemoryLayout.size(ofValue: addr.sun_path)
        guard bytes.count < capacity else {
            throw TransportError("unix socket path too long: \(path)")
        }
        withUnsafeMutableBytes(of: &addr.sun_path) { raw in
            raw.copyBytes(from: bytes)
            raw[bytes.count] = 0
        }
        #if canImport(Darwin)
        addr.sun_len = UInt8(MemoryLayout<sockaddr_un>.size)
        #endif
        return (addr, socklen_t(MemoryLayout<sockaddr_un>.size))
    }
}

extension SocketListener: ChannelListener {
    func acceptChannels(keepAlive: Double, accepted: @escaping @Sendable (any ByteChannel) -> Void,
                        failed: @escaping @Sendable (Error, Double) -> Void) {
        start(keepAlive: keepAlive, accepted: { accepted($0) }, failed: failed)
    }
}

extension SocketChannel {
    /// A connected stream socket of the application's own (TCP or
    /// Unix-domain), which the channel owns from here: made non-blocking,
    /// with TCP_NODELAY on TCP as Go's net package sets it. Throws, leaving
    /// the descriptor alone, when it is not one.
    static func adopting(_ fd: Int32) throws -> SocketChannel {
        var type: Int32 = 0
        var length = socklen_t(MemoryLayout<Int32>.size)
        guard fd >= 0 else {
            throw SocketError("socket \(fd)", EBADF)
        }
        guard getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &length) == 0 else {
            throw SocketError("socket \(fd)")
        }
        guard type == Sys.stream else {
            throw TransportError("socket \(fd): not a stream socket")
        }
        var storage = sockaddr_storage()
        var size = socklen_t(MemoryLayout<sockaddr_storage>.size)
        let family: Int32 = withUnsafeMutablePointer(to: &storage) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
                getpeername(fd, sa, &size) == 0 ? Int32(sa.pointee.sa_family) : -1
            }
        }
        guard family >= 0 else {
            throw SocketError("socket \(fd)")
        }
        let unix: Bool
        switch family {
        case AF_UNIX:
            unix = true
        case AF_INET, AF_INET6:
            unix = false
        default:
            throw TransportError("socket \(fd): not a TCP or Unix-domain socket")
        }
        Sys.prepare(fd)
        let info: ConnectionInfo
        if unix {
            let remote = Sys.remoteAddress(fd)
            info = ConnectionInfo(transport: "unix", localAddress: Sys.localAddress(fd),
                                  remoteAddress: remote.isEmpty ? "@" : remote,
                                  peerCredentials: Sys.peerCredentials(fd))
        } else {
            Sys.tune(fd, keepAlive: 0)
            info = ConnectionInfo(transport: "tcp", localAddress: Sys.localAddress(fd),
                                  remoteAddress: Sys.remoteAddress(fd))
        }
        return SocketChannel(fd: fd, info: info)
    }
}

/// A connected, non-blocking socket: reads on a Dispatch read source, writes
/// directly and, when the kernel's buffer is full, on a write source.
final class SocketChannel: ByteChannel, @unchecked Sendable {
    let fd: Int32
    let info: ConnectionInfo
    private let queue: DispatchQueue
    private let lock = Lock()
    private var readSource: DispatchSourceRead?
    private var writeSource: DispatchSourceWrite?
    private var readPaused = false
    private var writeArmed = false
    private var closed = false
    private var finished = false
    private var pending: (bytes: [UInt8], offset: Int, completion: @Sendable (Error?) -> Void)?
    private var onRead: (@Sendable (UnsafeRawBufferPointer) -> Void)?
    private var onClose: (@Sendable (Error?) -> Void)?
    private var openSources = 0
    private let readBuffer: UnsafeMutableRawPointer
    private static let readSize = 64 * 1024

    init(fd: Int32, info: ConnectionInfo) {
        self.fd = fd
        self.info = info
        queue = DispatchQueue(label: "vrpc.socket")
        readBuffer = UnsafeMutableRawPointer.allocate(byteCount: SocketChannel.readSize, alignment: 16)
    }

    deinit {
        readBuffer.deallocate()
    }

    func start(onRead: @escaping @Sendable (UnsafeRawBufferPointer) -> Void,
               onClose: @escaping @Sendable (Error?) -> Void) {
        lock.lock()
        if closed {
            lock.unlock()
            queue.async { onClose(nil) }
            return
        }
        // Made only when it will be resumed: libdispatch traps on releasing
        // a source that never was.
        let source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: queue)
        self.onRead = onRead
        self.onClose = onClose
        readSource = source
        openSources += 1
        lock.unlock()
        source.setEventHandler { [weak self] in
            self?.readable()
        }
        source.setCancelHandler { [self] in
            sourceCancelled()
        }
        source.resume()
    }

    private func readable() {
        lock.lock()
        if closed || readPaused {
            lock.unlock()
            return
        }
        let handler = onRead
        lock.unlock()
        #if canImport(Darwin)
        let n = Darwin.read(fd, readBuffer, SocketChannel.readSize)
        #elseif canImport(Glibc)
        let n = Glibc.read(fd, readBuffer, SocketChannel.readSize)
        #else
        let n = Musl.read(fd, readBuffer, SocketChannel.readSize)
        #endif
        if n > 0 {
            handler?(UnsafeRawBufferPointer(start: readBuffer, count: n))
        } else if n == 0 {
            finish(nil)
        } else {
            let e = errno
            if e != EAGAIN && e != EWOULDBLOCK && e != EINTR {
                finish(SocketError("read", e))
            }
        }
    }

    /// The stream ended: reported once, and the channel is closed.
    private func finish(_ error: Error?) {
        lock.lock()
        if finished {
            lock.unlock()
            return
        }
        finished = true
        let handler = onClose
        lock.unlock()
        close()
        handler?(error)
    }

    func pause() {
        lock.lock()
        defer { lock.unlock() }
        if closed || readPaused {
            return
        }
        readPaused = true
        readSource?.suspend()
    }

    func resume() {
        queue.async { [self] in
            lock.lock()
            if closed || !readPaused {
                lock.unlock()
                return
            }
            readPaused = false
            let handler = onRead
            readSource?.resume()
            lock.unlock()
            // What arrived before the pause and was not read yet.
            handler?(UnsafeRawBufferPointer(start: readBuffer, count: 0))
        }
    }

    func write(_ bytes: [UInt8], completion: @escaping @Sendable (Error?) -> Void) {
        lock.lock()
        if closed {
            lock.unlock()
            completion(TransportError("connection closed"))
            return
        }
        lock.unlock()
        let (offset, error) = writeSome(bytes, from: 0)
        if let error {
            completion(error)
            return
        }
        if offset == bytes.count {
            completion(nil)
            return
        }
        lock.lock()
        if closed {
            lock.unlock()
            completion(TransportError("connection closed"))
            return
        }
        pending = (bytes, offset, completion)
        if writeSource == nil {
            let source = DispatchSource.makeWriteSource(fileDescriptor: fd, queue: queue)
            source.setEventHandler { [weak self] in
                self?.writable()
            }
            source.setCancelHandler { [self] in
                sourceCancelled()
            }
            writeSource = source
            openSources += 1
            writeArmed = true
            lock.unlock()
            source.resume()
            return
        }
        if !writeArmed {
            writeArmed = true
            writeSource?.resume()
        }
        lock.unlock()
    }

    /// Writes what the kernel takes: the offset reached, or an error.
    private func writeSome(_ bytes: [UInt8], from start: Int) -> (Int, Error?) {
        var offset = start
        while offset < bytes.count {
            let n = bytes.withUnsafeBytes { raw in
                send(fd, raw.baseAddress! + offset, raw.count - offset, Sys.noSignal)
            }
            if n >= 0 {
                offset += n
                continue
            }
            let e = errno
            if e == EINTR {
                continue
            }
            if e == EAGAIN || e == EWOULDBLOCK {
                return (offset, nil)
            }
            return (offset, SocketError("write", e))
        }
        return (offset, nil)
    }

    private func writable() {
        lock.lock()
        guard !closed, let p = pending else {
            if writeArmed && !closed {
                writeArmed = false
                writeSource?.suspend()
            }
            lock.unlock()
            return
        }
        lock.unlock()
        let (offset, error) = writeSome(p.bytes, from: p.offset)
        lock.lock()
        if error == nil && offset < p.bytes.count {
            pending = (p.bytes, offset, p.completion)
            lock.unlock()
            return
        }
        pending = nil
        if writeArmed && !closed {
            writeArmed = false
            writeSource?.suspend()
        }
        lock.unlock()
        p.completion(error)
    }

    func close() {
        lock.lock()
        if closed {
            lock.unlock()
            return
        }
        closed = true
        let r = readSource
        let w = writeSource
        let p = pending
        pending = nil
        if r != nil && readPaused {
            readPaused = false
            r!.resume()
        }
        if w != nil && !writeArmed {
            writeArmed = true
            w!.resume()
        }
        let noSources = openSources == 0
        lock.unlock()
        r?.cancel()
        w?.cancel()
        if noSources {
            Sys.closeFD(fd)
        }
        p?.completion(TransportError("connection closed"))
        if r == nil {
            finish(nil)
        }
    }

    private func sourceCancelled() {
        lock.lock()
        openSources -= 1
        let last = openSources == 0
        lock.unlock()
        if last {
            Sys.closeFD(fd)
        }
    }
}

/// A listening socket that accepts on a Dispatch read source.
final class SocketListener: @unchecked Sendable {
    let fd: Int32
    let address: String
    let unixPath: String?
    private let queue = DispatchQueue(label: "vrpc.accept")
    private let lock = Lock()
    private var source: DispatchSourceRead?
    private var closed = false
    private var suspended = false
    private var backoff: Double = 0

    private init(fd: Int32, address: String, unixPath: String?) {
        self.fd = fd
        self.address = address
        self.unixPath = unixPath
    }

    /// Listens on TCP `host:port` (port 0 picks a free one; an empty host all interfaces).
    static func tcp(host: String, port: UInt16) throws -> SocketListener {
        let addresses = try Resolver.resolve(host.isEmpty ? nil : host, port: port, passive: true)
        var lastError: Error = TransportError("no address for \(host)")
        for a in addresses {
            let fd = socket(a.family, Sys.stream, 0)
            if fd < 0 {
                lastError = SocketError("socket")
                continue
            }
            Sys.setOption(fd, SOL_SOCKET, SO_REUSEADDR, 1)
            if a.family == AF_INET6 {
                // IPv4 too, on the wildcard address, whatever the system's
                // default: Go's net package sets it so.
                Sys.setOption(fd, Int32(IPPROTO_IPV6), IPV6_V6ONLY, 0)
            }
            let ok = a.withSockaddr { sa, len in bind(fd, sa, len) == 0 && listen(fd, 4096) == 0 }
            if !ok {
                lastError = SocketError("listen \(host):\(port)")
                Sys.closeFD(fd)
                continue
            }
            Sys.prepare(fd)
            return SocketListener(fd: fd, address: Sys.localAddress(fd), unixPath: nil)
        }
        throw lastError
    }

    /// Listens on a Unix-domain socket, first removing a stale socket file
    /// (but never a file that is not a socket).
    static func unix(path: String) throws -> SocketListener {
        var st = stat()
        if lstat(path, &st) == 0 {
            guard (st.st_mode & S_IFMT) == S_IFSOCK else {
                throw TransportError("refusing to remove non-socket file at \"\(path)\"")
            }
            unlink(path)
        }
        let fd = socket(AF_UNIX, Sys.stream, 0)
        guard fd >= 0 else {
            throw SocketError("socket")
        }
        var (addr, len) = try Sys.unixAddress(path)
        let ok = withUnsafePointer(to: &addr) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { bind(fd, $0, len) == 0 && listen(fd, 4096) == 0 }
        }
        guard ok else {
            let e = SocketError("listen unix \(path)")
            Sys.closeFD(fd)
            throw e
        }
        Sys.prepare(fd)
        return SocketListener(fd: fd, address: path, unixPath: path)
    }

    /// Accepts connections: each goes to `accepted` with its descriptor
    /// prepared. A failing accept is retried after a back-off of 5 ms doubling
    /// to 1 s (Go's BUG-12 fix), reported to `failed`.
    func start(keepAlive: Double, accepted: @escaping @Sendable (SocketChannel) -> Void,
               failed: @escaping @Sendable (Error, Double) -> Void) {
        let source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: queue)
        source.setEventHandler { [weak self] in
            self?.acceptAll(keepAlive: keepAlive, accepted: accepted, failed: failed)
        }
        source.setCancelHandler { [fd, unixPath] in
            Sys.closeFD(fd)
            if let unixPath {
                unlink(unixPath)
            }
        }
        lock.withLock { self.source = source }
        source.resume()
    }

    private func acceptAll(keepAlive: Double, accepted: @escaping @Sendable (SocketChannel) -> Void,
                           failed: @escaping @Sendable (Error, Double) -> Void) {
        while true {
            if lock.withLock({ closed }) {
                return
            }
            var storage = sockaddr_storage()
            var length = socklen_t(MemoryLayout<sockaddr_storage>.size)
            let cfd = withUnsafeMutablePointer(to: &storage) { p in
                p.withMemoryRebound(to: sockaddr.self, capacity: 1) { accept(fd, $0, &length) }
            }
            if cfd < 0 {
                let e = errno
                if e == EAGAIN || e == EWOULDBLOCK {
                    backoff = 0
                    return
                }
                if e == EINTR || e == ECONNABORTED {
                    continue
                }
                backoff = backoff == 0 ? 0.005 : min(1, backoff * 2)
                failed(SocketError("accept", e), backoff)
                lock.lock()
                if let s = source, !closed, !suspended {
                    s.suspend()
                    suspended = true
                    lock.unlock()
                    // The source is taken again under the lock rather than
                    // captured: Dispatch's sources are not Sendable on Linux.
                    queue.asyncAfter(deadline: .now() + backoff) { [weak self] in
                        guard let self else {
                            return
                        }
                        self.lock.withLock {
                            // close() resumes it itself, to cancel it.
                            if !self.closed && self.suspended, let s = self.source {
                                self.suspended = false
                                s.resume()
                            }
                        }
                    }
                } else {
                    lock.unlock()
                }
                return
            }
            backoff = 0
            Sys.prepare(cfd)
            let unix = unixPath != nil
            if !unix {
                Sys.tune(cfd, keepAlive: keepAlive)
            }
            let info = ConnectionInfo(transport: unix ? "unix" : "tcp", localAddress: address,
                                      remoteAddress: unix ? "@" : Sys.remoteAddress(cfd),
                                      peerCredentials: unix ? Sys.peerCredentials(cfd) : nil)
            accepted(SocketChannel(fd: cfd, info: info))
        }
    }

    func close() {
        lock.lock()
        if closed {
            lock.unlock()
            return
        }
        closed = true
        let s = source
        source = nil
        // A suspended source is resumed to be cancelled (its cancel handler
        // closes the descriptor) and released safely.
        if let s, suspended {
            suspended = false
            s.resume()
        }
        lock.unlock()
        if let s {
            s.cancel()
        } else {
            Sys.closeFD(fd)
            if let unixPath {
                unlink(unixPath)
            }
        }
    }
}

/// Name resolution and connecting.
enum Resolver {
    struct Address: Sendable {
        let family: Int32
        let bytes: [UInt8]

        func withSockaddr<T>(_ body: (UnsafePointer<sockaddr>, socklen_t) -> T) -> T {
            bytes.withUnsafeBytes { raw in
                body(raw.baseAddress!.assumingMemoryBound(to: sockaddr.self), socklen_t(bytes.count))
            }
        }
    }

    /// The addresses of `host` (nil for any, with `passive`), IPv4 first as Go
    /// prefers for "localhost".
    static func resolve(_ host: String?, port: UInt16, passive: Bool = false) throws -> [Address] {
        var hints = addrinfo()
        hints.ai_family = AF_UNSPEC
        hints.ai_socktype = Sys.stream
        if passive {
            hints.ai_flags = AI_PASSIVE
        }
        var result: UnsafeMutablePointer<addrinfo>?
        let rc = getaddrinfo(host, String(port), &hints, &result)
        guard rc == 0, let first = result else {
            throw TransportError("lookup \(host ?? ""): \(String(cString: gai_strerror(rc)))")
        }
        defer { freeaddrinfo(first) }
        var v4: [Address] = []
        var v6: [Address] = []
        var p: UnsafeMutablePointer<addrinfo>? = first
        while let ai = p {
            if let sa = ai.pointee.ai_addr {
                let bytes = Array(UnsafeRawBufferPointer(start: sa, count: Int(ai.pointee.ai_addrlen)))
                let a = Address(family: ai.pointee.ai_family, bytes: bytes)
                if a.family == AF_INET {
                    v4.append(a)
                } else if a.family == AF_INET6 {
                    v6.append(a)
                }
            }
            p = ai.pointee.ai_next
        }
        if passive && host == nil {
            // Any interface: one dual-stack IPv6 socket covers both where it exists.
            return v6.isEmpty ? v4 : v6 + v4
        }
        return v4 + v6
    }

    /// Connects to TCP `host:port`, trying each address until `timeout` passes.
    static func connectTCP(host: String, port: UInt16, timeout: Double, keepAlive: Double) async throws -> SocketChannel {
        let deadline = TimerQueue.now() &+ TimerQueue.nanoseconds(timeout)
        let addresses = try await withCheckedThrowingContinuation { (c: CheckedContinuation<[Address], Error>) in
            DispatchQueue.global().async {
                c.resume(with: Result { try resolve(host, port: port) })
            }
        }
        var lastError: Error = TransportError("dial tcp \(host):\(port): no address")
        for a in addresses {
            let now = TimerQueue.now()
            if timeout > 0 && now >= deadline {
                throw TransportError("dial tcp \(host):\(port): i/o timeout")
            }
            let left = timeout > 0 ? Double(deadline - now) / 1e9 : 0
            do {
                let fd = try await connect(a, timeout: left, what: "dial tcp \(host):\(port)")
                Sys.tune(fd, keepAlive: keepAlive)
                let info = ConnectionInfo(transport: "tcp", localAddress: Sys.localAddress(fd),
                                          remoteAddress: Sys.remoteAddress(fd))
                return SocketChannel(fd: fd, info: info)
            } catch {
                lastError = error
            }
        }
        throw lastError
    }

    /// Connects to the Unix-domain socket at `path`.
    static func connectUnix(path: String, timeout: Double) async throws -> SocketChannel {
        var (addr, len) = try Sys.unixAddress(path)
        let bytes = withUnsafeBytes(of: &addr) { Array($0.prefix(Int(len))) }
        let fd = try await connect(Address(family: AF_UNIX, bytes: bytes), timeout: timeout, what: "dial unix \(path)")
        let info = ConnectionInfo(transport: "unix", localAddress: "", remoteAddress: path,
                                  peerCredentials: Sys.peerCredentials(fd))
        return SocketChannel(fd: fd, info: info)
    }

    /// A non-blocking connect, waited for on a write source.
    private static func connect(_ a: Address, timeout: Double, what: String) async throws -> Int32 {
        let fd = socket(a.family, Sys.stream, 0)
        guard fd >= 0 else {
            throw SocketError("socket")
        }
        Sys.prepare(fd)
        let rc = a.withSockaddr { sa, len in
            #if canImport(Darwin)
            Darwin.connect(fd, sa, len)
            #elseif canImport(Glibc)
            Glibc.connect(fd, sa, len)
            #else
            Musl.connect(fd, sa, len)
            #endif
        }
        if rc == 0 {
            return fd
        }
        let e = errno
        // EAGAIN fails the dial, as in Go: Linux returns it for a Unix socket
        // whose listener's backlog is full, and the socket stays unconnected
        // (yet writable, and with no error, to a wait).
        guard e == EINPROGRESS || e == EINTR else {
            Sys.closeFD(fd)
            throw TransportError("\(what): connect: \(Sys.errorText(e))")
        }
        let waiter = ConnectWaiter(fd: fd)
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (c: CheckedContinuation<Int32, Error>) in
                waiter.wait(timeout: timeout, what: what, c)
            }
        } onCancel: {
            waiter.cancel()
        }
    }
}

/// Waits for a non-blocking connect to finish, time out, or be cancelled.
/// A cancel or a timeout that comes before `wait` is kept and ends the wait
/// as soon as it starts. The descriptor is closed (on failure) only once the
/// write source watching it is cancelled.
private final class ConnectWaiter: @unchecked Sendable {
    let fd: Int32
    private let lock = Lock()
    private var continuation: CheckedContinuation<Int32, Error>?
    private var source: DispatchSourceWrite?
    private var timer: TimerQueue.Timer?
    private var early: Error?
    private var finished = false
    private static let queue = DispatchQueue(label: "vrpc.connect")

    init(fd: Int32) {
        self.fd = fd
    }

    func wait(timeout: Double, what: String, _ c: CheckedContinuation<Int32, Error>) {
        let source = DispatchSource.makeWriteSource(fileDescriptor: fd, queue: ConnectWaiter.queue)
        let fd = self.fd
        source.setEventHandler { [self] in
            var err: Int32 = 0
            var len = socklen_t(MemoryLayout<Int32>.size)
            _ = getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len)
            if err == 0 {
                end(.success(fd))
            } else {
                end(.failure(TransportError("\(what): connect: \(Sys.errorText(err))")))
            }
        }
        let t = timeout > 0 ? Transport.timers.schedule(after: timeout) { [self] in
            end(.failure(TransportError("\(what): i/o timeout")))
        } : nil
        lock.lock()
        if let e = early {
            finished = true
            lock.unlock()
            Transport.timers.cancel(t)
            // A source must be resumed before it is released (libdispatch
            // traps otherwise); the descriptor closes once it is cancelled.
            source.setCancelHandler {
                Sys.closeFD(fd)
            }
            source.resume()
            source.cancel()
            c.resume(throwing: e)
            return
        }
        continuation = c
        self.source = source
        timer = t
        lock.unlock()
        source.resume()
    }

    func cancel() {
        end(.failure(CancellationError()))
    }

    private func end(_ result: Result<Int32, Error>) {
        lock.lock()
        guard let c = continuation else {
            if !finished, early == nil, case .failure(let e) = result {
                early = e
            }
            lock.unlock()
            return
        }
        continuation = nil
        finished = true
        let s = source
        source = nil
        let t = timer
        timer = nil
        lock.unlock()
        Transport.timers.cancel(t)
        if case .failure = result {
            let fd = self.fd
            if let s {
                s.setCancelHandler {
                    Sys.closeFD(fd)
                }
                s.cancel()
            } else {
                Sys.closeFD(fd)
            }
        } else {
            s?.cancel()
        }
        c.resume(with: result)
    }
}
