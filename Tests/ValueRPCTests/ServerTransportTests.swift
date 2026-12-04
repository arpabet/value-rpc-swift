//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The same scenarios over each transport this port has: in-process
/// (`mem://`), TCP and Unix-domain sockets, with a Unix peer's credentials
/// and the connect authorizer. Go's `valueserver/transport_mem_test.go`,
/// `transport_conn_test.go` and `transport_test.go`.
///
/// Go reaches some of these transports through its transport seam
/// (`NewServerWithListener` / `NewClientWithDialer` over `NewStreamListener`
/// / `NewStreamDialer`): the scenarios that use it only to reach a transport
/// run through addresses here. The seam itself (`NewSingleConnListener` /
/// `NewSingleConnDialer`) is `VRPCListener` / `VRPCDialer`, with a connected
/// socket for Go's `net.Conn`. WebSocket has tests of its own; TLS and QUIC
/// are not ported yet.
final class ServerTransportTests: XCTestCase {
    typealias Box<T> = ServerSessionTests.Box<T>

    struct Denied: Error, CustomStringConvertible {
        let description: String
    }

    /// A server, closed at the end of the test.
    func makeServer() -> VRPCServer {
        let server = VRPCServer()
        addTeardownBlock { server.closeNow() }
        return server
    }

    /// A client of `address` with a 5 s timeout (Go's `SetTimeout(5000)`),
    /// closed at the end of the test.
    func client(_ address: VRPCAddress, timeout: Double = 5) -> VRPCClient {
        var options = ClientOptions()
        options.timeout = timeout
        let c = VRPCClient(address: address, options: options)
        addTeardownBlock { c.close() }
        return c
    }

    func client(_ address: String, timeout: Double = 5) throws -> VRPCClient {
        client(try VRPCAddress(parsing: address), timeout: timeout)
    }

    /// A short, unique Unix socket path (`sun_path` is 104 bytes on macOS),
    /// removed at the end of the test.
    func socketPath() -> String {
        let path = (NSTemporaryDirectory() as NSString).appendingPathComponent("vrpc-\(UUID().uuidString.prefix(8)).sock")
        addTeardownBlock { unlink(path) }
        return path
    }

    /// An echo of the first argument after `prefix`, which also notes the
    /// transport its call came on.
    func addEcho(_ server: VRPCServer, prefix: String, transport: Box<String?>? = nil) throws {
        try server.addFunction("echo", args: .list(.string), result: .string) { ctx, args in
            transport?.set(ctx.connection.transport)
            return .string(StringValue(prefix + (args.list?.value(at: 0).string ?? "")))
        }
    }

    func addPing(_ server: VRPCServer) throws {
        try server.addFunction("ping", args: .void, result: .string) { _, _ in "pong" }
    }

    // MARK: - transport_mem_test.go

    /// TestMem_RoundTrip: an in-process server and client. Go's
    /// `NewMemServer(name)` / `NewMemClient(name)` are the typed address
    /// `VRPCAddress.mem(name:)` here.
    func testMemRoundTrip() async throws {
        let name = "mem-roundtrip-" + UUID().uuidString
        let server = makeServer()
        try addEcho(server, prefix: "m:")
        _ = try server.listen(.mem(name: name))

        let c = client(.mem(name: name))
        try await c.connect()
        let res = try await c.call("echo", ["hi"])
        XCTAssertEqual(res.string, "m:hi")
    }

    /// TestMem_SchemeViaNewServer: the `mem://` scheme through the plain
    /// address strings, the path that later swaps the address for a socket's
    /// with no other change.
    func testMemSchemeViaAddress() async throws {
        let address = "mem://mem-scheme-" + UUID().uuidString
        let server = makeServer()
        try addPing(server)
        let bound = try server.listen(address)
        XCTAssertEqual(bound, address, "the address listen returns")

        let c = try client(address)
        try await c.connect()
        let res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong")
    }

    /// TestMem_DuplicateNameRejected: a mem name is served once.
    func testMemDuplicateNameRejected() throws {
        let address = "mem://mem-dup-" + UUID().uuidString
        let first = makeServer()
        _ = try first.listen(address)
        let second = makeServer()
        XCTAssertThrowsError(try second.listen(address), "expected a duplicate mem name to be rejected")
    }

    /// TestMem_DialUnregistered: dialing a mem name nobody listens on fails.
    func testMemDialUnregistered() async throws {
        let c = try client("mem://mem-does-not-exist-" + UUID().uuidString)
        do {
            try await c.connect()
            XCTFail("expected dialing an unregistered mem name to fail")
        } catch {
            // refused, as expected
        }
    }

    // MARK: - transport_conn_test.go

    /// A TCP connection made out of band: a listener of the test's own
    /// accepts the connection the test dials, and is gone again. Go's
    /// `outOfBandPair`.
    static func outOfBandPair() throws -> (server: Int32, client: Int32) {
        let l = socket(AF_INET, Sys.stream, 0)
        guard l >= 0 else {
            throw SocketError("socket")
        }
        defer { Sys.closeFD(l) }
        var addr = sockaddr_in()
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_addr.s_addr = inet_addr("127.0.0.1")
        #if canImport(Darwin)
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        #endif
        var size = socklen_t(MemoryLayout<sockaddr_in>.size)
        let listening = withUnsafeMutablePointer(to: &addr) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
                socketBind(l, sa, size) == 0 && listen(l, 1) == 0 && getsockname(l, sa, &size) == 0
            }
        }
        guard listening else {
            throw SocketError("listen")
        }
        let c = socket(AF_INET, Sys.stream, 0)
        guard c >= 0 else {
            throw SocketError("socket")
        }
        let connected = withUnsafePointer(to: &addr) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { connect(c, $0, size) == 0 }
        }
        guard connected else {
            Sys.closeFD(c)
            throw SocketError("connect")
        }
        let s = accept(l, nil, nil)
        guard s >= 0 else {
            Sys.closeFD(c)
            throw SocketError("accept")
        }
        return (s, c)
    }

    /// TestSeam_SingleConn_RoundTrip: a connection made out of band (by an
    /// obfuscation layer, a rendezvous broker) carries a full RPC, value-rpc
    /// dialing and accepting nothing itself. Go hands a `net.Conn` to
    /// `NewSingleConnListener` / `NewSingleConnDialer`; here the connected
    /// sockets go to `VRPCListener.single(socket:)` /
    /// `VRPCDialer.single(socket:)`. Once that connection drops, a reconnect
    /// has nothing to dial: Go's `ErrConnConsumed`.
    func testSingleConnSeamRoundTrip() async throws {
        let (serverSocket, clientSocket) = try ServerTransportTests.outOfBandPair()
        let transport = Box<String?>(nil)
        let server = makeServer()
        try addEcho(server, prefix: "t:", transport: transport)
        try server.serve(VRPCListener.single(socket: serverSocket))

        var options = ClientOptions()
        options.timeout = 5
        let c = VRPCClient(dialer: try .single(socket: clientSocket), options: options)
        addTeardownBlock { c.close() }
        try await c.connect()
        let res = try await c.call("echo", ["hi"])
        XCTAssertEqual(res.string, "t:hi")
        XCTAssertEqual(transport.get, "tcp", "the transport the call came on")

        // A call that goes out before the client sees the drop fails as
        // in flight ("connection lost during reconnect"); once it has seen
        // it, a call needs a new connection, and there is none to dial.
        server.closeNow()
        var last: Error?
        for _ in 0..<100 {
            do {
                _ = try await c.call("echo", ["again"])
                return XCTFail("a call after the one connection dropped succeeded")
            } catch {
                last = error
                if "\(error)".contains("connection already consumed") {
                    break
                }
                XCTAssertEqual(error as? VRPCError, VRPCError.connectionLost, "\(error)")
            }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual("\(last.map { "\($0)" } ?? "none")", TransportError.connectionConsumed.description)
    }

    /// The same over a Unix-domain socket pair, with the peer's credentials;
    /// what is not a connected stream socket is refused and left alone.
    func testSingleConnSeamUnixPairAndRefusals() async throws {
        var pair: [Int32] = [0, 0]
        XCTAssertEqual(socketpair(AF_UNIX, Sys.stream, 0, &pair), 0)
        let seen = Box<ConnectionInfo?>(nil)
        let server = makeServer()
        try server.addFunction("who", args: .void, result: .string) { ctx, _ in
            seen.set(ctx.connection)
            return "me"
        }
        try server.serve(VRPCListener.single(socket: pair[0]))
        let c = VRPCClient(dialer: try .single(socket: pair[1]))
        addTeardownBlock { c.close() }
        let res = try await c.call("who")
        XCTAssertEqual(res.string, "me")
        XCTAssertEqual(seen.get?.transport, "unix")
        XCTAssertEqual(seen.get?.peerCredentials?.uid, getuid())
        XCTAssertEqual(seen.get?.peerCredentials?.pid, getpid())

        var pipeEnds: [Int32] = [0, 0]
        XCTAssertEqual(pipe(&pipeEnds), 0)
        defer {
            Sys.closeFD(pipeEnds[0])
            Sys.closeFD(pipeEnds[1])
        }
        XCTAssertThrowsError(try VRPCDialer.single(socket: pipeEnds[0])) { error in
            XCTAssertTrue("\(error)".contains("socket operation on non-socket"), "\(error)")
        }
        XCTAssertNotEqual(fcntl(pipeEnds[0], F_GETFD), -1, "a refused descriptor was closed")
        XCTAssertEqual(fcntl(pipeEnds[0], F_GETFL) & O_NONBLOCK, 0, "a refused descriptor was changed")

        let loose = socket(AF_INET, Sys.stream, 0)
        defer { Sys.closeFD(loose) }
        XCTAssertThrowsError(try VRPCListener.single(socket: loose)) { error in
            XCTAssertTrue("\(error)".contains("not connected"), "\(error)")
        }
        #if canImport(Glibc)
        let datagram = socket(AF_INET, Int32(SOCK_DGRAM.rawValue), 0)
        #else
        let datagram = socket(AF_INET, SOCK_DGRAM, 0)
        #endif
        defer { Sys.closeFD(datagram) }
        XCTAssertThrowsError(try VRPCDialer.single(socket: datagram)) { error in
            XCTAssertTrue("\(error)".contains("not a stream socket"), "\(error)")
        }
        XCTAssertThrowsError(try VRPCDialer.single(socket: -1))
    }

    // MARK: - transport_test.go

    /// TestSeam_NewServerWithListener_TCP, adapted: a full RPC over TCP. Go
    /// builds the TCP listener and dialer itself and hands them to
    /// `NewServerWithListener` / `NewClientWithDialer`, which have no public
    /// counterpart in Swift: the server listens on an address and the client
    /// dials the address it returns.
    func testTCPRoundTrip() async throws {
        let transport = Box<String?>(nil)
        let server = makeServer()
        try addEcho(server, prefix: "t:", transport: transport)
        let address = try server.listen(.tcp(host: "127.0.0.1", port: 0))

        let c = try client(address)
        try await c.connect()
        let res = try await c.call("echo", ["hi"])
        XCTAssertEqual(res.string, "t:hi")
        XCTAssertEqual(transport.get, "tcp", "the transport the call came on")
    }

    /// TestSeam_UnixSocketTransport, adapted: the same stream transport,
    /// pointed at a Unix socket, carries a full RPC. Go points its generic
    /// stream listener and dialer at the "unix" network; Swift has no public
    /// counterpart, so the server and the client take the socket's address.
    func testUnixSocketRoundTrip() async throws {
        let sock = socketPath()
        let transport = Box<String?>(nil)
        let server = makeServer()
        try addEcho(server, prefix: "u:", transport: transport)
        _ = try server.listen(.unix(path: sock))

        let c = client(.unix(path: sock))
        try await c.connect()
        let res = try await c.call("echo", ["hi"])
        XCTAssertEqual(res.string, "u:hi")
        XCTAssertEqual(transport.get, "unix", "the transport the call came on")
    }

    /// TestUnixScheme_RoundTrip: a `unix://` address through the plain
    /// address strings.
    func testUnixSchemeRoundTrip() async throws {
        let sock = socketPath()
        let server = makeServer()
        try addEcho(server, prefix: "")
        let bound = try server.listen("unix://" + sock)
        XCTAssertEqual(bound, "unix://" + sock, "the address listen returns, to dial")

        let c = try client(bound)
        try await c.connect()
        let res = try await c.call("echo", ["scheme"])
        XCTAssertEqual(res.string, "scheme")
    }

    /// TestNewUnixServerClient_RoundTrip, adapted: Go's convenience
    /// constructors `NewUnixServer(path)` / `NewUnixClient(path)` are the
    /// typed address `VRPCAddress.unix(path:)` here.
    func testUnixPathRoundTrip() async throws {
        let sock = socketPath()
        let server = makeServer()
        try addPing(server)
        _ = try server.listen(.unix(path: sock))

        let c = client(.unix(path: sock))
        try await c.connect()
        let res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong")
    }

    /// TestPeerCredOverUnix: a Unix connection shows the connect authorizer
    /// its peer's credentials, those of this process.
    func testPeerCredentialsOverUnix() async throws {
        let sock = socketPath()
        let server = makeServer()
        let seen = Box<PeerCredentials?>(nil)
        server.setConnectAuthorizer { info in
            guard let cred = info.peerCredentials else {
                throw Denied(description: "no peer credentials available")
            }
            if seen.get == nil {
                seen.set(cred)
            }
        }
        try addPing(server)
        _ = try server.listen(.unix(path: sock))

        let c = client(.unix(path: sock))
        try await c.connect()
        _ = try await c.call("ping")
        let observed = await ServerSessionTests.eventually(within: 3) { seen.get != nil }
        XCTAssertTrue(observed, "connect authorizer never observed the connection")
        XCTAssertEqual(seen.get?.uid, UInt32(getuid()), "peer UID")
    }

    /// TestConnectAuthorizerRejects: an authorizer that refuses a connection
    /// closes it, so calls fail.
    func testConnectAuthorizerRejects() async throws {
        let sock = socketPath()
        let server = makeServer()
        server.setConnectAuthorizer { _ in
            throw Denied(description: "denied")
        }
        try addPing(server)
        _ = try server.listen(.unix(path: sock))

        let c = client(.unix(path: sock), timeout: 1)
        try? await c.connect() // the dial may succeed; the server closes after refusing
        do {
            let v = try await c.call("ping")
            XCTFail("expected the call to fail when the authorizer rejects the connection, got \(v)")
        } catch {
            // refused, as expected
        }
    }

    // MARK: - addresses

    /// A server listening on all interfaces has one dual-stack socket, which
    /// sees an IPv4 peer as `::ffff:127.0.0.1`: the connect authorizer and the
    /// handlers are shown `127.0.0.1:52592`, as Go shows them. An IPv6 peer
    /// stays IPv6.
    func testAllInterfacesShowsPeersAsGoDoes() async throws {
        let authorized = Box<String?>(nil)
        let server = makeServer()
        server.setConnectAuthorizer { info in
            authorized.set(info.remoteAddress)
        }
        try server.addFunction("where", args: .void, result: .string) { ctx, _ in
            .string(StringValue(ctx.connection.remoteAddress))
        }
        let bound = try server.listen(.tcp(host: "", port: 0))
        guard case .tcp(_, let port) = try VRPCAddress(parsing: bound) else {
            return XCTFail("listen returned \(bound)")
        }

        let v4 = try await client(.tcp(host: "127.0.0.1", port: port)).call("where").string ?? ""
        XCTAssertTrue(v4.hasPrefix("127.0.0.1:") && UInt16(v4.dropFirst(10)) != nil, v4)
        let observed = await ServerSessionTests.eventually(within: 3) { authorized.get == v4 }
        XCTAssertTrue(observed, "the connect authorizer saw \(authorized.get ?? "nothing"), the handler \(v4)")

        // No IPv6 at all (the listener then is IPv4) or none on the loopback,
        // as in some containers: nothing more to see.
        guard bound.hasPrefix("[::]:") && Self.ipv6LoopbackWorks() else {
            return
        }
        let v6 = try await client(.tcp(host: "::1", port: port)).call("where").string ?? ""
        XCTAssertTrue(v6.hasPrefix("[::1]:") && UInt16(v6.dropFirst(6)) != nil, v6)
    }

    /// Addresses as Go's net package writes them. The expected texts are
    /// Go's own (`net.TCPAddr.String`, Go 1.25): IPv4 mapped into IPv6 is
    /// IPv4; IPv6 is RFC 5952, with no dotted tail, unlike inet_ntop(3) for
    /// `::1.2.3.4`; a zone follows "%".
    func testAddressTextAsGoWritesIt() {
        let cases: [(ip: String, zone: String, port: UInt16, go: String)] = [
            ("127.0.0.1", "", 52592, "127.0.0.1:52592"),
            ("0.0.0.0", "", 0, "0.0.0.0:0"),
            ("255.255.255.255", "", 65535, "255.255.255.255:65535"),
            ("::ffff:127.0.0.1", "", 52592, "127.0.0.1:52592"),
            ("::ffff:10.1.255.0", "", 80, "10.1.255.0:80"),
            ("::ffff:0.0.0.0", "", 1, "0.0.0.0:1"),
            ("::", "", 8080, "[::]:8080"),
            ("::1", "", 443, "[::1]:443"),
            ("2001:db8::1", "", 9000, "[2001:db8::1]:9000"),
            ("2001:db8:0:1:1:1:1:1", "", 9000, "[2001:db8:0:1:1:1:1:1]:9000"),
            ("1:0:0:1:0:0:0:1", "", 1, "[1:0:0:1::1]:1"),
            ("1:0:0:2:0:0:3:4", "", 1, "[1::2:0:0:3:4]:1"),
            ("1::", "", 1, "[1::]:1"),
            ("::ffff", "", 1, "[::ffff]:1"),
            ("::1.2.3.4", "", 1, "[::102:304]:1"),
            ("::ffff:0:1.2.3.4", "", 1, "[::ffff:0:102:304]:1"),
            ("64:ff9b::192.0.2.33", "", 1, "[64:ff9b::c000:221]:1"),
            ("FFFF:FFFF:FFFF:FFFF:FFFF:FFFF:FFFF:FFFF", "", 1, "[ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]:1"),
            ("fe80::1", "lo0", 52592, "[fe80::1%lo0]:52592"),
            ("fe80::abcd:ef01:2345:6789", "4000000", 7, "[fe80::abcd:ef01:2345:6789%4000000]:7"),
        ]
        for c in cases {
            XCTAssertEqual(Sys.hostPort(ip: Self.ipBytes(c.ip), zone: c.zone, port: c.port), c.go, c.ip)
        }
    }

    /// The socket addresses the kernel gives, written: a dual-stack socket's
    /// IPv4 peer is IPv4; a link-local peer's scope is its interface's name,
    /// or the index when no interface has it.
    func testSocketAddressText() {
        #if canImport(Darwin)
        let loopback = "lo0"
        #else
        let loopback = "lo"
        #endif
        let index = if_nametoindex(loopback)
        XCTAssertNotEqual(index, 0, "no interface \(loopback)")
        XCTAssertEqual(Self.describe(ipv4: "127.0.0.1", port: 52592), "127.0.0.1:52592")
        XCTAssertEqual(Self.describe(ipv6: "::ffff:127.0.0.1", port: 52592), "127.0.0.1:52592")
        XCTAssertEqual(Self.describe(ipv6: "::1", port: 443), "[::1]:443")
        XCTAssertEqual(Self.describe(ipv6: "fe80::1", port: 52592, scope: index), "[fe80::1%\(loopback)]:52592")
        XCTAssertEqual(Self.describe(ipv6: "fe80::1", port: 7, scope: 4_000_000), "[fe80::1%4000000]:7")
    }

    /// The 4 or 16 bytes of an IP address's text.
    static func ipBytes(_ text: String) -> [UInt8] {
        var v6 = [UInt8](repeating: 0, count: 16)
        if inet_pton(AF_INET6, text, &v6) == 1 {
            return v6
        }
        var v4 = [UInt8](repeating: 0, count: 4)
        XCTAssertEqual(inet_pton(AF_INET, text, &v4), 1, "not an IP address: \(text)")
        return v4
    }

    static func describe(ipv4: String, port: UInt16) -> String {
        var sin = sockaddr_in()
        sin.sin_family = sa_family_t(AF_INET)
        sin.sin_port = port.bigEndian
        XCTAssertEqual(inet_pton(AF_INET, ipv4, &sin.sin_addr), 1, ipv4)
        return withUnsafePointer(to: &sin) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Sys.describe($0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
    }

    static func describe(ipv6: String, port: UInt16, scope: UInt32 = 0) -> String {
        var sin6 = sockaddr_in6()
        sin6.sin6_family = sa_family_t(AF_INET6)
        sin6.sin6_port = port.bigEndian
        sin6.sin6_scope_id = scope
        XCTAssertEqual(inet_pton(AF_INET6, ipv6, &sin6.sin6_addr), 1, ipv6)
        return withUnsafePointer(to: &sin6) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Sys.describe($0, socklen_t(MemoryLayout<sockaddr_in6>.size))
            }
        }
    }

    /// Whether `::1` can be bound here: a container may have no IPv6.
    static func ipv6LoopbackWorks() -> Bool {
        let fd = socket(AF_INET6, Sys.stream, 0)
        guard fd >= 0 else {
            return false
        }
        defer { Sys.closeFD(fd) }
        var sin6 = sockaddr_in6()
        sin6.sin6_family = sa_family_t(AF_INET6)
        guard inet_pton(AF_INET6, "::1", &sin6.sin6_addr) == 1 else {
            return false
        }
        return withUnsafePointer(to: &sin6) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                socketBind(fd, $0, socklen_t(MemoryLayout<sockaddr_in6>.size)) == 0
            }
        }
    }
}

/// `bind(2)`: inside an `XCTestCase` the bare name is NSObject's method.
func socketBind(_ fd: Int32, _ address: UnsafePointer<sockaddr>, _ length: socklen_t) -> Int32 {
    #if canImport(Darwin)
    return Darwin.bind(fd, address, length)
    #elseif canImport(Glibc)
    return Glibc.bind(fd, address, length)
    #else
    return Musl.bind(fd, address, length)
    #endif
}

/// Writes to a socket of a test's own, as `write(2)` but without SIGPIPE when
/// the peer has closed it (which kills the test process): Darwin's sockets
/// here have `SO_NOSIGPIPE`, Linux has no such option and takes the flag with
/// each write.
func socketWrite(_ fd: Int32, _ bytes: UnsafeRawBufferPointer) -> Int {
    #if canImport(Darwin)
    return Darwin.write(fd, bytes.baseAddress, bytes.count)
    #elseif canImport(Glibc)
    return Glibc.send(fd, bytes.baseAddress, bytes.count, Int32(MSG_NOSIGNAL))
    #else
    return Musl.send(fd, bytes.baseAddress, bytes.count, Int32(MSG_NOSIGNAL))
    #endif
}
