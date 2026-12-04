//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#endif

/// The WebSocket transport, Swift to Swift and against a hand-driven peer:
/// the opening handshake and its refusals, fragments, control frames, the
/// read limit, keepalive, codec negotiation.
final class WebSocketTests: XCTestCase {
    /// A blocking TCP socket driven by hand, with a read timeout.
    final class RawSocket {
        let fd: Int32
        var pending: [UInt8] = []

        init(port: UInt16) throws {
            fd = socket(AF_INET, Sys.stream, 0)
            var addr = sockaddr_in()
            addr.sin_family = sa_family_t(AF_INET)
            addr.sin_port = port.bigEndian
            addr.sin_addr.s_addr = inet_addr("127.0.0.1")
            let rc = withUnsafePointer(to: &addr) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    connect(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                }
            }
            if rc != 0 {
                close(fd)
                throw TestError("connect: \(errno)")
            }
            var tv = timeval(tv_sec: 3, tv_usec: 0)
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, socklen_t(MemoryLayout<timeval>.size))
            #if canImport(Darwin)
            var one: Int32 = 1
            setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, socklen_t(MemoryLayout<Int32>.size))
            #endif
        }

        deinit {
            close(fd)
        }

        func send(_ bytes: [UInt8]) {
            var off = 0
            while off < bytes.count {
                let n = bytes[off...].withUnsafeBytes { socketWrite(fd, $0) }
                if n <= 0 {
                    return
                }
                off += n
            }
        }

        func send(_ text: String) {
            send(Array(text.utf8))
        }

        /// Reads more bytes; false at the end of the stream or on timeout.
        func fill() -> Bool {
            var buf = [UInt8](repeating: 0, count: 65536)
            let n = buf.withUnsafeMutableBytes { read(fd, $0.baseAddress, $0.count) }
            if n <= 0 {
                return false
            }
            pending += buf[0..<n]
            return true
        }

        /// The response head, up to its blank line.
        func readHead() -> String {
            while true {
                if let end = HTTPHead.end(of: pending[...]) {
                    let head = String(decoding: pending[0..<end], as: UTF8.self)
                    pending.removeFirst(end)
                    return head
                }
                if !fill() {
                    return String(decoding: pending, as: UTF8.self)
                }
            }
        }

        /// Everything until the peer closes (or the timeout).
        func readAll() -> String {
            while fill() {}
            return String(decoding: pending, as: UTF8.self)
        }

        /// The next frame from the server (unmasked).
        func readFrame() -> (fin: Bool, opcode: UInt8, payload: [UInt8])? {
            while true {
                if pending.count >= 2 {
                    var length = Int(pending[1] & 0x7F)
                    var header = 2
                    if length == 126 {
                        header = 4
                    } else if length == 127 {
                        header = 10
                    }
                    if pending.count >= header {
                        if length == 126 {
                            length = Int(pending[2]) << 8 | Int(pending[3])
                        } else if length == 127 {
                            length = 0
                            for i in 0..<8 {
                                length = length << 8 | Int(pending[2 + i])
                            }
                        }
                        if pending.count >= header + length {
                            let f = (pending[0] & 0x80 != 0, pending[0] & 0x0F, Array(pending[header..<(header + length)]))
                            pending.removeFirst(header + length)
                            return f
                        }
                    }
                }
                if !fill() {
                    return nil
                }
            }
        }

        /// The next data frame, answering nothing.
        func readData() -> (opcode: UInt8, payload: [UInt8])? {
            while let f = readFrame() {
                if f.opcode == WebSocketFrame.text || f.opcode == WebSocketFrame.binary {
                    return (f.opcode, f.payload)
                }
            }
            return nil
        }
    }

    /// A client frame, masked.
    static func clientFrame(_ opcode: UInt8, _ payload: [UInt8], fin: Bool = true) -> [UInt8] {
        var out: [UInt8] = []
        let key: UInt32 = 0x1234_5678
        WebSocketFrame.appendHeader(&out, opcode: opcode, length: payload.count, mask: key)
        if !fin {
            out[0] &= 0x7F
        }
        let start = out.count
        out += payload
        WebSocketFrame.applyMask(&out, start..<out.count, key: key)
        return out
    }

    static func upgradeRequest(_ port: UInt16, path: String = "/rpc", protocols: String? = "vrpc.msgpack",
                               extra: [String] = [], version: String = "13",
                               key: String = "dGhlIHNhbXBsZSBub25jZQ==") -> String {
        var lines = [
            "GET \(path) HTTP/1.1",
            "Host: 127.0.0.1:\(port)",
            "Connection: keep-alive, Upgrade",
            "Upgrade: websocket",
            "Sec-WebSocket-Version: \(version)",
            "Sec-WebSocket-Key: \(key)",
        ]
        if let protocols {
            lines.append("Sec-WebSocket-Protocol: \(protocols)")
        }
        lines += extra
        return lines.joined(separator: "\r\n") + "\r\n\r\n"
    }

    func makeServer(_ configure: (inout ServerOptions) -> Void = { _ in }) throws -> VRPCServer {
        var options = ServerOptions()
        configure(&options)
        let server = VRPCServer(options: options)
        try server.addFunction("echo") { _, args in args }
        try server.addOutgoingStream("count") { _, args, out in
            let n = args.list?.value(at: 0).number?.int64Value ?? 0
            for i in 0..<n {
                try await out.send(.number(.long(i)))
            }
        }
        try server.addChat("upper") { _, _, input, out in
            for try await v in input {
                try await out.send(.string(StringValue((v.string ?? "").uppercased())))
            }
        }
        return server
    }

    static func port(_ address: String) -> UInt16 {
        let hostPort = address.dropFirst("ws://".count).split(separator: "/")[0]
        return UInt16(hostPort.split(separator: ":").last!)!
    }

    func roundTrip(_ codec: WireCodec) async throws {
        let server = try makeServer()
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        var options = ClientOptions()
        options.timeout = 5
        options.wireCodec = codec
        let client = try VRPCClient(address: address, options: options)
        defer {
            client.close()
            server.closeNow()
        }
        let value: Value = ["text": "a \"quoted\" line\nnext", "n": 42, "list": [1.5, true, .null], "bin": .string(StringValue(raw: [0, 1, 2, 255]))]
        let echoed = try await client.call("echo", value)
        if codec == .json {
            // JSON carries binary as "base64,…" text, read back as binary.
            XCTAssertEqual(echoed.map?["text"], "a \"quoted\" line\nnext")
            XCTAssertEqual(echoed.map?["n"], 42)
        } else {
            XCTAssertEqual(echoed, value)
        }
        // Big enough for 64-bit frame lengths.
        let big = Value.string(StringValue(String(repeating: "x", count: 70_000)))
        let bigEcho = try await client.call("echo", big)
        XCTAssertEqual(bigEcho, big)
        let stream = try await client.getStream("count", [10_000])
        var n: Int64 = 0
        for try await v in stream {
            XCTAssertEqual(v.number?.int64Value, n)
            n += 1
        }
        XCTAssertEqual(n, 10_000)
        let chat = try await client.chat("upper")
        try await chat.outgoing.send("abc")
        let first = try await chat.incoming.next()
        XCTAssertEqual(first, "ABC")
        try await chat.outgoing.finish()
        let end = try await chat.incoming.next()
        XCTAssertNil(end)
    }

    func testRoundTripMsgpack() async throws {
        try await roundTrip(.msgpack)
    }

    func testRoundTripJSON() async throws {
        try await roundTrip(.json)
    }

    func testHandshakeRefusals() async throws {
        let server = try makeServer { o in
            o.webSocketOrigins = ["*.example.com"]
        }
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        defer { server.closeNow() }
        let port = WebSocketTests.port(address)

        func exchange(_ request: String) throws -> String {
            let s = try RawSocket(port: port)
            s.send(request)
            return s.readHead() + s.readAll()
        }

        var r = try exchange(WebSocketTests.upgradeRequest(port, path: "/other"))
        XCTAssertTrue(r.hasPrefix("HTTP/1.1 404 Not Found\r\n"), r)
        XCTAssertTrue(r.hasSuffix("\r\n\r\n404 page not found\n"), r)

        r = try exchange("GET /rpc HTTP/1.1\r\nHost: x\r\nSec-WebSocket-Version: 13\r\n\r\n")
        XCTAssertTrue(r.hasPrefix("HTTP/1.1 426 Upgrade Required\r\n"), r)
        XCTAssertTrue(r.contains("WebSocket protocol violation: Connection header \"\" does not contain Upgrade\n"), r)

        r = try exchange(WebSocketTests.upgradeRequest(port, version: "12"))
        XCTAssertTrue(r.hasPrefix("HTTP/1.1 400 Bad Request\r\n"), r)
        XCTAssertTrue(r.contains("Sec-WebSocket-Version: 13\r\n"), r)
        XCTAssertTrue(r.contains("unsupported WebSocket protocol version (only 13 is supported): \"12\"\n"), r)

        r = try exchange(WebSocketTests.upgradeRequest(port, key: "c2hvcnQ="))
        XCTAssertTrue(r.contains("WebSocket protocol violation: invalid Sec-WebSocket-Key \"c2hvcnQ=\", must be a 16 byte base64 encoded string\n"), r)

        r = try exchange(WebSocketTests.upgradeRequest(port, extra: ["Origin: http://evil.test"]))
        XCTAssertTrue(r.hasPrefix("HTTP/1.1 403 Forbidden\r\n"), r)
        XCTAssertTrue(r.contains("request Origin \"http://evil.test\" is not authorized for Host \"127.0.0.1:\(port)\"\n"), r)

        // Same origin, and an origin the patterns allow.
        for origin in ["http://127.0.0.1:\(port)", "https://app.example.com"] {
            let s = try RawSocket(port: port)
            s.send(WebSocketTests.upgradeRequest(port, extra: ["Origin: \(origin)"]))
            let head = s.readHead()
            XCTAssertTrue(head.hasPrefix("HTTP/1.1 101 Switching Protocols\r\n"), head)
            XCTAssertTrue(head.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"), head)
            XCTAssertTrue(head.contains("Sec-WebSocket-Protocol: vrpc.msgpack\r\n"), head)
        }
    }

    func testSubprotocolSelection() async throws {
        let server = try makeServer()
        let address = try server.listen("ws://127.0.0.1:0/")
        defer { server.closeNow() }
        let port = WebSocketTests.port(address)
        // The server's preference (msgpack first), whatever the client's order.
        for (offered, chosen) in [("vrpc.json, vrpc.msgpack", "vrpc.msgpack"), ("vrpc.json", "vrpc.json"),
                                  ("other, vrpc.json", "vrpc.json")] {
            let s = try RawSocket(port: port)
            s.send(WebSocketTests.upgradeRequest(port, path: "/any/path", protocols: offered))
            let head = s.readHead()
            XCTAssertTrue(head.contains("Sec-WebSocket-Protocol: \(chosen)\r\n"), "\(offered): \(head)")
        }
        let s = try RawSocket(port: port)
        s.send(WebSocketTests.upgradeRequest(port, protocols: nil))
        let head = s.readHead()
        XCTAssertTrue(head.hasPrefix("HTTP/1.1 101"), head)
        XCTAssertFalse(head.contains("Sec-WebSocket-Protocol"), head)
    }

    func testCodecNotNegotiated() async throws {
        let server = try makeServer { o in
            o.wireCodecs = [.msgpack]
        }
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        var options = ClientOptions()
        options.timeout = 2
        options.wireCodec = .json
        let client = try VRPCClient(address: address, options: options)
        defer {
            client.close()
            server.closeNow()
        }
        do {
            _ = try await client.call("echo", 1)
            XCTFail("a codec the server does not enable cannot be used")
        } catch {
            XCTAssertTrue("\(error)".contains(
                "server did not negotiate wire codec \"vrpc.json\" (got subprotocol \"\"); it predates the codec negotiation or does not enable this codec"),
                "\(error)")
        }
    }

    /// A handshake envelope, as a client sends it.
    static func handshake() -> [UInt8] {
        var out: [UInt8] = []
        OutboundEnvelope.handshakeRequest(clientId: 7, token: "", auth: nil, WireDialect(.standard))
            .encode(into: &out, WireDialect(.standard))
        return out
    }

    func testFragmentsAndControlFrames() async throws {
        let server = try makeServer()
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        defer { server.closeNow() }
        let port = WebSocketTests.port(address)
        let s = try RawSocket(port: port)
        s.send(WebSocketTests.upgradeRequest(port))
        XCTAssertTrue(s.readHead().hasPrefix("HTTP/1.1 101"))

        // A ping is answered with its payload.
        s.send(WebSocketTests.clientFrame(WebSocketFrame.ping, [1, 2, 3]))
        let pong = s.readFrame()
        XCTAssertEqual(pong?.opcode, WebSocketFrame.pong)
        XCTAssertEqual(pong?.payload, [1, 2, 3])

        // The handshake in three fragments, a ping between two of them.
        let hs = WebSocketTests.handshake()
        let a = Array(hs[0..<3])
        let b = Array(hs[3..<7])
        let c = Array(hs[7...])
        s.send(WebSocketTests.clientFrame(WebSocketFrame.binary, a, fin: false)
            + WebSocketTests.clientFrame(WebSocketFrame.continuation, b, fin: false)
            + WebSocketTests.clientFrame(WebSocketFrame.ping, [9])
            + WebSocketTests.clientFrame(WebSocketFrame.continuation, c, fin: true))
        let answer = s.readFrame()
        XCTAssertEqual(answer?.opcode, WebSocketFrame.pong)
        guard let response = s.readData() else {
            return XCTFail("no handshake response")
        }
        XCTAssertEqual(response.opcode, WebSocketFrame.binary)
        let map = try Framing.decodePayload(response.payload, limits: .default)
        XCTAssertEqual(map["t"]?.number?.int64Value, Int64(MessageType.handshakeResponse.rawValue))

        // A close is echoed, and the server closes.
        s.send(WebSocketTests.clientFrame(WebSocketFrame.close, [0x03, 0xE8]))
        let closing = s.readFrame()
        XCTAssertEqual(closing?.opcode, WebSocketFrame.close)
        XCTAssertEqual(closing?.payload, [0x03, 0xE8])
        XCTAssertNil(s.readFrame())
    }

    func testProtocolViolationsClose() async throws {
        let server = try makeServer()
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        defer { server.closeNow() }
        let port = WebSocketTests.port(address)
        // An unmasked frame from a client, then a text frame on msgpack.
        let unmasked: [UInt8] = [0x82, 0x01, 0x00]
        let text = WebSocketTests.clientFrame(WebSocketFrame.text, Array("{}".utf8))
        for (bytes, code) in [(unmasked, UInt16(1002)), (text, UInt16(1000))] {
            let s = try RawSocket(port: port)
            s.send(WebSocketTests.upgradeRequest(port))
            XCTAssertTrue(s.readHead().hasPrefix("HTTP/1.1 101"))
            s.send(bytes)
            let f = s.readFrame()
            XCTAssertEqual(f?.opcode, WebSocketFrame.close)
            if let p = f?.payload, p.count >= 2 {
                XCTAssertEqual(UInt16(p[0]) << 8 | UInt16(p[1]), code)
            } else {
                XCTFail("no close status")
            }
            XCTAssertNil(s.readFrame())
        }
    }

    func testReadLimit() async throws {
        let server = try makeServer { o in
            o.maxFrameSize = 1024
        }
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        var options = ClientOptions()
        options.timeout = 2
        let client = try VRPCClient(address: address, options: options)
        defer {
            client.close()
            server.closeNow()
        }
        let small = try await client.call("echo", "fits")
        XCTAssertEqual(small, "fits")
        do {
            _ = try await client.call("echo", .string(StringValue(String(repeating: "y", count: 4096))))
            XCTFail("a message over the read limit drops the connection")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .unavailable, "\(e)")
        }
    }

    func testKeepAliveDropsSilentPeer() async throws {
        let server = try makeServer { o in
            o.keepAlive = 0.1
        }
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        defer { server.closeNow() }
        let port = WebSocketTests.port(address)
        let s = try RawSocket(port: port)
        s.send(WebSocketTests.upgradeRequest(port))
        XCTAssertTrue(s.readHead().hasPrefix("HTTP/1.1 101"))
        s.send(WebSocketTests.clientFrame(WebSocketFrame.binary, WebSocketTests.handshake()))
        XCTAssertNotNil(s.readData())
        let started = Date()
        var pings = 0
        // Pings come; unanswered, the second tick closes the connection.
        while let f = s.readFrame() {
            if f.opcode == WebSocketFrame.ping {
                pings += 1
            }
        }
        XCTAssertGreaterThanOrEqual(pings, 1)
        XCTAssertLessThan(Date().timeIntervalSince(started), 2)
    }

    func testClientRejectsBadAccept() async throws {
        // A server of our own that answers with a wrong accept key.
        let listener = try SocketListener.tcp(host: "127.0.0.1", port: 0)
        defer { listener.close() }
        listener.start(keepAlive: 0, accepted: { channel in
            channel.start(onRead: { _ in
                let response = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: wrong\r\nSec-WebSocket-Protocol: vrpc.msgpack\r\n\r\n"
                channel.write(Array(response.utf8)) { _ in }
            }, onClose: { _ in })
        }, failed: { _, _ in })
        var options = ClientOptions()
        options.timeout = 2
        let client = try VRPCClient(address: "ws://\(listener.address)/rpc", options: options)
        defer { client.close() }
        do {
            _ = try await client.call("echo", 1)
            XCTFail("a wrong accept key fails the dial")
        } catch {
            XCTAssertTrue("\(error)".contains("failed to WebSocket dial: WebSocket protocol violation: invalid Sec-WebSocket-Accept \"wrong\""),
                          "\(error)")
        }
    }

    func testGlobMatch() {
        XCTAssertEqual(globMatch("*", "anything.example"), true)
        XCTAssertEqual(globMatch("*", ""), true)
        XCTAssertEqual(globMatch("*.example.com", "app.example.com"), true)
        XCTAssertEqual(globMatch("*.example.com", "example.com"), false)
        XCTAssertEqual(globMatch("app?.example.com", "app1.example.com"), true)
        XCTAssertEqual(globMatch("[a-c]x", "bx"), true)
        XCTAssertEqual(globMatch("[^a-c]x", "bx"), false)
        XCTAssertEqual(globMatch("localhost:30[0-9][0-9]", "localhost:3042"), true)
        XCTAssertNil(globMatch("[", "x"))
        XCTAssertNil(globMatch("a\\", "a"))
    }

    func testBase64() {
        XCTAssertEqual(Base64.encode(Array("".utf8)), "")
        XCTAssertEqual(Base64.encode(Array("f".utf8)), "Zg==")
        XCTAssertEqual(Base64.encode(Array("fo".utf8)), "Zm8=")
        XCTAssertEqual(Base64.encode(Array("foobar".utf8)), "Zm9vYmFy")
        XCTAssertEqual(Base64.decode("Zm9vYmE="), Array("fooba".utf8))
        XCTAssertEqual(Base64.decode("Zg=="), Array("f".utf8))
        XCTAssertNil(Base64.decode("Zg="))
        XCTAssertNil(Base64.decode("Z=g="))
        XCTAssertNil(Base64.decode("Zm9v!mE="))
        XCTAssertEqual(WebSocketFrame.acceptKey("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    }
}
