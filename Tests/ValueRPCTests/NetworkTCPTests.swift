//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Network)
import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The client's TCP on Network.framework, the dialer of iOS, tvOS, watchOS
/// and visionOS (S6), run here on macOS against the server's POSIX listener.
/// An `NWConnection` is not a socket: it receives in chunks of its own,
/// completes writes later and reports the end of a connection as a state. So
/// this takes it through large frames, flow control, many calls at once,
/// reconnects, a server that goes away, and the words of its failures. Go's
/// matrix over it is in `MatrixTests`, the Go server's scenarios in
/// `ClientGoNetworkTCPTests` and `ClientGoNetworkWebSocketTests`.
final class NetworkTCPTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    private func serve(_ register: (VRPCServer) throws -> Void = { _ in }) throws -> (VRPCServer, String) {
        try h.serve(over: .tcp) { s in
            try s.addFunction("echo") { _, args in args }
            try s.addOutgoingStream("count") { _, args, out in
                for i in 0..<(args.int64 ?? 0) {
                    try await out.send(Value(i))
                }
            }
            try s.addChat("echo.chat") { _, _, input, out in
                for try await v in input {
                    try await out.send(v)
                }
            }
            try register(s)
        }
    }

    private func client(_ address: String, _ configure: (inout ClientOptions) -> Void = { _ in }) throws -> VRPCClient {
        try h.client(address, tcp: .network) { o in
            o.timeout = 20
            configure(&o)
        }
    }

    /// `n` bytes that differ from one place to the next.
    private func blob(_ n: Int, seed: UInt64) -> Value {
        var state = seed | 1
        var bytes = [UInt8](repeating: 0, count: n)
        bytes.withUnsafeMutableBufferPointer { b in
            for i in 0..<b.count {
                state = state &* 6364136223846793005 &+ 1442695040888963407
                b[i] = UInt8(truncatingIfNeeded: state >> 33)
            }
        }
        return .string(StringValue(raw: bytes))
    }

    private static let settings = DialSettings(dialect: WireDialect(.standard), capacity: 64, writeTimeout: 10,
                                               maxFrameSize: Framing.defaultMaxFrameSize, keepAlive: 15,
                                               wireCodec: .msgpack)

    func testTheConnectionIsAnNWConnection() async throws {
        let (_, address) = try serve()
        let framed = try await AddressDialer(address: VRPCAddress(parsing: address), tcp: .network)
            .dial(timeout: 5, Self.settings)
        defer { framed.close() }
        XCTAssertTrue((framed as? FramedConnection)?.channel is NWChannel, "\(framed)")
        XCTAssertEqual(framed.info.transport, "tcp")
        XCTAssertTrue(framed.info.remoteAddress.hasSuffix(address.split(separator: ":").last.map { ":" + $0 } ?? "?"),
                      framed.info.remoteAddress)
        XCTAssertFalse(framed.info.localAddress.isEmpty)

        let s = h.server()
        let ws = try s.listen("ws://127.0.0.1:0/rpc")
        let conn = try await AddressDialer(address: VRPCAddress(parsing: ws), tcp: .network).dial(timeout: 5, Self.settings)
        defer { conn.close() }
        XCTAssertTrue((conn as? WebSocketConnection)?.channel is NWChannel, "\(conn)")

        // And a socket by default on macOS.
        let posix = try await AddressDialer(address: VRPCAddress(parsing: address)).dial(timeout: 5, Self.settings)
        defer { posix.close() }
        XCTAssertFalse((posix as? FramedConnection)?.channel is NWChannel)
    }

    func testLargeMessages() async throws {
        let (_, address) = try serve()
        let c = try client(address)
        for (i, size) in [1, 64 * 1024, 1 << 20, 4 << 20, 12 << 20].enumerated() {
            let value = blob(size, seed: UInt64(i + 1))
            let back = try await c.call("echo", value)
            XCTAssertEqual(back, value, "\(size) bytes")
        }
    }

    func testFlowControlWithASlowReader() async throws {
        let (_, address) = try serve()
        let c = try client(address) { $0.streamWindow = 16 }
        let n: Int64 = 20_000
        let stream = try await c.getStream("count", Value(n))
        let got = try await h.within(30, "the stream") { () -> Int64 in
            var next: Int64 = 0
            for try await v in stream {
                XCTAssertEqual(v.int64, next)
                if v.int64 != next {
                    break
                }
                next += 1
                // Slow at first, so the window fills and the sender waits.
                if next < 100 {
                    try await Task.sleep(nanoseconds: 1_000_000)
                }
            }
            return next
        }
        XCTAssertEqual(got, n)
    }

    func testLargeValuesBothWaysAtOnce() async throws {
        let (_, address) = try serve()
        let c = try client(address) { $0.streamWindow = 4 }
        let chat = try await c.chat("echo.chat")
        let values = (0..<64).map { blob(256 * 1024, seed: UInt64(100 + $0)) }
        let sender = Task {
            for v in values {
                try await chat.outgoing.send(v)
            }
            try await chat.outgoing.finish()
        }
        let got = try await h.within(30, "the echoes") { () -> Int in
            var i = 0
            for try await v in chat.incoming {
                XCTAssertEqual(v, values[i], "value \(i)")
                i += 1
            }
            return i
        }
        try await sender.value
        XCTAssertEqual(got, values.count)
    }

    func testManyCallsAtOnce() async throws {
        let (_, address) = try serve()
        let c = try client(address)
        let n = 2_000
        let wrong = try await h.within(30, "\(n) calls") {
            try await withThrowingTaskGroup(of: Int.self) { g in
                for i in 0..<n {
                    g.addTask {
                        try await c.call("echo", Value(Int64(i))).int64 == Int64(i) ? 0 : 1
                    }
                }
                return try await g.reduce(0, +)
            }
        }
        XCTAssertEqual(wrong, 0)
        XCTAssertEqual(c.initiator.inFlight, 0)
    }

    func testAReconnectResumesTheSession() async throws {
        let (server, address) = try serve()
        let c = try client(address)
        for i in 0..<5 {
            let back = try await c.call("echo", Value(Int64(i)))
            XCTAssertEqual(back.int64, Int64(i))
            try await c.reconnect()
        }
        let after = try await c.call("echo", "after")
        XCTAssertEqual(after.string, "after")
        XCTAssertEqual(c.reconnects, 5)
        try await h.waitFor("one session") { server.sessionCount == 1 }
    }

    func testAServerThatGoesAway() async throws {
        let (server, address) = try serve()
        let c = try client(address)
        let stream = try await c.getStream("count", 1_000_000)
        _ = try await stream.next()
        server.closeNow()
        let started = Date()
        do {
            try await h.within(5, "the stream to end") {
                while try await stream.next() != nil {}
            }
            XCTFail("the stream ended as if complete")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .unavailable, "\(e)")
        }
        XCTAssertLessThan(Date().timeIntervalSince(started), 3)
        // Nothing listens there now: the next call is refused, not left waiting.
        do {
            _ = try await h.within(5, "the call") { try await c.call("echo", 1) }
            XCTFail("expected a refused dial")
        } catch {
            XCTAssertTrue("\(error)".contains("connection refused"), "\(error)")
        }
    }

    func testFailuresReadAsASocketsDo() async throws {
        let s = VRPCServer()
        let address = try s.listen("127.0.0.1:0")
        await s.close()
        var texts: [String] = []
        for dialing in [TCPDialing.posix, .network] {
            let c = try h.client(address, tcp: dialing)
            do {
                _ = try await c.call("echo", 1)
                XCTFail("expected a refused dial")
            } catch {
                texts.append("\(error)")
            }
        }
        XCTAssertEqual(texts.count, 2)
        XCTAssertEqual(texts.first, "dial tcp \(address): connect: connection refused")
        XCTAssertEqual(texts.first, texts.last)
    }

    func testTheHandshakeTimesOut() async throws {
        let c = try h.client(try h.silentListener(), tcp: .network) {
            $0.dialTimeout = 0.6
            $0.timeout = 0.1
        }
        let started = Date()
        let e = await h.expectError(.deadlineExceeded, "handshake: i/o timeout") {
            try await c.call("x")
        }
        XCTAssertNotNil(e)
        XCTAssertGreaterThan(Date().timeIntervalSince(started), 0.5)
    }

    func testIPv6() async throws {
        let s = h.server()
        try s.addFunction("echo") { _, args in args }
        let address: String
        do {
            address = try s.listen("[::1]:0")
        } catch {
            throw XCTSkip("no IPv6 loopback: \(error)")
        }
        let c = try client(address)
        let back = try await c.call("echo", "six")
        XCTAssertEqual(back.string, "six")
    }
}
#endif
