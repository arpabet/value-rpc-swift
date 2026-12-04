//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Go's valueserver/matrix_test.go (value-rpc v1.7.2), TestTransportMatrix:
/// the four interaction patterns over every transport, Swift server and
/// Swift client. Here: `mem://`, TCP, Unix and WebSocket, and TCP and
/// WebSocket again with the client's TCP on Network.framework (the dialer of
/// iOS, tvOS, watchOS and visionOS); TLS is not in Go's matrix, and QUIC has
/// its own module in Go.
final class MatrixTests: XCTestCase {
    private typealias Listen = (VRPCServer) throws -> String

    private let h = IntegrationHarness()

    /// How the client makes TCP connections; nil for the platform's way.
    private var dialing: TCPDialing?

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// A server with `register`'s functions on a transport, and a client of
    /// it, connected, with Go's 5 s timeout.
    private func start(_ listen: Listen, _ register: (VRPCServer) throws -> Void) async throws -> VRPCClient {
        let server = h.server()
        try register(server)
        let address = try listen(server)
        let c = try h.client(address, tcp: dialing) { o in
            o.timeout = 5
            o.streamWindow = 16
        }
        try await c.connect()
        return c
    }

    // MARK: - The four patterns

    private func unary(_ listen: Listen, file: StaticString = #filePath, line: UInt = #line) async throws {
        let c = try await start(listen) { s in
            try s.addFunction("echo", args: .list(.string), result: .string) { _, args in
                Value("e:" + (args.list?.value(at: 0).string ?? ""))
            }
        }
        let res = try await c.call("echo", ["hi"])
        XCTAssertEqual(res.string, "e:hi", file: file, line: line)
    }

    private func serverStream(_ listen: Listen, file: StaticString = #filePath, line: UInt = #line) async throws {
        let c = try await start(listen) { s in
            try s.addOutgoingStream("count", args: .list(.number)) { _, args, out in
                let n = args.list?.value(at: 0).int64 ?? 0
                for i in 0..<n {
                    try await out.send(Value(i))
                }
            }
        }
        let stream = try await c.getStream("count", [5])
        let got = try await h.within(3, "the stream", file: file, line: line) { () -> [Value] in
            var all: [Value] = []
            for try await v in stream {
                all.append(v)
            }
            return all
        }
        XCTAssertFalse(got.contains { $0.isNull }, "phantom Null on stream", file: file, line: line)
        XCTAssertEqual(got.compactMap { $0.int64 }, [0, 1, 2, 3, 4], "in order", file: file, line: line)
    }

    private func clientStream(_ listen: Listen, file: StaticString = #filePath, line: UInt = #line) async throws {
        let sum = IntegrationBox<Int64>(0)
        let done = IntegrationGate()
        let c = try await start(listen) { s in
            try s.addIncomingStream("sum") { _, _, input in
                for try await v in input {
                    sum.update { $0 += v.int64 ?? 0 }
                }
                done.open()
            }
        }
        let sink = try await c.putStream("sum")
        for i: Int64 in 1...4 {
            try await sink.send(Value(i))
        }
        try await sink.finish()
        try await h.waitFor("the server to observe the end of the client stream", file: file, line: line) {
            done.isOpen
        }
        XCTAssertEqual(sum.value, 10, "the server's sum", file: file, line: line)
    }

    private func chat(_ listen: Listen, file: StaticString = #filePath, line: UInt = #line) async throws {
        let c = try await start(listen) { s in
            try s.addChat("echo") { _, _, input, out in
                for try await v in input {
                    try await out.send(Value("c:" + (v.string ?? "")))
                }
            }
        }
        let chat = try await c.chat("echo")
        let inputs = ["a", "bb", "ccc"]
        let sender = Task {
            for s in inputs {
                try await chat.outgoing.send(Value(s))
            }
            try await chat.outgoing.finish()
        }
        let got = try await h.within(3, "the echoes", file: file, line: line) { () -> [String] in
            var all: [String] = []
            for try await v in chat.incoming where !v.isNull {
                all.append(v.string ?? "\(v)")
            }
            return all
        }
        try await sender.value
        XCTAssertEqual(got, inputs.map { "c:" + $0 }, file: file, line: line)
    }

    // MARK: - mem://

    func testMemUnary() async throws {
        try await unary(IntegrationWire.mem.listen)
    }

    func testMemServerStream() async throws {
        try await serverStream(IntegrationWire.mem.listen)
    }

    func testMemClientStream() async throws {
        try await clientStream(IntegrationWire.mem.listen)
    }

    func testMemChat() async throws {
        try await chat(IntegrationWire.mem.listen)
    }

    // MARK: - TCP

    func testTCPUnary() async throws {
        try await unary(IntegrationWire.tcp.listen)
    }

    func testTCPServerStream() async throws {
        try await serverStream(IntegrationWire.tcp.listen)
    }

    func testTCPClientStream() async throws {
        try await clientStream(IntegrationWire.tcp.listen)
    }

    func testTCPChat() async throws {
        try await chat(IntegrationWire.tcp.listen)
    }

    // MARK: - TCP on Network.framework

    #if canImport(Network)
    func testNetworkTCPUnary() async throws {
        dialing = .network
        try await unary(IntegrationWire.tcp.listen)
    }

    func testNetworkTCPServerStream() async throws {
        dialing = .network
        try await serverStream(IntegrationWire.tcp.listen)
    }

    func testNetworkTCPClientStream() async throws {
        dialing = .network
        try await clientStream(IntegrationWire.tcp.listen)
    }

    func testNetworkTCPChat() async throws {
        dialing = .network
        try await chat(IntegrationWire.tcp.listen)
    }

    func testNetworkWebSocket() async throws {
        dialing = .network
        try await testWebSocket()
    }
    #endif

    // MARK: - Unix

    func testUnixUnary() async throws {
        try await unary(IntegrationWire.unix.listen)
    }

    func testUnixServerStream() async throws {
        try await serverStream(IntegrationWire.unix.listen)
    }

    func testUnixClientStream() async throws {
        try await clientStream(IntegrationWire.unix.listen)
    }

    func testUnixChat() async throws {
        try await chat(IntegrationWire.unix.listen)
    }

    // MARK: - WebSocket

    /// Go's websocket row: skipped while this port cannot listen on `ws://`;
    /// runs the four patterns once it can.
    func testWebSocket() async throws {
        let ws: Listen = { s in
            let a = try s.listen("ws://127.0.0.1:0/rpc")
            return a.hasPrefix("ws://") ? a : "ws://\(a)/rpc"
        }
        do {
            _ = try ws(h.server())
        } catch where "\(error)".contains("not supported") {
            throw XCTSkip("no WebSocket transport in this port yet: \(error)")
        }
        try await unary(ws)
        try await serverStream(ws)
        try await clientStream(ws)
        try await chat(ws)
    }
}
