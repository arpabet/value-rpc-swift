//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The Swift client against the Go conformance server over TCP; the
/// subclasses run the same tests over WebSocket, with either codec.
class ClientGoInteropTests: XCTestCase {
    /// The address of the Go server to use.
    func address(_ server: GoServer) -> String {
        server.tcp
    }

    /// Settings of the transport.
    func configureTransport(_ options: inout ClientOptions) {}

    /// How the client makes TCP connections; nil for the platform's way.
    var tcpDialing: TCPDialing? {
        nil
    }

    func client(_ configure: (inout ClientOptions) -> Void = { _ in }) throws -> VRPCClient {
        let server = try GoServer.get()
        var options = ClientOptions()
        options.timeout = 5
        configureTransport(&options)
        configure(&options)
        if let tcp = tcpDialing {
            return VRPCClient(dialer: AddressDialer(address: try VRPCAddress(parsing: address(server)), tcp: tcp),
                              options: options)
        }
        return try VRPCClient(address: address(server), options: options)
    }

    func expectError(_ code: VRPCError.Code, _ message: String? = nil, file: StaticString = #filePath, line: UInt = #line,
                     _ body: () async throws -> Void) async {
        do {
            try await body()
            XCTFail("expected \(code)", file: file, line: line)
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, code, "\(e)", file: file, line: line)
            if let message {
                XCTAssertEqual(e.message, message, file: file, line: line)
            }
        } catch {
            XCTFail("expected VRPCError \(code), got \(error)", file: file, line: line)
        }
    }

    func testUnary() async throws {
        let c = try client()
        defer { c.close() }
        let greeting = try await c.call("greet", ["Swift"])
        XCTAssertEqual(greeting, "Hello, Swift!")
        let sum = try await c.call("add", [2, 3])
        XCTAssertEqual(sum, 5)
        let map: Value = ["a": 1, "b": [true, "x", 2.5], "c": .null]
        let echoed = try await c.call("echo", map)
        XCTAssertEqual(echoed, map)
        let nothing = try await c.call("nothing")
        XCTAssertEqual(nothing, .null)
        let typed = try await c.call("typed", ["a", 1])
        XCTAssertEqual(typed, "ok")
    }

    func testErrors() async throws {
        let c = try client()
        defer { c.close() }
        await expectError(.resourceExhausted, "function fail: deliberate failure") {
            _ = try await c.call("fail")
        }
        await expectError(.internal, "function boom: boom") {
            _ = try await c.call("boom")
        }
        await expectError(.notFound, "function not found nope") {
            _ = try await c.call("nope")
        }
        await expectError(.invalidArgument, "function 'typed' invalid args") {
            _ = try await c.call("typed", [1])
        }
        await expectError(.invalidArgument, "function wrong type count, expected 1, actual 0") {
            _ = try await c.call("count", [1])
        }
        // The connection survives failures.
        let sum = try await c.call("add", [40, 2])
        XCTAssertEqual(sum, 42)
    }

    func testTimeoutAndDeadline() async throws {
        let c = try client()
        defer { c.close() }
        // The client's timer and the server's deadline (the same 200 ms) race:
        // "timeout error" or "function slow: context deadline exceeded".
        await expectError(.deadlineExceeded) {
            _ = try await c.call("slow", .null, options: CallOptions(timeout: 0.2))
        }
        let left = try await c.call("deadline", .null, options: CallOptions(timeout: 3))
        let ms = left.number?.int64Value ?? -1
        XCTAssertTrue(ms > 2500 && ms <= 3000, "\(ms)")
        let none = try await c.call("deadline", .null, options: CallOptions(timeout: 0))
        XCTAssertEqual(none, -1)
    }

    func testCancel() async throws {
        let c = try client()
        defer { c.close() }
        let task = Task {
            try await c.call("slow")
        }
        try await Task.sleep(nanoseconds: 100_000_000)
        task.cancel()
        do {
            _ = try await task.value
            XCTFail("expected cancellation")
        } catch is CancellationError {
        }
        let sum = try await c.call("add", [1, 1])
        XCTAssertEqual(sum, 2)
    }

    func testMetadata() async throws {
        let c = try client { o in
            o.metadata = { ["trace": "t-1", "tenant": "a"] }
        }
        defer { c.close() }
        let md = try await c.call("md.echo", .null, options: CallOptions(metadata: ["tenant": "b", "x": "y"]))
        XCTAssertEqual(md, ["trace": "t-1", "tenant": "b", "x": "y"])
    }

    func testCredential() async throws {
        let anonymous = try client()
        defer { anonymous.close() }
        let nobody = try await anonymous.call("whoami")
        XCTAssertEqual(nobody, "")

        let tester = try client { o in o.credential = "secret" }
        defer { tester.close() }
        let me = try await tester.call("whoami")
        XCTAssertEqual(me, "tester")

        let intruder = try client { o in o.credential = "wrong" }
        defer { intruder.close() }
        await expectError(.unauthenticated, "handshake: authentication failed") {
            _ = try await intruder.call("whoami")
        }
    }

    func testGetStream() async throws {
        let c = try client()
        defer { c.close() }
        let n: Int64 = 100_000
        let stream = try await c.getStream("count", [.number(.long(n))])
        var sum: Int64 = 0
        var count: Int64 = 0
        for try await v in stream {
            sum += v.number?.int64Value ?? 0
            count += 1
        }
        XCTAssertEqual(count, n)
        XCTAssertEqual(sum, n * (n + 1) / 2)
        await expectError(.invalidArgument, "out stream count: count must not be negative") {
            _ = try await c.getStream("count", [-1])
        }
        let empty = try await c.getStream("count", [0])
        var none = 0
        for try await _ in empty {
            none += 1
        }
        XCTAssertEqual(none, 0)
    }

    func testCancelStream() async throws {
        let c = try client()
        defer { c.close() }
        let stream = try await c.getStream("count", [1_000_000])
        var seen = 0
        for try await _ in stream {
            seen += 1
            if seen == 10 {
                break
            }
        }
        stream.cancel()
        do {
            _ = try await stream.next()
            XCTFail("expected the cancel error")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .canceled)
        }
        let sum = try await c.call("add", [1, 2])
        XCTAssertEqual(sum, 3)
    }

    func testPutStream() async throws {
        let c = try client()
        defer { c.close() }
        _ = try await c.call("upload.reset")
        let sink = try await c.putStream("upload")
        let n: Int64 = 20_000
        for i in 1...n {
            try await sink.send(.number(.long(i)))
        }
        try await sink.finish()
        var stats = Value.null
        for _ in 0..<200 {
            stats = try await c.call("upload.stats")
            if stats.map?["count"] == .number(.long(n)) {
                break
            }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(stats, ["sum": .number(.long(n * (n + 1) / 2)), "count": .number(.long(n))])
    }

    func testChat() async throws {
        let c = try client()
        defer { c.close() }
        let chat = try await c.chat("chat.echo")
        let words = (1...500).map { "w\($0)" }
        let reader = Task { () -> [String] in
            var got: [String] = []
            for try await v in chat.incoming {
                got.append(v.string ?? "?")
            }
            return got
        }
        for w in words {
            try await chat.outgoing.send(.string(StringValue(w)))
        }
        try await chat.outgoing.finish()
        let got = try await reader.value
        XCTAssertEqual(got, words.map { "echo:" + $0 })
    }

    func testReverse() async throws {
        let c = try client()
        defer { c.close() }
        try c.addFunction("notify") { ctx, args in
            XCTAssertTrue(ctx.requestId < 0)
            return ["got": args]
        }
        let answer = try await c.call("reverse.call", ["hello"])
        XCTAssertEqual(answer, ["got": ["hello"]])

        try c.addOutgoingStream("tail") { _, args, out in
            let n = args.list?.value(at: 0).number?.int64Value ?? 0
            for i in 1...max(1, n) {
                try await out.send(.number(.long(i)))
            }
        }
        let pulled = try await c.call("reverse.pull", [50])
        XCTAssertEqual(pulled.list?.count, 50)

        let ingested = Ingested()
        try c.addIncomingStream("ingest") { _, _, input in
            for try await v in input {
                await ingested.add(v)
            }
        }
        let pushed = try await c.call("reverse.push")
        XCTAssertEqual(pushed, "pushed")
        for _ in 0..<100 {
            if await ingested.values.count == 3 {
                break
            }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        let values = await ingested.values
        XCTAssertEqual(values, [100, 200, 300])
    }

    func testKickReconnectResume() async throws {
        let c = try client()
        defer { c.close() }
        let first = try await c.call("greet", ["one"])
        XCTAssertEqual(first, "Hello, one!")
        let kicked = try await c.call("kick")
        XCTAssertEqual(kicked, "kicking")
        try await Task.sleep(nanoseconds: 300_000_000)
        let again = try await c.call("greet", ["two"])
        XCTAssertEqual(again, "Hello, two!")
        XCTAssertGreaterThanOrEqual(c.reconnects, 1)
    }

    func testConcurrentCalls() async throws {
        let c = try client()
        defer { c.close() }
        try await withThrowingTaskGroup(of: Void.self) { group in
            for i in 0..<2000 {
                group.addTask {
                    let r = try await c.call("add", [.number(.long(Int64(i))), 1])
                    XCTAssertEqual(r, .number(.long(Int64(i) + 1)))
                }
            }
            try await group.waitForAll()
        }
    }
}

/// The same over WebSocket with MessagePack.
final class ClientGoWebSocketTests: ClientGoInteropTests {
    override func address(_ server: GoServer) -> String {
        "ws://" + server.ws
    }
}

/// The same over WebSocket with JSON.
final class ClientGoWebSocketJSONTests: ClientGoInteropTests {
    override func address(_ server: GoServer) -> String {
        "ws://" + server.ws
    }

    override func configureTransport(_ options: inout ClientOptions) {
        options.wireCodec = .json
    }
}

#if canImport(Network)
/// The same over TCP on Network.framework, the dialer of iOS, tvOS, watchOS
/// and visionOS (S6).
final class ClientGoNetworkTCPTests: ClientGoInteropTests {
    override var tcpDialing: TCPDialing? {
        .network
    }
}

/// The same over WebSocket on a Network.framework TCP connection.
final class ClientGoNetworkWebSocketTests: ClientGoInteropTests {
    override func address(_ server: GoServer) -> String {
        "ws://" + server.ws
    }

    override var tcpDialing: TCPDialing? {
        .network
    }
}

/// The same over TLS, trusting the authority of the Go server's certificate.
final class ClientGoTLSTests: ClientGoInteropTests {
    override func address(_ server: GoServer) -> String {
        "tls://" + server.tlsAddress
    }

    override func configureTransport(_ options: inout ClientOptions) {
        if case .success(let server) = GoServer.shared {
            options.tls = VRPCTLS(trustedRoots: [server.caDER])
        }
    }
}

/// The same over WebSocket over TLS (an HTTPS server of the Go program's
/// own, with the handler of a WebSocket server), with MessagePack.
final class ClientGoWSSTests: ClientGoInteropTests {
    override func address(_ server: GoServer) -> String {
        "wss://" + server.wss
    }

    override func configureTransport(_ options: inout ClientOptions) {
        if case .success(let server) = GoServer.shared {
            options.tls = VRPCTLS(trustedRoots: [server.caDER])
        }
    }
}

/// The same over WebSocket over TLS with JSON.
final class ClientGoWSSJSONTests: ClientGoInteropTests {
    override func address(_ server: GoServer) -> String {
        "wss://" + server.wss
    }

    override func configureTransport(_ options: inout ClientOptions) {
        options.wireCodec = .json
        if case .success(let server) = GoServer.shared {
            options.tls = VRPCTLS(trustedRoots: [server.caDER])
        }
    }
}
#endif

actor Ingested {
    var values: [Value] = []

    func add(_ v: Value) {
        values.append(v)
    }
}
