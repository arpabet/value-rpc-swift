//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// A server calling its client back: a handler reaches the client it serves
/// through `RequestContext.peer` (the client's session) and uses the four
/// patterns on it, while the client serves them with the handlers it
/// registered. Ports of Go's `valueserver/reverse_call_test.go`,
/// `reverse_stream_test.go`, `reverse_metadata_test.go` and
/// `reverse_putwait_test.go`, over mem://.
final class ReverseTests: XCTestCase {

    // MARK: - reverse_call_test.go

    /// Go `TestReverseUnaryCall`: a server handler calls a function the client
    /// registered and returns its result to the original caller; the client's
    /// call and the server's call back share the connection, in id spaces of
    /// their own (the server's negative).
    func testReverseUnaryCall() async throws {
        let (_, address) = try ReverseSupport.serve(self, "unary") { server in
            // "reverse" calls back the client that called it and relays the result.
            try server.addFunction("reverse") { ctx, args in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no client in context")
                }
                return try await caller.call("clientEcho", args)
            }
        }
        let client = try ReverseSupport.client(self, address)
        let ids = ReverseLocked<[Int64]>([])
        // Registered before connecting, so the handler is callable as soon as the connection is.
        try client.addFunction("clientEcho") { ctx, args in
            ids.mutate { $0.append(ctx.requestId) }
            return .string(StringValue("client:" + (args.string ?? "?")))
        }
        try await client.connect()

        let result = try await client.call("reverse", "hi")
        XCTAssertEqual(result, "client:hi")
        XCTAssertEqual(ids.value.count, 1)
        XCTAssertTrue(ids.value.allSatisfy { $0 < 0 }, "the server's request ids: \(ids.value)")
    }

    /// Go `TestReverseUnaryError`: the error a client handler throws comes back
    /// through the server's call to the original caller with its code intact.
    func testReverseUnaryError() async throws {
        let (_, address) = try ReverseSupport.serve(self, "unary-error") { server in
            try server.addFunction("reverseFail") { ctx, args in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no client in context")
                }
                return try await caller.call("clientFail", args)
            }
        }
        let client = try ReverseSupport.client(self, address)
        try client.addFunction("clientFail") { _, _ in
            throw VRPCError(.invalidArgument, "client says no")
        }
        try await client.connect()

        do {
            let result = try await client.call("reverseFail", "x")
            XCTFail("expected an error, got \(result)")
        } catch {
            XCTAssertEqual(VRPCError.code(of: error), .invalidArgument, "\(error)")
            // Each handler on the way says where it failed, as Go's do.
            XCTAssertEqual((error as? VRPCError)?.message, "function reverseFail: function clientFail: client says no")
        }
    }

    /// Go `TestReverseUnaryConcurrent`: many concurrent calls, each calling the
    /// client back on the same connection; the two id spaces never collide.
    func testReverseUnaryConcurrent() async throws {
        let (_, address) = try ReverseSupport.serve(self, "unary-concurrent") { server in
            try server.addFunction("reverse") { ctx, args in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no client in context")
                }
                return try await caller.call("clientEcho", args)
            }
        }
        let client = try ReverseSupport.client(self, address) { $0.timeout = 5 }
        try client.addFunction("clientEcho") { _, args in
            .string(StringValue("c:" + (args.string ?? "?")))
        }
        try await client.connect()

        let n = 50
        let failures = await withTaskGroup(of: String?.self) { group -> [String] in
            for i in 0..<n {
                group.addTask {
                    let input = "\(i)"
                    do {
                        let result = try await client.call("reverse", .string(StringValue(input)))
                        return result.string == "c:" + input ? nil : "got \(result), want c:\(input)"
                    } catch {
                        return "call \(i): \(error)"
                    }
                }
            }
            var all: [String] = []
            for await failure in group {
                if let failure {
                    all.append(failure)
                }
            }
            return all
        }
        XCTAssertEqual(failures, [])
    }

    // MARK: - reverse_stream_test.go

    /// Go `TestReverseGetStream`: a server handler opens a stream from the
    /// client (which serves it with an outgoing stream) and takes every value.
    func testReverseGetStream() async throws {
        let n: Int64 = 100
        let (_, address) = try ReverseSupport.serve(self, "get-stream", configure: { o in
            // Go reads it with a receive buffer of 16; here the buffer is the window.
            o.streamWindow = 16
        }) { server in
            try server.addFunction("sumFromClient") { ctx, _ in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no client")
                }
                let values = try await caller.getStream("count", .number(.long(n)))
                var sum: Int64 = 0
                for try await v in values {
                    sum += v.number?.int64Value ?? 0
                }
                return .number(.long(sum))
            }
        }
        let client = try ReverseSupport.client(self, address)
        try client.addOutgoingStream("count") { _, args, out in
            let count = args.number?.int64Value ?? 0
            for i in stride(from: Int64(1), through: count, by: 1) {
                try await out.send(.number(.long(i)))
            }
        }
        try await client.connect()

        let result = try await client.call("sumFromClient")
        XCTAssertEqual(result.number?.int64Value, n * (n + 1) / 2)
    }

    /// Go `TestReversePutStream`: a server handler opens a stream to the client
    /// (which serves it with an incoming stream) and pushes values on it from
    /// a task of its own that outlives the handler.
    func testReversePutStream() async throws {
        let n: Int64 = 100
        let pushFailure = ReverseLocked<String?>(nil)
        let sums = ReverseLocked<[Int64]>([])
        let (_, address) = try ReverseSupport.serve(self, "put-stream") { server in
            try server.addFunction("pushToClient") { ctx, _ in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no client")
                }
                let sink = try await caller.putStream("sink")
                // The push outlives this unary handler: it runs in a task that is not
                // the handler's, bound to the stream (so to the connection), as Go's
                // push bound to context.Background.
                Task {
                    do {
                        for i in 1...n {
                            try await sink.send(.number(.long(i)))
                        }
                        try await sink.finish()
                    } catch {
                        pushFailure.set("\(error)")
                    }
                }
                return "ok"
            }
        }
        let client = try ReverseSupport.client(self, address)
        try client.addIncomingStream("sink") { _, _, input in
            var s: Int64 = 0
            for try await v in input {
                s += v.number?.int64Value ?? 0
            }
            sums.mutate { $0.append(s) }
        }
        try await client.connect()

        let result = try await client.call("pushToClient")
        XCTAssertEqual(result, "ok")
        await ReverseSupport.eventually("the client to take the whole push") {
            !sums.value.isEmpty || pushFailure.value != nil
        }
        XCTAssertNil(pushFailure.value)
        XCTAssertEqual(sums.value, [n * (n + 1) / 2], "client summed")
    }

    /// Go `TestReverseChat`: a server handler opens a chat with the client;
    /// the server streams values, the client doubles each and streams it
    /// back, the server sums the echoes. Both directions at once, and the end
    /// of the server's side of a reverse stream.
    func testReverseChat() async throws {
        let n: Int64 = 50
        let (_, address) = try ReverseSupport.serve(self, "chat", configure: { o in
            o.streamWindow = 16 // Go's receive buffer of 16
        }) { server in
            try server.addFunction("chatWithClient") { ctx, _ in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no client")
                }
                let chat = try await caller.chat("double")
                // The values go out from a task of their own while this one reads the echoes.
                let feeding = Task {
                    for i in 1...n {
                        try await chat.outgoing.send(.number(.long(i)))
                    }
                    try await chat.outgoing.finish()
                }
                var sum: Int64 = 0
                for try await v in chat.incoming {
                    sum += v.number?.int64Value ?? 0
                }
                try await feeding.value
                return .number(.long(sum))
            }
        }
        let client = try ReverseSupport.client(self, address)
        try client.addChat("double") { _, _, input, out in
            for try await v in input {
                try await out.send(.number(.long((v.number?.int64Value ?? 0) * 2)))
            }
        }
        try await client.connect()

        let result = try await client.call("chatWithClient")
        XCTAssertEqual(result.number?.int64Value, 2 * (n * (n + 1) / 2), "chat sum")
    }

    // MARK: - reverse_metadata_test.go

    /// Go `TestReverseCallMetadata`: metadata a server handler gives its call
    /// to the client reaches the client's handler, as on the forward path.
    func testReverseCallMetadata() async throws {
        let want = "vox-abc123"
        let (_, address) = try ReverseSupport.serve(self, "metadata") { server in
            try server.addFunction("trigger", args: .void, result: .string) { ctx, _ in
                guard let caller = ctx.peer else {
                    throw VRPCError(.internal, "no peer")
                }
                return try await caller.call("whoami", .null, options: CallOptions(metadata: ["acct": want]))
            }
        }
        let client = try ReverseSupport.client(self, address) { $0.timeout = 5 }
        try client.addFunction("whoami", args: .void, result: .string) { ctx, _ in
            .string(StringValue(ctx.metadata["acct"] ?? "")) // "" when not propagated
        }
        try await client.connect()

        let result = try await client.call("trigger")
        XCTAssertEqual(result.string, want, "reverse-call metadata not propagated")
    }

    // MARK: - reverse_putwait_test.go

    /// Go `TestReversePutStreamWaitUsesRequestCtx`: a handler pushes a stream
    /// to its client bound to its own request (a child task here, Go's
    /// request context there) and waits for it to complete, so the push
    /// drains fully before the handler returns rather than being truncated.
    func testReversePutStreamWaitUsesRequestContext() async throws {
        let n: Int64 = 200
        let sums = ReverseLocked<[Int64]>([])
        let (_, address) = try ReverseSupport.serve(self, "put-wait") { server in
            try server.addFunction("pushAll") { ctx, _ in
                guard let peer = ctx.peer else {
                    throw VRPCError(.internal, "no client")
                }
                let sink = try await peer.putStream("sink")
                async let drained: Void = ReverseTests.push(1...n, to: sink)
                try await drained
                return "drained"
            }
        }
        let client = try ReverseSupport.client(self, address)
        try client.addIncomingStream("sink") { _, _, input in
            var s: Int64 = 0
            for try await v in input {
                s += v.number?.int64Value ?? 0
            }
            sums.mutate { $0.append(s) }
        }
        try await client.connect()

        let result = try await client.call("pushAll")
        XCTAssertEqual(result, "drained", "handler result")
        await ReverseSupport.eventually("the client to take the whole push") { !sums.value.isEmpty }
        XCTAssertEqual(sums.value, [n * (n + 1) / 2], "push was truncated")
    }

    /// Sends `values` on `sink`, then ends it.
    static func push(_ values: ClosedRange<Int64>, to sink: ValueSink) async throws {
        for i in values {
            try await sink.send(.number(.long(i)))
        }
        try await sink.finish()
    }
}

// MARK: - Shared by ReverseTests and ReverseHardeningTests

/// A value behind a lock, for handlers, tasks and the test to share.
final class ReverseLocked<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var stored: T

    init(_ value: T) {
        stored = value
    }

    var value: T {
        lock.lock()
        defer { lock.unlock() }
        return stored
    }

    func set(_ value: T) {
        lock.lock()
        stored = value
        lock.unlock()
    }

    @discardableResult
    func mutate<R>(_ body: (inout T) -> R) -> R {
        lock.lock()
        defer { lock.unlock() }
        return body(&stored)
    }
}

/// A gate handlers wait at until the test opens it.
final class ReverseGate: @unchecked Sendable {
    private let lock = NSLock()
    private var isOpen = false
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func wait() async {
        await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
            lock.lock()
            if isOpen {
                lock.unlock()
                c.resume()
                return
            }
            waiters.append(c)
            lock.unlock()
        }
    }

    func open() {
        lock.lock()
        isOpen = true
        let ws = waiters
        waiters = []
        lock.unlock()
        for w in ws {
            w.resume()
        }
    }
}

/// What a client or a server logs, kept for the test to read.
final class ReverseLogLines: VRPCLogger, @unchecked Sendable {
    let level = VRPCLogLevel.debug
    private let stored = ReverseLocked<[String]>([])

    func log(_ level: VRPCLogLevel, _ message: String) {
        stored.mutate { $0.append(message) }
    }

    var lines: [String] {
        stored.value
    }

    /// The protocol errors a client reported.
    var protocolErrors: [String] {
        lines.filter { $0.hasPrefix("protocol error: ") }
    }
}

/// One end of a mem:// connection the test drives by hand: it sends
/// envelopes, and keeps what arrives, in order.
final class ReverseRawEnd: ConnectionReceiver, @unchecked Sendable {
    let conn: MessageConnection
    private let inbox = ReverseLocked<[MapValue]>([])
    private let closedFlag = ReverseLocked(false)

    init(_ conn: MessageConnection) {
        self.conn = conn
    }

    /// Starts taking what arrives.
    func start() {
        conn.start(self)
    }

    func received(_ message: Envelope, on connection: MessageConnection) {
        inbox.mutate { $0.append(message.map) }
    }

    func closed(_ connection: MessageConnection, error: Error?) {
        closedFlag.set(true)
    }

    /// Whether the other end closed the connection.
    var isClosed: Bool {
        closedFlag.value
    }

    @discardableResult
    func send(_ envelope: OutboundEnvelope) -> Bool {
        conn.trySend(envelope)
    }

    /// The next message that arrived, waiting at most `timeout` seconds; nil
    /// when none came.
    func next(within timeout: Double = 2) async -> Envelope? {
        let deadline = Date().addingTimeInterval(timeout)
        while true {
            let first: MapValue? = inbox.mutate { $0.isEmpty ? nil : $0.removeFirst() }
            if let first {
                return Envelope(first, .standard)
            }
            if Date() >= deadline {
                return nil
            }
            try? await Task.sleep(nanoseconds: 2_000_000)
        }
    }
}

/// A server of the test's own on mem://: the connections it accepts are
/// raw ends for the test to drive.
final class ReverseFakeServer: @unchecked Sendable {
    let name = "reverse-fake-" + UUID().uuidString
    private let listener: MemListener
    private let ends = ReverseLocked<[ReverseRawEnd]>([])

    init() throws {
        listener = MemListener(name: name, capacity: 1024, writeTimeout: 10)
        try MemRegistry.shared.register(name, listener)
        let ends = self.ends
        listener.start { conn in
            let end = ReverseRawEnd(conn)
            ends.mutate { $0.append(end) }
            end.start()
        }
    }

    var address: String {
        "mem://" + name
    }

    /// The first connection accepted, waiting for it at most `timeout` seconds.
    func accepted(within timeout: Double = 2) async throws -> ReverseRawEnd {
        let deadline = Date().addingTimeInterval(timeout)
        while true {
            if let first = ends.value.first {
                return first
            }
            if Date() >= deadline {
                throw ReverseSupport.Unexpected("no connection accepted within \(timeout) s")
            }
            try await Task.sleep(nanoseconds: 2_000_000)
        }
    }

    func close() {
        listener.close()
        for end in ends.value {
            end.conn.close()
        }
    }
}

/// Servers, clients and raw ends that close when the test ends, and waiting
/// with a deadline.
enum ReverseSupport {
    struct Unexpected: Error, CustomStringConvertible {
        let description: String

        init(_ description: String) {
            self.description = description
        }
    }

    /// A server with the handlers `register` adds, listening on a fresh mem://
    /// address, which is returned with it; closed when `test` ends.
    static func serve(_ test: XCTestCase, _ subject: String, configure: (inout ServerOptions) -> Void = { _ in },
                      _ register: (VRPCServer) throws -> Void) throws -> (VRPCServer, String) {
        var options = ServerOptions()
        configure(&options)
        let server = VRPCServer(options: options)
        test.addTeardownBlock {
            server.closeNow()
        }
        try register(server)
        let address = try server.listen("mem://reverse-\(subject)-\(UUID().uuidString)")
        return (server, address)
    }

    /// A client of `address`, closed when `test` ends.
    static func client(_ test: XCTestCase, _ address: String,
                       configure: (inout ClientOptions) -> Void = { _ in }) throws -> VRPCClient {
        var options = ClientOptions()
        configure(&options)
        let client = try VRPCClient(address: address, options: options)
        test.addTeardownBlock {
            client.close()
        }
        return client
    }

    /// A connection to the server at the mem:// `address` that the test drives
    /// by hand (it has not shaken hands); closed when `test` ends.
    static func rawClient(_ test: XCTestCase, _ address: String) throws -> ReverseRawEnd {
        let name = String(address.dropFirst("mem://".count))
        guard let listener = MemRegistry.shared.find(name) else {
            throw Unexpected("no mem listener \(name)")
        }
        let conn = try listener.dial(dialect: .standard, capacity: 1024, writeTimeout: 10)
        let end = ReverseRawEnd(conn)
        end.start()
        test.addTeardownBlock {
            conn.close()
        }
        return end
    }

    /// A server of the test's own; closed when `test` ends.
    static func fakeServer(_ test: XCTestCase) throws -> ReverseFakeServer {
        let server = try ReverseFakeServer()
        test.addTeardownBlock {
            server.close()
        }
        return server
    }

    /// Shakes hands as the client `clientId` presenting `token`.
    static func handshake(_ raw: ReverseRawEnd, clientId: Int64, token: String) async throws {
        raw.send(.handshakeRequest(clientId: clientId, token: token, auth: nil, .standard))
        _ = try await expect(raw, .handshakeResponse, 0)
    }

    /// The next message on `raw`, which must be a `type` for request `id`.
    static func expect(_ raw: ReverseRawEnd, _ type: MessageType, _ id: Int64,
                       within timeout: Double = 2) async throws -> Envelope {
        guard let env = await raw.next(within: timeout) else {
            throw Unexpected("nothing came within \(timeout) s; expected \(type) \(id)")
        }
        guard env.type == type, env.requestId == id else {
            throw Unexpected("expected \(type) \(id), got \(env.map)")
        }
        return env
    }

    /// Waits until `condition` holds, at most `timeout` seconds; the test
    /// fails when it does not.
    @discardableResult
    static func eventually(_ what: @autoclosure () -> String, within timeout: Double = 2,
                           file: StaticString = #filePath, line: UInt = #line,
                           _ condition: () -> Bool) async -> Bool {
        let deadline = Date().addingTimeInterval(timeout)
        while !condition() {
            if Date() >= deadline {
                XCTFail("waited \(timeout) s in vain for \(what())", file: file, line: line)
                return false
            }
            try? await Task.sleep(nanoseconds: 2_000_000)
        }
        return true
    }

    /// How `task` ended, or nil when it has not within `timeout` seconds.
    static func outcome<T>(of task: Task<T, Error>, within timeout: Double = 2) async -> Result<T, Error>? {
        let ended = ReverseLocked<Result<T, Error>?>(nil)
        Task {
            let r = await task.result
            ended.set(r)
        }
        let deadline = Date().addingTimeInterval(timeout)
        while ended.value == nil && Date() < deadline {
            try? await Task.sleep(nanoseconds: 2_000_000)
        }
        return ended.value
    }

    /// Waits until the task is cancelled, then throws `CancellationError`.
    static func untilCancelled() async throws {
        while true {
            try await Task.sleep(nanoseconds: 3_600_000_000_000)
        }
    }
}
