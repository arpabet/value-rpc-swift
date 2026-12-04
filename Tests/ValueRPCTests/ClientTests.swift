//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The client against a Swift server: the four patterns, flow control,
/// errors, metadata, metrics, reconnecting, its life cycle, credentials, its
/// options and its interceptors. Go's `valueclient` tests `client_test.go`,
/// `options_test.go` and `interceptor_test.go`.
final class ClientTests: XCTestCase {

    // MARK: - Helpers

    /// State shared with handlers and tasks, behind a lock.
    final class Box<T>: @unchecked Sendable {
        private let lock = NSLock()
        private var value: T

        init(_ value: T) {
            self.value = value
        }

        @discardableResult
        func with<R>(_ body: (inout T) throws -> R) rethrows -> R {
            lock.lock()
            defer { lock.unlock() }
            return try body(&value)
        }

        var get: T {
            with { $0 }
        }
    }

    /// A latch a handler waits on, deaf to cancellation, as a Go handler
    /// blocked on a channel is deaf to its context.
    final class Gate: @unchecked Sendable {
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

    /// What a client reports to its metrics: Go's `metricsRec`.
    final class Recorder: VRPCMetrics, @unchecked Sendable {
        struct End {
            let method: String
            let code: VRPCError.Code
            let elapsed: Double
        }

        private let lock = NSLock()
        private var begun: [String] = []
        private var ended: [End] = []
        private var values = 0
        private var reconnected = 0

        func requestBegin(_ method: String) {
            lock.lock()
            begun.append(method)
            lock.unlock()
        }

        func requestEnd(_ method: String, code: VRPCError.Code, elapsed: Double) {
            lock.lock()
            ended.append(End(method: method, code: code, elapsed: elapsed))
            lock.unlock()
        }

        func streamValue(_ method: String) {
            lock.lock()
            values += 1
            lock.unlock()
        }

        func reconnect() {
            lock.lock()
            reconnected += 1
            lock.unlock()
        }

        var begins: [String] {
            lock.lock()
            defer { lock.unlock() }
            return begun
        }

        var ends: [End] {
            lock.lock()
            defer { lock.unlock() }
            return ended
        }
    }

    /// An operation running in a task of its own, whose outcome a test waits
    /// for with a deadline rather than for ever.
    final class Running<T>: @unchecked Sendable {
        private let box = Box<Result<T, Error>?>(nil)
        private var task: Task<Void, Never>?

        init(_ body: @escaping @Sendable () async throws -> T) {
            let box = self.box
            task = Task.detached {
                let r: Result<T, Error>
                do {
                    r = .success(try await body())
                } catch {
                    r = .failure(error)
                }
                box.with { $0 = r }
            }
        }

        var isDone: Bool {
            box.get != nil
        }

        func cancel() {
            task?.cancel()
        }

        /// The outcome, waiting at most `seconds` for it; nil when there is none by then.
        func outcome(within seconds: Double) async -> Result<T, Error>? {
            let deadline = Date().addingTimeInterval(seconds)
            while true {
                if let r = box.get {
                    return r
                }
                if Date() >= deadline {
                    return nil
                }
                try? await Task.sleep(nanoseconds: 2_000_000)
            }
        }
    }

    /// Waits until `condition` holds, polling; a failure when it does not within `seconds`.
    @discardableResult
    func eventually(_ what: String, within seconds: Double = 2, file: StaticString = #filePath, line: UInt = #line,
                    _ condition: () async -> Bool) async -> Bool {
        let deadline = Date().addingTimeInterval(seconds)
        while !(await condition()) {
            if Date() >= deadline {
                XCTFail("timed out waiting for \(what)", file: file, line: line)
                return false
            }
            try? await Task.sleep(nanoseconds: 5_000_000)
        }
        return true
    }

    /// A server with the handlers `setup` registers, listening on a fresh in-memory name.
    func startServer(_ options: ServerOptions = ServerOptions(),
                     _ setup: (VRPCServer) throws -> Void) throws -> (VRPCServer, String) {
        let server = VRPCServer(options: options)
        do {
            try setup(server)
            return (server, try server.listen("mem://client-tests-" + UUID().uuidString))
        } catch {
            server.closeNow()
            throw error
        }
    }

    /// A client of `address`, connected (Go's `dial`).
    func connectedClient(_ address: String,
                         _ configure: (inout ClientOptions) -> Void = { _ in }) async throws -> VRPCClient {
        var options = ClientOptions()
        configure(&options)
        let client = try VRPCClient(address: address, options: options)
        do {
            try await client.connect()
        } catch {
            client.close()
            throw error
        }
        return client
    }

    func assertFails(_ code: VRPCError.Code, _ message: String? = nil, file: StaticString = #filePath,
                     line: UInt = #line, _ body: () async throws -> Void) async {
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

    // MARK: - client_test.go

    /// Go's TestCallPatterns: all four patterns through the client. Go's
    /// `receiveCap` arguments have no counterpart (the buffer is the credit
    /// window), and the incoming-stream handler reads its stream to the end
    /// (a Swift handler runs for the life of its stream).
    func testCallPatterns() async throws {
        let summed = Box<[Int64]>([])
        let (server, address) = try startServer { s in
            try s.addFunction("echo") { _, args in args }
            try s.addOutgoingStream("count") { _, args, out in
                let n = args.number?.int64Value ?? 0
                for i in 0..<n {
                    try await out.send(.number(.long(i)))
                }
            }
            try s.addIncomingStream("sum") { _, _, input in
                for try await v in input {
                    summed.with { $0.append(v.number?.int64Value ?? -1) }
                }
            }
            try s.addChat("rev") { _, _, input, out in
                for try await v in input {
                    try await out.send(v)
                }
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address)
        defer { c.close() }

        // unary
        let res = try await c.call("echo", "hi")
        XCTAssertEqual(res.string, "hi")

        // server stream
        let counted = try await c.getStream("count", 50)
        var got = 0
        for try await _ in counted {
            got += 1
        }
        XCTAssertEqual(got, 50, "count delivered \(got), want 50")

        // client stream
        let sink = try await c.putStream("sum")
        for i in 0..<10 {
            try await sink.send(.number(.long(Int64(i))))
        }
        try await sink.finish()
        await eventually("the server to take the ten values") { summed.get.count == 10 }
        XCTAssertEqual(summed.get, Array(0..<10))

        // chat (both ways)
        let chat = try await c.chat("rev")
        try await chat.outgoing.send("a")
        try await chat.outgoing.send("b")
        try await chat.outgoing.finish()
        var n = 0
        for try await _ in chat.incoming {
            n += 1
        }
        XCTAssertEqual(n, 2, "chat echoed \(n), want 2")
    }

    /// Go's TestHighThroughputStreamLossless: enough values that the credit
    /// (the client's window, Go's `WithStreamMaxPending(32)`) is replenished
    /// many times over; every value arrives.
    func testHighThroughputStreamLossless() async throws {
        let total: Int64 = 5000
        let (server, address) = try startServer { s in
            try s.addOutgoingStream("burst") { _, _, out in
                for i in 0..<total {
                    try await out.send(.number(.long(i)))
                }
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address) { $0.streamWindow = 32 }
        defer { c.close() }

        let burst = try await c.getStream("burst")
        var got: Int64 = 0
        var outOfOrder = 0
        for try await v in burst {
            if v.number?.int64Value != got {
                outOfOrder += 1
            }
            got += 1
        }
        XCTAssertEqual(got, total, "received \(got) of \(total) (lossy)")
        XCTAssertEqual(outOfOrder, 0)
    }

    /// Go's TestCallErrorAndUnknown.
    func testCallErrorAndUnknown() async throws {
        let (server, address) = try startServer { s in
            try s.addFunction("boom") { _, _ in
                throw VRPCError(.invalidArgument, "bad")
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address)
        defer { c.close() }

        await assertFails(.invalidArgument) {
            _ = try await c.call("boom")
        }
        await assertFails(.notFound) {
            _ = try await c.call("nope")
        }
    }

    /// Go's TestMetadataInjection.
    func testMetadataInjection() async throws {
        let seen = Box<Metadata?>(nil)
        let (server, address) = try startServer { s in
            try s.addFunction("trace") { ctx, _ in
                seen.with { $0 = ctx.metadata }
                return "ok"
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address) { $0.metadata = { ["traceparent": "abc"] } }
        defer { c.close() }

        _ = try await c.call("trace")
        XCTAssertEqual(seen.get?["traceparent"], "abc", "server metadata = \(String(describing: seen.get))")
    }

    /// Go's TestMetricsRecorded.
    func testMetricsRecorded() async throws {
        let (server, address) = try startServer { s in
            try s.addFunction("echo") { _, args in args }
        }
        defer { server.closeNow() }
        let rec = Recorder()
        let c = try await connectedClient(address) { $0.metrics = rec }
        defer { c.close() }

        for i in 0..<3 {
            _ = try await c.call("echo", .number(.long(Int64(i))))
        }
        await eventually("RequestEnd to be recorded for every call") { rec.ends.count >= 3 }
        let ends = rec.ends
        XCTAssertEqual(rec.begins.count, 3, "begin")
        XCTAssertEqual(ends.count, 3, "end")
        XCTAssertEqual(ends.filter { $0.code != .ok }.count, 0, "errs")
    }

    /// Go's TestReconnectFailsInFlight: a call in flight when the connection
    /// is re-established under it fails at once with Unavailable (the default
    /// policy), not when its timeout passes. Go calls `Reconnect()`, as the
    /// test calls `reconnect()`.
    func testReconnectFailsInFlight() async throws {
        let hold = Gate()
        let started = Box(false)
        let (server, address) = try startServer { s in
            try s.addFunction("hold") { _, _ in
                started.with { $0 = true }
                await hold.wait()
                return "late"
            }
        }
        defer { server.closeNow() }
        defer { hold.open() }
        // A long call timeout: a fail-fast result proves the policy, not the timer.
        let c = try await connectedClient(address) { $0.timeout = 10 }
        defer { c.close() }

        let call = Running { try await c.call("hold") }
        await eventually("the handler to start") { started.get }
        try await c.reconnect()

        guard let outcome = await call.outcome(within: 2) else {
            XCTFail("the call in flight did not fail fast on reconnect")
            return
        }
        switch outcome {
        case .success(let v):
            XCTFail("the call in flight succeeded with \(v)")
        case .failure(let e as VRPCError):
            XCTAssertEqual(e.code, .unavailable, "in-flight call: \(e), want Unavailable (fail-fast)")
            XCTAssertEqual(e.message, "connection lost during reconnect")
        case .failure(let e):
            XCTFail("in-flight call: \(e), want Unavailable (fail-fast)")
        }
        // As Go's Reconnect, the client is connected again.
        await eventually("the client to reconnect") { c.isConnected }
        XCTAssertGreaterThanOrEqual(c.reconnects, 1)
    }

    /// Go's TestReconnectBackoffAutoReestablish, over TCP: the server goes
    /// away, and the client, retrying with back-off, connects by itself to the
    /// one that takes its place on the same address.
    func testReconnectBackoffAutoReestablish() async throws {
        func newServer(_ address: String) throws -> (VRPCServer, String) {
            let s = VRPCServer()
            do {
                try s.addFunction("ping") { _, _ in "pong" }
                return (s, try s.listen(address))
            } catch {
                s.closeNow()
                throw error
            }
        }
        let (serverA, address) = try newServer("127.0.0.1:0")
        defer { serverA.closeNow() }
        var options = ClientOptions()
        options.reconnect = ReconnectPolicy(initialBackoff: 0.02, maxBackoff: 0.1, maxAttempts: -1, jitter: true)
        let c = try VRPCClient(address: address, options: options)
        defer { c.close() }
        try await c.connect()
        let pong = try await c.call("ping")
        XCTAssertEqual(pong.string, "pong")

        await serverA.close()
        try await Task.sleep(nanoseconds: 120_000_000)
        await eventually("the client to see its server go") { !c.isConnected }
        let (serverB, _) = try newServer(address)
        defer { serverB.closeNow() }

        guard await eventually("the client to reconnect by itself (back-off)", within: 3, { c.isConnected }) else {
            return
        }
        let again = try await c.call("ping")
        XCTAssertEqual(again.string, "pong")
    }

    /// Go's TestLifecycle. Go's `SetMonitor` (a hook given each call's elapsed
    /// time) has no Swift counterpart but the metrics' `requestEnd`, which
    /// carries the same; `Stats()["requests"]` is `requests`, `IsActive` is
    /// `isConnected`, `SetTimeout(2000)` is `timeout = 2`.
    func testLifecycle() async throws {
        let (server, address) = try startServer { s in
            try s.addFunction("echo") { _, args in args }
        }
        defer { server.closeNow() }
        let monitor = Recorder()
        let c = try await connectedClient(address) { $0.metrics = monitor }
        defer { c.close() }
        c.timeout = 2
        XCTAssertEqual(c.timeout, 2)

        XCTAssertNotEqual(c.clientId, 0, "ClientId should be non-zero")
        XCTAssertTrue(c.isConnected, "IsActive should be true after Connect")
        _ = try await c.call("echo", 1)
        XCTAssertGreaterThanOrEqual(c.requests, 1, "Stats requests")

        await eventually("the per-call monitor to be called") { !monitor.ends.isEmpty }
        for end in monitor.ends {
            XCTAssertEqual(end.method, "echo")
            XCTAssertGreaterThanOrEqual(end.elapsed, 0)
        }

        // Close is idempotent.
        c.close()
        c.close()
        XCTAssertFalse(c.isConnected, "IsActive should be false after Close")
    }

    /// Go's TestConnectContextCanceled: connecting with a cancelled context
    /// fails. The Swift context is the task: `connect()` in a task that is
    /// cancelled must fail rather than dial an address nothing answers at
    /// (TEST-NET-1), which would take the dial timeout (30 s by default).
    func testConnectContextCanceled() async throws {
        let c = try VRPCClient(address: "192.0.2.1:9")
        defer { c.close() }
        let connecting = Running { () -> Void in
            withUnsafeCurrentTask { task in // cancelled before it connects
                if let task {
                    task.cancel()
                }
            }
            XCTAssertTrue(Task.isCancelled)
            try await c.connect()
        }
        guard let outcome = await connecting.outcome(within: 3) else {
            c.close() // ends the dial
            let closed = await connecting.outcome(within: 2)
            XCTFail("connect() in a cancelled task did not fail within 3 s: it waits for the dial; once the client "
                    + "was closed: \(closed.map { "\($0)" } ?? "still waiting")")
            return
        }
        if case .success = outcome {
            XCTFail("expected connect() to fail in a cancelled task")
        }
    }

    /// Go's TestCredentialAuth.
    func testCredentialAuth() async throws {
        struct Denied: Error {}
        let (server, address) = try startServer { s in
            s.setAuthenticator { _, credential in
                guard credential?.string == "sekret" else {
                    throw Denied()
                }
                return "alice"
            }
            try s.addFunction("ping") { _, _ in "pong" }
        }
        defer { server.closeNow() }

        // A wrong or absent credential is rejected at the handshake.
        let bad = try VRPCClient(address: address)
        defer { bad.close() }
        do {
            try await bad.connect()
            do {
                _ = try await bad.call("ping")
                XCTFail("expected the call to fail without a valid credential")
            } catch {
            }
        } catch {
        }
        bad.close()

        // The right one authenticates.
        let good = try VRPCClient(address: address)
        defer { good.close() }
        good.setCredential("sekret")
        try await good.connect()
        let pong = try await good.call("ping")
        XCTAssertEqual(pong.string, "pong")
    }

    // MARK: - options_test.go

    /// Go's TestDefaultClientConfig: Go's defaults, in `ClientOptions`.
    func testDefaultClientConfig() throws {
        let o = ClientOptions()
        XCTAssertEqual(o.sendQueueCapacity, 1024, "sendingCap (DefaultSendingCap)")
        XCTAssertEqual(o.timeout, 1, "timeoutMls (DefaultTimeoutMls 1000)")
        XCTAssertEqual(o.streamWindow, 4096, "maxPending (DefaultMaxPending)")
        XCTAssertEqual(o.maxFrameSize, 16 * 1024 * 1024, "maxFrameSize (MaxFrameSize)")
        XCTAssertEqual(o.dialTimeout, 30, "dialTimeout (DefaultDialTimeout)")
        XCTAssertEqual(o.keepAlive, 15, "keepAlive (KeepAlivePeriod)")
        XCTAssertEqual(o.writeTimeout, 10, "writeTimeout (DefaultTimeout)")
        XCTAssertEqual(o.maxConcurrentReverseCalls, 1024, "maxConcurrentInbound (DefaultMaxConcurrentInbound)")
        XCTAssertTrue(o.logger is SilentLogger, "logger should default to a no-op logger")
        XCTAssertTrue(o.metrics is NoMetrics, "metrics should default to no-op metrics")
        XCTAssertNil(o.metadata, "metadata injector should default to nil")
        XCTAssertNil(o.reconnect.replayUnary, "reconnect policy: fail-fast")
        XCTAssertEqual(o.reconnect.maxAttempts, 0, "reconnect policy: no retry")
        XCTAssertEqual(o.reconnect.initialBackoff, 0.1, "DefaultInitialBackoff")
        XCTAssertEqual(o.reconnect.maxBackoff, 30, "DefaultMaxBackoff")
        XCTAssertFalse(o.reconnect.jitter)

        // A client takes them as they are.
        let c = try VRPCClient(address: "mem://client-tests-unused-" + UUID().uuidString, options: o)
        defer { c.close() }
        XCTAssertEqual(c.timeout, 1)
        XCTAssertEqual(c.initiator.setup.window, 4096)
        XCTAssertEqual(c.responder.setup.maxRequests, 1024)
        XCTAssertTrue(c.log.silent)
    }

    /// Go's TestClientOptionsApplied: each option set reaches the client.
    func testClientOptionsApplied() throws {
        var o = ClientOptions()
        o.sendQueueCapacity = 7
        o.timeout = 0.123
        o.streamWindow = 9
        o.keepAlive = 2
        o.writeTimeout = 3
        o.maxFrameSize = 4096
        o.dialTimeout = 5
        o.metrics = NoMetrics()
        o.metadata = { ["k": "v"] }
        o.logger = SilentLogger()
        o.reconnect = ReconnectPolicy(replayUnary: { _ in true }, initialBackoff: 0.007, maxBackoff: 8,
                                      maxAttempts: 5, jitter: true)

        let c = try VRPCClient(address: "mem://client-tests-unused-" + UUID().uuidString, options: o)
        defer { c.close() }
        XCTAssertEqual(c.options.sendQueueCapacity, 7, "sendingCap")
        XCTAssertEqual(c.timeout, 0.123, "timeoutMls")
        XCTAssertEqual(c.initiator.setup.defaultTimeout(), 0.123, "timeoutMls")
        XCTAssertEqual(c.options.streamWindow, 9, "maxPending")
        XCTAssertEqual(c.initiator.setup.window, 9, "maxPending")
        XCTAssertEqual(c.responder.setup.window, 9, "maxPending")
        XCTAssertEqual(c.options.keepAlive, 2, "keepAlive")
        XCTAssertEqual(c.options.writeTimeout, 3, "writeTimeout")
        XCTAssertEqual(c.options.maxFrameSize, 4096, "maxFrameSize")
        XCTAssertEqual(c.options.dialTimeout, 5, "dialTimeout")
        XCTAssertEqual(c.options.metadata?()?["k"], "v", "metadata injector not applied")
        XCTAssertEqual(c.initiator.setup.metadata?()?["k"], "v", "metadata injector not applied")
        XCTAssertEqual(c.options.reconnect.maxAttempts, 5, "reconnect policy not applied")
        XCTAssertNotNil(c.options.reconnect.replayUnary, "reconnect policy not applied")
        XCTAssertTrue(c.options.reconnect.jitter, "reconnect policy not applied")
        XCTAssertEqual(c.options.reconnect.initialBackoff, 0.007)
        XCTAssertEqual(c.options.reconnect.maxBackoff, 8)
    }

    /// Go's TestNilLoggerAndMetricsCoerced. A nil logger or metrics cannot be
    /// given in Swift (`ClientOptions.logger` and `.metrics` are not
    /// optional); the one place a missing logger can reach is the engine's
    /// `Log`, which must make it the silent one.
    func testNilLoggerAndMetricsCoerced() {
        let log = Log(nil)
        XCTAssertTrue(log.silent, "a nil logger must be coerced to the no-op logger")
        log(.error, "nobody hears this") // and using it does nothing
    }

    // MARK: - interceptor_test.go

    /// Go's TestUnaryInterceptorRetry: a retry interceptor re-invokes on a
    /// retryable Unavailable, classified with `VRPCError.code(of:)`.
    func testUnaryInterceptorRetry() async throws {
        let calls = Box(0)
        let (server, address) = try startServer { s in
            try s.addFunction("flaky") { _, _ in
                let n = calls.with { n -> Int in
                    n += 1
                    return n
                }
                if n == 1 {
                    throw VRPCError(.unavailable, "transient")
                }
                return "ok"
            }
        }
        defer { server.closeNow() }
        let retry: ClientInterceptor = { method, args, options, next in
            do {
                return try await next(method, args, options)
            } catch let error where VRPCError.code(of: error) == .unavailable {
                return try await next(method, args, options) // one retry
            }
        }
        let c = try await connectedClient(address) { $0.interceptors = [retry] }
        defer { c.close() }

        let res = try await c.call("flaky")
        XCTAssertEqual(res.string, "ok")
        XCTAssertEqual(calls.get, 2, "server saw \(calls.get) calls, want 2 (one transient + one retry)")
    }

    /// Go's TestUnaryInterceptorOrderAndShortCircuit: interceptors run
    /// outermost first, and one can answer without reaching the server.
    func testUnaryInterceptorOrderAndShortCircuit() async throws {
        let served = Box(0)
        let (server, address) = try startServer { s in
            try s.addFunction("echo") { _, args in
                served.with { $0 += 1 }
                return args
            }
        }
        defer { server.closeNow() }

        let order = Box<[String]>([])
        func record(_ name: String) -> ClientInterceptor {
            return { method, args, options, next in
                order.with { $0.append(name) }
                return try await next(method, args, options)
            }
        }
        // "deny" short-circuits: it never calls next, so the server is not reached.
        let deny: ClientInterceptor = { _, _, _, _ in
            throw VRPCError(.unauthenticated, "denied")
        }
        let c = try await connectedClient(address) { $0.interceptors = [record("first"), record("second"), deny] }
        defer { c.close() }

        await assertFails(.unauthenticated) {
            _ = try await c.call("echo", "hi")
        }
        XCTAssertEqual(order.get, ["first", "second"], "interceptor order")
        XCTAssertEqual(served.get, 0, "server should not have been reached after a short-circuit")
    }
}
