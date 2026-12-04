//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Go's valueserver/integration_test.go (value-rpc v1.7.2), part 1: unary
/// calls, errors, typed functions and verification, deadlines and
/// cancellation, metadata, the logger, connecting, metrics, concurrency and
/// shutdown. Swift server and Swift client over `mem://` unless the test is
/// about the socket. Streams: `IntegrationStreamTests`; limits:
/// `IntegrationLimitsTests`; reconnects: `IntegrationReconnectTests`.
final class IntegrationTests: XCTestCase {
    private let h = IntegrationHarness()

    /// The trace id a caller puts in its context: Go's `ctx.Value(tpKey{})`.
    @TaskLocal static var traceparent: String?
    /// What the server's metadata extractor binds for the handler.
    @TaskLocal static var span: String?

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// A handler that waits until its request is cancelled, then answers as
    /// a Go handler returning `ctx.Err()`; `started` opens when it runs,
    /// `cancelled` when it was woken.
    private func addBlock(_ s: VRPCServer, _ name: String = "block", started: IntegrationGate? = nil,
                          cancelled: IntegrationGate? = nil, sawCancel: IntegrationBox<Bool>? = nil) throws {
        try s.addFunction(name) { ctx, _ in
            started?.open()
            do {
                try await Task.sleep(nanoseconds: 60_000_000_000)
            } catch {
                sawCancel?.set(ctx.isCancelled)
                cancelled?.open()
                throw error
            }
            return "late"
        }
    }

    // MARK: - Unary calls and typed functions

    /// Go: TestUnaryCall.
    func testUnaryCall() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("echo", args: .list(.string), result: .string) { _, args in
                Value("echo:" + (args.list?.value(at: 0).string ?? ""))
            }
        }
        let c = try h.client(address)
        let res = try await c.call("echo", ["hi"])
        XCTAssertEqual(res.string, "echo:hi")
    }

    /// Go: TestUnaryCall_ServerError. A handler's plain error reaches the
    /// caller as `Internal "function boom: kaboom"`.
    func testUnaryCallServerError() async throws {
        let (_, address) = try h.serve { s in
            // Args `.any`, not `.void`, so that the handler runs (Go's note on BUG-2).
            try s.addFunction("boom", args: .any, result: .string) { _, _ in
                throw IntegrationFailure("kaboom")
            }
        }
        let c = try h.client(address)
        await h.expectError(.internal, "function boom: kaboom") {
            try await c.call("boom")
        }
    }

    /// Go: TestVoidArgsAccepted (BUG-2): a `.void` function takes a call
    /// without arguments (Null on the wire).
    func testVoidArgsAccepted() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("ping", args: .void, result: .string) { _, _ in
                "pong"
            }
        }
        let c = try h.client(address)
        let res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong", "BUG-2: a Void function called without arguments")
    }

    /// Go: TestUnaryCall_UnknownFunction.
    func testUnaryCallUnknownFunction() async throws {
        let (_, address) = try h.serve { _ in }
        let c = try h.client(address)
        await h.expectError(.notFound, "function not found nope") {
            try await c.call("nope")
        }
    }

    /// Go: TestWrongArgTypeRejected: arguments are verified against the
    /// function's `TypeDef` before the handler runs.
    func testWrongArgTypeRejected() async throws {
        let ran = IntegrationBox(false)
        let (_, address) = try h.serve { s in
            try s.addFunction("needsNumber", args: .list(.number), result: .number) { _, args in
                ran.set(true)
                return args.list?.value(at: 0) ?? .null
            }
        }
        let c = try h.client(address)
        await h.expectError(.invalidArgument, "function 'needsNumber' invalid args") {
            try await c.call("needsNumber", ["not a number"])
        }
        XCTAssertFalse(ran.value, "the handler ran with arguments that failed verification")
    }

    /// Go: TestErrorCodes: codes round-trip, for the server's own refusals
    /// and the handler's, and the caller branches on the code.
    func testErrorCodes() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("bad") { _, _ in
                throw VRPCError(.invalidArgument, "bad input")
            }
            try s.addFunction("boom") { _, _ in
                throw IntegrationFailure("kaboom") // a plain error: Internal
            }
        }
        let c = try h.client(address)
        await h.expectError(.notFound, "function not found missing") {
            try await c.call("missing")
        }
        let bad = await h.expectError(.invalidArgument, "function bad: bad input") {
            try await c.call("bad")
        }
        // Go's errors.As(err, &*valuerpc.Error) and CodeOf, and its Error().
        XCTAssertEqual(VRPCError.code(of: bad), .invalidArgument)
        XCTAssertEqual(bad.map { "\($0)" }, "vrpc InvalidArgument: function bad: bad input")
        await h.expectError(.internal, "function boom: kaboom") {
            try await c.call("boom")
        }
    }

    /// Go: TestServerSurvivesHandlerPanic. Adapted: Swift has no recoverable
    /// panic (a trap ends the process by design), so the handler fails with an
    /// error the server does not expect; the server answers `Internal` and
    /// serves on. (Go's panicking call got no answer at all.)
    func testServerSurvivesHandlerFailure() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("boom") { _, _ in
                throw IntegrationFailure("handler exploded")
            }
            try s.addFunction("ok", args: .any, result: .string) { _, _ in
                "alive"
            }
        }
        let c = try h.client(address) { $0.timeout = 0.5 }
        await h.expectError(.internal, "function boom: handler exploded") {
            try await c.call("boom")
        }
        c.timeout = 3
        let res = try await c.call("ok")
        XCTAssertEqual(res.string, "alive", "the server did not survive a failing handler")
    }

    // MARK: - Deadlines and cancellation

    /// Go: TestHandlerReceivesSLADeadline: the client's timeout travels as
    /// the SLA and becomes the handler's deadline.
    func testHandlerReceivesSLADeadline() async throws {
        let seen = IntegrationBox<[Double?]>([])
        let (_, address) = try h.serve { s in
            try s.addFunction("checkDeadline") { ctx, _ in
                seen.update { $0.append(ctx.remainingTime) }
                return "ok"
            }
        }
        let c = try h.client(address) { $0.timeout = 2 } // sent as the SLA of the request
        _ = try await c.call("checkDeadline")
        XCTAssertEqual(seen.value.count, 1)
        let left = seen.value.first ?? nil
        XCTAssertNotNil(left, "the handler's context carried no deadline despite the client SLA")
        if let left {
            XCTAssertGreaterThan(left, 0)
            XCTAssertLessThanOrEqual(left, 2)
        }
    }

    /// Go: TestUnaryHandlerContextCanceled: a call the client gives up on
    /// (its timeout sends CancelRequest) has its handler cancelled.
    func testUnaryHandlerContextCanceled() async throws {
        let cancelled = IntegrationGate()
        let sawCancel = IntegrationBox(false)
        let (_, address) = try h.serve { s in
            try addBlock(s, cancelled: cancelled, sawCancel: sawCancel)
        }
        let c = try h.client(address) { $0.timeout = 0.2 } // times out, which sends CancelRequest
        let e = await h.expectError(.deadlineExceeded) {
            try await c.call("block")
        }
        // The client's timer and the server's deadline (the same 200 ms) race.
        if let e {
            XCTAssertTrue(["timeout error", "function block: context deadline exceeded"].contains(e.message), "\(e)")
        }
        try await h.waitFor("the handler's context to be cancelled") { cancelled.isOpen }
        XCTAssertTrue(sawCancel.value, "RequestContext.isCancelled was false in the cancelled handler")
    }

    /// Go: TestClientContextCancelUnary. Cancelling the calling task ends the
    /// call with `CancellationError` (Go's context.Canceled), though the
    /// timeout is long; the server's handler is told.
    func testClientContextCancelUnary() async throws {
        let started = IntegrationGate()
        let cancelled = IntegrationGate()
        let (_, address) = try h.serve { s in
            try addBlock(s, started: started, cancelled: cancelled)
        }
        let c = try h.client(address) { $0.timeout = 60 } // long: the task, not the timer, ends the call
        let call = Task {
            try await c.call("block")
        }
        try await h.waitFor("the call to reach the server") { started.isOpen }
        call.cancel()
        let outcome = try await h.within(3, "the cancelled call") {
            await call.result
        }
        switch outcome {
        case .success(let v):
            XCTFail("got the result \(v), want CancellationError")
        case .failure(let e):
            XCTAssertTrue(e is CancellationError, "got \(type(of: e)): \(e), want CancellationError")
        }
        try await h.waitFor("the handler to be cancelled") { cancelled.isOpen }
    }

    /// Go: TestClientContextDeadlineUnary. Adapted: Swift has no context
    /// deadline; a call's own timeout (`CallOptions.timeout`) shorter than the
    /// client's is its analogue, and is also sent as the SLA. Either side may
    /// expire first: both give DeadlineExceeded.
    func testClientContextDeadlineUnary() async throws {
        let (_, address) = try h.serve { s in
            try addBlock(s)
        }
        let c = try h.client(address) { $0.timeout = 60 }
        let started = Date()
        let e = await h.expectError(.deadlineExceeded) {
            try await c.call("block", .null, options: CallOptions(timeout: 0.15))
        }
        if let e {
            XCTAssertTrue(["timeout error", "function block: context deadline exceeded"].contains(e.message), "\(e)")
        }
        XCTAssertLessThan(Date().timeIntervalSince(started), 3, "the call's own deadline was not applied")
    }

    // MARK: - Metadata, logger

    /// Go: TestMetadataPropagation. The client's injector reads the caller's
    /// context (a task-local here) and its metadata reaches the handler, both
    /// as the raw metadata and through the server's metadata extractor (Go's
    /// `WithMetadataExtractor`), which binds a task-local for the handler as
    /// Go's derives the handler's context.
    func testMetadataPropagation() async throws {
        let got = IntegrationBox<Metadata?>(nil)
        let current = IntegrationBox<Metadata?>(nil)
        let extracted = IntegrationBox<String?>(nil)
        let (_, address) = try h.serve(options: { o in
            o.metadataExtractor = { metadata, run in
                try await IntegrationTests.$span.withValue(metadata["traceparent"]) {
                    try await run()
                }
            }
        }) { s in
            try s.addFunction("trace") { ctx, _ in
                got.set(ctx.metadata)
                current.set(RequestContext.current?.metadata)
                extracted.set(IntegrationTests.span)
                return "ok"
            }
        }
        let c = try h.client(address) { o in
            o.metadata = {
                ["traceparent": IntegrationTests.traceparent ?? "", "baggage": "x=1"]
            }
        }
        try await IntegrationTests.$traceparent.withValue("00-abc-def-01") {
            _ = try await c.call("trace")
        }
        XCTAssertEqual(got.value?["traceparent"], "00-abc-def-01", "handler metadata: \(String(describing: got.value))")
        XCTAssertEqual(got.value?["baggage"], "x=1", "handler metadata: \(String(describing: got.value))")
        XCTAssertEqual(current.value, got.value, "RequestContext.current in the handler")
        XCTAssertEqual(extracted.value, "00-abc-def-01", "the extractor's context in the handler")
    }

    /// The extractor wraps stream handlers too, runs only for requests that
    /// carry metadata (Go's `DecodeMetadata` gives nil for none), and fails
    /// the request when it throws or never runs the handler.
    func testMetadataExtractorEdges() async throws {
        let calls = IntegrationBox<Int>(0)
        let (_, address) = try h.serve(options: { o in
            o.metadataExtractor = { metadata, run in
                calls.set(calls.value + 1)
                switch metadata["mode"] {
                case "throw":
                    throw VRPCError(.unauthenticated, "bad trace header")
                case "skip":
                    return
                default:
                    try await IntegrationTests.$span.withValue(metadata["traceparent"]) {
                        try await run()
                    }
                }
            }
        }) { s in
            try s.addFunction("span") { _, _ in
                .string(StringValue(IntegrationTests.span ?? "none"))
            }
            try s.addOutgoingStream("spans") { _, _, out in
                try await out.send(.string(StringValue(IntegrationTests.span ?? "none")))
            }
        }
        let c = try h.client(address)

        // No metadata: no extractor.
        var r = try await c.call("span")
        XCTAssertEqual(r.string, "none")
        XCTAssertEqual(calls.value, 0, "the extractor ran for a request with no metadata")

        r = try await c.call("span", .null, options: CallOptions(metadata: ["traceparent": "t1"]))
        XCTAssertEqual(r.string, "t1")

        let stream = try await c.getStream("spans", .null, options: CallOptions(metadata: ["traceparent": "t2"]))
        var seen: [String] = []
        for try await v in stream {
            seen.append(v.string ?? "")
        }
        XCTAssertEqual(seen, ["t2"], "the stream handler ran inside the extractor")

        do {
            _ = try await c.call("span", .null, options: CallOptions(metadata: ["mode": "throw"]))
            XCTFail("an extractor that throws failed nothing")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .unauthenticated)
            XCTAssertEqual(e.message, "function span: bad trace header", "as a handler's error")
        }
        do {
            _ = try await c.call("span", .null, options: CallOptions(metadata: ["mode": "skip"]))
            XCTFail("an extractor that never ran the handler failed nothing")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .internal)
        }
        XCTAssertEqual(calls.value, 4)
    }

    /// Go: TestClientLogger: the client's diagnostics go to the injected
    /// logger. Go looks for its "connection established" debug entry; the
    /// Swift client words the same event "connected to …" (log texts are not
    /// part of the wire contract).
    func testClientLogger() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("ping") { _, _ in
                "pong"
            }
        }
        let logger = IntegrationLogger()
        let c = try h.client(address) { $0.logger = logger }
        try await c.connect()
        _ = try await c.call("ping")
        try await h.waitFor("a debug entry about the connection in the injected logger") {
            logger.entries.contains { $0.level == .debug && $0.message.contains("connected") }
        }
    }

    // MARK: - Connecting

    /// Go: TestConnectContextCanceled: connecting from a cancelled task (Go:
    /// an already cancelled context) fails promptly instead of waiting for
    /// the dial. 192.0.2.1 (TEST-NET-1) is unroutable; the dial timeout is cut
    /// to 2.5 s (Go: the 30 s default) so that a dial that ignores the
    /// cancellation fails the test quickly.
    func testConnectContextCanceled() async throws {
        let c = try h.client("192.0.2.1:9") { $0.dialTimeout = 2.5 }
        let started = Date()
        let outcome = try await h.within(5, "connect from a cancelled task") { () -> Result<Void, Error> in
            withUnsafeCurrentTask { $0?.cancel() } // cancelled before it connects
            do {
                try await c.connect()
                return .success(())
            } catch {
                return .failure(error)
            }
        }
        let took = Date().timeIntervalSince(started)
        guard case .failure(let error) = outcome else {
            XCTFail("connect succeeded from a cancelled task")
            return
        }
        XCTAssertLessThan(took, 2, "the cancelled dial was not aborted promptly: took \(took) s, then failed with "
            + "\(type(of: error)): \(error)")
    }

    /// Go: TestConnectDialTimeout: the dial timeout bounds a dial to an
    /// unreachable peer.
    func testConnectDialTimeout() async throws {
        let c = try h.client("192.0.2.1:9") { $0.dialTimeout = 0.2 } // TEST-NET-1: blackholed
        let started = Date()
        let outcome = try await h.within(5, "connect") { () -> Result<Void, Error> in
            do {
                try await c.connect()
                return .success(())
            } catch {
                return .failure(error)
            }
        }
        let took = Date().timeIntervalSince(started)
        guard case .failure(let error) = outcome else {
            XCTFail("expected the dial to an unroutable address to fail")
            return
        }
        XCTAssertLessThan(took, 3, "the dial was not bounded by the dial timeout: took \(took) s (\(error))")
    }

    // MARK: - Metrics

    private func registerMetricsFunctions(_ s: VRPCServer) throws {
        try s.addFunction("echo") { _, args in
            args
        }
        try s.addFunction("boom") { _, _ in
            throw VRPCError(.invalidArgument, "no")
        }
        try s.addOutgoingStream("count") { _, _, out in
            for i: Int64 in 0..<3 {
                try await out.send(Value(i))
            }
        }
    }

    /// The calls of Go's metrics tests: a result, an error, a stream of three.
    private func driveMetricsCalls(_ c: VRPCClient) async throws {
        _ = try await c.call("echo", "hi")
        await h.expectError(.invalidArgument, "function boom: no") {
            try await c.call("boom")
        }
        let s = try await c.getStream("count")
        let n = try await h.within(3, "the stream") { () -> Int in
            var n = 0
            for try await _ in s {
                n += 1
            }
            return n
        }
        XCTAssertEqual(n, 3)
    }

    private func checkMetrics(_ rec: IntegrationMetrics, file: StaticString = #filePath, line: UInt = #line) async throws {
        // The stream's end is counted when it is torn down: wait for all three.
        try await h.waitFor("the metrics to settle", file: file, line: line) { rec.snapshot.end >= 3 }
        let s = rec.snapshot
        XCTAssertEqual(s.begin, 3, "\(s)", file: file, line: line)
        XCTAssertEqual(s.end, 3, "\(s)", file: file, line: line)
        XCTAssertEqual(s.inFlight, 0, "in-flight gauge: \(s)", file: file, line: line)
        XCTAssertEqual(s.errors, 1, "error count (boom): \(s)", file: file, line: line)
        XCTAssertGreaterThanOrEqual(s.stream, 3, "stream throughput: \(s)", file: file, line: line)
    }

    /// Go: TestServerMetrics.
    func testServerMetrics() async throws {
        let rec = IntegrationMetrics()
        let (_, address) = try h.serve(options: { $0.metrics = rec }) { s in
            try registerMetricsFunctions(s)
        }
        let c = try h.client(address)
        try await driveMetricsCalls(c)
        try await checkMetrics(rec)
    }

    /// Go: TestClientMetrics.
    func testClientMetrics() async throws {
        let (_, address) = try h.serve { s in
            try registerMetricsFunctions(s)
        }
        let rec = IntegrationMetrics()
        let c = try h.client(address) { $0.metrics = rec }
        try await driveMetricsCalls(c)
        try await checkMetrics(rec)
    }

    // MARK: - Concurrency, shutdown

    /// Go: TestConcurrentUnaryCalls: 64 tasks share one client and one
    /// connection; each gets its own answers.
    func testConcurrentUnaryCalls() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("square", args: .list(.number), result: .number) { _, args in
                let n = args.list?.value(at: 0).int64 ?? 0
                return Value(n * n)
            }
        }
        let c = try h.client(address) { $0.timeout = 5 }
        let failures = IntegrationBox<[String]>([])
        let answered = IntegrationBox(0)
        let workers = 64
        let callsPer = 50
        try await h.within(15, "\(workers) workers × \(callsPer) calls") {
            await withTaskGroup(of: Void.self) { group in
                for w in 0..<workers {
                    group.addTask {
                        for i in 0..<callsPer {
                            let n = Int64(w * callsPer + i)
                            do {
                                let res = try await c.call("square", [Value(n)])
                                if res.int64 != n * n {
                                    failures.update {
                                        $0.append("square(\(n)) = \(res), want \(n * n) (answer routed to the wrong caller?)")
                                    }
                                    return
                                }
                                answered.update { $0 += 1 }
                            } catch {
                                failures.update { $0.append("n=\(n): \(error)") }
                                return
                            }
                        }
                    }
                }
            }
        }
        XCTAssertEqual(failures.value, [])
        XCTAssertEqual(answered.value, workers * callsPer)
    }

    /// Go: TestGracefulShutdown (BUG-14): `close()` drains and returns promptly.
    func testGracefulShutdown() async throws {
        let (server, address) = try h.serve { s in
            try s.addFunction("ping", args: .any, result: .string) { _, _ in
                "pong"
            }
        }
        let c = try h.client(address)
        _ = try await c.call("ping")
        c.close()
        try await h.within(5, "server.close() (the graceful drain)") {
            await server.close()
        }
    }
}
