//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Go's valueserver/integration_test.go (value-rpc v1.7.2), part 2: the
/// three stream patterns, flow control, half-close, cancellation of a stream,
/// slow consumers, many streams at once. Over `mem://`.
///
/// Go's `receiveCap` argument of GetStream / Chat (the client's buffer) has
/// no Swift counterpart; the client's `streamWindow`, which is its buffer and
/// its credit window, takes its value.
final class IntegrationStreamTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// Every value of `stream` to its end, failing the test past `seconds`.
    private func drain(_ stream: ValueStream, within seconds: Double = 3, _ what: String = "the stream",
                       file: StaticString = #filePath, line: UInt = #line) async throws -> [Value] {
        try await h.within(seconds, what, file: file, line: line) {
            var all: [Value] = []
            for try await v in stream {
                all.append(v)
            }
            return all
        }
    }

    // MARK: - The three patterns

    /// Go: TestServerStreaming: no phantom Null (BUG-4).
    func testServerStreaming() async throws {
        let (_, address) = try h.serve { s in
            try s.addOutgoingStream("count", args: .list(.number)) { _, args, out in
                let n = args.list?.value(at: 0).int64 ?? 0
                for i in 0..<n {
                    try await out.send(Value(i))
                }
            }
        }
        let c = try h.client(address) { $0.streamWindow = 16 }
        let got = try await drain(try await c.getStream("count", [5]))
        XCTAssertFalse(got.contains { $0.isNull }, "BUG-4: phantom Null delivered on stream")
        XCTAssertEqual(got.compactMap { $0.int64 }, [0, 1, 2, 3, 4])
    }

    /// Go: TestClientStreaming: the server takes every value and sees the end
    /// of the client's stream.
    func testClientStreaming() async throws {
        let sum = IntegrationBox<Int64>(0)
        let done = IntegrationGate()
        let (_, address) = try h.serve { s in
            // `.any` (not `.void`) so the call without arguments passes verification (BUG-2).
            try s.addIncomingStream("sum", args: .any) { _, _, input in
                for try await v in input {
                    sum.update { $0 += v.int64 ?? 0 }
                }
                done.open()
            }
        }
        let c = try h.client(address)
        let sink = try await c.putStream("sum")
        for i: Int64 in 1...4 {
            try await sink.send(Value(i))
        }
        try await sink.finish()
        try await h.waitFor("the server to observe the end of the client stream") { done.isOpen }
        XCTAssertEqual(sum.value, 10, "the server's sum of 1+2+3+4")
    }

    /// A put-stream handler with work to do before it reads tells the caller
    /// the stream is taken with `establish()`: the caller's open does not
    /// wait for that work, and its timeout does not expire meanwhile.
    /// Without it, the open waits for the first read, past the timeout.
    func testIncomingStreamEstablishBeforeReading() async throws {
        let sum = IntegrationBox<Int64>(0)
        let done = IntegrationGate()
        let (_, address) = try h.serve { s in
            try s.addIncomingStream("slow", args: .any) { _, _, input in
                input.establish()
                try await Task.sleep(nanoseconds: 600_000_000) // past the caller's timeout
                for try await v in input {
                    sum.update { $0 += v.int64 ?? 0 }
                }
                done.open()
            }
            try s.addIncomingStream("lazy", args: .any) { _, _, input in
                try await Task.sleep(nanoseconds: 600_000_000)
                for try await _ in input {}
            }
        }
        let c = try h.client(address) { $0.timeout = 0.3 }
        let started = Date()
        let sink = try await c.putStream("slow")
        XCTAssertLessThan(Date().timeIntervalSince(started), 0.3, "the open waited for the handler's work")
        for i: Int64 in 1...3 {
            try await sink.send(Value(i))
        }
        try await sink.finish()
        try await h.waitFor("the handler to read the stream") { done.isOpen }
        XCTAssertEqual(sum.value, 6)

        do {
            _ = try await c.putStream("lazy")
            XCTFail("the open of a stream no one took yet succeeded within the timeout")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .deadlineExceeded, "\(e)")
        }
    }

    /// Go: TestChatBidirectional: both ways at once; the client half-closes
    /// its side and still receives every echo, in order, without a phantom
    /// Null.
    func testChatBidirectional() async throws {
        let (_, address) = try h.serve { s in
            try s.addChat("echo") { _, _, input, out in
                for try await v in input where !v.isNull {
                    try await out.send(Value("echo:" + (v.string ?? "")))
                }
            }
        }
        let c = try h.client(address) { o in
            o.timeout = 5
            o.streamWindow = 16
        }
        let chat = try await c.chat("echo")
        let inputs = ["a", "bb", "ccc", "dddd"]
        let sender = Task {
            for s in inputs {
                try await chat.outgoing.send(Value(s))
            }
            try await chat.outgoing.finish() // half-close: the echoes must still come
        }
        let got = try await drain(chat.incoming)
        try await sender.value
        XCTAssertFalse(got.contains { $0.isNull }, "BUG-4: phantom Null in chat stream")
        XCTAssertEqual(got.compactMap { $0.string }, inputs.map { "echo:" + $0 })
    }

    // MARK: - Cancellation

    /// Go: TestClientContextCancelStream: giving a stream up tears it down:
    /// the client's stream ends at once and the server's handler is
    /// cancelled. Swift's two ways to give it up: `cancel()`, and cancelling
    /// the task that reads it (whose stream is then dropped).
    func testClientContextCancelStream() async throws {
        let started = IntegrationBox(0)
        let cancelled = IntegrationBox(0)
        let (_, address) = try h.serve { s in
            try s.addOutgoingStream("hold") { _, _, out in
                out.establish() // Go's handler returns its channel at once: the stream is ready
                started.update { $0 += 1 }
                do {
                    try await Task.sleep(nanoseconds: 60_000_000_000)
                } catch {
                    cancelled.update { $0 += 1 }
                    throw error
                }
            }
        }
        let c = try h.client(address) { $0.streamWindow = 4 }

        // cancel()
        let stream = try await c.getStream("hold")
        try await h.waitFor("the handler to start") { started.value == 1 }
        stream.cancel()
        let ended = try await h.within(3, "the cancelled stream to end") { () -> Result<Int, Error> in
            do {
                var n = 0
                for try await _ in stream {
                    n += 1
                }
                return .success(n)
            } catch {
                return .failure(error)
            }
        }
        switch ended {
        case .success(let n):
            XCTAssertEqual(n, 0, "values after cancel()")
        case .failure(let e):
            XCTAssertEqual(e as? VRPCError, VRPCError(.canceled, "request \(stream.requestId) canceled"))
        }
        try await h.waitFor("the server's handler to be cancelled") { cancelled.value == 1 }

        // Cancelling the reading task.
        let reader = Task { () -> Int in
            let s = try await c.getStream("hold")
            var n = 0
            for try await _ in s {
                n += 1
            }
            return n
        }
        try await h.waitFor("the second handler to start") { started.value == 2 }
        reader.cancel()
        let outcome = try await h.within(3, "the cancelled reader") {
            await reader.result
        }
        if case .success(let n) = outcome {
            XCTFail("the reader of a cancelled task ended normally after \(n) values")
        }
        try await h.waitFor("the second handler to be cancelled") { cancelled.value == 2 }
    }

    // MARK: - Flow control

    /// Go: TestHighThroughputStreamLossless: a fast producer through a chat
    /// echo loses nothing to full buffers (credit-based flow control both
    /// ways, windows of 64).
    func testHighThroughputStreamLossless() async throws {
        let n = 50_000
        let (_, address) = try h.serve(options: { $0.streamWindow = 64 }) { s in
            try s.addChat("echo") { _, _, input, out in
                for try await v in input {
                    try await out.send(v)
                }
            }
        }
        let c = try h.client(address) { o in
            o.timeout = 60
            o.streamWindow = 64
        }
        let chat = try await c.chat("echo")
        let sender = Task {
            for i in 0..<n {
                try await chat.outgoing.send(Value(Int64(i)))
            }
            try await chat.outgoing.finish()
        }
        let got = try await h.within(20, "\(n) echoes") { () -> Int in
            var got = 0
            for try await _ in chat.incoming {
                got += 1
            }
            return got
        }
        try await sender.value
        XCTAssertEqual(got, n, "inbound stream truncated: flow-control regression")
    }

    /// Go: TestInboundOverflowSurfaced (#13): a peer that ignores its credit
    /// and floods a put stream overruns the server's buffer; the server says
    /// so with an ErrorResponse rather than dropping values silently. Driven
    /// by a raw connection, as a well-behaved client cannot do it. Go's
    /// IncomingQueueCap and DefaultMaxPending of 4 are the server's window.
    func testInboundOverflowSurfaced() async throws {
        let (_, address) = try h.serve(options: { $0.streamWindow = 4 }) { s in
            try s.addIncomingStream("blackhole") { _, _, _ in
                // Never reads its input; stays until the stream is torn down.
                try await Task.sleep(nanoseconds: 60_000_000_000)
            }
        }
        let raw = try IntegrationRawPeer(mem: address)
        h.onShutdown { raw.close() }
        try await raw.shake()

        let rid: Int64 = 1
        raw.send(.clientRequest(.putStreamRequest, requestId: rid, function: "blackhole", arguments: .null,
                                timeoutMillis: 0, metadata: nil))
        // The initial credit comes once the request is registered: flooding
        // after it, the values reach the stream's buffer.
        var credit: Int64?
        while credit == nil {
            guard let m = try await raw.next() else {
                XCTFail("no initial credit grant")
                return
            }
            if m.type == .streamCredit {
                credit = m.number(.credit)?.int64Value
            }
        }
        XCTAssertEqual(credit, 4, "the window, granted first")

        // Far more than the window, ignoring StreamCredit.
        for i: Int64 in 0..<500 {
            raw.send(.streamValue(requestId: .long(rid), value: Value(i)))
        }
        var answer: Envelope?
        while answer == nil {
            guard let m = try await raw.next() else {
                XCTFail("expected an error response for the overflow; the server said nothing more")
                return
            }
            if m.type == .errorResponse {
                answer = m
            }
        }
        XCTAssertEqual(answer?.requestId, rid)
        XCTAssertEqual(answer?.vrpcError,
                       VRPCError(.resourceExhausted, "inbound stream 1 truncated: client exceeded flow-control credit"))
    }

    /// Go: TestLargeServerStream: many more values than the window, in order,
    /// none lost, no phantom Null (the throttle path).
    func testLargeServerStream() async throws {
        let n = 10_000
        let (_, address) = try h.serve { s in
            try s.addOutgoingStream("range") { _, _, out in
                for i in 0..<n {
                    try await out.send(Value(Int64(i)))
                }
            }
        }
        let c = try h.client(address) { o in
            o.timeout = 5
            o.streamWindow = 256
        }
        let got = try await drain(try await c.getStream("range"), within: 15)
        XCTAssertEqual(got.count, n)
        var expected: Int64 = 0
        for v in got {
            XCTAssertFalse(v.isNull, "BUG-4: phantom Null on large stream")
            guard v.int64 == expected else {
                XCTFail("value \(expected) out of order: got \(v)")
                return
            }
            expected += 1
        }
    }

    /// Go: TestMultipleConcurrentStreams: eight streams on one connection at
    /// once, each with exactly its own values, in order.
    func testMultipleConcurrentStreams() async throws {
        let (_, address) = try h.serve { s in
            try s.addOutgoingStream("seq", args: .list(.number, .number)) { _, args, out in
                let start = args.list?.value(at: 0).int64 ?? 0
                let count = args.list?.value(at: 1).int64 ?? 0
                for i in 0..<count {
                    try await out.send(Value(start + i))
                }
            }
        }
        let c = try h.client(address) { o in
            o.timeout = 5
            o.streamWindow = 64
        }
        let streams = 8
        let per: Int64 = 500
        let failures = IntegrationBox<[String]>([])
        try await h.within(15, "\(streams) concurrent streams") {
            await withTaskGroup(of: Void.self) { group in
                for base in 0..<Int64(streams) {
                    group.addTask {
                        do {
                            let s = try await c.getStream("seq", [Value(base * per), Value(per)])
                            var want = base * per
                            for try await v in s where !v.isNull {
                                if v.int64 != want {
                                    failures.update { $0.append("stream \(base): got \(v) want \(want) (cross-talk?)") }
                                    return
                                }
                                want += 1
                            }
                            if want != base * per + per {
                                failures.update { $0.append("stream \(base) incomplete: ended at \(want)") }
                            }
                        } catch {
                            failures.update { $0.append("stream \(base): \(error)") }
                        }
                    }
                }
            }
        }
        XCTAssertEqual(failures.value, [])
    }

    /// Go: TestSlowStreamConsumerDoesNotBlockOthers (BUG-6): a stream nobody
    /// reads fills its buffer, and the other requests of the same connection
    /// go on.
    func testSlowStreamConsumerDoesNotBlockOthers() async throws {
        let stopProducing = IntegrationGate()
        let produced = IntegrationBox<Int64>(0)
        let (_, address) = try h.serve { s in
            try s.addFunction("square", args: .list(.number), result: .number) { _, args in
                let n = args.list?.value(at: 0).int64 ?? 0
                return Value(n * n)
            }
            // Emits until the test ends or the stream is torn down.
            try s.addOutgoingStream("firehose") { _, _, out in
                var i: Int64 = 0
                while !stopProducing.isOpen {
                    try await out.send(Value(i))
                    i += 1
                    produced.set(i)
                }
            }
        }
        defer { stopProducing.open() }
        let c = try h.client(address) { $0.timeout = 5 }

        // Opened and deliberately never read: a stuck consumer.
        let stream = try await c.getStream("firehose")
        // Give the server a moment to fill the stream's window.
        try await Task.sleep(nanoseconds: 200_000_000)
        XCTAssertGreaterThan(produced.value, 0, "the firehose sent nothing")

        // Unary calls on the same connection still complete promptly.
        try await h.within(4, "200 calls behind a stuck stream (BUG-6 head-of-line blocking)") {
            for i: Int64 in 1...200 {
                let res = try await c.call("square", [Value(i)])
                XCTAssertEqual(res.int64, i * i)
            }
        }
        withExtendedLifetime(stream) {}
    }
}
