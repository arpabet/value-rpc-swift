//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The two ends of the flow control of a stream, and the chaining of
/// interceptors: Go's `valuerpc` tests `pump_test.go` and
/// `interceptor_test.go`. Go's `StreamPump` (a goroutine per receiving
/// stream) is `StreamBuffer` here, which has no task of its own: the
/// connection's reader offers values without waiting and the application's
/// `next()` takes them; the sender waits on a `CreditGate`.
final class FlowControlTests: XCTestCase {

    // MARK: - Helpers

    /// State shared with tasks and threads, behind a lock.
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
            try? await Task.sleep(nanoseconds: 2_000_000)
        }
        return true
    }

    func long(_ i: Int) -> Value {
        .number(.long(Int64(i)))
    }

    // MARK: - pump_test.go

    /// Go's TestStreamPump_DeliversInOrderAndCloses: every value offered
    /// reaches the reader in order, and after the end of the stream (Go's
    /// `Close`) what was queued is still taken, then the end. Go's
    /// `maxPending` 0 means its default, 4096, the default window here.
    func testBufferDeliversInOrderAndCloses() async throws {
        let b = StreamBuffer(window: 4096) { _ in }
        let n = 100
        for i in 0..<n {
            XCTAssertEqual(b.offer(long(i)), .accepted, "offer \(i)")
        }
        b.end()
        XCTAssertEqual(b.offer(long(n)), .closed, "nothing is taken in after the end")
        XCTAssertFalse(b.isFinished, "what is queued is still to be taken")

        var got = 0
        while let v = try await b.next() {
            XCTAssertEqual(v.number?.int64Value, Int64(got), "out of order at \(got)")
            got += 1
        }
        XCTAssertEqual(got, n, "delivered \(got) values, want \(n)")
        let after = try await b.next()
        XCTAssertNil(after, "the end stays the end")
        XCTAssertTrue(b.isFinished)
    }

    /// Go's TestStreamPump_PushNeverBlocks (BUG-6): offering never waits,
    /// even when nobody reads; beyond the window it reports an overflow
    /// (the stream's owner then fails the stream, as Go's `Stop` ends it).
    func testOfferNeverBlocks() async throws {
        let b = StreamBuffer(window: 8) { _ in }
        let producer = Running { () -> (accepted: Int, overflow: Int, closed: Int) in
            var counts = (accepted: 0, overflow: 0, closed: 0)
            for i in 0..<1000 { // far more than the window; nobody reads
                switch b.offer(.number(.long(Int64(i)))) {
                case .accepted:
                    counts.accepted += 1
                case .overflow:
                    counts.overflow += 1
                case .closed:
                    counts.closed += 1
                }
            }
            return counts
        }
        guard let outcome = await producer.outcome(within: 2) else {
            XCTFail("offer blocked the producer: head-of-line blocking regression")
            return
        }
        let counts = try outcome.get()
        XCTAssertEqual(counts.accepted, 8)
        XCTAssertEqual(counts.overflow, 992, "expected overflow when the consumer never reads")
        XCTAssertEqual(counts.closed, 0)

        let truncated = VRPCError(.resourceExhausted, "stream 1 truncated: server exceeded flow-control credit")
        b.stop(truncated)
        do {
            let v = try await b.next()
            XCTFail("expected the stream's failure, got \(String(describing: v))")
        } catch let e as VRPCError {
            XCTAssertEqual(e, truncated)
        }
        XCTAssertTrue(b.isFinished)
        XCTAssertEqual(b.offer(long(1)), .closed)
    }

    /// Go's TestStreamPump_StopUnblocksStuckDelivery: stopping a stream
    /// releases whoever is stuck on it. There is no pump task here to be
    /// stuck; the parties that wait are a reader waiting for a value (the
    /// buffer's `stop` releases it) and a sender waiting for credit (the
    /// gate's `close` releases it). A value queued for a reader that walked
    /// away is dropped, and the stream still ends.
    func testStopUnblocksStuckDelivery() async throws {
        let walkedAway = StreamBuffer(window: 16) { _ in }
        XCTAssertEqual(walkedAway.offer(1), .accepted)
        walkedAway.stop(nil)
        let dropped = try await walkedAway.next()
        XCTAssertNil(dropped, "stop drops what is queued and ends the stream")
        XCTAssertTrue(walkedAway.isFinished)

        let empty = StreamBuffer(window: 16) { _ in }
        let reader = Running { try await empty.next() }
        try await Task.sleep(nanoseconds: 30_000_000)
        XCTAssertFalse(reader.isDone, "nothing to take: the reader waits")
        empty.stop(nil)
        guard let read = await reader.outcome(within: 2) else {
            reader.cancel()
            XCTFail("stop did not release the waiting reader")
            return
        }
        XCTAssertNil(try read.get(), "the reader gets the end")

        let gate = CreditGate()
        let sender = Running { await gate.acquire() }
        try await Task.sleep(nanoseconds: 30_000_000)
        XCTAssertFalse(sender.isDone, "no credit: the sender waits")
        gate.close()
        guard let sent = await sender.outcome(within: 2) else {
            sender.cancel()
            XCTFail("closing the gate did not release the waiting sender")
            return
        }
        XCTAssertEqual(try sent.get(), false, "a closed gate gives no credit")
        gate.grant(5)
        let again = await gate.acquire()
        XCTAssertFalse(again, "and it stays closed")
    }

    /// Go's TestStreamPump_ConcurrentPushClose: producers on several threads
    /// offer at once while a reader takes, then the stream ends. Every value
    /// taken in is given out, once, each producer's in its order.
    func testConcurrentPushClose() async throws {
        let b = StreamBuffer(window: 4096) { _ in }
        let reader = Running { () -> [Int64] in
            var got: [Int64] = []
            while let v = try await b.next() {
                got.append(v.number?.int64Value ?? -1)
            }
            return got
        }
        let accepted = Box(0)
        await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
            DispatchQueue.global().async {
                DispatchQueue.concurrentPerform(iterations: 8) { w in
                    var n = 0
                    for i in 0..<200 {
                        if b.offer(.number(.long(Int64(w * 1000 + i)))) == .accepted {
                            n += 1
                        }
                    }
                    accepted.with { $0 += n }
                }
                c.resume()
            }
        }
        b.end()
        guard let outcome = await reader.outcome(within: 5) else {
            reader.cancel()
            XCTFail("the reader did not see the end")
            return
        }
        let got = try outcome.get()
        XCTAssertEqual(accepted.get, 1600)
        XCTAssertEqual(got.count, 1600)
        var last = [Int64](repeating: -1, count: 8)
        for n in got {
            let w = Int(n / 1000)
            guard (0..<8).contains(w) else {
                XCTFail("a value nobody offered: \(n)")
                return
            }
            XCTAssertGreaterThan(n % 1000, last[w], "producer \(w) out of order")
            last[w] = n % 1000
        }
    }

    // MARK: - Credit (the other half of Go's pump: its delivery hook and the CreditGate)

    /// Taking values grants the sender credit again, in batches of half the
    /// window (Go's pump calls its `onDeliver` hook per value and the
    /// request batches the grants the same way); the end costs none.
    func testTakingGrantsCreditInBatches() async throws {
        let grants = Box<[Int64]>([])
        let b = StreamBuffer(window: 8) { n in grants.with { $0.append(n) } }
        for i in 0..<8 {
            XCTAssertEqual(b.offer(long(i)), .accepted)
        }
        XCTAssertEqual(grants.get, [], "nothing is granted for values not taken")
        for _ in 0..<3 {
            _ = try await b.next()
        }
        XCTAssertEqual(grants.get, [])
        _ = try await b.next()
        XCTAssertEqual(grants.get, [4], "half the window taken: granted again")
        for _ in 0..<4 {
            _ = try await b.next()
        }
        XCTAssertEqual(grants.get, [4, 4])
        b.end()
        let end = try await b.next()
        XCTAssertNil(end)
        XCTAssertEqual(grants.get, [4, 4], "the end is not a value taken")
    }

    /// The gate holds a sender until credit is granted, lets through no more
    /// than was granted, ignores a grant of nothing, and once closed lets a
    /// waiting sender go for good (Go's `CreditGate`).
    func testCreditGateHoldsSenderUntilGranted() async throws {
        let gate = CreditGate()
        let sent = Box(0)
        let sender = Running { () -> Int in
            while await gate.acquire() {
                sent.with { $0 += 1 }
            }
            return sent.get
        }
        try await Task.sleep(nanoseconds: 50_000_000)
        XCTAssertEqual(sent.get, 0, "no credit, nothing sent")
        gate.grant(3)
        await eventually("three sends") { sent.get == 3 }
        try await Task.sleep(nanoseconds: 30_000_000)
        XCTAssertEqual(sent.get, 3, "no more than was granted")
        gate.grant(0)
        gate.grant(-5)
        try await Task.sleep(nanoseconds: 30_000_000)
        XCTAssertEqual(sent.get, 3, "a grant of nothing or less is ignored")
        gate.grant(2)
        await eventually("five sends") { sent.get == 5 }
        gate.close()
        guard let outcome = await sender.outcome(within: 2) else {
            sender.cancel()
            XCTFail("closing the gate did not let the sender go")
            return
        }
        XCTAssertEqual(try outcome.get(), 5)
    }

    /// The unit form of Go's TestHighThroughputStreamLossless (the pump and
    /// the gate together): a sender that keeps to its credit never overflows
    /// the reader's buffer, whose grants keep it going; every value arrives,
    /// in order.
    func testCreditKeepsStreamLossless() async throws {
        let n = 20_000
        let window = 64
        let gate = CreditGate()
        let b = StreamBuffer(window: window) { granted in gate.grant(granted) }
        gate.grant(Int64(window)) // the window granted when the stream is established
        let reader = Running { () -> [Int64] in
            var got: [Int64] = []
            got.reserveCapacity(n)
            while let v = try await b.next() {
                got.append(v.number?.int64Value ?? -1)
            }
            return got
        }
        let sender = Running { () -> Int in
            var refused = 0
            for i in 0..<n {
                guard await gate.acquire() else {
                    return -1
                }
                if b.offer(.number(.long(Int64(i)))) != .accepted {
                    refused += 1
                }
            }
            b.end()
            return refused
        }
        guard let sent = await sender.outcome(within: 10), let read = await reader.outcome(within: 10) else {
            sender.cancel()
            reader.cancel()
            b.stop(nil)
            gate.close()
            XCTFail("the stream stalled")
            return
        }
        XCTAssertEqual(try sent.get(), 0, "a sender that keeps to its credit never overflows the buffer")
        let got = try read.get()
        XCTAssertEqual(got.count, n, "received \(got.count) of \(n) (lossy)")
        XCTAssertTrue(got.elementsEqual(0..<Int64(n)), "out of order")
    }

    // MARK: - interceptor_test.go

    /// Go's TestChainClientInterceptors: the first interceptor is outermost.
    func testChainClientInterceptors() async throws {
        let trace = Box<[String]>([])
        let final: UnaryInvoker = { _, _, _ in
            trace.with { $0.append("final") }
            return "done"
        }
        func make(_ name: String) -> ClientInterceptor {
            return { method, args, options, next in
                trace.with { $0.append(name + ":in") }
                let res = try await next(method, args, options)
                trace.with { $0.append(name + ":out") }
                return res
            }
        }

        let invoke = chainInterceptors(final, [make("a"), make("b"), make("c")])
        let res = try await invoke("m", .null, CallOptions())
        XCTAssertEqual(res.string, "done")
        // a is outermost: a:in, b:in, c:in, final, c:out, b:out, a:out
        XCTAssertEqual(trace.get, ["a:in", "b:in", "c:in", "final", "c:out", "b:out", "a:out"])
    }

    /// Go's TestChainClientInterceptorsEmpty: an empty chain is the final
    /// invoker itself.
    func testChainClientInterceptorsEmpty() async throws {
        let called = Box(false)
        let final: UnaryInvoker = { _, _, _ in
            called.with { $0 = true }
            return .null
        }
        let invoke = chainInterceptors(final, [])
        let res = try await invoke("m", .null, CallOptions())
        XCTAssertEqual(res, .null)
        XCTAssertTrue(called.get, "empty chain must return the final invoker unchanged")
    }
}
