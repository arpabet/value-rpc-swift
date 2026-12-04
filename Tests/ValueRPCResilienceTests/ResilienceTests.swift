//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
import ValueRPC
@testable import ValueRPCResilience
import XCTest

/// Go's resilience/resilience_test.go (value-rpc v1.7.2), one for one. Where
/// Go lets real time pass (a backoff, a cooldown, a refill) these move a
/// `FakeClock`, so that nothing depends on how fast the machine is; where Go
/// cancels a context these cancel the calling task.
final class ResilienceTests: XCTestCase {

    /// Go: TestRetrySucceedsAfterTransient.
    func testRetrySucceedsAfterTransient() async throws {
        let inv = SeqInvoker(failCode(.unavailable), failCode(.unavailable), ok("done"))
        let clock = FakeClock()
        let ic = Resilience.retry(maxAttempts: 3, baseBackoff: 0.001, maxBackoff: 0.002, clock: clock)

        let res = try await ic("m", .null, .standard, inv.invoker)
        XCTAssertEqual(res.string, "done")
        XCTAssertEqual(inv.calls, 3)
        // With jitter, each wait is between half the backoff and all of it: 1 ms, then 2 ms.
        let waits = clock.sleeps
        XCTAssertEqual(waits.count, 2)
        if waits.count == 2 {
            XCTAssertTrue((0.0005...0.001).contains(waits[0]), "\(waits)")
            XCTAssertTrue((0.001...0.002).contains(waits[1]), "\(waits)")
        }
    }

    /// Go: TestRetryGivesUpAndStopsOnNonRetryable.
    func testRetryGivesUpAndStopsOnNonRetryable() async {
        let ic = Resilience.retry(maxAttempts: 5, baseBackoff: 0.001, maxBackoff: 0.001, clock: FakeClock())

        // Non-retryable code: one attempt only.
        var inv = SeqInvoker(failCode(.invalidArgument))
        var err = await failure(ic, inv.invoker)
        XCTAssertEqual(VRPCError.code(of: err), .invalidArgument, "non-retryable")
        XCTAssertEqual(inv.calls, 1, "non-retryable")

        // Retryable but always failing: exactly maxAttempts.
        inv = SeqInvoker(failCode(.unavailable))
        err = await failure(ic, inv.invoker)
        XCTAssertEqual(VRPCError.code(of: err), .unavailable, "exhausted")
        XCTAssertEqual(inv.calls, 5, "exhausted")
    }

    /// Go: TestRetryHonoursContextCancel. Go cancels the context 20 ms into
    /// the first backoff of a second and checks the call returned long before
    /// that second. Here the retry waits on a clock that only the test moves,
    /// and the test never moves it: the wait can end only by the cancellation
    /// of the calling task.
    func testRetryHonoursContextCancel() async throws {
        let inv = SeqInvoker(failCode(.unavailable))
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.retry(maxAttempts: 10, baseBackoff: 1, maxBackoff: 1, jitter: false, clock: clock)
        let start = clock.now()

        let call = Task { await failure(ic, inv.invoker) }
        try await clock.waitForSleepers(1) // the retry is in its first backoff
        call.cancel()
        let err = try await outcome(of: call)

        XCTAssertEqual(VRPCError.code(of: err), .unavailable, "the last result is surfaced")
        XCTAssertEqual(clock.now(), start, "retry did not abort on cancel: the backoff elapsed")
        XCTAssertEqual(clock.sleeps, [1], "one backoff of a second, begun")
        XCTAssertEqual(inv.calls, 1, "cancelled during first backoff")
    }

    /// Go: TestCircuitBreakerTripsAndRecovers.
    func testCircuitBreakerTripsAndRecovers() async throws {
        let calls = Counter()
        let failing: UnaryInvoker = { _, _, _ in
            calls.increment()
            throw VRPCError(.unavailable, "down")
        }
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.circuitBreaker(failureThreshold: 2, cooldown: 0.03, clock: clock)

        // Two failures trip the breaker.
        _ = await failure(ic, failing)
        _ = await failure(ic, failing)
        XCTAssertEqual(calls.value, 2)
        // Now open: the next call fast-fails without invoking next.
        let open = await failure(ic, failing)
        XCTAssertEqual(VRPCError.code(of: open), .unavailable, "open")
        XCTAssertEqual(text(open), "vrpc Unavailable: circuit breaker open for \"m\"")
        XCTAssertEqual(calls.value, 2, "breaker did not fast-fail")
        // After cooldown: half-open admits a probe; success closes it.
        clock.advance(0.04)
        let res = try await ic("m", .null, .standard) { _, _, _ in
            calls.increment()
            return "ok"
        }
        XCTAssertEqual(res.string, "ok", "half-open probe")
        XCTAssertEqual(calls.value, 3, "probe not admitted")
    }

    /// Go: TestCircuitBreakerIgnoresClientErrors.
    func testCircuitBreakerIgnoresClientErrors() async {
        let inv = SeqInvoker(failCode(.invalidArgument))
        let ic = Resilience.circuitBreaker(failureThreshold: 2, clock: FakeClock())
        for _ in 0..<5 {
            _ = await failure(ic, inv.invoker)
        }
        // Caller faults must not trip the breaker — every call reaches next.
        XCTAssertEqual(inv.calls, 5, "client errors should not trip")
    }

    /// Go: TestTimeoutSetsDeadline. Go checks that the context of the call
    /// carries a deadline; here the deadline is the call's
    /// `CallOptions.timeout`, which the client sends as the SLA.
    func testTimeoutSetsDeadline() async throws {
        let ic = Resilience.timeout(0.05)
        let seen = Box<Double?>(nil)
        _ = try await ic("m", .null, .standard) { _, _, options in
            seen.set(options.timeout)
            return .null
        }
        XCTAssertEqual(seen.value, 0.05, "expected a deadline on the call")
    }

    /// Go: TestFallback.
    func testFallback() async throws {
        let ic = Resilience.fallback { _, _, _, _ in "fallback" }
        let res = try await ic("m", .null, .standard) { _, _, _ in
            throw VRPCError(.internal, "boom")
        }
        XCTAssertEqual(res.string, "fallback")
    }

    /// Go: TestBulkheadRejectsWhenFull. The waiter's task is cancelled before
    /// it reaches the bulkhead: Go's waiter with a done context.
    func testBulkheadRejectsWhenFull() async throws {
        let ic = Resilience.bulkhead(maxConcurrent: 1)
        let entered = Gate()
        let release = Gate()
        let holder = Task { () -> Error? in
            await failure(ic) { _, _, _ in
                entered.open()
                await release.wait()
                return "ok"
            }
        }
        await entered.wait() // the one slot is now held

        let ran = Box(false)
        let waiter = Task { () -> Error? in
            withUnsafeCurrentTask { $0?.cancel() } // a waiter with a done context fails fast
            return await failure(ic) { _, _, _ in
                ran.set(true) // next must not run while the bulkhead is full
                return .null
            }
        }
        let err = try await outcome(of: waiter)
        XCTAssertEqual(VRPCError.code(of: err), .resourceExhausted)
        XCTAssertEqual(text(err), "vrpc ResourceExhausted: bulkhead full for \"m\": context canceled")
        XCTAssertFalse(ran.value, "next must not run while the bulkhead is full")
        release.open()
        let held = try await outcome(of: holder)
        XCTAssertNil(held)
    }

    /// Go: TestRateLimitShedsOverBurst.
    func testRateLimitShedsOverBurst() async throws {
        let ic = Resilience.rateLimit(perSecond: 1, burst: 1, clock: FakeClock(autoAdvance: false)) // 1/s, burst 1
        let next: UnaryInvoker = { _, _, _ in "ok" }
        let first = await failure(ic, next)
        XCTAssertNil(first, "first call should pass")
        let second = await failure(ic, next)
        XCTAssertEqual(VRPCError.code(of: second), .resourceExhausted, "second call")
        XCTAssertEqual(text(second), "vrpc ResourceExhausted: rate limit exceeded for \"m\"")
    }
}
