//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import ValueRPC
@testable import ValueRPCResilience
import XCTest

/// Go's resilience/breaker_probes_test.go (value-rpc v1.7.2), one for one:
/// a breaker with more than one half-open probe. Go sleeps past a 20 ms
/// cooldown; these move a `FakeClock` past it.
final class BreakerProbesTests: XCTestCase {
    private let threshold = 5

    /// Go's `okFn`.
    private let okFn: UnaryInvoker = { _, _, _ in "ok" }

    /// Go's `downFn`.
    private let downFn: UnaryInvoker = { _, _, _ in throw VRPCError(.unavailable, "down") }

    /// Go's `tripBreaker`: drives `threshold` consecutive failures to open
    /// the breaker, and confirms it is open (fast-fails without invoking next).
    private func tripBreaker(_ ic: ClientInterceptor, _ threshold: Int, file: StaticString = #filePath,
                             line: UInt = #line) async {
        for _ in 0..<threshold {
            _ = await failure(ic, downFn)
        }
        let invoked = Box(false)
        _ = await failure(ic) { _, _, _ in
            invoked.set(true)
            return .null
        }
        if invoked.value {
            XCTFail("breaker did not open after threshold failures", file: file, line: line)
        }
    }

    /// Go: TestCircuitBreakerRequiresAllProbes. `halfOpenProbes: n` keeps the
    /// breaker HALF-OPEN until n probes succeed: a probe FAILURE after fewer
    /// than n successes re-opens the breaker. With a high failure threshold
    /// this distinguishes "still half-open" (a single failure re-opens) from
    /// "already closed after one success" (a single failure only increments
    /// the closed-state counter and is not enough to re-trip).
    func testCircuitBreakerRequiresAllProbes() async throws {
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.circuitBreaker(failureThreshold: threshold, cooldown: 0.02, halfOpenProbes: 3,
                                           clock: clock)
        await tripBreaker(ic, threshold)
        clock.advance(0.03) // cooldown elapses -> half-open

        // One probe succeeds. With three probes the breaker must still be HALF-OPEN.
        let first = await failure(ic, okFn)
        XCTAssertNil(first, "first probe should be admitted")
        // A single failing probe now must RE-OPEN the breaker (half-open
        // failure), not merely bump a closed-state counter.
        let probe = await failure(ic, downFn)
        XCTAssertEqual(VRPCError.code(of: probe), .unavailable, "failing probe should pass through")
        XCTAssertEqual(text(probe), "vrpc Unavailable: down", "the probe was made")
        // If half-open semantics hold, the breaker is now OPEN and fast-fails.
        let invoked = Box(false)
        let open = await failure(ic) { _, _, _ in
            invoked.set(true)
            return .null
        }
        XCTAssertEqual(VRPCError.code(of: open), .unavailable,
                       "after a half-open probe failure the breaker must be open")
        XCTAssertFalse(invoked.value, "breaker closed after a single probe success (halfOpenProbes: 3 not honoured)")
    }

    /// Go: TestCircuitBreakerClosesAfterAllProbes. The breaker DOES close
    /// once n probes all succeed, and then admits traffic freely.
    func testCircuitBreakerClosesAfterAllProbes() async throws {
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.circuitBreaker(failureThreshold: threshold, cooldown: 0.02, halfOpenProbes: 3,
                                           clock: clock)
        await tripBreaker(ic, threshold)
        clock.advance(0.03)

        // Three successful probes close the breaker.
        for i in 0..<3 {
            let err = await failure(ic, okFn)
            XCTAssertNil(err, "probe \(i + 1) should be admitted")
        }
        // Closed: a single failure does not fast-fail (needs `threshold` in a
        // row), so the next call reaches next.
        let invoked = Box(false)
        _ = await failure(ic) { _, _, _ in
            invoked.set(true)
            throw VRPCError(.unavailable, "x")
        }
        XCTAssertTrue(invoked.value, "breaker should be closed after all probes succeeded, but fast-failed")
    }
}
