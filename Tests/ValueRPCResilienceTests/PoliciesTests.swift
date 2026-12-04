//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
import ValueRPC
@testable import ValueRPCResilience
import XCTest

/// What Go's tests do not cover, and what is particular to this port: Go's
/// defaults and texts, how the policies read a call's options and task where
/// Go's read its context, and what the timeout policy's failure is.
final class PoliciesTests: XCTestCase {
    private static let allCodes: [VRPCError.Code] = [
        .unknown, .canceled, .invalidArgument, .deadlineExceeded, .notFound, .resourceExhausted, .unavailable,
        .unauthenticated, .internal,
    ]

    // MARK: - Retry

    /// Go's defaults: three attempts, 50 ms doubling (jitter off here), and
    /// only `.unavailable` and `.resourceExhausted` retried; without a
    /// timeout of its own each attempt goes on with the options as they came.
    func testRetryDefaultsAreGos() async {
        let clock = FakeClock()
        let inv = SeqInvoker(failCode(.unavailable))
        let err = await failure(Resilience.retry(jitter: false, clock: clock), inv.invoker)
        XCTAssertEqual(VRPCError.code(of: err), .unavailable)
        XCTAssertEqual(inv.calls, 3, "three attempts, the first included")
        XCTAssertEqual(clock.sleeps, [0.05, 0.1])
        XCTAssertEqual(inv.timeouts, [nil, nil, nil])

        for code in PoliciesTests.allCodes {
            let inv = SeqInvoker(failCode(code))
            _ = await failure(Resilience.retry(clock: FakeClock()), inv.invoker)
            XCTAssertEqual(inv.calls, code == .unavailable || code == .resourceExhausted ? 3 : 1, "\(code)")
        }
        // Errors that are not coded (code Unknown) are not retried either.
        struct Uncoded: Error {}
        XCTAssertFalse(Resilience.defaultRetryable("m", CancellationError()))
        XCTAssertFalse(Resilience.defaultRetryable("m", Uncoded()))
        // Fewer than one attempt is one.
        let once = SeqInvoker(failCode(.unavailable))
        _ = await failure(Resilience.retry(maxAttempts: 0, clock: FakeClock()), once.invoker)
        XCTAssertEqual(once.calls, 1)
    }

    /// The wait doubles up to the maximum, which Go applies only after
    /// doubling: a base above it is waited once.
    func testRetryBackoffDoublesUpToItsMaximum() async {
        var clock = FakeClock()
        _ = await failure(Resilience.retry(maxAttempts: 8, baseBackoff: 0.05, maxBackoff: 1, jitter: false, clock: clock),
                          SeqInvoker(failCode(.resourceExhausted)).invoker)
        XCTAssertEqual(clock.sleeps, [0.05, 0.1, 0.2, 0.4, 0.8, 1, 1])

        clock = FakeClock()
        _ = await failure(Resilience.retry(maxAttempts: 4, baseBackoff: 0.5, maxBackoff: 0.2, jitter: false, clock: clock),
                          SeqInvoker(failCode(.unavailable)).invoker)
        XCTAssertEqual(clock.sleeps, [0.5, 0.2, 0.2])
    }

    /// Go's equal jitter: a random wait between half the backoff and all of it.
    func testRetryJitterWaitsBetweenHalfTheBackoffAndAllOfIt() async {
        let clock = FakeClock()
        let ic = Resilience.retry(maxAttempts: 2, baseBackoff: 0.1, maxBackoff: 0.1, clock: clock)
        for _ in 0..<500 {
            _ = await failure(ic, SeqInvoker(failCode(.unavailable)).invoker)
        }
        let waits = clock.sleeps
        XCTAssertEqual(waits.count, 500)
        XCTAssertTrue(waits.allSatisfy { (0.05...0.1).contains($0) }, "\(waits.min() ?? 0)...\(waits.max() ?? 0)")
        XCTAssertLessThan(waits.min() ?? 1, 0.06, "the waits are spread")
        XCTAssertGreaterThan(waits.max() ?? 0, 0.09, "the waits are spread")
    }

    /// A positive timeout of the caller is the deadline of the whole call
    /// (Go's context deadline): each attempt is made with what is left of
    /// it, and when it comes during a wait the call ends at the deadline with
    /// the last failure, as Go's select on `ctx.Done()`.
    func testRetryTimeoutOfTheCallIsTheDeadlineOfTheWholeCall() async {
        let clock = FakeClock()
        let timeouts = Box<[Double?]>([])
        let ic = Resilience.retry(maxAttempts: 10, baseBackoff: 0.05, maxBackoff: 1, jitter: false, clock: clock)
        let err = await failure(ic, options: CallOptions(timeout: 0.25)) { _, _, options in
            let n = timeouts.update { all -> Int in
                all.append(options.timeout)
                return all.count
            }
            clock.advance(0.02) // each attempt takes 20 ms
            throw VRPCError(.unavailable, "attempt \(n)")
        }
        // 0: attempt (250 ms left), 20: wait 50, 70: attempt (180 left), 90:
        // wait 100, 190: attempt (60 left), 210: a wait of 200 with 40 left:
        // the deadline comes first.
        XCTAssertEqual(timeouts.value, [0.25, 0.18, 0.06])
        XCTAssertEqual(clock.sleeps, [0.05, 0.1, 0.04])
        XCTAssertEqual(text(err), "vrpc Unavailable: attempt 3", "the last failure is what the call came to")
    }

    // MARK: - Timeout

    /// The policy's bound replaces a call's missing, unlimited or longer
    /// timeout and keeps a sooner one (Go's `context.WithTimeout` keeps a
    /// parent's sooner deadline); the rest of the options go on.
    func testTimeoutBoundsACallThatHasNoneOrALongerOne() async throws {
        let ic = Resilience.timeout(0.2)
        let seen = Box<[CallOptions]>([])
        for t in [nil, -1, 0, 5, 0.05, 0.2] as [Double?] {
            _ = try await ic("m", .null, CallOptions(timeout: t, metadata: ["trace": "t1"])) { _, _, options in
                seen.update { $0.append(options) }
                return .null
            }
        }
        XCTAssertEqual(seen.value.map { $0.timeout }, [0.2, 0.2, 0.2, 0.2, 0.05, 0.2])
        XCTAssertEqual(seen.value.map { $0.metadata["trace"] }, Array(repeating: "t1", count: 6))
    }

    /// When the time the policy gave a call is up, the call fails as the
    /// client fails any call whose time is up, `.deadlineExceeded`,
    /// `timeout error`, which is not retried by default and counts for the
    /// breaker, as Go's `context deadline exceeded` (which Go does not code).
    /// Other failures pass. Zero or less fails at once.
    func testTimeoutFailsAsTheClientWhenItsDeadlinePasses() async {
        let ic = Resilience.timeout(0.2)
        let clientTimeout: UnaryInvoker = { _, _, _ in throw VRPCError(.deadlineExceeded, "timeout error") }

        let err = await failure(ic, clientTimeout)
        XCTAssertEqual(err as? VRPCError, VRPCError(.deadlineExceeded, "timeout error"))
        XCTAssertEqual(text(err), "vrpc DeadlineExceeded: timeout error")
        XCTAssertFalse(Resilience.defaultRetryable("m", err!), "not retried by default, as in Go")
        XCTAssertTrue(Resilience.defaultIsFailure(err), "a failure for the breaker, as in Go")

        let own = await failure(ic, options: CallOptions(timeout: 0.1), clientTimeout)
        XCTAssertEqual(own as? VRPCError, VRPCError(.deadlineExceeded, "timeout error"))
        let server = await failure(ic) { _, _, _ in
            throw VRPCError(.deadlineExceeded, "function f: context deadline exceeded")
        }
        XCTAssertEqual(text(server), "vrpc DeadlineExceeded: function f: context deadline exceeded")

        let calls = Counter()
        for d in [0, -1, .nan] as [Double] {
            let e = await failure(Resilience.timeout(d)) { _, _, _ in
                calls.increment()
                return .null
            }
            XCTAssertEqual(e as? VRPCError, VRPCError(.deadlineExceeded, "timeout error"), "\(d)")
        }
        XCTAssertEqual(calls.value, 0, "an expired deadline: the call is not made")
        // Longer than Go's longest duration: that duration, which the client can count.
        let seen = Box<Double?>(nil)
        _ = try? await Resilience.timeout(.infinity)("m", .null, .standard) { _, _, options in
            seen.set(options.timeout)
            return .null
        }
        XCTAssertEqual(seen.value, longestDuration)
    }

    /// Over a connection: the client sends the policy's bound as the SLA,
    /// which is the handler's deadline, and when it passes the caller gets
    /// the client's failure. The handler ignores its deadline, as a Go
    /// handler that does not watch its context, so that the client's timer
    /// decides.
    func testTimeoutOverAConnection() async throws {
        let server = VRPCServer()
        defer { server.closeNow() }
        let release = Gate()
        defer { release.open() }
        let remaining = Box<Double?>(nil)
        let ran = Box(false)
        try server.addFunction("slow") { ctx, _ in
            remaining.set(ctx.remainingTime)
            ran.set(true)
            await release.wait()
            return "late"
        }
        let address = try server.listen("mem://resilience-timeout-" + UUID().uuidString)
        var options = ClientOptions()
        options.interceptors = [Resilience.timeout(0.2)] // the client's own timeout is 1 s
        let client = try VRPCClient(address: address, options: options)
        defer { client.close() }
        try await client.connect()

        let start = Date()
        var err: Error?
        do {
            _ = try await client.call("slow")
        } catch {
            err = error
        }
        let took = Date().timeIntervalSince(start)
        XCTAssertEqual(err as? VRPCError, VRPCError(.deadlineExceeded, "timeout error"))
        XCTAssertEqual(VRPCError.code(of: err), .deadlineExceeded)
        XCTAssertGreaterThanOrEqual(took, 0.15)
        XCTAssertLessThan(took, 5)
        try await eventually("the handler ran") { ran.value }
        let left = try XCTUnwrap(remaining.value, "the handler had no deadline")
        XCTAssertLessThanOrEqual(left, 0.2, "the SLA is the policy's 200 ms, not the client's 1 s")
    }

    // MARK: - Fallback

    /// The fallback sees the call and its failure, may fail in its place, and
    /// is not asked when the call succeeds.
    func testFallbackSeesTheCallAndMayFailInItsPlace() async throws {
        let seen = Box<(String, Value, Double?, String)?>(nil)
        let ic = Resilience.fallback { method, args, options, error in
            seen.set((method, args, options.timeout, "\(error)"))
            throw VRPCError(.unavailable, "no answer and no cached one")
        }
        let err = await failure(ic, method: "quote.get", options: CallOptions(timeout: 0.075)) { _, _, _ in
            throw VRPCError(.internal, "boom")
        }
        XCTAssertEqual(text(err), "vrpc Unavailable: no answer and no cached one")
        XCTAssertEqual(seen.value?.0, "quote.get")
        XCTAssertEqual(seen.value?.1, Value.null)
        XCTAssertEqual(seen.value?.2, 0.075)
        XCTAssertEqual(seen.value?.3, "vrpc Internal: boom")

        seen.set(nil)
        let res = try await ic("m", .null, .standard) { _, _, _ in "ok" }
        XCTAssertEqual(res.string, "ok")
        XCTAssertNil(seen.value, "not asked when the call succeeds")
    }

    // MARK: - Bulkhead

    /// A call waits for a slot no longer than its own timeout (Go: its
    /// context deadline), and what it waited is taken from its time; a call
    /// whose task is cancelled while it waits gives up. Go's texts.
    func testBulkheadWaitHonoursTheDeadlineAndCancellation() async throws {
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.bulkhead(maxConcurrent: 0, clock: clock) // treated as 1
        var entered = Gate()
        var release = Gate()
        var holder = Task { [entered, release] () -> Error? in
            await failure(ic) { _, _, _ in
                entered.open()
                await release.wait()
                return "ok"
            }
        }
        await entered.wait()

        // 10 s of its own: 3 s pass while it waits, then the slot is its.
        let seen = Box<Double?>(nil)
        let waiter = Task { () -> Error? in
            await failure(ic, options: CallOptions(timeout: 10)) { _, _, options in
                seen.set(options.timeout)
                return "ok"
            }
        }
        try await clock.waitForSleepers(1) // it waits, with a timer for its deadline
        clock.advance(3)
        release.open()
        let waited = try await outcome(of: waiter)
        XCTAssertNil(waited)
        let held = try await outcome(of: holder)
        XCTAssertNil(held)
        XCTAssertEqual(seen.value, 7, "ten seconds, less the three it waited")
        XCTAssertEqual(clock.waiting, 0, "its timer stopped")

        entered = Gate()
        release = Gate()
        holder = Task { [entered, release] () -> Error? in
            await failure(ic) { _, _, _ in
                entered.open()
                await release.wait()
                return "ok"
            }
        }
        await entered.wait()
        let ran = Box(false)
        let late = Task { () -> Error? in
            await failure(ic, options: CallOptions(timeout: 10)) { _, _, _ in
                ran.set(true)
                return "ok"
            }
        }
        try await clock.waitForSleepers(1)
        clock.advance(10)
        let lateErr = try await outcome(of: late)
        XCTAssertEqual(VRPCError.code(of: lateErr), .resourceExhausted)
        XCTAssertEqual(text(lateErr), "vrpc ResourceExhausted: bulkhead full for \"m\": context deadline exceeded")

        let cancelled = Task { () -> Error? in
            await failure(ic, options: CallOptions(timeout: 100)) { _, _, _ in
                ran.set(true)
                return "ok"
            }
        }
        try await clock.waitForSleepers(1)
        cancelled.cancel()
        let cancelledErr = try await outcome(of: cancelled)
        XCTAssertEqual(text(cancelledErr), "vrpc ResourceExhausted: bulkhead full for \"m\": context canceled")
        XCTAssertFalse(ran.value, "no call was made while the bulkhead was full")

        release.open()
        let held2 = try await outcome(of: holder)
        XCTAssertNil(held2)
        let again = await failure(ic) { _, _, _ in "ok" }
        XCTAssertNil(again, "the slot is free again")
    }

    /// Many callers never exceed the slots, and every call is made in the end.
    func testBulkheadManyCallersNeverExceedTheSlots() async {
        let ic = Resilience.bulkhead(maxConcurrent: 3)
        let inside = Box(0)
        let most = Box(0)
        let made = Counter()
        await withTaskGroup(of: Void.self) { group in
            for _ in 0..<24 {
                group.addTask {
                    for _ in 0..<50 {
                        _ = await failure(ic) { _, _, _ in
                            let n = inside.update { count -> Int in
                                count += 1
                                return count
                            }
                            most.update { $0 = max($0, n) }
                            await Task.yield()
                            inside.update { $0 -= 1 }
                            made.increment()
                            return .null
                        }
                    }
                }
            }
        }
        XCTAssertEqual(made.value, 24 * 50)
        XCTAssertLessThanOrEqual(most.value, 3)
        XCTAssertEqual(inside.value, 0)
    }

    // MARK: - Rate limit

    /// The bucket refills with time, up to its burst; one limit is shared by
    /// all methods; a burst < 1 is 1.
    func testRateLimitRefillsWithTimeUpToItsBurst() async {
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.rateLimit(perSecond: 10, burst: 3, clock: clock) // ten a second, a burst of three
        let next = SeqInvoker(ok("ok"))
        func passes() async -> Bool {
            await failure(ic, next.invoker) == nil
        }
        for _ in 0..<3 {
            let passed = await passes()
            XCTAssertTrue(passed)
        }
        var passed = await passes()
        XCTAssertFalse(passed, "the burst is spent")
        clock.advance(0.09)
        passed = await passes()
        XCTAssertFalse(passed, "not yet a tenth of a second")
        clock.advance(0.02)
        passed = await passes()
        XCTAssertTrue(passed)
        passed = await passes()
        XCTAssertFalse(passed)
        clock.advance(60) // a long quiet time fills it to its burst and no further
        for _ in 0..<3 {
            passed = await passes()
            XCTAssertTrue(passed)
        }
        passed = await passes()
        XCTAssertFalse(passed)
        XCTAssertEqual(next.calls, 7)

        let one = Resilience.rateLimit(perSecond: 0, burst: 0, clock: clock)
        let a = await failure(one, method: "a", next.invoker)
        XCTAssertNil(a)
        clock.advance(3600)
        let b = await failure(one, method: "b", next.invoker)
        XCTAssertEqual(text(b), "vrpc ResourceExhausted: rate limit exceeded for \"b\"")
    }

    // MARK: - Circuit breaker

    /// Go's defaults: five failures in a row open it, for ten seconds, and
    /// one probe decides; each method has a breaker of its own; the caller's
    /// faults do not count, anything else does — a cancelled call too, as
    /// Go's `context.Canceled` (code Unknown) does.
    func testCircuitBreakerDefaultsAreGos() async {
        let clock = FakeClock(autoAdvance: false)
        let ic = Resilience.circuitBreaker(clock: clock)
        let down: UnaryInvoker = { _, _, _ in throw VRPCError(.unavailable, "down") }
        func letsThrough(_ breaker: ClientInterceptor, _ method: String = "m") async -> Bool {
            let made = Box(false)
            _ = await failure(breaker, method: method) { _, _, _ in
                made.set(true)
                return .null
            }
            return made.value
        }

        for _ in 0..<4 {
            _ = await failure(ic, down)
        }
        var through = await letsThrough(ic)
        XCTAssertTrue(through, "four failures in a row do not open it; a success starts the count again")
        for _ in 0..<5 {
            _ = await failure(ic, down)
        }
        through = await letsThrough(ic)
        XCTAssertFalse(through, "five in a row open it")
        through = await letsThrough(ic, "other")
        XCTAssertTrue(through, "each method has a breaker of its own")
        clock.advance(9.999)
        through = await letsThrough(ic)
        XCTAssertFalse(through, "for ten seconds")
        clock.advance(0.001)
        through = await letsThrough(ic)
        XCTAssertTrue(through, "then one probe, whose success closes it")
        through = await letsThrough(ic)
        XCTAssertTrue(through)

        for code in PoliciesTests.allCodes {
            let breaker = Resilience.circuitBreaker(failureThreshold: 1, clock: clock)
            _ = await failure(breaker, SeqInvoker(failCode(code)).invoker)
            let callersFault = ([.invalidArgument, .notFound, .unauthenticated, .canceled] as [VRPCError.Code]).contains(code)
            through = await letsThrough(breaker)
            XCTAssertEqual(through, callersFault, "\(code)")
        }
        let breaker = Resilience.circuitBreaker(failureThreshold: 1, clock: clock)
        _ = await failure(breaker) { _, _, _ in throw CancellationError() }
        through = await letsThrough(breaker)
        XCTAssertFalse(through, "a cancelled call counts, as in Go")
        let open = await failure(breaker, down)
        XCTAssertEqual(text(open), "vrpc Unavailable: circuit breaker open for \"m\"")
    }

    // MARK: - Texts

    /// The failures name the method as Go's `%q` does: the expected texts are
    /// what Go 1.27's `fmt.Sprintf("%q", name)` printed for the same names.
    func testFailuresQuoteTheMethodAsGo() {
        let cases: [(String, String)] = [
            ("m", #""m""#),
            ("user.get", #""user.get""#),
            ("a\"b\\c", #""a\"b\\c""#),
            ("tab\there", #""tab\there""#),
            ("nl\n", #""nl\n""#),
            ("bell\u{07}", #""bell\a""#),
            ("del\u{7F}", #""del\x7f""#),
            ("nul\u{00}", #""nul\x00""#),
            ("\u{E9}", "\"\u{E9}\""),
            ("\u{A0}nbsp", #""\u00a0nbsp""#),
            ("soft\u{AD}hyphen", #""soft\u00adhyphen""#),
            ("\u{200B}zw", #""\u200bzw""#),
            ("\u{65E5}\u{672C}", "\"\u{65E5}\u{672C}\""),
            ("\u{1F600}", "\"\u{1F600}\""),
            ("\u{2028}ls", #""\u2028ls""#),
            ("\u{FEFF}bom", #""\ufeffbom""#),
            ("\u{E0001}tag", #""\U000e0001tag""#),
            ("\u{301}comb", "\"\u{301}comb\""),
        ]
        for (name, quoted) in cases {
            XCTAssertEqual(Array(goQuoted(name).unicodeScalars), Array(quoted.unicodeScalars), quoted)
        }
    }
}
