//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import ValueRPC

// Go's policies.go: Timeout, Fallback, Bulkhead and RateLimit.

extension Resilience {
    /// Bounds each call (or each attempt, when placed inside `retry`) with a
    /// deadline `seconds` from when the call reaches it. Go's
    /// `Timeout(d time.Duration)`.
    ///
    /// The deadline is the call's `CallOptions.timeout`: the client sends it
    /// to the server as the request's SLA, so a cooperating handler observes
    /// it too, and bounds the attempt with it, in place of the client's own
    /// timeout (as the Java port's policy does; a Go context's deadline only
    /// shortens the client's). A call whose own timeout is shorter keeps it,
    /// as a Go context keeps a parent's sooner deadline. When the time runs
    /// out the call fails as the client fails any call whose time is up:
    /// `.deadlineExceeded`, `timeout error` (Go's fails with the context's
    /// `DeadlineExceeded`); the client also cancels the request on the
    /// server.
    ///
    /// Zero or less, or not a number, fails every call at once with that
    /// failure, as Go's context that is already past its deadline does; the
    /// call is not made. More than Go's longest duration (about 292 years)
    /// counts as that.
    public static func timeout(_ seconds: Double) -> ClientInterceptor {
        let bound = seconds.isNaN ? 0 : min(seconds, longestDuration)
        return { method, args, options, next in
            guard bound > 0 else {
                throw timeoutError
            }
            if let own = options.timeout, own > 0, own <= bound {
                return try await next(method, args, options)
            }
            var bounded = options
            bounded.timeout = bound
            return try await next(method, args, bounded)
        }
    }

    /// When the call fails, returns what `fallback` returns instead: a cached
    /// or default value, say, or another error, which it throws. It gets the
    /// call (`method`, `args`, `options`) and the error the call failed with.
    /// Go's `Fallback(fn)`, whose `fn` gets the call's context where this one
    /// gets its options.
    public static func fallback(
        _ fallback: @escaping @Sendable (_ method: String, _ args: Value, _ options: CallOptions, _ error: Error)
            async throws -> Value
    ) -> ClientInterceptor {
        return { method, args, options, next in
            do {
                return try await next(method, args, options)
            } catch {
                return try await fallback(method, args, options, error)
            }
        }
    }

    /// Caps the number of concurrent in-flight calls through it at
    /// `maxConcurrent`, isolating a slow dependency from exhausting
    /// resources. Go's `Bulkhead(maxConcurrent int)`.
    ///
    /// A call waits for a slot, in the order the calls came, honouring the
    /// call's deadline (its positive `CallOptions.timeout`) and the
    /// cancellation of its task: a bounded call turns this into fail-fast.
    /// One that gives up fails with `.resourceExhausted`,
    /// `bulkhead full for "<method>": context deadline exceeded` or
    /// `…: context canceled`, Go's texts. What a bounded call waited is taken
    /// from its time, as from a Go context's deadline. `maxConcurrent` < 1 is
    /// treated as 1.
    public static func bulkhead(maxConcurrent: Int) -> ClientInterceptor {
        bulkhead(maxConcurrent: maxConcurrent, clock: SystemClock())
    }

    static func bulkhead(maxConcurrent: Int, clock: any PolicyClock) -> ClientInterceptor {
        let slots = Slots(max(1, maxConcurrent), clock: clock)
        return { method, args, options, next in
            var callOptions = options
            // A free slot is taken without waiting, also by a call whose task
            // is cancelled (Go's select may take either case when both are
            // ready): that call then fails as canceled, not the bulkhead.
            if !slots.tryAcquire() {
                let budget = Budget(options, clock)
                switch await slots.acquire(until: budget.end) {
                case .acquired:
                    break
                case .canceled:
                    throw bulkheadFull(method, canceledText)
                case .deadlineExceeded:
                    throw bulkheadFull(method, deadlineText)
                }
                if let left = budget.left() {
                    guard left > 0 else {
                        slots.release()
                        throw bulkheadFull(method, deadlineText)
                    }
                    callOptions.timeout = secondsOf(left)
                }
            }
            do {
                let result = try await next(method, args, callOptions)
                slots.release()
                return result
            } catch {
                slots.release()
                throw error
            }
        }
    }

    private static func bulkheadFull(_ method: String, _ why: String) -> VRPCError {
        VRPCError(.resourceExhausted, "bulkhead full for \(goQuoted(method)): \(why)")
    }

    /// Caps the outbound call rate at `perSecond`, allowing short bursts up to
    /// `burst`. Calls over the limit fail fast with `.resourceExhausted`,
    /// `rate limit exceeded for "<method>"` (load shedding), rather than
    /// queueing. One limit is shared by all the methods called through it.
    /// `burst` < 1 is treated as 1. Go's `RateLimit(perSecond float64, burst int)`.
    public static func rateLimit(perSecond: Double, burst: Int) -> ClientInterceptor {
        rateLimit(perSecond: perSecond, burst: burst, clock: SystemClock())
    }

    static func rateLimit(perSecond: Double, burst: Int, clock: any PolicyClock) -> ClientInterceptor {
        let bucket = TokenBucket(perSecond: perSecond, burst: max(1, burst), clock: clock)
        return { method, args, options, next in
            guard bucket.allow() else {
                throw VRPCError(.resourceExhausted, "rate limit exceeded for \(goQuoted(method))")
            }
            return try await next(method, args, options)
        }
    }
}

/// Go's `tokenBucket`: a lazily-refilled token bucket, filled when it is
/// asked for the time since it was asked last; see `Resilience.rateLimit`.
final class TokenBucket: Sendable {
    private struct State {
        var tokens: Double
        var last: UInt64
    }

    private let state: Locked<State>
    private let max: Double
    private let perSecond: Double
    private let clock: any PolicyClock

    init(perSecond: Double, burst: Int, clock: any PolicyClock) {
        max = Double(burst)
        self.perSecond = perSecond
        self.clock = clock
        state = Locked(State(tokens: Double(burst), last: clock.now()))
    }

    func allow() -> Bool {
        state.withLock { s in
            let now = clock.now()
            let elapsed = now >= s.last ? Int64(clamping: now - s.last) : -Int64(clamping: s.last - now)
            s.tokens += goSeconds(elapsed) * perSecond
            if s.tokens > max {
                s.tokens = max
            }
            s.last = now
            if s.tokens >= 1 {
                s.tokens -= 1
                return true
            }
            return false
        }
    }
}

/// The slots of a bulkhead: a counting semaphore whose waiting calls get a
/// slot in the order they came, as the blocked senders of Go's buffered
/// channel do.
final class Slots: Sendable {
    enum Outcome: Sendable {
        case acquired
        case canceled
        case deadlineExceeded
    }

    /// One call waiting for a slot. Its fields are guarded by the lock of
    /// the `Slots`.
    private final class Waiter: @unchecked Sendable {
        var continuation: CheckedContinuation<Outcome, Never>?
        var timer: Task<Void, Never>?
        /// Cancelled before it got to wait.
        var cancelRequested = false
        /// It has its outcome.
        var done = false
    }

    private struct State {
        var free: Int
        /// The waiting calls in the order they came, from `head` on; those
        /// that stopped waiting are skipped.
        var queue: [Waiter] = []
        var head = 0
        /// How many in `queue` still wait.
        var waiting = 0

        /// Drops the calls that stopped waiting, once they outnumber those
        /// that wait, so that a bulkhead whose slots are held for long does
        /// not keep every call that gave up.
        mutating func dropEnded() {
            let queued = queue.count - head
            if queued > 2 * waiting + 64 {
                queue = queue[head...].filter { !$0.done }
                head = 0
            } else {
                compact()
            }
        }

        mutating func compact() {
            if head == queue.count {
                queue.removeAll(keepingCapacity: true)
                head = 0
            } else if head >= 64 && head * 2 >= queue.count {
                queue.removeFirst(head)
                head = 0
            }
        }
    }

    private let state: Locked<State>
    private let clock: any PolicyClock

    init(_ count: Int, clock: any PolicyClock) {
        state = Locked(State(free: count))
        self.clock = clock
    }

    /// Takes a free slot without waiting; false when there is none.
    func tryAcquire() -> Bool {
        state.withLock { s in
            guard s.free > 0 && s.waiting == 0 else {
                return false
            }
            s.free -= 1
            return true
        }
    }

    /// Waits for a slot, in turn: until one is given, the task is
    /// cancelled, or `deadline` (the clock's nanoseconds) passes.
    func acquire(until deadline: UInt64?) async -> Outcome {
        let waiter = Waiter()
        return await withTaskCancellationHandler {
            await withCheckedContinuation { (c: CheckedContinuation<Outcome, Never>) in
                let now = deadline == nil ? 0 : clock.now()
                let outcome: Outcome? = state.withLock { s in
                    if s.free > 0 && s.waiting == 0 {
                        s.free -= 1
                        waiter.done = true
                        return .acquired
                    }
                    if waiter.cancelRequested {
                        waiter.done = true
                        return .canceled
                    }
                    if let deadline, now >= deadline {
                        waiter.done = true
                        return .deadlineExceeded
                    }
                    waiter.continuation = c
                    s.queue.append(waiter)
                    s.waiting += 1
                    return nil
                }
                if let outcome {
                    c.resume(returning: outcome)
                    return
                }
                guard let deadline else {
                    return
                }
                let timer = Task { [clock] in
                    do {
                        try await clock.sleep(nanoseconds: deadline - now)
                    } catch {
                        return // the wait ended otherwise
                    }
                    self.finish(waiter, .deadlineExceeded)
                }
                let ended: Bool = state.withLock { _ in
                    if waiter.done {
                        return true
                    }
                    waiter.timer = timer
                    return false
                }
                if ended {
                    timer.cancel()
                }
            }
        } onCancel: {
            let waiting: Bool = state.withLock { _ in
                if waiter.done {
                    return false
                }
                if waiter.continuation == nil {
                    waiter.cancelRequested = true
                    return false
                }
                return true
            }
            if waiting {
                finish(waiter, .canceled)
            }
        }
    }

    /// Gives a slot back: to the call that has waited longest, if any.
    func release() {
        let next: (CheckedContinuation<Outcome, Never>, Task<Void, Never>?)? = state.withLock { s in
            while s.head < s.queue.count {
                let w = s.queue[s.head]
                s.head += 1
                if !w.done, let c = w.continuation {
                    w.done = true
                    w.continuation = nil
                    let t = w.timer
                    w.timer = nil
                    s.waiting -= 1
                    s.compact()
                    return (c, t)
                }
            }
            s.compact()
            s.free += 1
            return nil
        }
        if let (c, timer) = next {
            timer?.cancel()
            c.resume(returning: .acquired)
        }
    }

    /// Ends the wait of a waiting call with `outcome`, unless it has ended.
    private func finish(_ waiter: Waiter, _ outcome: Outcome) {
        let ended: (CheckedContinuation<Outcome, Never>, Task<Void, Never>?)? = state.withLock { s in
            guard !waiter.done, let c = waiter.continuation else {
                return nil
            }
            waiter.done = true
            waiter.continuation = nil
            let t = waiter.timer
            waiter.timer = nil
            s.waiting -= 1
            s.dropEnded()
            return (c, t)
        }
        if let (c, timer) = ended {
            timer?.cancel()
            c.resume(returning: outcome)
        }
    }
}
