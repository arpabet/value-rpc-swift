//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ValueRPC

// Go's retry.go: Retry and its options.

extension Resilience {
    /// Re-invokes a failed call with exponential backoff while `retryable`
    /// holds, up to `maxAttempts` attempts. Go's `Retry(opts ...RetryOption)`;
    /// each parameter is one of Go's options, with its default.
    ///
    /// The waits between attempts honour the call's deadline (its positive
    /// `CallOptions.timeout`, for the whole call) and the cancellation of its
    /// task, as Go's honour the context: when the deadline comes before the
    /// end of a wait, or the task is cancelled, the call gives up with the
    /// last attempt's failure. Each attempt after the first is made with what
    /// is left of the deadline as its timeout.
    ///
    /// - Parameters:
    ///   - maxAttempts: The total number of attempts, the first included
    ///     (default 3). Values < 1 are treated as 1: no retry. Go's
    ///     `WithMaxAttempts(n)`.
    ///   - baseBackoff: The wait before the second attempt, in seconds
    ///     (default 0.05). It doubles each attempt, capped at `maxBackoff`.
    ///     Go's `WithBackoff(base, max)`, its `base`.
    ///   - maxBackoff: The longest wait between attempts, in seconds
    ///     (default 1). Go's `WithBackoff(base, max)`, its `max`.
    ///   - jitter: Equal jitter on each wait (default on): a random time
    ///     between half the wait and all of it. Go's `WithJitter(on)`.
    ///   - retryable: Whether a call to `method` that failed with `error` is
    ///     tried again. The default (nil) retries only `.unavailable` and
    ///     `.resourceExhausted`: the server did not process the request, so
    ///     retrying is safe regardless of idempotency. Widening this to codes
    ///     that may have executed makes retry at-least-once — restrict it to
    ///     idempotent methods. Go's `WithRetryable(f)`.
    public static func retry(
        maxAttempts: Int = 3,
        baseBackoff: Double = 0.05,
        maxBackoff: Double = 1,
        jitter: Bool = true,
        retryable: (@Sendable (_ method: String, _ error: Error) -> Bool)? = nil
    ) -> ClientInterceptor {
        retry(maxAttempts: maxAttempts, baseBackoff: baseBackoff, maxBackoff: maxBackoff, jitter: jitter,
              retryable: retryable, clock: SystemClock())
    }

    static func retry(
        maxAttempts: Int = 3,
        baseBackoff: Double = 0.05,
        maxBackoff: Double = 1,
        jitter: Bool = true,
        retryable: (@Sendable (_ method: String, _ error: Error) -> Bool)? = nil,
        clock: any PolicyClock
    ) -> ClientInterceptor {
        let attempts = max(1, maxAttempts)
        let base = duration(baseBackoff)
        let cap = duration(maxBackoff)
        let retryable: @Sendable (String, Error) -> Bool = retryable ?? { defaultRetryable($0, $1) }
        return { method, args, options, next in
            let budget = Budget(options, clock)
            var attemptOptions = options
            var delay = base
            var attempt = 1
            while true {
                let failure: Error
                do {
                    return try await next(method, args, attemptOptions)
                } catch {
                    failure = error
                }
                if attempt >= attempts || !retryable(method, failure) {
                    throw failure
                }
                var wait = delay
                if jitter && wait > 0 {
                    wait = wait / 2 + Int64.random(in: 0...(wait / 2))
                }
                if let left = budget.left(), left <= wait {
                    // The deadline comes first: wait for it, then give up on
                    // cancellation, surfacing the last result (Go's select on
                    // ctx.Done()).
                    if left > 0 {
                        try? await clock.sleep(nanoseconds: UInt64(left))
                    }
                    throw failure
                }
                do {
                    try await clock.sleep(nanoseconds: UInt64(wait))
                } catch {
                    throw failure // the task was cancelled: give up with the last result
                }
                if let left = budget.left() {
                    guard left > 0 else {
                        throw failure
                    }
                    attemptOptions.timeout = secondsOf(left)
                }
                delay = delay > Int64.max / 2 ? Int64.max : delay * 2
                if delay > cap {
                    delay = cap
                }
                attempt += 1
            }
        }
    }

    /// Go's `defaultRetryable`: only `.unavailable` and `.resourceExhausted`,
    /// whatever the method.
    static func defaultRetryable(_ method: String, _ error: Error) -> Bool {
        switch VRPCError.code(of: error) {
        case .unavailable, .resourceExhausted:
            return true
        default:
            return false
        }
    }
}
