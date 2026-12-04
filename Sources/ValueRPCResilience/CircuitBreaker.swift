//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ValueRPC

// Go's breaker.go: CircuitBreaker and its options.

extension Resilience {
    /// Trips a per-method breaker after consecutive failures and fast-fails
    /// further calls to that method with `.unavailable`,
    /// `circuit breaker open for "<method>"`, until a cooldown elapses, then
    /// lets probe calls through to test recovery: the breaker closes when all
    /// of them succeed, and opens again at the first that fails. Go's
    /// `CircuitBreaker(opts ...BreakerOption)`; each parameter is one of Go's
    /// options, with its default. Each call of this function makes breakers
    /// of their own.
    ///
    /// - Parameters:
    ///   - failureThreshold: The number of consecutive failures that trips
    ///     the breaker (default 5). Values < 1 are treated as 1. Go's
    ///     `WithFailureThreshold(n)`.
    ///   - cooldown: How long the breaker stays open before allowing probes,
    ///     in seconds (default 10). Go's `WithCooldown(d)`.
    ///   - halfOpenProbes: How many probe calls are allowed in the half-open
    ///     state (default 1). The breaker closes only when all of them
    ///     succeed. Values < 1 are treated as 1. Go's `WithHalfOpenProbes(n)`.
    ///   - isFailure: Whether an outcome counts as a failure for the breaker:
    ///     the error a call failed with, nil for one that succeeded. The
    ///     default (nil) counts any error except the caller's faults
    ///     (`.invalidArgument`, `.notFound`, `.unauthenticated`, `.canceled`),
    ///     which indicate a bad request rather than an unhealthy peer. Go's
    ///     `WithIsFailure(f)`.
    public static func circuitBreaker(
        failureThreshold: Int = 5,
        cooldown: Double = 10,
        halfOpenProbes: Int = 1,
        isFailure: (@Sendable (_ error: Error?) -> Bool)? = nil
    ) -> ClientInterceptor {
        circuitBreaker(failureThreshold: failureThreshold, cooldown: cooldown, halfOpenProbes: halfOpenProbes,
                       isFailure: isFailure, clock: SystemClock())
    }

    static func circuitBreaker(
        failureThreshold: Int = 5,
        cooldown: Double = 10,
        halfOpenProbes: Int = 1,
        isFailure: (@Sendable (_ error: Error?) -> Bool)? = nil,
        clock: any PolicyClock
    ) -> ClientInterceptor {
        let breakers = Breakers(Breaker.Config(threshold: max(1, failureThreshold), cooldown: duration(cooldown),
                                               maxProbes: max(1, halfOpenProbes)), clock: clock)
        let isFailure: @Sendable (Error?) -> Bool = isFailure ?? { defaultIsFailure($0) }
        return { method, args, options, next in
            guard breakers.allow(method) else {
                throw VRPCError(.unavailable, "circuit breaker open for \(goQuoted(method))")
            }
            do {
                let result = try await next(method, args, options)
                breakers.record(method, failed: isFailure(nil))
                return result
            } catch {
                breakers.record(method, failed: isFailure(error))
                throw error
            }
        }
    }

    /// Go's `defaultIsFailure`: any error but the caller's faults.
    static func defaultIsFailure(_ error: Error?) -> Bool {
        guard let error else {
            return false
        }
        switch VRPCError.code(of: error) {
        case .invalidArgument, .notFound, .unauthenticated, .canceled:
            return false
        default:
            return true
        }
    }
}

/// The breaker of one method: Go's `breaker`, without its lock (`Breakers`
/// holds one for all of them).
struct Breaker {
    struct Config {
        /// Consecutive failures that trip the breaker.
        let threshold: Int
        /// How long to stay open before probing, in nanoseconds.
        let cooldown: Int64
        /// Concurrent probes allowed in half-open.
        let maxProbes: Int
    }

    enum State {
        /// Calls flow; failures are counted.
        case closed
        /// Calls fail fast until the cooldown elapses.
        case open
        /// A few probe calls are allowed to test recovery.
        case halfOpen
    }

    var state = State.closed
    var consecutive = 0
    var openedAt: UInt64 = 0
    // Half-open bookkeeping: `admitted` caps how many probes may run at once
    // (concurrency); `succeeded` counts how many have passed. They must be
    // separate, as in Go: folding them into one counter closes the breaker
    // after a single success, defeating `halfOpenProbes` > 1.
    var admitted = 0
    var succeeded = 0

    /// Whether a call may proceed, advancing open → half-open after the
    /// cooldown and admitting up to `maxProbes` probes.
    mutating func allow(_ config: Config, now: UInt64) -> Bool {
        switch state {
        case .open:
            if now >= openedAt && Int64(clamping: now - openedAt) >= config.cooldown {
                state = .halfOpen
                admitted = 1
                succeeded = 0
                return true
            }
            return false
        case .halfOpen:
            if admitted < config.maxProbes {
                admitted += 1
                return true
            }
            return false
        case .closed:
            return true
        }
    }

    /// Folds a call's outcome into the state.
    mutating func record(_ config: Config, failed: Bool, now: UInt64) {
        switch state {
        case .closed:
            if failed {
                consecutive += 1
                if consecutive >= config.threshold {
                    trip(now)
                }
            } else {
                consecutive = 0
            }
        case .halfOpen:
            if failed {
                trip(now) // any probe failure re-opens immediately
            } else {
                succeeded += 1
                if succeeded >= config.maxProbes {
                    state = .closed
                    consecutive = 0
                }
            }
        case .open:
            break // a call admitted before the breaker opened changes nothing
        }
    }

    private mutating func trip(_ now: UInt64) {
        state = .open
        openedAt = now
        admitted = 0
        succeeded = 0
    }
}

/// The breakers of one `circuitBreaker` interceptor, by method: Go's
/// `sync.Map` of breakers.
final class Breakers: Sendable {
    private let config: Breaker.Config
    private let clock: any PolicyClock
    private let breakers = Locked<[String: Breaker]>([:])

    init(_ config: Breaker.Config, clock: any PolicyClock) {
        self.config = config
        self.clock = clock
    }

    func allow(_ method: String) -> Bool {
        let now = clock.now()
        return breakers.withLock { all in
            all[method, default: Breaker()].allow(config, now: now)
        }
    }

    func record(_ method: String, failed: Bool) {
        let now = clock.now()
        breakers.withLock { all in
            all[method, default: Breaker()].record(config, failed: failed, now: now)
        }
    }
}
