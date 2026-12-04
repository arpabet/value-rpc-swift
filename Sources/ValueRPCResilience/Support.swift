//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif
import Dispatch
import ValueRPC

// What the policies share: the clock they measure and wait by, the deadline a
// caller gives a call, durations as Go counts them, a lock, and Go's quoting
// of a method name in a failure.

// MARK: - Time

/// Time as the policies see it: what they measure with and wait by, so that a
/// test can stand in for it and need not wait (the Java port's `Ticker`).
protocol PolicyClock: Sendable {
    /// A monotonic time, in nanoseconds, to take differences of.
    func now() -> UInt64

    /// Waits `nanoseconds` (not at all for 0). Throws `CancellationError`
    /// when the task is cancelled first: Go's `select` on `ctx.Done()`.
    func sleep(nanoseconds: UInt64) async throws
}

/// The system's monotonic clock: the one the client's timers run by.
struct SystemClock: PolicyClock {
    func now() -> UInt64 {
        DispatchTime.now().uptimeNanoseconds
    }

    func sleep(nanoseconds: UInt64) async throws {
        if nanoseconds == 0 {
            try Task.checkCancellation()
        } else {
            try await Task.sleep(nanoseconds: nanoseconds)
        }
    }
}

/// The longest time a policy counts, in seconds: Go's longest
/// `time.Duration`, `math.MaxInt64` nanoseconds (about 292 years).
let longestDuration = 9_223_372_036.854_775_807

/// `seconds` as a Go `time.Duration`: the nearest nanoseconds (0.29 s is
/// 290 ms); 0 for zero, less, or not a number; at most `Int64.max`.
func duration(_ seconds: Double) -> Int64 {
    guard seconds > 0 else {
        return 0
    }
    let nanos = (seconds * 1e9).rounded()
    // 2^63 as a Double: anything from there on does not fit an Int64.
    return nanos >= 9_223_372_036_854_775_808.0 ? Int64.max : Int64(nanos)
}

/// `nanoseconds` in seconds, as `CallOptions.timeout` counts them.
func secondsOf(_ nanoseconds: Int64) -> Double {
    Double(nanoseconds) / 1e9
}

/// Go's `Duration.Seconds()`, which a token bucket refills by: the same float
/// for the same nanoseconds.
func goSeconds(_ nanoseconds: Int64) -> Double {
    Double(nanoseconds / 1_000_000_000) + Double(nanoseconds % 1_000_000_000) / 1e9
}

/// The deadline a caller gave a call with its options, as a policy that waits
/// or calls more than once sees it: what the deadline of the call's
/// `context.Context` is to Go's policies. It is counted from when the call
/// reached the policy.
///
/// Only a positive, finite `CallOptions.timeout` is one. Without a timeout
/// each call the policy makes has the client's own (`ClientOptions.timeout`),
/// and with zero or less, infinity or not a number it has none: neither is
/// known to an interceptor, and neither is a deadline for the whole, as a Go
/// context without a deadline is not.
struct Budget {
    private let deadline: UInt64?
    private let clock: any PolicyClock

    init(_ options: CallOptions, _ clock: any PolicyClock) {
        self.clock = clock
        if let timeout = options.timeout, timeout > 0, timeout.isFinite {
            let now = clock.now()
            let nanos = UInt64(duration(timeout))
            deadline = now > UInt64.max - nanos ? UInt64.max : now + nanos
        } else {
            deadline = nil
        }
    }

    /// The deadline, in the clock's nanoseconds; nil when the caller gave none.
    var end: UInt64? {
        deadline
    }

    /// The nanoseconds left before the deadline, zero or less once it has
    /// passed; nil when the caller gave none.
    func left() -> Int64? {
        guard let deadline else {
            return nil
        }
        let now = clock.now()
        return deadline >= now ? Int64(clamping: deadline - now) : -Int64(clamping: now - deadline)
    }
}

// MARK: - Locking

/// State behind a lock: `os_unfair_lock` on Apple platforms, a
/// `pthread_mutex_t` elsewhere, as the core's own. The state is reached only
/// inside `withLock`, which is held for short sections that never suspend
/// and never call out to the application.
final class Locked<State>: @unchecked Sendable {
    #if canImport(Darwin)
    private let mutex: UnsafeMutablePointer<os_unfair_lock>
    #else
    private let mutex: UnsafeMutablePointer<pthread_mutex_t>
    #endif
    private var state: State

    init(_ state: State) {
        self.state = state
        mutex = .allocate(capacity: 1)
        #if canImport(Darwin)
        mutex.initialize(to: os_unfair_lock())
        #else
        mutex.initialize(to: pthread_mutex_t())
        let rc = pthread_mutex_init(mutex, nil)
        precondition(rc == 0, "pthread_mutex_init failed: \(rc)")
        #endif
    }

    deinit {
        #if !canImport(Darwin)
        pthread_mutex_destroy(mutex)
        #endif
        mutex.deinitialize(count: 1)
        mutex.deallocate()
    }

    @inline(__always)
    func withLock<T>(_ body: (inout State) throws -> T) rethrows -> T {
        #if canImport(Darwin)
        os_unfair_lock_lock(mutex)
        defer { os_unfair_lock_unlock(mutex) }
        #else
        pthread_mutex_lock(mutex)
        defer { pthread_mutex_unlock(mutex) }
        #endif
        return try body(&state)
    }
}

// MARK: - Failure texts

/// `s` as Go's `%q` verb (`strconv.Quote`) writes it, which the policies'
/// failures name a method with: in double quotes, `"` and `\` escaped, and
/// the characters Go's `strconv.IsPrint` does not take as printable written
/// as `\n`, `\x7f`, `\u00a0`, `\U000e0001`, … Printable are letters, marks,
/// numbers, punctuation, symbols and the ASCII space.
func goQuoted(_ s: String) -> String {
    var out = "\""
    for scalar in s.unicodeScalars {
        let r = scalar.value
        if r == 0x22 || r == 0x5C {
            out.append("\\")
            out.unicodeScalars.append(scalar)
            continue
        }
        if goIsPrint(scalar) {
            out.unicodeScalars.append(scalar)
            continue
        }
        switch r {
        case 0x07: out.append("\\a")
        case 0x08: out.append("\\b")
        case 0x0C: out.append("\\f")
        case 0x0A: out.append("\\n")
        case 0x0D: out.append("\\r")
        case 0x09: out.append("\\t")
        case 0x0B: out.append("\\v")
        default:
            if r < 0x20 || r == 0x7F {
                out.append("\\x" + hex(r, digits: 2))
            } else if r < 0x10000 {
                out.append("\\u" + hex(r, digits: 4))
            } else {
                out.append("\\U" + hex(r, digits: 8))
            }
        }
    }
    out.append("\"")
    return out
}

/// Go's `strconv.IsPrint`.
private func goIsPrint(_ scalar: Unicode.Scalar) -> Bool {
    let r = scalar.value
    if r <= 0xFF {
        // All of ASCII from the space to `~`, and Latin-1 from `¡` on but the
        // soft hyphen.
        return (0x20...0x7E).contains(r) || ((0xA1...0xFF).contains(r) && r != 0xAD)
    }
    switch scalar.properties.generalCategory {
    case .uppercaseLetter, .lowercaseLetter, .titlecaseLetter, .modifierLetter, .otherLetter,
         .nonspacingMark, .spacingMark, .enclosingMark,
         .decimalNumber, .letterNumber, .otherNumber,
         .connectorPunctuation, .dashPunctuation, .openPunctuation, .closePunctuation,
         .initialPunctuation, .finalPunctuation, .otherPunctuation,
         .mathSymbol, .currencySymbol, .modifierSymbol, .otherSymbol:
        return true
    default:
        return false
    }
}

/// `value` in lower-case hex, padded with zeros to `digits`.
private func hex(_ value: UInt32, digits: Int) -> String {
    let s = String(value, radix: 16)
    return String(repeating: "0", count: max(0, digits - s.count)) + s
}
