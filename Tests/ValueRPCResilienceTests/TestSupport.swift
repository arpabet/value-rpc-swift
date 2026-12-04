//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

// What the tests of the policies share: a clock the test moves by hand, Go's
// `seqInvoker`, and small thread-safe helpers.

import ArpabetValue
import Foundation
import ValueRPC
@testable import ValueRPCResilience
import XCTest

/// A clock the test moves by hand: the Java port's `FakeTicker`. Every wait
/// is recorded. With `autoAdvance` a wait moves the clock forward and returns
/// at once, so that a retry's waits take no time; without, a wait lasts until
/// the test moves the clock past its end, or until its task is cancelled.
final class FakeClock: PolicyClock, @unchecked Sendable {
    /// One wait in progress; guarded by the clock's lock.
    private final class Sleeper {
        let wake: UInt64
        var continuation: CheckedContinuation<Void, Error>?
        var cancelled = false
        var done = false

        init(wake: UInt64) {
            self.wake = wake
        }
    }

    private let lock = NSLock()
    private var current: UInt64 = 1_000_000_007
    private var recorded: [UInt64] = []
    private var sleepers: [Sleeper] = []
    let autoAdvance: Bool

    init(autoAdvance: Bool = true) {
        self.autoAdvance = autoAdvance
    }

    func now() -> UInt64 {
        lock.lock()
        defer { lock.unlock() }
        return current
    }

    func sleep(nanoseconds: UInt64) async throws {
        try Task.checkCancellation()
        guard let sleeper = begin(nanoseconds) else {
            return
        }
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (c: CheckedContinuation<Void, Error>) in
                lock.lock()
                if sleeper.cancelled {
                    sleeper.done = true
                    lock.unlock()
                    c.resume(throwing: CancellationError())
                    return
                }
                if current >= sleeper.wake {
                    sleeper.done = true
                    lock.unlock()
                    c.resume()
                    return
                }
                sleeper.continuation = c
                sleepers.append(sleeper)
                lock.unlock()
            }
        } onCancel: {
            lock.lock()
            if sleeper.done {
                lock.unlock()
                return
            }
            guard let c = sleeper.continuation else {
                sleeper.cancelled = true
                lock.unlock()
                return
            }
            sleeper.done = true
            sleeper.continuation = nil
            sleepers.removeAll { $0 === sleeper }
            lock.unlock()
            c.resume(throwing: CancellationError())
        }
    }

    /// Records a wait; with `autoAdvance` moves the clock past it and
    /// returns nil, otherwise returns the wait to wait for.
    private func begin(_ nanoseconds: UInt64) -> Sleeper? {
        lock.lock()
        defer { lock.unlock() }
        recorded.append(nanoseconds)
        if autoAdvance {
            current += nanoseconds
            return nil
        }
        return Sleeper(wake: current + nanoseconds)
    }

    /// Moves the clock `seconds` forward, ending the waits that are due.
    func advance(_ seconds: Double) {
        lock.lock()
        current += UInt64((seconds * 1e9).rounded())
        let due = sleepers.filter { $0.wake <= current }
        sleepers.removeAll { $0.wake <= current }
        var continuations: [CheckedContinuation<Void, Error>] = []
        for s in due {
            s.done = true
            if let c = s.continuation {
                continuations.append(c)
            }
            s.continuation = nil
        }
        lock.unlock()
        for c in continuations {
            c.resume()
        }
    }

    /// Every wait so far, in seconds.
    var sleeps: [Double] {
        lock.lock()
        defer { lock.unlock() }
        return recorded.map { Double($0) / 1e9 }
    }

    /// The waits in progress.
    var waiting: Int {
        lock.lock()
        defer { lock.unlock() }
        return sleepers.count
    }

    /// Waits (in real time) until `count` waits are in progress on this clock.
    func waitForSleepers(_ count: Int, file: StaticString = #filePath, line: UInt = #line) async throws {
        try await eventually("\(count) waits on the clock", file: file, line: line) { self.waiting >= count }
    }
}

/// Go's `seqInvoker`: the end of a chain that gives the i-th programmed
/// outcome on its i-th call, the last one again and again, counts its calls
/// and keeps the options each was made with.
final class SeqInvoker: @unchecked Sendable {
    private let outcomes: [Result<Value, Error>]
    private let lock = NSLock()
    private var count = 0
    private var seen: [CallOptions] = []

    init(_ outcomes: Result<Value, Error>...) {
        self.outcomes = outcomes
    }

    /// How often it was called.
    var calls: Int {
        lock.lock()
        defer { lock.unlock() }
        return count
    }

    /// The timeout of each call, in the order of the calls.
    var timeouts: [Double?] {
        lock.lock()
        defer { lock.unlock() }
        return seen.map { $0.timeout }
    }

    var invoker: UnaryInvoker {
        { _, _, options in try self.invoke(options) }
    }

    private func invoke(_ options: CallOptions) throws -> Value {
        lock.lock()
        let n = min(count, outcomes.count - 1)
        count += 1
        seen.append(options)
        lock.unlock()
        return try outcomes[n].get()
    }
}

/// Go's `ok(s)`: a call that returns `s`.
func ok(_ s: String) -> Result<Value, Error> {
    .success(Value(s))
}

/// Go's `failCode(c)`: a call that fails with code `c`.
func failCode(_ code: VRPCError.Code) -> Result<Value, Error> {
    .failure(VRPCError(code, "x"))
}

/// The error a call through `interceptor` fails with; nil when it succeeds.
func failure(_ interceptor: ClientInterceptor, method: String = "m", options: CallOptions = .standard,
             _ next: @escaping UnaryInvoker) async -> Error? {
    do {
        _ = try await interceptor(method, .null, options, next)
        return nil
    } catch {
        return error
    }
}

/// The printed form of an error, as Go's `err.Error()`.
func text(_ error: Error?) -> String? {
    error.map { "\($0)" }
}

/// Waits (in real time, polling) until `condition` holds; fails the test
/// after `timeout` seconds.
func eventually(_ what: String, timeout: Double = 10, file: StaticString = #filePath, line: UInt = #line,
                _ condition: () -> Bool) async throws {
    let deadline = Date().addingTimeInterval(timeout)
    while !condition() {
        if Date() > deadline {
            XCTFail("timed out after \(timeout) s waiting for \(what)", file: file, line: line)
            throw CancellationError()
        }
        try await Task.sleep(nanoseconds: 1_000_000)
    }
}

/// What `task` returns, or a failure of the test when it takes longer than
/// `seconds` (it is then cancelled): a policy that does not stop waiting
/// fails its test instead of hanging the run.
func outcome<T: Sendable>(of task: Task<T, Never>, within seconds: Double = 10, file: StaticString = #filePath,
              line: UInt = #line) async throws -> T {
    let done = Box<T?>(nil)
    let watcher = Task {
        let v = await task.value
        done.set(v)
    }
    let deadline = Date().addingTimeInterval(seconds)
    while done.value == nil {
        if Date() > deadline {
            task.cancel()
            watcher.cancel()
            XCTFail("did not complete within \(seconds) s", file: file, line: line)
            throw CancellationError()
        }
        try await Task.sleep(nanoseconds: 1_000_000)
    }
    return done.value!
}

/// A value behind a lock, for closures and the test to share.
final class Box<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var stored: T

    init(_ value: T) {
        stored = value
    }

    var value: T {
        lock.lock()
        defer { lock.unlock() }
        return stored
    }

    func set(_ value: T) {
        lock.lock()
        stored = value
        lock.unlock()
    }

    @discardableResult
    func update<R>(_ body: (inout T) -> R) -> R {
        lock.lock()
        defer { lock.unlock() }
        return body(&stored)
    }
}

/// Go's `atomic.AddInt32` on a counter.
final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    /// Adds one; the new count.
    @discardableResult
    func increment() -> Int {
        lock.lock()
        defer { lock.unlock() }
        count += 1
        return count
    }

    var value: Int {
        lock.lock()
        defer { lock.unlock() }
        return count
    }
}

/// A gate that opens once: Go's `close(ch)` and `<-ch`. A wait ignores the
/// cancellation of its task, as a Go goroutine blocked on `<-ch` does.
final class Gate: @unchecked Sendable {
    private let lock = NSLock()
    private var opened = false
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func open() {
        lock.lock()
        opened = true
        let ws = waiters
        waiters = []
        lock.unlock()
        for w in ws {
            w.resume()
        }
    }

    func wait() async {
        await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
            lock.lock()
            if opened {
                lock.unlock()
                c.resume()
                return
            }
            waiters.append(c)
            lock.unlock()
        }
    }
}
