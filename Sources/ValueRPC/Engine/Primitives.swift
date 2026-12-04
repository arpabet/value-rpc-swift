//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// A result that arrives once and is awaited once or more: the answer of a
/// call, the establishment of a stream. Whoever resolves it first wins.
final class Promise<T: Sendable>: @unchecked Sendable {
    private let lock = Lock()
    private var result: Result<T, Error>?
    private var waiters: [UnsafeContinuation<T, Error>] = []

    init() {}

    var isResolved: Bool {
        lock.withLock { result != nil }
    }

    /// Sets the result; false when one was set already.
    @discardableResult
    func resolve(_ r: Result<T, Error>) -> Bool {
        lock.lock()
        if result != nil {
            lock.unlock()
            return false
        }
        result = r
        let ws = waiters
        waiters = []
        lock.unlock()
        for w in ws {
            w.resume(with: r)
        }
        return true
    }

    /// The result, waiting for it. If the task is cancelled while it waits,
    /// `onCancel` runs (once), which is expected to resolve the promise.
    func wait(onCancel: @escaping @Sendable () -> Void) async throws -> T {
        lock.lock()
        if let r = result {
            lock.unlock()
            return try r.get()
        }
        lock.unlock()
        return try await withTaskCancellationHandler {
            try await withUnsafeThrowingContinuation { (c: UnsafeContinuation<T, Error>) in
                lock.lock()
                if let r = result {
                    lock.unlock()
                    c.resume(with: r)
                    return
                }
                waiters.append(c)
                lock.unlock()
            }
        } onCancel: {
            onCancel()
        }
    }
}

/// Send credit of one stream: the sender takes one per value and waits while
/// it has none; the receiver grants more as its application consumes. Go's
/// `CreditGate`.
final class CreditGate: @unchecked Sendable {
    private let lock = Lock()
    private var credit: Int64 = 0
    private var closed = false
    private var waiters: [(id: UInt64, continuation: UnsafeContinuation<Bool, Never>)] = []
    private var nextWaiter: UInt64 = 0

    init() {}

    /// Takes one credit, waiting for it. False once the gate is closed, or when
    /// the task is cancelled while it waits.
    func acquire() async -> Bool {
        lock.lock()
        if closed {
            lock.unlock()
            return false
        }
        if credit > 0 {
            credit -= 1
            lock.unlock()
            return true
        }
        let id = nextWaiter
        nextWaiter &+= 1
        lock.unlock()
        return await withTaskCancellationHandler {
            await withUnsafeContinuation { (c: UnsafeContinuation<Bool, Never>) in
                lock.lock()
                if closed || Task.isCancelled {
                    lock.unlock()
                    c.resume(returning: false)
                    return
                }
                if credit > 0 {
                    credit -= 1
                    lock.unlock()
                    c.resume(returning: true)
                    return
                }
                waiters.append((id, c))
                lock.unlock()
            }
        } onCancel: {
            lock.lock()
            guard let i = waiters.firstIndex(where: { $0.id == id }) else {
                lock.unlock()
                return
            }
            let c = waiters.remove(at: i).continuation
            lock.unlock()
            c.resume(returning: false)
        }
    }

    /// Adds `n` credits (ignored unless positive) and wakes waiting senders.
    func grant(_ n: Int64) {
        guard n > 0 else {
            return
        }
        var woken: [UnsafeContinuation<Bool, Never>] = []
        lock.lock()
        if closed {
            lock.unlock()
            return
        }
        credit = credit > Int64.max - n ? Int64.max : credit + n
        while credit > 0 && !waiters.isEmpty {
            credit -= 1
            woken.append(waiters.removeFirst().continuation)
        }
        lock.unlock()
        for c in woken {
            c.resume(returning: true)
        }
    }

    /// Unblocks every waiting sender for good: `acquire` returns false from now on.
    func close() {
        lock.lock()
        if closed {
            lock.unlock()
            return
        }
        closed = true
        let ws = waiters
        waiters = []
        lock.unlock()
        for w in ws {
            w.continuation.resume(returning: false)
        }
    }
}

/// The receiving end of one stream: values the reader offers wait here until
/// the application takes them. Taking replenishes the peer's credit in
/// batches of half the window. At most `window` values wait, which a peer
/// that keeps to its credit never exceeds; one more is an overflow, and the
/// stream is failed. The replacement for Go's `StreamPump`, without its
/// goroutine.
final class StreamBuffer: @unchecked Sendable {
    enum Offer {
        case accepted
        case overflow
        case closed
    }

    private let lock = Lock()
    private var values = Deque<Value>()
    private var ended = false
    private var stopped = false
    private var failure: Error?
    private var waiters: [(id: UInt64, continuation: UnsafeContinuation<Value?, Error>)] = []
    private var nextWaiter: UInt64 = 0
    private var takenSinceGrant: Int64 = 0
    /// A wake-up is due at the end of the reader's batch (`ReadBatch`).
    private var wakeDue = false
    private let window: Int
    private let batch: Int64
    private let grant: @Sendable (Int64) -> Void

    /// - Parameters:
    ///   - window: the credit granted when the stream was established.
    ///   - grant: sends the peer more credit; called outside any lock.
    init(window: Int, grant: @escaping @Sendable (Int64) -> Void) {
        self.window = max(1, window)
        batch = max(1, Int64(window) / 2)
        self.grant = grant
    }

    /// Hands over a value that arrived. Called by the reader; never waits.
    /// A consumer waiting for it is woken at the end of the reader's batch,
    /// with the values after it, or at once outside a batch.
    func offer(_ v: Value) -> Offer {
        let batch = ReadBatch.current
        lock.lock()
        if ended || failure != nil {
            lock.unlock()
            return .closed
        }
        if values.count >= window {
            lock.unlock()
            return .overflow
        }
        values.append(v)
        if waiters.isEmpty {
            lock.unlock()
            return .accepted
        }
        if let batch {
            let first = !wakeDue
            wakeDue = true
            lock.unlock()
            if first {
                batch.add(self)
            }
            return .accepted
        }
        let c = waiters.removeFirst().continuation
        let next = values.popFirst()
        let n = taken()
        lock.unlock()
        c.resume(returning: next)
        if n > 0 {
            grant(n)
        }
        return .accepted
    }

    /// Hands the values that came in a batch to those waiting for them; at
    /// the end of the stream, the end. On the reader's thread.
    func wake() {
        lock.withLock { wakeDue = false }
        while true {
            lock.lock()
            guard !waiters.isEmpty else {
                lock.unlock()
                return
            }
            if let v = values.popFirst() {
                let c = waiters.removeFirst().continuation
                let n = taken()
                lock.unlock()
                c.resume(returning: v)
                if n > 0 {
                    grant(n)
                }
                continue
            }
            if failure == nil && !ended {
                lock.unlock()
                return
            }
            let ws = waiters
            waiters = []
            let error = failure
            lock.unlock()
            for w in ws {
                if let error {
                    w.continuation.resume(throwing: error)
                } else {
                    w.continuation.resume(returning: nil)
                }
            }
            return
        }
    }

    /// No more values will arrive; the waiting ones are still taken.
    func end() {
        lock.lock()
        if ended || failure != nil {
            lock.unlock()
            return
        }
        ended = true
        let ws = values.isEmpty ? waiters : []
        if values.isEmpty {
            waiters = []
        }
        lock.unlock()
        for w in ws {
            w.continuation.resume(returning: nil)
        }
    }

    /// The stream is over: the waiting values are dropped, and `next` throws
    /// `error` from now on, or ends when there is none.
    func stop(_ error: Error?) {
        lock.lock()
        if failure != nil || stopped {
            lock.unlock()
            return
        }
        stopped = true
        failure = error
        ended = true
        values.removeAll()
        let ws = waiters
        waiters = []
        lock.unlock()
        for w in ws {
            if let error {
                w.continuation.resume(throwing: error)
            } else {
                w.continuation.resume(returning: nil)
            }
        }
    }

    var isFinished: Bool {
        lock.withLock { failure != nil || (ended && values.isEmpty) }
    }

    /// The next value, waiting for one; nil at the end of the stream.
    func next() async throws -> Value? {
        lock.lock()
        if let v = values.popFirst() {
            let n = taken()
            lock.unlock()
            if n > 0 {
                grant(n)
            }
            return v
        }
        if let failure {
            lock.unlock()
            throw failure
        }
        if ended {
            lock.unlock()
            return nil
        }
        let id = nextWaiter
        nextWaiter &+= 1
        lock.unlock()
        return try await withTaskCancellationHandler {
            try await withUnsafeThrowingContinuation { (c: UnsafeContinuation<Value?, Error>) in
                lock.lock()
                if let v = values.popFirst() {
                    let n = taken()
                    lock.unlock()
                    c.resume(returning: v)
                    if n > 0 {
                        grant(n)
                    }
                    return
                }
                if let failure {
                    lock.unlock()
                    c.resume(throwing: failure)
                    return
                }
                if ended {
                    lock.unlock()
                    c.resume(returning: nil)
                    return
                }
                if Task.isCancelled {
                    lock.unlock()
                    c.resume(throwing: CancellationError())
                    return
                }
                waiters.append((id, c))
                lock.unlock()
            }
        } onCancel: {
            lock.lock()
            guard let i = waiters.firstIndex(where: { $0.id == id }) else {
                lock.unlock()
                return
            }
            let c = waiters.remove(at: i).continuation
            lock.unlock()
            c.resume(throwing: CancellationError())
        }
    }

    /// Counts one value taken; the credit to grant now, or 0. Under lock.
    private func taken() -> Int64 {
        takenSinceGrant += 1
        if takenSinceGrant >= batch {
            let n = takenSinceGrant
            takenSinceGrant = 0
            return n
        }
        return 0
    }
}
