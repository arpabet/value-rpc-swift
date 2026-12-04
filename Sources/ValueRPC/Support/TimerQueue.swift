//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import Dispatch

/// The timers of a client or a server: call timeouts, handler deadlines,
/// session retention, establish timeouts. A binary heap of deadlines served
/// by one `DispatchSourceTimer` armed for the earliest of them, so a timer
/// costs a heap insertion and its cancellation a heap removal: there is no
/// dispatch source, task or thread per timer.
///
/// The source is armed lazily: a cancellation never re-arms it, and when it
/// fires early (the timer it was armed for was cancelled) it re-arms for the
/// earliest deadline still there.
final class TimerQueue: @unchecked Sendable {
    /// A scheduled action; `cancel` it when it is no longer wanted.
    final class Timer: @unchecked Sendable {
        fileprivate let deadline: UInt64
        fileprivate let action: @Sendable () -> Void
        /// The position in the heap; -1 when not in it. Guarded by the queue's lock.
        fileprivate var position = -1

        fileprivate init(deadline: UInt64, action: @escaping @Sendable () -> Void) {
            self.deadline = deadline
            self.action = action
        }
    }

    private let lock = Lock()
    private var heap: [Timer] = []
    private var source: DispatchSourceTimer?
    private var armedAt = UInt64.max
    private var closed = false
    private let queue: DispatchQueue

    init(label: String = "vrpc.timers") {
        queue = DispatchQueue(label: label)
    }

    /// Monotonic now, in nanoseconds.
    @inline(__always)
    static func now() -> UInt64 {
        DispatchTime.now().uptimeNanoseconds
    }

    /// Runs `action` once, `seconds` from now, unless cancelled first. Nil
    /// when the queue is closed.
    @discardableResult
    func schedule(after seconds: Double, _ action: @escaping @Sendable () -> Void) -> Timer? {
        schedule(at: TimerQueue.now() &+ TimerQueue.nanoseconds(seconds), action)
    }

    /// `seconds` in nanoseconds: 0 for zero, less or not a number; at most
    /// 10^18 (about 31 years, which nothing here waits out), infinity
    /// included.
    @inline(__always)
    static func nanoseconds(_ seconds: Double) -> UInt64 {
        guard seconds > 0 else {
            return 0
        }
        return seconds >= 1e9 ? 1_000_000_000_000_000_000 : UInt64(seconds * 1e9)
    }

    /// Runs `action` once at `deadline` (monotonic nanoseconds).
    @discardableResult
    func schedule(at deadline: UInt64, _ action: @escaping @Sendable () -> Void) -> Timer? {
        let timer = Timer(deadline: deadline, action: action)
        lock.lock()
        if closed {
            lock.unlock()
            return nil
        }
        timer.position = heap.count
        heap.append(timer)
        siftUp(heap.count - 1)
        if deadline < armedAt {
            arm(deadline)
        }
        lock.unlock()
        return timer
    }

    /// Cancels a timer that has not fired yet; a no-op otherwise.
    func cancel(_ timer: Timer?) {
        guard let timer else {
            return
        }
        lock.lock()
        let i = timer.position
        if i >= 0 {
            remove(at: i)
        }
        lock.unlock()
    }

    /// Cancels every timer and stops the source; later schedules return nil.
    func close() {
        lock.lock()
        closed = true
        for t in heap {
            t.position = -1
        }
        heap.removeAll()
        let s = source
        source = nil
        lock.unlock()
        s?.cancel()
    }

    // MARK: - Heap (under lock)

    private func arm(_ deadline: UInt64) {
        armedAt = deadline
        let s: DispatchSourceTimer
        if let existing = source {
            s = existing
        } else {
            s = DispatchSource.makeTimerSource(queue: queue)
            s.setEventHandler { [weak self] in
                self?.fire()
            }
            source = s
            s.schedule(deadline: DispatchTime(uptimeNanoseconds: deadline), leeway: .milliseconds(1))
            s.resume()
            return
        }
        s.schedule(deadline: DispatchTime(uptimeNanoseconds: deadline), leeway: .milliseconds(1))
    }

    private func fire() {
        var due: [Timer] = []
        lock.lock()
        let now = TimerQueue.now()
        while let first = heap.first, first.deadline <= now {
            remove(at: 0)
            due.append(first)
        }
        if let first = heap.first {
            arm(first.deadline)
        } else {
            armedAt = .max
        }
        lock.unlock()
        for t in due {
            t.action()
        }
    }

    private func remove(at i: Int) {
        let last = heap.count - 1
        heap[i].position = -1
        if i != last {
            heap[i] = heap[last]
            heap[i].position = i
            heap.removeLast()
            if i > 0 && heap[i].deadline < heap[(i - 1) / 2].deadline {
                siftUp(i)
            } else {
                siftDown(i)
            }
        } else {
            heap.removeLast()
        }
    }

    private func siftUp(_ index: Int) {
        var i = index
        let t = heap[i]
        while i > 0 {
            let parent = (i - 1) / 2
            if heap[parent].deadline <= t.deadline {
                break
            }
            heap[i] = heap[parent]
            heap[i].position = i
            i = parent
        }
        heap[i] = t
        t.position = i
    }

    private func siftDown(_ index: Int) {
        var i = index
        let t = heap[i]
        let n = heap.count
        while true {
            let left = 2 * i + 1
            if left >= n {
                break
            }
            let right = left + 1
            let child = right < n && heap[right].deadline < heap[left].deadline ? right : left
            if heap[child].deadline >= t.deadline {
                break
            }
            heap[i] = heap[child]
            heap[i].position = i
            i = child
        }
        heap[i] = t
        t.position = i
    }
}
