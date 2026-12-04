//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

/// A first-in first-out ring buffer: append at the back, take at the front,
/// both in constant time.
struct Deque<Element> {
    private var storage: [Element?] = []
    private var head = 0
    private(set) var count = 0

    init() {}

    var isEmpty: Bool {
        count == 0
    }

    mutating func append(_ element: Element) {
        if count == storage.count {
            grow()
        }
        var tail = head + count
        if tail >= storage.count {
            tail -= storage.count
        }
        storage[tail] = element
        count += 1
    }

    mutating func popFirst() -> Element? {
        guard count > 0 else {
            return nil
        }
        let element = storage[head]
        storage[head] = nil
        head += 1
        if head == storage.count {
            head = 0
        }
        count -= 1
        if count == 0 {
            head = 0
        }
        return element
    }

    /// Takes up to `n` elements from the front, in order.
    mutating func popFirst(_ n: Int, into out: inout [Element]) {
        var n = n
        while n > 0, let e = popFirst() {
            out.append(e)
            n -= 1
        }
    }

    mutating func removeAll() {
        storage = []
        head = 0
        count = 0
    }

    private mutating func grow() {
        let capacity = Swift.max(8, storage.count * 2)
        var next = [Element?](repeating: nil, count: capacity)
        var i = head
        for k in 0..<count {
            next[k] = storage[i]
            i += 1
            if i == storage.count {
                i = 0
            }
        }
        storage = next
        head = 0
    }
}
