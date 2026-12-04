//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Dispatch

/// One end of an in-process connection: messages pass to the other end as
/// maps, never as bytes. A batch counts as written once the other end has
/// taken it, so a reader that pauses holds the writer back, as a socket
/// whose buffer is full would. Go's `transport_mem.go`.
final class MemConnection: MessageConnection, @unchecked Sendable {
    private var peer: MemConnection?
    private let readQueue = DispatchQueue(label: "vrpc.mem")
    private var inbox = Deque<(maps: [MapValue], completion: @Sendable (Error?) -> Void)>()
    private var started = false
    private var paused = false
    private var pumping = false

    /// Two connected ends.
    static func pair(dialect: WireDialect, capacity: (Int, Int), writeTimeout: Double,
                     names: (String, String)) -> (MemConnection, MemConnection) {
        let a = MemConnection(info: ConnectionInfo(transport: "mem", localAddress: names.0, remoteAddress: names.1),
                              dialect: dialect, capacity: capacity.0, writeTimeout: writeTimeout)
        let b = MemConnection(info: ConnectionInfo(transport: "mem", localAddress: names.1, remoteAddress: names.0),
                              dialect: dialect, capacity: capacity.1, writeTimeout: writeTimeout)
        a.peer = b
        b.peer = a
        return (a, b)
    }

    override func startReading() {
        lock.lock()
        started = true
        let go = !inbox.isEmpty && !paused && !pumping
        if go {
            pumping = true
        }
        lock.unlock()
        if go {
            readQueue.async { self.pump() }
        }
    }

    override func write(_ batch: [OutboundEnvelope], completion: @escaping @Sendable (Error?) -> Void) {
        let maps = batch.map { $0.mapValue(dialect) }
        guard let peer = lock.withLock({ peer }) else {
            completion(TransportError("connection closed"))
            return
        }
        peer.arrive(maps, completion)
    }

    /// A batch from the other end.
    private func arrive(_ maps: [MapValue], _ completion: @escaping @Sendable (Error?) -> Void) {
        lock.lock()
        if closedFlag {
            lock.unlock()
            completion(TransportError("connection closed"))
            return
        }
        inbox.append((maps, completion))
        let go = started && !paused && !pumping
        if go {
            pumping = true
        }
        lock.unlock()
        if go {
            readQueue.async { self.pump() }
        }
    }

    /// Delivers what arrived, until paused, as one batch. On the read queue.
    private func pump() {
        ReadBatch.run { pumpBatch() }
    }

    private func pumpBatch() {
        while true {
            lock.lock()
            if closedFlag || paused {
                pumping = false
                lock.unlock()
                return
            }
            guard let item = inbox.popFirst() else {
                pumping = false
                lock.unlock()
                return
            }
            lock.unlock()
            var i = 0
            while i < item.maps.count {
                deliver(Envelope(item.maps[i], dialect))
                i += 1
                if pauseIfFull({ [self] in unpause() }) {
                    lock.lock()
                    paused = true
                    pumping = false
                    if i < item.maps.count {
                        // The rest of the batch waits at the front.
                        var rest = Deque<(maps: [MapValue], completion: @Sendable (Error?) -> Void)>()
                        rest.append((Array(item.maps[i...]), item.completion))
                        while let other = inbox.popFirst() {
                            rest.append(other)
                        }
                        inbox = rest
                        lock.unlock()
                    } else {
                        lock.unlock()
                        item.completion(nil)
                    }
                    return
                }
            }
            item.completion(nil)
        }
    }

    /// Reading goes on once the send queue has room. Serialized with `pump`
    /// on the read queue, so it always comes after the pause it ends.
    private func unpause() {
        readQueue.async { [self] in
            lock.lock()
            paused = false
            let go = !pumping && !inbox.isEmpty
            if go {
                pumping = true
            }
            lock.unlock()
            if go {
                pump()
            }
        }
    }

    override func closeTransport() {
        lock.lock()
        let p = peer
        peer = nil
        var pending: [@Sendable (Error?) -> Void] = []
        while let item = inbox.popFirst() {
            pending.append(item.completion)
        }
        lock.unlock()
        for c in pending {
            c(TransportError("connection closed"))
        }
        readQueue.async { [self] in
            report(nil)
        }
        p?.close(error: EndOfStream())
    }
}

/// The in-process listeners, by name.
final class MemRegistry: @unchecked Sendable {
    static let shared = MemRegistry()
    private let lock = Lock()
    private var listeners: [String: MemListener] = [:]

    func register(_ name: String, _ listener: MemListener) throws {
        try lock.withLock {
            if listeners[name] != nil {
                throw TransportError("mem listener \"\(name)\" already registered")
            }
            listeners[name] = listener
        }
    }

    func unregister(_ name: String, _ listener: MemListener) {
        lock.withLock {
            if listeners[name] === listener {
                listeners[name] = nil
            }
        }
    }

    func find(_ name: String) -> MemListener? {
        lock.withLock { listeners[name] }
    }
}

/// An in-process listener registered under a name; `mem://name` reaches it.
final class MemListener: @unchecked Sendable {
    let name: String
    private let lock = Lock()
    private var accept: (@Sendable (MessageConnection) -> Void)?
    private var closed = false
    private var counter = 0
    /// The settings of the server's ends of the connections.
    let capacity: Int
    let writeTimeout: Double

    init(name: String, capacity: Int, writeTimeout: Double) {
        self.name = name
        self.capacity = capacity
        self.writeTimeout = writeTimeout
    }

    func start(_ accept: @escaping @Sendable (MessageConnection) -> Void) {
        lock.withLock { self.accept = accept }
    }

    /// A client's connection: its end is returned, the other is accepted.
    func dial(dialect: WireDialect, capacity: Int, writeTimeout: Double) throws -> MessageConnection {
        let (accept, n): ((@Sendable (MessageConnection) -> Void)?, Int) = lock.withLock {
            counter += 1
            return (closed ? nil : self.accept, counter)
        }
        guard let accept else {
            throw TransportError("dial mem \(name): connection refused")
        }
        let (client, server) = MemConnection.pair(dialect: dialect, capacity: (capacity, self.capacity),
                                                  writeTimeout: writeTimeout, names: ("\(name)#\(n)", name))
        accept(server)
        return client
    }

    func close() {
        lock.withLock {
            closed = true
            accept = nil
        }
        MemRegistry.shared.unregister(name, self)
    }
}
