//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Dispatch

/// What is known of a connection.
public struct ConnectionInfo: Sendable, CustomStringConvertible {
    /// The transport: "tcp", "unix", "mem", "ws", "wss", "tls", or a name of one's own.
    public var transport: String
    /// The local address, in the transport's notation.
    public var localAddress: String
    /// The remote address, in the transport's notation.
    public var remoteAddress: String
    /// The credentials of the process at the other end of a Unix socket.
    public var peerCredentials: PeerCredentials?
    /// The WebSocket wire codec, for a WebSocket connection.
    public var wireCodec: WireCodec?
    /// The certificate chain the peer of a TLS connection showed and that was
    /// verified, DER-encoded, its own first; empty when it showed none (or
    /// the connection is not TLS). Go's `PeerCertificates`.
    public var peerCertificates: [[UInt8]]

    public init(transport: String, localAddress: String = "", remoteAddress: String = "",
                peerCredentials: PeerCredentials? = nil, wireCodec: WireCodec? = nil,
                peerCertificates: [[UInt8]] = []) {
        self.transport = transport
        self.localAddress = localAddress
        self.remoteAddress = remoteAddress
        self.peerCredentials = peerCredentials
        self.wireCodec = wireCodec
        self.peerCertificates = peerCertificates
    }

    public var description: String {
        remoteAddress.isEmpty ? transport : "\(transport)://\(remoteAddress)"
    }
}

/// The credentials of the peer process of a Unix-domain socket, from the
/// kernel (`getpeereid` / `SO_PEERCRED`). Go's `PeerCred`.
public struct PeerCredentials: Sendable, Hashable {
    public var uid: UInt32
    public var gid: UInt32
    /// The process id where the platform reports it (Linux); nil elsewhere.
    public var pid: Int32?

    public init(uid: UInt32, gid: UInt32, pid: Int32? = nil) {
        self.uid = uid
        self.gid = gid
        self.pid = pid
    }
}

/// Receives what arrives on a connection, one message at a time, in order,
/// on the connection's read queue. It must not wait.
protocol ConnectionReceiver: AnyObject, Sendable {
    func received(_ message: Envelope, on connection: MessageConnection)
    /// The connection is closed (`error` nil when closed on purpose). Called once.
    func closed(_ connection: MessageConnection, error: Error?)
}

/// A connection that carries envelopes: framing, WebSocket or in-process.
/// Writes go through an outbox that folds up to 64 queued envelopes into one
/// write; a writer that finds the queue at capacity waits.
class MessageConnection: @unchecked Sendable {
    /// Set before the connection is handed out (a WebSocket's codec is known
    /// after its handshake), read-only after.
    var info: ConnectionInfo
    let dialect: WireDialect
    /// Envelopes queued beyond this make `send` wait and pause reading.
    let capacity: Int
    /// A write that takes longer closes the connection (seconds; 0 for none).
    let writeTimeout: Double

    let lock = Lock()
    /// Taken out of use by the initiator that sends on it (lost, replaced,
    /// dropped by a reconnect): no request is registered on it after that.
    /// Guarded by that initiator's lock.
    var retiredFromRequests = false
    private var queue = Deque<OutboundEnvelope>()
    private var writing = false
    private(set) var closedFlag = false
    private var reported = false
    /// Why the connection closed, for a receiver that comes after.
    private var closeError: Error?
    private var waiters: [(id: UInt64, continuation: UnsafeContinuation<Bool, Error>)] = []
    private var nextWaiter: UInt64 = 0
    private var flushWaiters: [FlushWaiter] = []
    private var belowCapacity: (@Sendable () -> Void)?
    private weak var receiverRef: (any ConnectionReceiver)?
    private var writeTimer: TimerQueue.Timer?
    let writeQueue: DispatchQueue

    init(info: ConnectionInfo, dialect: WireDialect, capacity: Int, writeTimeout: Double) {
        self.info = info
        self.dialect = dialect
        self.capacity = max(1, capacity)
        self.writeTimeout = writeTimeout
        writeQueue = DispatchQueue(label: "vrpc.write")
    }

    var receiver: ConnectionReceiver? {
        lock.withLock { receiverRef }
    }

    var isOpen: Bool {
        lock.withLock { !closedFlag }
    }

    /// The number of envelopes waiting to be written.
    var queued: Int {
        lock.withLock { queue.count }
    }

    /// Starts reading; messages go to `receiver`. Called once. A connection
    /// that closed before (a write failed, the server shut down) tells the
    /// receiver at once.
    func start(_ receiver: ConnectionReceiver) {
        let closed: Bool = lock.withLock {
            receiverRef = receiver
            return closedFlag
        }
        if closed {
            report(lock.withLock { closeError })
            return
        }
        startReading()
    }

    /// Queues an envelope without waiting, even beyond capacity (the reader
    /// pauses then). False when the connection is closed.
    @discardableResult
    func trySend(_ envelope: OutboundEnvelope) -> Bool {
        lock.lock()
        if closedFlag {
            lock.unlock()
            return false
        }
        queue.append(envelope)
        let start = !writing
        if start {
            writing = true
        }
        lock.unlock()
        if start {
            writeQueue.async { self.drain() }
        }
        return true
    }

    /// Queues an envelope, waiting while the queue is at capacity. False when
    /// the connection is closed.
    ///
    /// - Throws: `CancellationError` when `cancellable` and the task is
    ///   cancelled while it waits (nothing is queued then).
    func send(_ envelope: OutboundEnvelope, cancellable: Bool = true) async throws -> Bool {
        while true {
            lock.lock()
            if closedFlag {
                lock.unlock()
                return false
            }
            if queue.count < capacity {
                queue.append(envelope)
                let start = !writing
                if start {
                    writing = true
                }
                lock.unlock()
                if start {
                    writeQueue.async { self.drain() }
                }
                return true
            }
            let id = nextWaiter
            nextWaiter &+= 1
            lock.unlock()
            let room: Bool
            if cancellable {
                room = try await withTaskCancellationHandler {
                    try await withUnsafeThrowingContinuation { (c: UnsafeContinuation<Bool, Error>) in
                        self.park(id, c, cancellable: true)
                    }
                } onCancel: {
                    self.unpark(id)
                }
            } else {
                room = try await withUnsafeThrowingContinuation { (c: UnsafeContinuation<Bool, Error>) in
                    self.park(id, c, cancellable: false)
                }
            }
            if !room {
                return false
            }
        }
    }

    private func park(_ id: UInt64, _ c: UnsafeContinuation<Bool, Error>, cancellable: Bool) {
        lock.lock()
        if closedFlag {
            lock.unlock()
            c.resume(returning: false)
            return
        }
        if queue.count < capacity {
            lock.unlock()
            c.resume(returning: true)
            return
        }
        if cancellable && Task.isCancelled {
            lock.unlock()
            c.resume(throwing: CancellationError())
            return
        }
        waiters.append((id, c))
        lock.unlock()
    }

    private func unpark(_ id: UInt64) {
        lock.lock()
        guard let i = waiters.firstIndex(where: { $0.id == id }) else {
            lock.unlock()
            return
        }
        let c = waiters.remove(at: i).continuation
        lock.unlock()
        c.resume(throwing: CancellationError())
    }

    /// Whether the queue is over capacity, and if so, arranges for `resume`
    /// to run once it is not: the reader pauses meanwhile, as Go's read loop
    /// blocks on a full send channel.
    func pauseIfFull(_ resume: @escaping @Sendable () -> Void) -> Bool {
        lock.lock()
        if closedFlag || queue.count <= capacity {
            lock.unlock()
            return false
        }
        belowCapacity = resume
        lock.unlock()
        return true
    }

    /// Waits until what is queued has been written: true when it was, false
    /// when the connection closed first, `timeout` seconds passed (0 for no
    /// limit) or the task was cancelled (Go's flush with a context).
    func flush(timeout: Double) async -> Bool {
        let id: UInt64 = lock.withLock {
            nextWaiter &+= 1
            return nextWaiter
        }
        return await withTaskCancellationHandler {
            await withUnsafeContinuation { (c: UnsafeContinuation<Bool, Never>) in
                lock.lock()
                if closedFlag || Task.isCancelled {
                    lock.unlock()
                    c.resume(returning: false)
                    return
                }
                if !writing && queue.isEmpty {
                    lock.unlock()
                    c.resume(returning: true)
                    return
                }
                flushWaiters.append(FlushWaiter(id: id, continuation: c))
                lock.unlock()
                guard timeout > 0 else {
                    return
                }
                let t = Transport.timers.schedule(after: timeout) { [weak self] in
                    self?.endFlush(id)
                }
                let kept: Bool = lock.withLock {
                    guard let i = flushWaiters.firstIndex(where: { $0.id == id }) else {
                        return false
                    }
                    flushWaiters[i].timer = t
                    return true
                }
                if !kept {
                    Transport.timers.cancel(t)
                }
            }
        } onCancel: {
            endFlush(id)
        }
    }

    /// Gives up one flush: its time passed, or its task was cancelled.
    private func endFlush(_ id: UInt64) {
        lock.lock()
        guard let i = flushWaiters.firstIndex(where: { $0.id == id }) else {
            lock.unlock()
            return
        }
        let w = flushWaiters.remove(at: i)
        lock.unlock()
        Transport.timers.cancel(w.timer)
        w.continuation.resume(returning: false)
    }

    /// Writes batches until the queue is empty. On the write queue.
    private func drain() {
        var batch: [OutboundEnvelope] = []
        batch.reserveCapacity(Framing.maxCoalesce)
        while true {
            batch.removeAll(keepingCapacity: true)
            lock.lock()
            if closedFlag {
                writing = false
                lock.unlock()
                return
            }
            queue.popFirst(Framing.maxCoalesce, into: &batch)
            if batch.isEmpty {
                writing = false
                let fs = flushWaiters
                flushWaiters = []
                lock.unlock()
                for f in fs {
                    Transport.timers.cancel(f.timer)
                    f.continuation.resume(returning: true)
                }
                return
            }
            var woken: [UnsafeContinuation<Bool, Error>] = []
            var room = capacity - queue.count
            while room > 0 && !waiters.isEmpty {
                woken.append(waiters.removeFirst().continuation)
                room -= 1
            }
            var resume: (@Sendable () -> Void)?
            if queue.count <= capacity, let r = belowCapacity {
                belowCapacity = nil
                resume = r
            }
            if writeTimeout > 0 {
                writeTimer = Transport.timers.schedule(after: writeTimeout) { [weak self] in
                    self?.close(error: TransportError("write timeout"))
                }
            }
            lock.unlock()
            for w in woken {
                w.resume(returning: true)
            }
            resume?()
            let completion = WriteCompletion()
            write(batch) { [self] error in
                if completion.complete(error) {
                    return // the loop below goes on
                }
                if writeFinished(error) {
                    writeQueue.async { self.drain() }
                }
            }
            guard let result = completion.leave() else {
                return // the completion goes on
            }
            if !writeFinished(result.error) {
                return
            }
        }
    }

    /// Ends a write; whether to go on writing.
    private func writeFinished(_ error: Error?) -> Bool {
        lock.lock()
        let t = writeTimer
        writeTimer = nil
        lock.unlock()
        Transport.timers.cancel(t)
        if let error {
            close(error: error)
            return false
        }
        return true
    }

    /// Closes the connection on purpose.
    func close() {
        close(error: nil)
    }

    /// Closes the connection; `error` says why when it was not on purpose.
    /// The receiver hears of it once.
    func close(error: Error?) {
        lock.lock()
        if closedFlag {
            lock.unlock()
            return
        }
        closedFlag = true
        closeError = error
        queue.removeAll()
        let ws = waiters
        waiters = []
        let fs = flushWaiters
        flushWaiters = []
        let t = writeTimer
        writeTimer = nil
        belowCapacity = nil
        lock.unlock()
        Transport.timers.cancel(t)
        for w in ws {
            w.continuation.resume(returning: false)
        }
        for f in fs {
            Transport.timers.cancel(f.timer)
            f.continuation.resume(returning: false)
        }
        closeTransport()
        report(error)
    }

    /// Tells the receiver the connection is gone, once; a connection that
    /// has none yet tells the one `start` brings.
    func report(_ error: Error?) {
        lock.lock()
        guard !reported, let r = receiverRef else {
            lock.unlock()
            return
        }
        reported = true
        lock.unlock()
        r.closed(self, error: error)
    }

    /// Delivers a message to the receiver. On the read queue.
    @inline(__always)
    func deliver(_ message: Envelope) {
        lock.lock()
        let r = receiverRef
        let closed = closedFlag
        lock.unlock()
        if !closed {
            r?.received(message, on: self)
        }
    }

    // MARK: - For subclasses

    /// Begins delivering messages.
    func startReading() {}

    /// Writes one batch and calls `completion` (nil on success), from any thread.
    func write(_ batch: [OutboundEnvelope], completion: @escaping @Sendable (Error?) -> Void) {
        completion(TransportError("not a transport"))
    }

    /// Releases the transport (socket, stream, peer).
    func closeTransport() {}
}

/// Tells a write's completion that runs before `write` returns from one
/// that runs later.
private final class WriteCompletion: @unchecked Sendable {
    struct Done {
        let error: Error?
    }

    private let lock = Lock()
    private var inside = true
    private var done: Done?

    /// Records a completion; true when it came while `write` had not returned.
    func complete(_ error: Error?) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if inside {
            done = Done(error: error)
            return true
        }
        return false
    }

    /// `write` returned: its result when it completed already.
    func leave() -> Done? {
        lock.lock()
        defer { lock.unlock() }
        inside = false
        return done
    }
}

/// A caller of `flush`, with the timer that gives up on it.
private struct FlushWaiter {
    let id: UInt64
    let continuation: UnsafeContinuation<Bool, Never>
    var timer: TimerQueue.Timer?
}

/// A failure of a transport.
public struct TransportError: Error, Sendable, CustomStringConvertible {
    public let description: String

    public init(_ description: String) {
        self.description = description
    }
}

/// Shared transport facilities.
enum Transport {
    /// Write deadlines and flush timeouts of every connection.
    static let timers = TimerQueue(label: "vrpc.transport.timers")
}
