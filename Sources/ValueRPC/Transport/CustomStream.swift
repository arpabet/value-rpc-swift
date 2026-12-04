//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import Dispatch

// "Bring your own connection": a byte stream the application established
// itself — a TLS session of its own, an obfuscating wrapper, a broker or
// rendezvous hand-off, one end of a pipe — carries vRPC with the standard
// length-prefix framing. Go's `NewFuncDialer`, `NewSingleConnDialer`,
// `NewAcceptListener` and `NewSingleConnListener` (valuerpc/transport_conn.go).
// A connected socket of the application's own (Go's `net.Conn`) goes through
// the library's own non-blocking socket I/O instead of a `ByteStream`.

/// A byte stream of the application's own. Go's `io.ReadWriteCloser`.
public protocol ByteStream: Sendable {
    /// What the server's hooks and handlers see of the connection; the
    /// default is `ConnectionInfo(transport: "custom")`.
    var info: ConnectionInfo { get }

    /// The next bytes, waiting for at least one: an empty array at the end
    /// of the stream.
    func read() async throws -> [UInt8]

    /// Writes all of `bytes`. One write at a time.
    func write(_ bytes: [UInt8]) async throws

    /// Closes the stream: a read or a write in progress ends (with an error
    /// or the end of the stream). Called once the library is done with it.
    func close()
}

extension ByteStream {
    public var info: ConnectionInfo {
        ConnectionInfo(transport: "custom")
    }
}

/// How a client gets its connections, for `VRPCClient(dialer:options:)`.
public struct VRPCDialer: Sendable {
    let make: @Sendable (_ timeout: Double) async throws -> any ByteChannel

    /// Calls `connect` for every connection, the first and those of the
    /// reconnects after one drops. Go's `NewFuncDialer`.
    public static func connecting(_ connect: @escaping @Sendable () async throws -> any ByteStream) -> VRPCDialer {
        VRPCDialer { _ in StreamChannel(try await connect()) }
    }

    /// The one stream given, for the first connection; a reconnect fails
    /// with "value-rpc: connection already consumed" (use `connecting` when
    /// a reconnect should establish a new stream). Go's `NewSingleConnDialer`.
    public static func single(_ stream: any ByteStream) -> VRPCDialer {
        single(channel: StreamChannel(stream))
    }

    /// The connected stream socket given (TCP or Unix-domain), for the first
    /// connection, as `single(_:)`: Go's `NewSingleConnDialer` with a
    /// `net.Conn`. The library owns the descriptor from here: it makes it
    /// non-blocking (and sets TCP_NODELAY on TCP) and closes it. Throws,
    /// leaving the descriptor alone, when it is not a connected stream socket.
    public static func single(socket fd: Int32) throws -> VRPCDialer {
        single(channel: try SocketChannel.adopting(fd))
    }

    private static func single(channel: any ByteChannel) -> VRPCDialer {
        let once = Once(channel)
        return VRPCDialer { _ in
            guard let c = once.take() else {
                throw TransportError.connectionConsumed
            }
            return c
        }
    }

    /// Hands its value out once.
    private final class Once: @unchecked Sendable {
        private let lock = Lock()
        private var value: (any ByteChannel)?

        init(_ value: any ByteChannel) {
            self.value = value
        }

        func take() -> (any ByteChannel)? {
            lock.withLock {
                let v = value
                value = nil
                return v
            }
        }
    }
}

extension VRPCDialer: Dialer {
    func dial(timeout: Double, _ s: DialSettings) async throws -> MessageConnection {
        FramedConnection(try await make(timeout), dialect: s.dialect, capacity: s.capacity,
                         writeTimeout: s.writeTimeout, maxFrameSize: s.maxFrameSize)
    }
}

extension TransportError {
    /// A single-stream dialer was asked for a second connection. Go's `ErrConnConsumed`.
    public static let connectionConsumed = TransportError("value-rpc: connection already consumed")
    /// `accept` of a closed single-stream listener. Go's `ErrListenerClosed`.
    public static let listenerClosed = TransportError("value-rpc: listener closed")
}

/// Connections of the application's own for a server, for
/// `VRPCServer.serve(_:)`. Go's `NewAcceptListener`.
public final class VRPCListener: @unchecked Sendable {
    /// What the server logs as its address.
    public let address: String
    let accept: @Sendable () async throws -> any ByteChannel
    private let stop: (@Sendable () -> Void)?
    private let lock = Lock()
    private var closed = false
    private var loop: Task<Void, Never>?

    /// Serves every stream `accept` returns. `accept` waits for the next
    /// one; when it throws, the listener tries again after a pause (5 ms
    /// doubling to 1 s), until it is closed. `stop` is called once, on
    /// close, to end an `accept` in progress.
    public convenience init(address: String = "", accept: @escaping @Sendable () async throws -> any ByteStream,
                            stop: (@Sendable () -> Void)? = nil) {
        self.init(address: address, channels: { StreamChannel(try await accept()) }, stop: stop)
    }

    init(address: String, channels: @escaping @Sendable () async throws -> any ByteChannel,
         stop: (@Sendable () -> Void)?) {
        self.address = address
        accept = channels
        self.stop = stop
    }

    /// Serves the one stream given. Go's `NewSingleConnListener`.
    public static func single(_ stream: any ByteStream, address: String = "") -> VRPCListener {
        single(channel: StreamChannel(stream), address: address)
    }

    /// Serves the connected stream socket given (TCP or Unix-domain), as
    /// `single(_:address:)`: Go's `NewSingleConnListener` with a `net.Conn`.
    /// The library owns the descriptor once it is accepted: it makes it
    /// non-blocking (and sets TCP_NODELAY on TCP) and closes it. The address
    /// logged is the socket's own unless given. Throws, leaving the
    /// descriptor alone, when it is not a connected stream socket.
    public static func single(socket fd: Int32, address: String? = nil) throws -> VRPCListener {
        let channel = try SocketChannel.adopting(fd)
        return single(channel: channel, address: address ?? channel.info.localAddress)
    }

    private static func single(channel: any ByteChannel, address: String) -> VRPCListener {
        let slot = SingleSlot(channel)
        return VRPCListener(address: address, channels: {
            try await slot.next()
        }, stop: {
            slot.close()
        })
    }

    var isClosed: Bool {
        lock.withLock { closed }
    }

    /// Runs the accept loop. False when the listener is closed or already serving.
    func start(accepted: @escaping @Sendable (any ByteChannel) -> Void,
               failed: @escaping @Sendable (Error, Double) -> Void) -> Bool {
        lock.withLock {
            if closed || loop != nil {
                return false
            }
            loop = Task { [self] in
                var backoff = 0.0
                while !isClosed {
                    do {
                        let channel = try await accept()
                        if isClosed {
                            channel.close()
                            return
                        }
                        backoff = 0
                        accepted(channel)
                    } catch {
                        if isClosed {
                            return
                        }
                        backoff = backoff == 0 ? 0.005 : min(1, backoff * 2)
                        failed(error, backoff)
                        try? await Task.sleep(nanoseconds: TimerQueue.nanoseconds(backoff))
                    }
                }
            }
            return true
        }
    }

    /// Stops accepting; the connections accepted are the server's to close.
    public func close() {
        let (task, hook): (Task<Void, Never>?, (@Sendable () -> Void)?) = lock.withLock {
            if closed {
                return (nil, nil)
            }
            closed = true
            let t = loop
            loop = nil
            return (t, stop)
        }
        hook?()
        task?.cancel()
    }

    /// The single connection of `single`: once, then a wait until close.
    private final class SingleSlot: @unchecked Sendable {
        private let lock = Lock()
        private var channel: (any ByteChannel)?
        private var closed = false
        private var waiter: UnsafeContinuation<Void, Never>?

        init(_ channel: any ByteChannel) {
            self.channel = channel
        }

        func next() async throws -> any ByteChannel {
            if let c = lock.withLock({ () -> (any ByteChannel)? in
                let c = channel
                channel = nil
                return c
            }) {
                return c
            }
            await withUnsafeContinuation { (c: UnsafeContinuation<Void, Never>) in
                let resumeNow: Bool = lock.withLock {
                    if closed {
                        return true
                    }
                    waiter = c
                    return false
                }
                if resumeNow {
                    c.resume()
                }
            }
            throw TransportError.listenerClosed
        }

        func close() {
            let w: UnsafeContinuation<Void, Never>? = lock.withLock {
                closed = true
                let w = waiter
                waiter = nil
                return w
            }
            w?.resume()
        }
    }
}

/// A `ByteStream` as a `ByteChannel`: one task reads, one at a time; each
/// write is a task of its own (writes are one at a time already).
final class StreamChannel: ByteChannel, @unchecked Sendable {
    let stream: any ByteStream
    let info: ConnectionInfo
    private let lock = Lock()
    private var paused = false
    private var pauseRequested = false
    private var closed = false
    private var waiter: UnsafeContinuation<Void, Never>?
    private var reader: Task<Void, Never>?

    init(_ stream: any ByteStream) {
        self.stream = stream
        info = stream.info
    }

    func start(onRead: @escaping @Sendable (UnsafeRawBufferPointer) -> Void,
               onClose: @escaping @Sendable (Error?) -> Void) {
        let task = Task { [self] in
            var failure: Error?
            while true {
                let bytes: [UInt8]
                do {
                    bytes = try await stream.read()
                } catch {
                    failure = error
                    break
                }
                if bytes.isEmpty || lock.withLock({ closed }) {
                    break
                }
                bytes.withUnsafeBytes { onRead($0) }
                // Paused during the call: once resumed, an empty chunk lets
                // the reader go on with what it kept (and it may pause again).
                while takePauseRequest() {
                    await waitWhilePaused()
                    if lock.withLock({ closed }) {
                        break
                    }
                    onRead(UnsafeRawBufferPointer(start: nil, count: 0))
                }
                if lock.withLock({ closed }) {
                    break
                }
            }
            close()
            onClose(failure)
        }
        let late: Bool = lock.withLock {
            reader = task
            return closed
        }
        if late {
            task.cancel()
        }
    }

    private func takePauseRequest() -> Bool {
        lock.withLock {
            let r = pauseRequested
            pauseRequested = false
            return r
        }
    }

    /// Waits while paused.
    private func waitWhilePaused() async {
        if !lock.withLock({ paused && !closed }) {
            return
        }
        await withUnsafeContinuation { (c: UnsafeContinuation<Void, Never>) in
            let resumeNow: Bool = lock.withLock {
                if !paused || closed {
                    return true
                }
                waiter = c
                return false
            }
            if resumeNow {
                c.resume()
            }
        }
    }

    func pause() {
        lock.withLock {
            paused = true
            pauseRequested = true
        }
    }

    func resume() {
        let w: UnsafeContinuation<Void, Never>? = lock.withLock {
            paused = false
            let w = waiter
            waiter = nil
            return w
        }
        w?.resume()
    }

    func write(_ bytes: [UInt8], completion: @escaping @Sendable (Error?) -> Void) {
        if lock.withLock({ closed }) {
            completion(TransportError("connection closed"))
            return
        }
        Task { [stream] in
            do {
                try await stream.write(bytes)
                completion(nil)
            } catch {
                completion(error)
            }
        }
    }

    func close() {
        let (w, first): (UnsafeContinuation<Void, Never>?, Bool) = lock.withLock {
            if closed {
                return (nil, false)
            }
            closed = true
            let w = waiter
            waiter = nil
            return (w, true)
        }
        w?.resume()
        if first {
            stream.close()
        }
    }
}

extension VRPCClient {
    /// A client over connections of the application's own.
    public convenience init(dialer: VRPCDialer, options: ClientOptions = ClientOptions()) {
        self.init(dialer: dialer as any Dialer, options: options)
    }
}

extension VRPCServer {
    /// Serves the connections `listener` accepts, as `listen` does those of
    /// an address. Go's `NewServerWithListener`.
    public func serve(_ listener: VRPCListener) throws {
        guard register(listener) else {
            listener.close()
            throw VRPCError(.unavailable, "server closed")
        }
        log(.info, "start vRPC server on \(listener.address)")
        let started = listener.start(accepted: { [weak self] channel in
            guard let self else {
                channel.close()
                return
            }
            self.accepted(FramedConnection(channel, dialect: self.wire,
                                           capacity: max(1, self.options.sendQueueCapacity),
                                           writeTimeout: self.options.writeTimeout,
                                           maxFrameSize: self.options.maxFrameSize))
        }, failed: { [weak self] error, backoff in
            self?.log(.warning, "error on accept connection; retrying in \(backoff)s: \(error)")
        })
        if !started {
            throw TransportError("listener closed or already serving")
        }
    }
}
