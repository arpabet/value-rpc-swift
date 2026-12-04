//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// What becomes of a client's connection and requests when the connection
/// drops. The default fails the requests in flight at once and makes one
/// attempt to reconnect; a later call connects again. Go's `ReconnectPolicy`.
public struct ReconnectPolicy: Sendable {
    /// Unary calls (by function name) that are safe to send again on the new
    /// connection rather than fail: idempotent ones. Nil: none.
    public var replayUnary: (@Sendable (String) -> Bool)?
    /// The first wait between attempts, in seconds (default 0.1).
    public var initialBackoff: Double
    /// The longest wait, in seconds (default 30); the wait doubles up to it.
    public var maxBackoff: Double
    /// Attempts after the first failed one: 0 for none (the default), a
    /// negative number for no limit.
    public var maxAttempts: Int
    /// Waits half fixed, half random ("equal jitter").
    public var jitter: Bool

    public init(replayUnary: (@Sendable (String) -> Bool)? = nil, initialBackoff: Double = 0.1,
                maxBackoff: Double = 30, maxAttempts: Int = 0, jitter: Bool = false) {
        self.replayUnary = replayUnary
        self.initialBackoff = initialBackoff
        self.maxBackoff = maxBackoff
        self.maxAttempts = maxAttempts
        self.jitter = jitter
    }
}

/// The settings of a client. Every Go `ClientOption` is a property; the
/// defaults are Go's.
public struct ClientOptions: Sendable {
    /// The time a call may take, in seconds, unless it names its own (1 s):
    /// a unary call until its answer, a stream until it is established,
    /// counted from when the request is sent. It is sent to the server as
    /// the request's SLA. Zero or less, infinity or not a number for none.
    public var timeout: Double = 1
    /// The time to connect and complete the handshake, in seconds (30 s).
    public var dialTimeout: Double = 30
    /// Messages queued for sending beyond which senders wait (1024).
    public var sendQueueCapacity: Int = 1024
    /// The receive window of a stream: values the sender may send ahead (4096).
    public var streamWindow: Int = 4096
    /// Calls from the server served at once; more are refused (1024; 0 for no limit).
    public var maxConcurrentReverseCalls: Int = 1024
    /// What happens when the connection drops.
    public var reconnect = ReconnectPolicy()
    /// The credential sent with the handshake for the server's authenticator.
    public var credential: Value?
    /// Metadata sent with every request (trace context, …); a call's own
    /// wins. Go's `WithMetadata`: called once per request, in the task that
    /// makes the call, so it reads that task's task-local values (the span
    /// a tracer has bound there) as Go's injector reads the call's context.
    public var metadata: (@Sendable () -> Metadata?)?
    /// Interceptors of unary calls, the first outermost.
    public var interceptors: [ClientInterceptor] = []
    public var metrics: any VRPCMetrics = NoMetrics()
    public var logger: any VRPCLogger = SilentLogger()
    /// Field names of the envelope; both ends must agree.
    public var dialect: Dialect = .standard
    /// TCP keepalive period, in seconds (15 s; 0 to disable).
    public var keepAlive: Double = 15
    /// The time one write may take before the connection is dropped (10 s).
    public var writeTimeout: Double = 10
    /// The largest message accepted (16 MiB); 0 or less for no limit.
    public var maxFrameSize: Int = Framing.defaultMaxFrameSize
    /// The WebSocket codec (MessagePack by default).
    public var wireCodec: WireCodec = .msgpack
    /// TLS of `tls://` and `wss://` addresses; nil verifies the server
    /// against the system's roots, by the host of the address (Go's nil
    /// `*tls.Config`). A certificate of the client's for mutual TLS, an
    /// authority of one's own, a server name go here.
    public var tls: VRPCTLS?
    /// The client's id in the server's session registry; random when nil.
    public var clientId: Int64?
    /// Called each time a connection is established.
    public var onConnect: (@Sendable () -> Void)?
    /// Hears of what goes wrong outside the calls: dropped messages, failed
    /// streams, lost connections. Go's `SetErrorHandler`.
    public var errorHandler: (any ClientErrorHandler)?

    public init() {}
}

/// Hears of what goes wrong outside the calls of the application. Go's
/// `ErrorHandler`; reconnecting is the `ReconnectPolicy`'s, not the
/// handler's. Called on the client's threads: return quickly.
public protocol ClientErrorHandler: Sendable {
    /// A message from the server was dropped: it belongs to no request, or
    /// is malformed. `problem` says which, with Go's text ("request not
    /// found", "server-initiated request must use a negative request id", …).
    func protocolError(_ message: MapValue, _ problem: String)

    /// A stream of the client failed (its reader or writer gets the error too).
    func streamError(_ requestId: Int64, _ error: Error)

    /// The connection dropped (`error` nil when it ended without one).
    func badConnection(_ error: Error?)
}

extension ClientErrorHandler {
    public func protocolError(_ message: MapValue, _ problem: String) {}
    public func streamError(_ requestId: Int64, _ error: Error) {}
    public func badConnection(_ error: Error?) {}
}
