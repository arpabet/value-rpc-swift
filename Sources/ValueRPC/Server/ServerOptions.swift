//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// Decides whether a new connection is served at all, before its handshake;
/// throwing refuses it (the connection is closed). Go's `ConnectAuthorizer`.
public typealias ConnectAuthorizer = @Sendable (ConnectionInfo) async throws -> Void

/// Runs a handler within what its request's metadata carries: given the
/// metadata and the handler's run, it binds task-local values around `run`
/// (a span context, baggage) and calls it once. See
/// `ServerOptions.metadataExtractor`.
public typealias MetadataExtractor = @Sendable (_ metadata: Metadata, _ run: () async throws -> Void) async throws -> Void

/// Checks the credential a client sends with its handshake (nil when it
/// sends none) and returns the principal the session is bound to; throwing
/// refuses the handshake with `.unauthenticated "authentication failed"`.
/// Go's `Authenticator`.
public typealias Authenticator = @Sendable (ConnectionInfo, Value?) async throws -> String

/// The settings of a server. Every Go `ServerOption` is a property; the
/// defaults are Go's.
public struct ServerOptions: Sendable {
    /// A name for the server's log lines; the listener address when nil.
    public var name: String?
    /// Connections open at once; more are closed at once (0: no limit).
    public var maxConnections: Int = 0
    /// Handlers of one client running at once; more requests are refused with
    /// `.resourceExhausted` (4096; 0: no limit). A stream counts until it is
    /// established.
    public var maxConcurrentRequests: Int = 4096
    /// Streams of one client open at once; more are refused (0: no limit).
    public var maxConcurrentStreams: Int = 0
    /// Messages queued for one client beyond which senders wait and reading
    /// pauses (4096).
    public var sendQueueCapacity: Int = 4096
    /// The receive window of a stream (4096).
    public var streamWindow: Int = 4096
    /// The time a new connection has to complete its handshake (10 s; 0: none).
    public var handshakeTimeout: Double = 10
    /// How long a disconnected client's session is kept for it to resume
    /// (120 s); negative: until the server closes.
    public var sessionRetention: Double = 120
    /// How long `close()` waits for the queued answers to be written (2 s).
    public var closeFlushTimeout: Double = 2
    /// The time a client has to take a stream the server opens toward it (10 s).
    public var reverseStreamEstablishTimeout: Double = 10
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
    /// The WebSocket codecs offered, in order of preference (both by default).
    public var wireCodecs: [WireCodec] = []
    /// Origins a browser may open a WebSocket from: same origin when empty,
    /// "*" for any, else host patterns.
    public var webSocketOrigins: [String] = []
    /// TLS of `tls://` and `wss://` listeners, with the server's certificate:
    /// Go's `*tls.Config` of `NewTLSServer`. Required to listen on them.
    public var tls: VRPCTLS?
    public var connectAuthorizer: ConnectAuthorizer?
    /// The server-side seam for distributed tracing (Go's
    /// `WithMetadataExtractor`): for each request that carries metadata, the
    /// handler runs inside this, in its own task, so a propagator can turn
    /// the metadata into task-local context:
    ///
    ///     options.metadataExtractor = { metadata, run in
    ///         try await Trace.$parent.withValue(metadata["traceparent"]) {
    ///             try await run()
    ///         }
    ///     }
    ///
    /// The metadata itself is always on `RequestContext.metadata`. An
    /// extractor that throws, or returns without calling `run`, fails the
    /// request (Internal for the latter).
    public var metadataExtractor: MetadataExtractor?
    public var authenticator: Authenticator?

    public init() {}
}
