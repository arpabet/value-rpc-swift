//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// Per-call settings.
public struct CallOptions: Sendable {
    /// How long the call may take, in seconds: a unary call until its answer,
    /// a stream until it is established, waiting for the client to connect
    /// included. It takes the place of the default of the caller, which nil
    /// keeps: a client's `ClientOptions.timeout`, counted from when the
    /// request is sent (the client's dial timeout bounds connecting); none
    /// for a server's call to its client, 10 s for it to establish a stream.
    /// Zero or less, infinity or not a number for no limit; more than Go's
    /// longest duration (about 292 years) counts as that. A client also
    /// sends it to the server, which makes it the deadline of a unary
    /// handler. When it passes the call fails with `.deadlineExceeded`,
    /// `timeout error`.
    public var timeout: Double?

    /// Metadata of the call (trace context, a routing key, …); a client
    /// merges it over what `ClientOptions.metadata` injects. A server sends it
    /// with unary calls to its client only, as Go's server does.
    public var metadata: Metadata

    public init(timeout: Double? = nil, metadata: Metadata = [:]) {
        self.timeout = timeout
        self.metadata = metadata
    }

    public static let standard = CallOptions()
}

/// One end of a connection that can call the other end: a client calls its
/// server, and a server handler calls back the client it serves through
/// `RequestContext.peer`. Go's `valuerpc.Peer`.
public protocol Peer: AnyObject, Sendable {
    /// Calls a function and returns its result; `.null` when it returns
    /// nothing.
    ///
    /// - Throws: `VRPCError` with the peer's code for a failure it reported,
    ///   `.deadlineExceeded` when the timeout passed, `.unavailable` when the
    ///   connection was lost; `CancellationError` when the task was cancelled.
    func call(_ function: String, _ args: Value, options: CallOptions) async throws -> Value

    /// Opens a stream the peer sends: an `AsyncSequence` of its values.
    func getStream(_ function: String, _ args: Value, options: CallOptions) async throws -> ValueStream

    /// Opens a stream to send to the peer.
    func putStream(_ function: String, _ args: Value, options: CallOptions) async throws -> ValueSink

    /// Opens a stream both ways.
    func chat(_ function: String, _ args: Value, options: CallOptions) async throws -> ChatStream
}

extension Peer {
    public func call(_ function: String, _ args: Value = .null) async throws -> Value {
        try await call(function, args, options: .standard)
    }

    public func getStream(_ function: String, _ args: Value = .null) async throws -> ValueStream {
        try await getStream(function, args, options: .standard)
    }

    public func putStream(_ function: String, _ args: Value = .null) async throws -> ValueSink {
        try await putStream(function, args, options: .standard)
    }

    public func chat(_ function: String, _ args: Value = .null) async throws -> ChatStream {
        try await chat(function, args, options: .standard)
    }
}

/// A unary handler: the arguments (`.null` when the caller sent none) to the
/// result (`.null` for none).
public typealias UnaryHandler = @Sendable (RequestContext, Value) async throws -> Value

/// Serves a stream the peer receives (what the peer opens with `getStream`).
/// The stream ends when the handler returns. The peer is told the stream is
/// taken at the handler's first `send` (or `establish()`), or when it
/// returns; a handler that throws before that refuses the stream with what it
/// threw, as a Go handler that returns an error.
public typealias OutgoingStreamHandler = @Sendable (RequestContext, Value, ValueSink) async throws -> Void

/// Serves a stream the peer sends (what the peer opens with `putStream`). The
/// peer is told the stream is taken at the handler's first read (or
/// `establish()`), or when it returns. A handler that returns before the end
/// of the stream cancels the rest.
public typealias IncomingStreamHandler = @Sendable (RequestContext, Value, ValueStream) async throws -> Void

/// Serves a stream both ways (what the peer opens with `chat`). The stream
/// ends when the handler returns or finishes its sink.
public typealias ChatHandler = @Sendable (RequestContext, Value, ValueStream, ValueSink) async throws -> Void

/// Where functions are registered for the peer to call: a server, and a
/// client for calls from its server. Go's `valuerpc.Registrar`.
public protocol Registrar: Sendable {
    func addFunction(_ name: String, args: TypeDef, result: TypeDef, _ handler: @escaping UnaryHandler) throws
    func addOutgoingStream(_ name: String, args: TypeDef, _ handler: @escaping OutgoingStreamHandler) throws
    func addIncomingStream(_ name: String, args: TypeDef, _ handler: @escaping IncomingStreamHandler) throws
    func addChat(_ name: String, args: TypeDef, _ handler: @escaping ChatHandler) throws
}

extension Registrar {
    public func addFunction(_ name: String, _ handler: @escaping UnaryHandler) throws {
        try addFunction(name, args: .any, result: .any, handler)
    }

    public func addOutgoingStream(_ name: String, _ handler: @escaping OutgoingStreamHandler) throws {
        try addOutgoingStream(name, args: .any, handler)
    }

    public func addIncomingStream(_ name: String, _ handler: @escaping IncomingStreamHandler) throws {
        try addIncomingStream(name, args: .any, handler)
    }

    public func addChat(_ name: String, _ handler: @escaping ChatHandler) throws {
        try addChat(name, args: .any, handler)
    }
}

/// What a handler knows of the request it serves: Go's request `context`
/// (metadata, principal, peer, deadline). Cancellation is the handler task's:
/// it is cancelled when the caller cancels, the deadline passes, or the
/// connection is lost.
public final class RequestContext: Sendable {
    /// The request id: positive for a client's requests, negative for a server's.
    public let requestId: Int64
    /// The function name.
    public let method: String
    /// The metadata sent with the request; empty when none.
    public let metadata: Metadata
    /// The identity the server's authenticator gave the connection; "" when none.
    public let principal: String
    /// The connection's other end, to call back.
    public let peer: (any Peer)?
    /// What is known of the connection.
    public let connection: ConnectionInfo
    let state: ServingState?

    init(requestId: Int64, method: String, metadata: Metadata, principal: String, peer: (any Peer)?,
         connection: ConnectionInfo, state: ServingState?) {
        self.requestId = requestId
        self.method = method
        self.metadata = metadata
        self.principal = principal
        self.peer = peer
        self.connection = connection
        self.state = state
    }

    /// The seconds left before the deadline the caller set; nil when none.
    public var remainingTime: Double? {
        guard let at = state?.deadline else {
            return nil
        }
        let now = TimerQueue.now()
        return at > now ? Double(at - now) / 1e9 : 0
    }

    /// Whether the request was cancelled (by the caller, its deadline, or the
    /// loss of the connection).
    public var isCancelled: Bool {
        state?.isCancelled ?? false
    }

    /// Closes the connection the request came on, as a network failure
    /// would: the client's session stays for it to reconnect and resume.
    public func closeConnection() {
        state?.closeConnection()
    }

    /// The context of the request the current task serves.
    @TaskLocal public static var current: RequestContext?
}

/// The part of a serving request a `RequestContext` looks at.
protocol ServingState: AnyObject, Sendable {
    var deadline: UInt64? { get }
    var isCancelled: Bool { get }
    func closeConnection()
}

/// Counts requests and stream values: Go's `valuerpc.Metrics`. Calls come
/// from any thread and must not block.
public protocol VRPCMetrics: Sendable {
    /// A request is sent (initiator) or received (responder).
    func requestBegin(_ method: String)
    /// A request ended with `code` after `elapsed` seconds.
    func requestEnd(_ method: String, code: VRPCError.Code, elapsed: Double)
    /// A stream value was sent or received.
    func streamValue(_ method: String)
    /// A client reconnected.
    func reconnect()
}

/// Metrics that count nothing.
public struct NoMetrics: VRPCMetrics {
    public init() {}
    public func requestBegin(_ method: String) {}
    public func requestEnd(_ method: String, code: VRPCError.Code, elapsed: Double) {}
    public func streamValue(_ method: String) {}
    public func reconnect() {}
}

/// Levels of `VRPCLogger`.
public enum VRPCLogLevel: Int, Sendable, Comparable, CustomStringConvertible {
    case debug
    case info
    case warning
    case error

    public static func < (a: VRPCLogLevel, b: VRPCLogLevel) -> Bool {
        a.rawValue < b.rawValue
    }

    public var description: String {
        switch self {
        case .debug: return "debug"
        case .info: return "info"
        case .warning: return "warning"
        case .error: return "error"
        }
    }
}

/// Where the library's diagnostics go; silent unless one is set.
public protocol VRPCLogger: Sendable {
    /// The least level logged; messages below it are not even formatted.
    var level: VRPCLogLevel { get }
    func log(_ level: VRPCLogLevel, _ message: String)
}

/// A logger that logs nothing.
public struct SilentLogger: VRPCLogger {
    public init() {}
    public var level: VRPCLogLevel { .error }
    public func log(_ level: VRPCLogLevel, _ message: String) {}
}

/// A logger that prints to standard error.
public struct PrintLogger: VRPCLogger {
    public let level: VRPCLogLevel
    public let label: String

    public init(level: VRPCLogLevel = .info, label: String = "vrpc") {
        self.level = level
        self.label = label
    }

    public func log(_ level: VRPCLogLevel, _ message: String) {
        StandardError.write("[\(label)] \(level): \(message)\n")
    }
}

/// The logger as the library uses it: a message is formatted only when its
/// level is logged.
struct Log: Sendable {
    let logger: (any VRPCLogger)?
    let silent: Bool

    init(_ logger: (any VRPCLogger)?) {
        self.logger = logger
        silent = logger == nil || logger is SilentLogger
    }

    @inline(__always)
    func callAsFunction(_ level: VRPCLogLevel, _ message: @autoclosure () -> String) {
        guard !silent, let logger, level >= logger.level else {
            return
        }
        logger.log(level, message())
    }
}

/// Calls the next step of a unary call: the next interceptor, at the end the
/// call itself. Go's `valuerpc.Invoker`.
public typealias UnaryInvoker = @Sendable (_ method: String, _ args: Value, _ options: CallOptions) async throws -> Value

/// Wraps unary calls of a client (logging, retries, auth headers, …): it calls
/// `next` to go on, or does not. Go's `valuerpc.ClientInterceptor`.
public typealias ClientInterceptor = @Sendable (_ method: String, _ args: Value, _ options: CallOptions,
                                                _ next: UnaryInvoker) async throws -> Value

/// `invoker` wrapped by `interceptors`, the first outermost. Go's
/// `ChainClientInterceptors`.
public func chainInterceptors(_ invoker: @escaping UnaryInvoker, _ interceptors: [ClientInterceptor]) -> UnaryInvoker {
    var next = invoker
    for interceptor in interceptors.reversed() {
        let inner = next
        next = { method, args, options in
            try await interceptor(method, args, options, inner)
        }
    }
    return next
}
