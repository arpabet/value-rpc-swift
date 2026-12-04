//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// The engine's side of one stream, for the handles below.
protocol StreamCore: AnyObject, Sendable {
    var requestId: Int64 { get }
    func next() async throws -> Value?
    func send(_ value: Value) async throws
    func finish() async throws
    func cancel()
    func establish()
    /// A handle given to the application was created (`true`) or released.
    func handle(_ retained: Bool)
}

/// The values of a stream as they arrive: an `AsyncSequence` that ends with
/// the stream and throws what failed it.
///
/// ```swift
/// for try await v in try await client.getStream("count", 10) { … }
/// ```
///
/// Receiving replenishes the sender's credit, so a consumer that stops
/// reading stops the sender. `cancel()` ends the stream early and tells the
/// peer; dropping every handle of a stream that is not over does the same.
public final class ValueStream: AsyncSequence, Sendable {
    public typealias Element = Value

    let core: any StreamCore
    private let counted: Bool

    init(_ core: any StreamCore, counted: Bool) {
        self.core = core
        self.counted = counted
        if counted {
            core.handle(true)
        }
    }

    deinit {
        if counted {
            core.handle(false)
        }
    }

    /// The request id of the stream.
    public var requestId: Int64 {
        core.requestId
    }

    /// The next value, waiting for it; nil at the end of the stream.
    ///
    /// - Throws: the error that failed the stream (`VRPCError`), or
    ///   `CancellationError` when the task is cancelled while it waits.
    public func next() async throws -> Value? {
        try await core.next()
    }

    /// For a handler: tells the peer that the stream is taken now, rather
    /// than at the first read. A handler with work to do before it reads
    /// does this so the caller's establish timeout does not expire. No
    /// effect on a stream one opened.
    public func establish() {
        core.establish()
    }

    /// Ends the stream before its end: the peer is told.
    public func cancel() {
        core.cancel()
    }

    public func makeAsyncIterator() -> Iterator {
        Iterator(stream: self)
    }

    public struct Iterator: AsyncIteratorProtocol {
        let stream: ValueStream

        public mutating func next() async throws -> Value? {
            try await stream.next()
        }
    }
}

/// The sending side of a stream. `send` waits while the receiver has no
/// room (its credit), and throws once the stream is over; `finish()` ends
/// the stream normally.
public final class ValueSink: Sendable {
    let core: any StreamCore
    private let counted: Bool

    init(_ core: any StreamCore, counted: Bool) {
        self.core = core
        self.counted = counted
        if counted {
            core.handle(true)
        }
    }

    deinit {
        if counted {
            core.handle(false)
        }
    }

    /// The request id of the stream.
    public var requestId: Int64 {
        core.requestId
    }

    /// Sends one value, waiting for credit.
    ///
    /// - Throws: `VRPCError` when the stream is over: the reason it ended
    ///   (cancelled by the peer, the connection lost, …), or `.canceled
    ///   "stream <id> is closed"` after it ended normally; `.invalidArgument`
    ///   for `.null`, which a receiver drops (it would cost credit and carry
    ///   nothing); `CancellationError` when the task is cancelled while it
    ///   waits.
    public func send(_ value: Value) async throws {
        try await core.send(value)
    }

    /// Ends the stream: `StreamEnd` is sent. For a stream to the peer this is
    /// the normal end; in a chat, the end of this side's values.
    ///
    /// - Throws: the error that ended the stream before, if one did.
    public func finish() async throws {
        try await core.finish()
    }

    /// Ends the stream before its end, telling the peer.
    public func cancel() {
        core.cancel()
    }

    /// For a handler: tells the peer that the stream is taken now, rather
    /// than at the first `send`. A stream that waits for its first value
    /// (a subscription) does this so the caller's establish timeout does not
    /// expire. No effect on a stream one opened.
    public func establish() {
        core.establish()
    }
}

/// Both sides of a chat stream.
public final class ChatStream: Sendable {
    /// What the peer sends.
    public let incoming: ValueStream
    /// What is sent to the peer.
    public let outgoing: ValueSink

    init(incoming: ValueStream, outgoing: ValueSink) {
        self.incoming = incoming
        self.outgoing = outgoing
    }

    /// The request id of the stream.
    public var requestId: Int64 {
        incoming.requestId
    }

    /// Ends the stream before its end, telling the peer.
    public func cancel() {
        incoming.cancel()
    }
}
