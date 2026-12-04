//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

// Typed calls and handlers over the schemaless wire: Go's valuerpc/codec.go,
// valueclient/typed.go and valueserver/typed.go (value-rpc v1.7.2). A codec
// maps a type of one's own to the `Value` that travels; the overloads below
// encode and decode around the untyped `Peer` and `Registrar` methods and add
// nothing to the wire: a typed request is the untyped request of the encoded
// value, byte for byte.
//
// Two flavours of each overload: one takes `Codable` types and maps them with
// value-swift's `ValueCodec.default` (Go's `value.Marshal` / `Unmarshal`), the
// other takes a `VRPCCodec` for each type, for a mapping of one's own or a
// `ValueCodec` with other options (`.codable(using:)`).
//
// The `Codable` overloads take types that are also `Sendable`: they are
// encoded and decoded in the library's tasks (a handler, the values of a
// stream), and Swift 6.2 checks that a conformance used there cannot be
// isolated to an actor. The overloads with codecs put no constraint on the
// types.
//
// Go has typed helpers for unary calls (`CallUnary`, `AddUnary`) and streams
// from the responder (`GetStreamTyped`, `AddOutgoingStreamTyped`), and on the
// caller's side for streams to it (`PutStreamTyped`). The overloads for the
// rest (a typed incoming-stream handler, typed chats) follow the same rules.

/// Maps a type of one's own to the `Value` vRPC carries, and back: the two
/// halves of a typed call or handler. Go's `valuerpc.Codec[T]`.
///
/// ```swift
/// let userCodec = VRPCCodec<User>(
///     encode: { u in ["id": .number(.long(u.id)), "name": Value(u.name)] },
///     decode: { v in
///         guard let id = v["id"]?.int64, let name = v["name"]?.string else {
///             throw UserError("expected a user")
///         }
///         return User(id: id, name: name)
///     })
/// ```
///
/// `.codable()` maps a `Codable` type as Go's `value.Marshal` and
/// `value.Unmarshal` map its Go twin; `.value` passes values through.
public struct VRPCCodec<T>: Sendable {
    /// Builds the value of a `T`. Go's `Codec.Encode`, which cannot fail; this
    /// one may throw (a `Codable` encoding can), and a caller then sends
    /// nothing.
    public let encode: @Sendable (T) throws -> Value

    /// Reads a `T` back from a value, throwing when the value does not hold
    /// one. Go's `Codec.Decode`.
    public let decode: @Sendable (Value) throws -> T

    /// A codec of the two functions given. Go's `valuerpc.Codec[T]{Encode: …,
    /// Decode: …}`.
    public init(encode: @escaping @Sendable (T) throws -> Value, decode: @escaping @Sendable (Value) throws -> T) {
        self.encode = encode
        self.decode = decode
    }
}

extension VRPCCodec where T == Value {
    /// The identity codec, for a side that already works in `Value`. Go's
    /// `valuerpc.ValueCodec()`.
    public static var value: VRPCCodec<Value> {
        VRPCCodec(encode: { $0 }, decode: { $0 })
    }
}

extension VRPCCodec where T: Codable & Sendable {
    /// The codec of value-swift's `ValueCodec`: a struct is a map keyed by the
    /// names of its coding keys, as Go's `value.Marshal` and `value.Unmarshal`
    /// map a struct of the same names. `codec` is Go's `DefaultValueCodec()`
    /// unless given, e.g. `.default.allowMissing()` (Go's `AllowMissing`) for a
    /// reader of a type that gained fields. Both halves throw what
    /// `ValueCodec` throws: a `ValueError` for a value that does not map.
    public static func codable(using codec: ValueCodec = .default) -> VRPCCodec<T> {
        VRPCCodec(encode: { try codec.marshal($0) }, decode: { try codec.unmarshal($0, as: T.self) })
    }
}

// MARK: - Typed streams

/// The values of a stream as they arrive, decoded: an `AsyncSequence` of
/// `Element` over a `ValueStream`. Go's channel of decoded values that
/// `valueclient.GetStreamTyped` returns.
///
/// ```swift
/// for try await user in try await client.getStream("users.list", ListUsers(), of: User.self) { … }
/// ```
///
/// A value that fails to decode ends the sequence with the codec's error and
/// cancels the stream, which tells the peer, as `GetStreamTyped` cancels its
/// request (Go reports that error on `errp`); `next()` throws that error from
/// then on. In a handler it is `InvalidArgument "decode value: <error>"`
/// instead, and the stream goes on: the handler may pass the value over, or
/// throw, which ends the stream and tells the peer why, as a request that
/// does not decode is answered. Errors of the stream itself (`VRPCError`,
/// `CancellationError`) come through as `ValueStream` throws them.
public final class TypedStream<Element>: AsyncSequence, Sendable {
    let values: ValueStream
    private let decode: @Sendable (Value) throws -> Element
    private let inHandler: Bool
    private let failure = Locked<(any Error)?>(nil)

    init(_ values: ValueStream, inHandler: Bool = false, decode: @escaping @Sendable (Value) throws -> Element) {
        self.values = values
        self.inHandler = inHandler
        self.decode = decode
    }

    /// The request id of the stream: the id Go's `GetStreamTyped` returns.
    public var requestId: Int64 {
        values.requestId
    }

    /// The next value, decoded, waiting for it; nil at the end of the stream.
    /// Go's receive from the channel of `GetStreamTyped`.
    ///
    /// - Throws: the codec's error for a value it cannot decode (the stream
    ///   is cancelled then, as Go's `GetStreamTyped` calls `CancelRequest`),
    ///   and that error again on every later call; in a handler,
    ///   `VRPCError(.invalidArgument, "decode value: <error>")` for that value
    ///   only. Otherwise what `ValueStream.next()` throws.
    public func next() async throws -> Element? {
        if let failed = failure.withLock({ $0 }) {
            throw failed
        }
        let received: Value?
        do {
            received = try await values.next()
        } catch {
            // A call that waited while another one's value failed to decode
            // ends with that failure, not with the cancel it caused.
            throw failure.withLock({ $0 }) ?? error
        }
        guard let value = received else {
            return nil
        }
        do {
            return try decode(value)
        } catch {
            if inHandler {
                // As Go's typed handlers answer a request they cannot decode.
                throw VRPCError(.invalidArgument, "decode value: \(error)")
            }
            let first: any Error = failure.withLock { stored in
                if let stored {
                    return stored
                }
                stored = error
                return error
            }
            values.cancel()
            throw first
        }
    }

    /// For a handler: tells the peer that the stream is taken now, rather
    /// than at the first read; see `ValueStream.establish()`. Go: the
    /// handler of `valuerpc.Registrar.AddIncomingStream` returning, which
    /// sends `StreamReady`.
    public func establish() {
        values.establish()
    }

    /// Ends the stream before its end: the peer is told. Go's
    /// `valueclient.Client.CancelRequest` with the id of the stream.
    public func cancel() {
        values.cancel()
    }

    /// An iterator over the decoded values. Go's `range` over the channel of
    /// `GetStreamTyped`.
    public func makeAsyncIterator() -> Iterator {
        Iterator(stream: self)
    }

    /// Iterates a `TypedStream`. Go's `range` over the channel of
    /// `GetStreamTyped`.
    public struct Iterator: AsyncIteratorProtocol {
        let stream: TypedStream<Element>

        /// `TypedStream.next()`. Go's receive from the channel of
        /// `GetStreamTyped`.
        public mutating func next() async throws -> Element? {
            try await stream.next()
        }
    }
}

/// The sending side of a stream, encoding what it sends: a `ValueSink` of
/// `Element`. Go's `PutStreamTyped`, whose pump encodes each value of its
/// channel onto the stream, and the channel of an `AddOutgoingStreamTyped`
/// handler.
public final class TypedSink<Element>: Sendable {
    let values: ValueSink
    private let encode: @Sendable (Element) throws -> Value

    init(_ values: ValueSink, encode: @escaping @Sendable (Element) throws -> Value) {
        self.values = values
        self.encode = encode
    }

    /// The request id of the stream. Go's id of the request `PutStreamTyped`
    /// opens.
    public var requestId: Int64 {
        values.requestId
    }

    /// Encodes one value and sends it, waiting for credit. Go's
    /// `raw <- valCodec.Encode(v)` in the pump of `PutStreamTyped`
    /// (`out <- respCodec.Encode(v)` in `AddOutgoingStreamTyped`).
    ///
    /// - Throws: the codec's error, sending nothing (the stream goes on);
    ///   otherwise what `ValueSink.send(_:)` throws (`.invalidArgument` for
    ///   an element that encodes to `.null`).
    public func send(_ element: Element) async throws {
        let value = try encode(element)
        try await values.send(value)
    }

    /// Ends the stream normally: `StreamEnd` is sent. Go's close of the
    /// channel given to `PutStreamTyped` (of the channel an
    /// `AddOutgoingStreamTyped` handler returns).
    ///
    /// - Throws: the error that ended the stream before, if one did.
    public func finish() async throws {
        try await values.finish()
    }

    /// Ends the stream before its end, telling the peer. Go's cancel of the
    /// context of `PutStreamTyped`.
    public func cancel() {
        values.cancel()
    }

    /// For a handler: tells the peer that the stream is taken now, rather
    /// than at the first `send`; see `ValueSink.establish()`. Go's
    /// `AddOutgoingStreamTyped` handler returning its channel.
    public func establish() {
        values.establish()
    }
}

/// Both sides of a chat stream, typed: what the peer sends, decoded, and what
/// is sent to it, encoded. The typed counterpart of Go's
/// `valuerpc.Peer.Chat` (Go has no typed chat helper); its sides behave as
/// `TypedStream` and `TypedSink`.
public final class TypedChatStream<Incoming, Outgoing>: Sendable {
    /// What the peer sends: Go's channel `Peer.Chat` returns, decoded.
    public let incoming: TypedStream<Incoming>
    /// What is sent to the peer: Go's channel given to `Peer.Chat`, encoded.
    public let outgoing: TypedSink<Outgoing>

    init(incoming: TypedStream<Incoming>, outgoing: TypedSink<Outgoing>) {
        self.incoming = incoming
        self.outgoing = outgoing
    }

    /// The request id of the stream: the id Go's `Peer.Chat` returns.
    public var requestId: Int64 {
        incoming.requestId
    }

    /// Ends the stream before its end, telling the peer. Go's
    /// `valueclient.Client.CancelRequest` with the id of the chat.
    public func cancel() {
        incoming.cancel()
    }
}

// MARK: - Typed calls

extension Peer {
    /// Calls a unary function with a request that `requestCodec` encodes,
    /// and decodes its result with `responseCodec`. Go's
    /// `valueclient.CallUnary`.
    ///
    /// The request sent is the untyped `call` of `requestCodec.encode(request)`.
    ///
    /// - Throws: what `call(_:_:options:)` throws; the error of either codec
    ///   as it threw it.
    public func call<Request, Response>(
        _ function: String, _ request: Request, requestCodec: VRPCCodec<Request>,
        responseCodec: VRPCCodec<Response>, options: CallOptions = .standard
    ) async throws -> Response {
        let args = try requestCodec.encode(request)
        return try responseCodec.decode(try await call(function, args, options: options))
    }

    /// Calls a unary function with a `Codable` request and decodes its result
    /// as `type`, both through `ValueCodec.default`. Go's
    /// `valueclient.CallUnary` with codecs of `value.Marshal` and
    /// `value.Unmarshal`.
    ///
    /// ```swift
    /// let user = try await client.call("users.get", GetUser(id: 1), as: User.self)
    /// ```
    ///
    /// - Throws: what `call(_:_:options:)` throws; what `ValueCodec` throws
    ///   (a `ValueError` for a value that does not map) when the request does
    ///   not encode or the result does not decode.
    public func call<Request: Encodable & Sendable, Response: Decodable & Sendable>(
        _ function: String, _ request: Request, as type: Response.Type, options: CallOptions = .standard
    ) async throws -> Response {
        try await call(function, request, requestCodec: .encoding(), responseCodec: .decoding(), options: options)
    }

    /// Opens a stream the peer sends, with a request that `requestCodec`
    /// encodes; its values are decoded with `elementCodec`. Go's
    /// `valueclient.GetStreamTyped`.
    ///
    /// - Throws: what `getStream(_:_:options:)` throws; `requestCodec`'s
    ///   error. A value that does not decode fails the `TypedStream`.
    public func getStream<Request, Element>(
        _ function: String, _ request: Request, requestCodec: VRPCCodec<Request>,
        elementCodec: VRPCCodec<Element>, options: CallOptions = .standard
    ) async throws -> TypedStream<Element> {
        let args = try requestCodec.encode(request)
        return TypedStream(try await getStream(function, args, options: options), decode: elementCodec.decode)
    }

    /// Opens a stream the peer sends, with a `Codable` request; its values
    /// are decoded as `type`, both through `ValueCodec.default`. Go's
    /// `valueclient.GetStreamTyped` with codecs of `value.Marshal` and
    /// `value.Unmarshal`.
    ///
    /// - Throws: what `getStream(_:_:options:)` throws; what `ValueCodec`
    ///   throws when the request does not encode. A value that does not
    ///   decode fails the `TypedStream` with `ValueCodec`'s error.
    public func getStream<Request: Encodable & Sendable, Element: Decodable & Sendable>(
        _ function: String, _ request: Request, of type: Element.Type, options: CallOptions = .standard
    ) async throws -> TypedStream<Element> {
        try await getStream(function, request, requestCodec: .encoding(), elementCodec: .decoding(), options: options)
    }

    /// Opens a stream to send to the peer, with a request that `requestCodec`
    /// encodes; the sink encodes its values with `elementCodec`. Go's
    /// `valueclient.PutStreamTyped`.
    ///
    /// - Throws: what `putStream(_:_:options:)` throws; `requestCodec`'s
    ///   error.
    public func putStream<Request, Element>(
        _ function: String, _ request: Request, requestCodec: VRPCCodec<Request>,
        elementCodec: VRPCCodec<Element>, options: CallOptions = .standard
    ) async throws -> TypedSink<Element> {
        let args = try requestCodec.encode(request)
        return TypedSink(try await putStream(function, args, options: options), encode: elementCodec.encode)
    }

    /// Opens a stream to send values of `type` to the peer, with a `Codable`
    /// request; both are encoded through `ValueCodec.default`. Go's
    /// `valueclient.PutStreamTyped` with codecs of `value.Marshal`.
    ///
    /// - Throws: what `putStream(_:_:options:)` throws; what `ValueCodec`
    ///   throws when the request does not encode.
    public func putStream<Request: Encodable & Sendable, Element: Encodable & Sendable>(
        _ function: String, _ request: Request, of type: Element.Type, options: CallOptions = .standard
    ) async throws -> TypedSink<Element> {
        try await putStream(function, request, requestCodec: .encoding(), elementCodec: .encoding(), options: options)
    }

    /// Opens a stream both ways, with a request that `requestCodec` encodes;
    /// what the peer sends is decoded with `incomingCodec`, what is sent
    /// encoded with `outgoingCodec`. The typed counterpart of Go's
    /// `valuerpc.Peer.Chat` (Go has no typed chat helper), by the rules of
    /// `GetStreamTyped` and `PutStreamTyped`.
    ///
    /// - Throws: what `chat(_:_:options:)` throws; `requestCodec`'s error.
    public func chat<Request, Incoming, Outgoing>(
        _ function: String, _ request: Request, requestCodec: VRPCCodec<Request>,
        incomingCodec: VRPCCodec<Incoming>, outgoingCodec: VRPCCodec<Outgoing>, options: CallOptions = .standard
    ) async throws -> TypedChatStream<Incoming, Outgoing> {
        let args = try requestCodec.encode(request)
        let chat = try await chat(function, args, options: options)
        return TypedChatStream(incoming: TypedStream(chat.incoming, decode: incomingCodec.decode),
                               outgoing: TypedSink(chat.outgoing, encode: outgoingCodec.encode))
    }

    /// Opens a stream both ways, with a `Codable` request; what the peer
    /// sends is decoded as `incoming`, what is sent is of `outgoing`, all
    /// through `ValueCodec.default`. The typed counterpart of Go's
    /// `valuerpc.Peer.Chat` with codecs of `value.Marshal` and
    /// `value.Unmarshal`.
    ///
    /// - Throws: what `chat(_:_:options:)` throws; what `ValueCodec` throws
    ///   when the request does not encode.
    public func chat<Request: Encodable & Sendable, Incoming: Decodable & Sendable, Outgoing: Encodable & Sendable>(
        _ function: String, _ request: Request, incoming: Incoming.Type, outgoing: Outgoing.Type,
        options: CallOptions = .standard
    ) async throws -> TypedChatStream<Incoming, Outgoing> {
        try await chat(function, request, requestCodec: .encoding(), incomingCodec: .decoding(),
                       outgoingCodec: .encoding(), options: options)
    }
}

// MARK: - Typed handlers

extension Registrar {
    /// Adds a unary function whose request is decoded with `requestCodec` and
    /// whose result is encoded with `responseCodec`. Go's
    /// `valueserver.AddUnary`: the function takes and gives anything
    /// (`TypeDef.any`), and a request that does not decode is answered with
    /// `InvalidArgument` `"function <name>: decode request: <error>"`.
    public func addFunction<Request, Response>(
        _ name: String, requestCodec: VRPCCodec<Request>, responseCodec: VRPCCodec<Response>,
        _ handler: @escaping @Sendable (RequestContext, Request) async throws -> Response
    ) throws {
        try addFunction(name, args: .any, result: .any) { context, args in
            let request = try decodeRequest(args, requestCodec.decode)
            return try responseCodec.encode(try await handler(context, request))
        }
    }

    /// Adds a unary function of a `Codable` request and result, both mapped
    /// through `ValueCodec.default`. Go's `valueserver.AddUnary` with codecs
    /// of `value.Unmarshal` and `value.Marshal`; see
    /// `addFunction(_:requestCodec:responseCodec:_:)`.
    ///
    /// ```swift
    /// try server.addFunction("users.get", request: GetUser.self, response: User.self) { _, req in
    ///     guard let user = users[req.id] else { throw VRPCError(.notFound, "no user \(req.id)") }
    ///     return user
    /// }
    /// ```
    public func addFunction<Request: Decodable & Sendable, Response: Encodable & Sendable>(
        _ name: String, request: Request.Type, response: Response.Type,
        _ handler: @escaping @Sendable (RequestContext, Request) async throws -> Response
    ) throws {
        try addFunction(name, requestCodec: .decoding(), responseCodec: .encoding(), handler)
    }

    /// Adds a stream the peer receives, whose request is decoded with
    /// `requestCodec`; the handler's sink encodes its values with
    /// `elementCodec`. Go's `valueserver.AddOutgoingStreamTyped`: a request
    /// that does not decode refuses the stream with `InvalidArgument`
    /// `"out stream <name>: decode request: <error>"`.
    public func addOutgoingStream<Request, Element>(
        _ name: String, requestCodec: VRPCCodec<Request>, elementCodec: VRPCCodec<Element>,
        _ handler: @escaping @Sendable (RequestContext, Request, TypedSink<Element>) async throws -> Void
    ) throws {
        try addOutgoingStream(name, args: .any) { context, args, sink in
            let request = try decodeRequest(args, requestCodec.decode)
            try await handler(context, request, TypedSink(sink, encode: elementCodec.encode))
        }
    }

    /// Adds a stream the peer receives, of a `Codable` request and values of
    /// `type`, mapped through `ValueCodec.default`. Go's
    /// `valueserver.AddOutgoingStreamTyped` with codecs of `value.Unmarshal`
    /// and `value.Marshal`; see `addOutgoingStream(_:requestCodec:elementCodec:_:)`.
    public func addOutgoingStream<Request: Decodable & Sendable, Element: Encodable & Sendable>(
        _ name: String, request: Request.Type, of type: Element.Type,
        _ handler: @escaping @Sendable (RequestContext, Request, TypedSink<Element>) async throws -> Void
    ) throws {
        try addOutgoingStream(name, requestCodec: .decoding(), elementCodec: .encoding(), handler)
    }

    /// Adds a stream the peer sends, whose request is decoded with
    /// `requestCodec` and whose values with `elementCodec`. The typed
    /// counterpart of Go's `valuerpc.Registrar.AddIncomingStream` (Go has no
    /// typed helper for it), by the rules of `AddUnary`: a request that does
    /// not decode refuses the stream with `InvalidArgument` `"in stream
    /// <name>: decode request: <error>"`. A value that does not decode is
    /// `InvalidArgument "decode value: <error>"` to the handler.
    public func addIncomingStream<Request, Element>(
        _ name: String, requestCodec: VRPCCodec<Request>, elementCodec: VRPCCodec<Element>,
        _ handler: @escaping @Sendable (RequestContext, Request, TypedStream<Element>) async throws -> Void
    ) throws {
        try addIncomingStream(name, args: .any) { context, args, stream in
            let request = try decodeRequest(args, requestCodec.decode)
            try await handler(context, request, TypedStream(stream, inHandler: true, decode: elementCodec.decode))
        }
    }

    /// Adds a stream the peer sends, of a `Codable` request and values of
    /// `type`, mapped through `ValueCodec.default`. The typed counterpart of
    /// Go's `valuerpc.Registrar.AddIncomingStream` with codecs of
    /// `value.Unmarshal`; see `addIncomingStream(_:requestCodec:elementCodec:_:)`.
    public func addIncomingStream<Request: Decodable & Sendable, Element: Decodable & Sendable>(
        _ name: String, request: Request.Type, of type: Element.Type,
        _ handler: @escaping @Sendable (RequestContext, Request, TypedStream<Element>) async throws -> Void
    ) throws {
        try addIncomingStream(name, requestCodec: .decoding(), elementCodec: .decoding(), handler)
    }

    /// Adds a stream both ways, whose request is decoded with `requestCodec`;
    /// what the peer sends is decoded with `incomingCodec`, what the handler
    /// sends encoded with `outgoingCodec`. The typed counterpart of Go's
    /// `valuerpc.Registrar.AddChat` (Go has no typed helper for it), by the
    /// rules of `AddUnary`: a request that does not decode refuses the stream
    /// with `InvalidArgument` `"chat <name>: decode request: <error>"`.
    public func addChat<Request, Incoming, Outgoing>(
        _ name: String, requestCodec: VRPCCodec<Request>, incomingCodec: VRPCCodec<Incoming>,
        outgoingCodec: VRPCCodec<Outgoing>,
        _ handler: @escaping @Sendable (RequestContext, Request, TypedStream<Incoming>, TypedSink<Outgoing>)
            async throws -> Void
    ) throws {
        try addChat(name, args: .any) { context, args, stream, sink in
            let request = try decodeRequest(args, requestCodec.decode)
            try await handler(context, request, TypedStream(stream, inHandler: true, decode: incomingCodec.decode),
                              TypedSink(sink, encode: outgoingCodec.encode))
        }
    }

    /// Adds a stream both ways, of a `Codable` request, values of `incoming`
    /// from the peer and of `outgoing` to it, mapped through
    /// `ValueCodec.default`. The typed counterpart of Go's
    /// `valuerpc.Registrar.AddChat` with codecs of `value.Unmarshal` and
    /// `value.Marshal`; see `addChat(_:requestCodec:incomingCodec:outgoingCodec:_:)`.
    public func addChat<Request: Decodable & Sendable, Incoming: Decodable & Sendable, Outgoing: Encodable & Sendable>(
        _ name: String, request: Request.Type, incoming: Incoming.Type, outgoing: Outgoing.Type,
        _ handler: @escaping @Sendable (RequestContext, Request, TypedStream<Incoming>, TypedSink<Outgoing>)
            async throws -> Void
    ) throws {
        try addChat(name, requestCodec: .decoding(), incomingCodec: .decoding(), outgoingCodec: .encoding(), handler)
    }
}

// MARK: - Support

/// The request of a typed handler, or the error Go's typed handlers answer a
/// request they cannot decode with: `valuerpc.NewError(CodeInvalidArgument,
/// "decode request: %v", err)`. The responder prefixes its place, as Go's
/// `handlerError` does: `"function <name>: decode request: <error>"`.
private func decodeRequest<T>(_ args: Value, _ decode: (Value) throws -> T) throws -> T {
    do {
        return try decode(args)
    } catch {
        throw VRPCError(.invalidArgument, "decode request: \(error)")
    }
}

extension VRPCCodec where T: Encodable & Sendable {
    /// Encodes through `ValueCodec.default`; a codec that only encodes, for
    /// the `Codable` overloads, whose types need not be `Decodable`.
    static func encoding() -> VRPCCodec<T> {
        VRPCCodec(encode: { try ValueCodec.default.marshal($0) }, decode: { _ in
            throw VRPCError(.internal, "\(T.self) is only encoded here")
        })
    }
}

extension VRPCCodec where T: Decodable & Sendable {
    /// Decodes through `ValueCodec.default`; a codec that only decodes, for
    /// the `Codable` overloads, whose types need not be `Encodable`.
    static func decoding() -> VRPCCodec<T> {
        VRPCCodec(encode: { _ in
            throw VRPCError(.internal, "\(T.self) is only decoded here")
        }, decode: { try ValueCodec.default.unmarshal($0, as: T.self) })
    }
}
