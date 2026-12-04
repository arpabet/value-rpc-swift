//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// An envelope to send: the fields of one message, each present or not.
///
/// It is encoded straight to canonical MessagePack (`encode(into:)`): the
/// keys come precomputed from the dialect in canonical order and every value
/// is packed by value-swift, so no `MapValue` is built on the way to the wire.
/// `mapValue(_:)` gives the same envelope as a map, for the in-memory
/// transport and the JSON codec; both forms are checked against fixtures the
/// Go implementation writes.
struct OutboundEnvelope: Sendable {
    var type: MessageType
    var requestId: Number
    var functionName: String?
    var arguments: Value?
    var timeout: Int64?
    var metadata: Value?
    var result: Value?
    var value: Value?
    var credit: Int64?
    var code: Int64?
    var error: String?
    var magic = false
    var clientId: Int64?
    var sessionToken: String?
    var auth: Value?

    init(type: MessageType, requestId: Number) {
        self.type = type
        self.requestId = requestId
    }

    init(type: MessageType, requestId: Int64) {
        self.init(type: type, requestId: .long(requestId))
    }

    /// The value of a field, nil when the envelope does not have it.
    func field(_ f: EnvelopeField, _ d: WireDialect) -> Value? {
        switch f {
        case .messageType: return .number(.long(type.rawValue))
        // Not `magic ? v : nil`: Value is ExpressibleByNilLiteral, and that
        // nil would be the Null value rather than no field.
        case .magic:
            if magic {
                return d.magicValue
            }
            return Optional<Value>.none
        case .version:
            if magic {
                return d.versionValue
            }
            return Optional<Value>.none
        case .requestId: return .number(requestId)
        case .timeout: return timeout.map { .number(.long($0)) }
        case .clientId: return clientId.map { .number(.long($0)) }
        case .sessionToken: return sessionToken.map { .string(StringValue($0)) }
        case .auth: return auth
        case .functionName: return functionName.map { .string(StringValue($0)) }
        case .arguments: return arguments
        case .result: return result
        case .error: return error.map { .string(StringValue($0)) }
        case .code: return code.map { .number(.long($0)) }
        case .credit: return credit.map { .number(.long($0)) }
        case .metadata: return metadata
        case .value: return value
        }
    }

    /// Appends the canonical MessagePack bytes of the envelope.
    func encode(into out: inout [UInt8], _ d: WireDialect) {
        var count = 0
        for f in d.order where field(f, d) != nil {
            count += 1
        }
        // An envelope has at most 16 entries: a fixmap header, except for a
        // dialect that would give one more fields than the format has.
        if count < 16 {
            out.append(0x80 | UInt8(count))
        } else {
            out.append(0xde)
            out.append(UInt8(count >> 8))
            out.append(UInt8(count & 0xff))
        }
        for f in d.order {
            guard let v = field(f, d) else {
                continue
            }
            out.append(contentsOf: d.packedKeys[f.rawValue])
            v.pack(into: &out)
        }
    }

    /// The envelope as a map: what the in-memory transport hands over and what
    /// the JSON codec writes.
    func mapValue(_ d: WireDialect) -> MapValue {
        var entries: [(String, Value)] = []
        entries.reserveCapacity(8)
        for f in d.order {
            if let v = field(f, d) {
                entries.append((d.name(f), v))
            }
        }
        return MapValue(entries: entries)
    }
}

// MARK: - Builders

extension OutboundEnvelope {
    /// The client's handshake: the chain anchor or the next link as token
    /// (none for a client that opts out of resumption), and the credential
    /// when there is one. Go's `NewHandshakeRequest` and the `auth` the client
    /// puts on it.
    static func handshakeRequest(clientId: Int64, token: String, auth: Value?, _ d: WireDialect) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .handshakeRequest, requestId: d.dialect.handshakeRequestId)
        e.magic = true
        e.clientId = clientId
        if !token.isEmpty {
            e.sessionToken = token
        }
        e.auth = auth
        return e
    }

    /// The server's acknowledgement of a handshake. Go's `NewHandshakeResponse`.
    static func handshakeResponse(token: String, _ d: WireDialect) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .handshakeResponse, requestId: d.dialect.handshakeRequestId)
        e.magic = true
        if !token.isEmpty {
            e.sessionToken = token
        }
        return e
    }

    /// A request to open a call or a stream, as the side that numbers its
    /// requests below zero (a server) sends it: no arguments field when there
    /// are none. Go's `NewFunctionRequest` and `NewStreamRequest`.
    static func request(_ type: MessageType, requestId: Int64, function: String, arguments: Value?) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: type, requestId: requestId)
        e.functionName = function
        e.arguments = arguments
        return e
    }

    /// A request as a client sends it (`constructRequest` and `sendRequest` of
    /// Go's client): the arguments always there, Null when there are none; the
    /// timeout when positive; the metadata when not empty.
    static func clientRequest(_ type: MessageType, requestId: Int64, function: String, arguments: Value?,
                              timeoutMillis: Int64, metadata: [String: String]?) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: type, requestId: requestId)
        e.functionName = function
        e.arguments = arguments ?? .null
        if timeoutMillis > 0 {
            e.timeout = timeoutMillis
        }
        e.metadata = MetadataCodec.encode(metadata)
        return e
    }

    /// The answer of a call: the result when there is one. Go's
    /// `NewFunctionResult`.
    static func functionResult(requestId: Number, result: Value?) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .functionResponse, requestId: requestId)
        e.result = result
        return e
    }

    /// A refusal or a failure. Go's `NewFunctionError`.
    static func functionError(requestId: Number, code: VRPCError.Code, message: String) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .errorResponse, requestId: requestId)
        e.code = Int64(code.rawValue)
        e.error = message
        return e
    }

    /// The failure of a handler: its code and `<where>: <message>`. Go's
    /// `NewHandlerError`.
    static func handlerError(requestId: Number, where place: String, error: Error) -> OutboundEnvelope {
        let (code, message) = HandlerFailure.describe(error)
        return functionError(requestId: requestId, code: code, message: place + ": " + message)
    }

    /// Go's `NewStreamReady`.
    static func streamReady(requestId: Number) -> OutboundEnvelope {
        OutboundEnvelope(type: .streamReady, requestId: requestId)
    }

    /// One value of a stream; nil travels as Null. Go's `NewStreamValue`.
    static func streamValue(requestId: Number, value: Value?) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .streamValue, requestId: requestId)
        e.value = value ?? .null
        return e
    }

    /// The end of a stream, with a last value when there is one. Go's
    /// `NewStreamEnd`.
    static func streamEnd(requestId: Number, value: Value?) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .streamEnd, requestId: requestId)
        e.value = value
        return e
    }

    /// Go's `NewCancelRequest`.
    static func cancel(requestId: Number) -> OutboundEnvelope {
        OutboundEnvelope(type: .cancelRequest, requestId: requestId)
    }

    /// Credit for that many more values of a stream. Go's `NewStreamCredit`.
    static func streamCredit(requestId: Number, credit: Int64) -> OutboundEnvelope {
        var e = OutboundEnvelope(type: .streamCredit, requestId: requestId)
        e.credit = credit
        return e
    }
}

/// How the failure of a handler is told to its caller. Go's
/// `HandlerErrorCode` and the message of `NewHandlerError`.
enum HandlerFailure {
    /// A handler that ended because its deadline passed.
    struct DeadlineExceeded: Error {}

    /// The code and the message for an error a handler threw: a `VRPCError`'s
    /// own code and message (but `unknown` becomes `internal`, as in Go); for
    /// a cancellation, `canceled` and Go's `context canceled`; for an expired
    /// deadline, `deadlineExceeded` and `context deadline exceeded`; anything
    /// else is `internal` with the error's description.
    static func describe(_ error: Error) -> (VRPCError.Code, String) {
        if let e = error as? VRPCError {
            return (e.code == .unknown ? .internal : e.code, e.message)
        }
        if error is DeadlineExceeded {
            return (.deadlineExceeded, "context deadline exceeded")
        }
        if error is CancellationError {
            return (.canceled, "context canceled")
        }
        return (.internal, String(describing: error))
    }
}

// MARK: - Received envelopes

/// The fields of a received envelope, each present or not: what the fast
/// reader (`EnvelopeReader`) takes out of the bytes of a frame.
struct EnvelopeFields: Sendable {
    private var t, m, v, rid, sla, cid, tok, auth, fn, args, res, err, code, cr, md, val: Value?

    init() {}

    subscript(_ f: EnvelopeField) -> Value? {
        get {
            switch f {
            case .messageType: return t
            case .magic: return m
            case .version: return v
            case .requestId: return rid
            case .timeout: return sla
            case .clientId: return cid
            case .sessionToken: return tok
            case .auth: return auth
            case .functionName: return fn
            case .arguments: return args
            case .result: return res
            case .error: return err
            case .code: return code
            case .credit: return cr
            case .metadata: return md
            case .value: return val
            }
        }
        set {
            switch f {
            case .messageType: t = newValue
            case .magic: m = newValue
            case .version: v = newValue
            case .requestId: rid = newValue
            case .timeout: sla = newValue
            case .clientId: cid = newValue
            case .sessionToken: tok = newValue
            case .auth: auth = newValue
            case .functionName: fn = newValue
            case .arguments: args = newValue
            case .result: res = newValue
            case .error: err = newValue
            case .code: code = newValue
            case .credit: cr = newValue
            case .metadata: md = newValue
            case .value: val = newValue
            }
        }
    }
}

/// An envelope as it was received, read the way the Go implementation reads
/// it. A field is present only with the kind it should have (`number`,
/// `string`), as Go's `GetNumberField` and `GetStringField` decide; a value
/// field that is absent reads as nil, which callers treat as Null where Go's
/// `Get` gives Null.
///
/// Either a map (the in-memory transport hands one over, JSON is read into
/// one, and so is a frame the fast reader leaves to `Value.unpack`), whose
/// entries are looked up by the dialect's names, or the fields the fast
/// reader took out of the bytes of a frame with nothing but those fields.
/// Both answer the same for the same bytes.
struct Envelope: Sendable {
    let dialect: WireDialect
    private let fields: EnvelopeFields
    private let received: MapValue?

    init(_ map: MapValue, _ dialect: WireDialect) {
        self.dialect = dialect
        fields = EnvelopeFields()
        received = map
    }

    init(_ fields: EnvelopeFields, _ dialect: WireDialect) {
        self.dialect = dialect
        self.fields = fields
        received = nil
    }

    /// The envelope as a map, as it came: for logs and the error handler.
    var map: MapValue {
        if let received {
            return received
        }
        var entries: [(String, Value)] = []
        for f in dialect.order {
            if let v = fields[f] {
                entries.append((dialect.name(f), v))
            }
        }
        return MapValue(entries: entries)
    }

    @inline(__always)
    func raw(_ f: EnvelopeField) -> Value? {
        if let received {
            return received[dialect.name(f)]
        }
        return fields[f]
    }

    /// The number under a field, nil when absent or not a number. Go's
    /// `GetNumberField`.
    @inline(__always)
    func number(_ f: EnvelopeField) -> Number? {
        if case .number(let n)? = raw(f) {
            return n
        }
        return nil
    }

    /// The string under a field, nil when absent or not a string. Go's
    /// `GetStringField`.
    @inline(__always)
    func string(_ f: EnvelopeField) -> StringValue? {
        if case .string(let s)? = raw(f) {
            return s
        }
        return nil
    }

    /// The value under a field, Null when absent. Go's `Get`.
    @inline(__always)
    func value(_ f: EnvelopeField) -> Value {
        raw(f) ?? .null
    }

    /// The text under a field as Go's `GetString(field).String()` gives it:
    /// empty when absent or Null, a string as it prints, anything else as its
    /// text (value-swift's `MapValue.string(forKey:)`).
    func text(_ f: EnvelopeField) -> String {
        if let received {
            return received.string(forKey: dialect.name(f)).description
        }
        guard let v = fields[f] else {
            return ""
        }
        return MapValue(entries: [("k", v)]).string(forKey: "k").description
    }

    /// The message type number, nil when the field is absent or not a number.
    var typeNumber: Int64? {
        number(.messageType)?.int64Value
    }

    /// The message type, nil when absent, not a number, or not a known type.
    var type: MessageType? {
        typeNumber.flatMap(MessageType.init(rawValue:))
    }

    /// The request id as sent, for an answer that echoes it.
    var requestIdNumber: Number? {
        number(.requestId)
    }

    /// The request id, nil when absent or not a number.
    var requestId: Int64? {
        number(.requestId)?.int64Value
    }

    /// The error an `ErrorResponse` carries: its code (Unknown without one) and
    /// its message. Go's reading of `code` and `err`.
    var vrpcError: VRPCError {
        let code = number(.code).map { VRPCError.Code(wire: $0.int64Value) } ?? .unknown
        return VRPCError(code, text(.error))
    }
}
