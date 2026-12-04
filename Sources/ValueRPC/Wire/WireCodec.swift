//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// How a message-oriented transport (WebSocket) encodes an envelope:
/// MessagePack in binary frames, the default and the only codec of the
/// stream transports, or JSON in text frames. The codec of a WebSocket
/// connection is agreed on by subprotocol at its opening handshake. Go's
/// `WireCodec`.
public enum WireCodec: String, Sendable, Hashable, CaseIterable {
    case msgpack
    case json

    /// The WebSocket subprotocol that selects the codec: `vrpc.msgpack` or
    /// `vrpc.json`.
    public var subprotocol: String {
        switch self {
        case .msgpack: return "vrpc.msgpack"
        case .json: return "vrpc.json"
        }
    }

    /// Whether messages travel in text frames (JSON) rather than binary ones.
    public var textFrames: Bool {
        self == .json
    }

    /// The codec a negotiated subprotocol selects among those a server
    /// enables (an empty list enabling both): an exact match; MessagePack for
    /// a client that offered nothing, or the server's first codec when it
    /// enables a list. Go's `WireCodecFor`.
    public static func forSubprotocol(_ subprotocol: String, enabled codecs: [WireCodec]) -> WireCodec {
        for c in codecs where c.subprotocol == subprotocol {
            return c
        }
        if codecs.isEmpty {
            return subprotocol == WireCodec.json.subprotocol ? .json : .msgpack
        }
        return codecs[0]
    }

    func encode(_ envelope: OutboundEnvelope, _ d: WireDialect) -> [UInt8] {
        switch self {
        case .msgpack:
            var out = [UInt8]()
            out.reserveCapacity(64)
            envelope.encode(into: &out, d)
            return out
        case .json:
            return Array(Value.map(envelope.mapValue(d)).jsonify().utf8)
        }
    }

    /// The envelope of a message: MessagePack read without a map where it
    /// can be (`EnvelopeReader`), JSON through its map.
    func decodeEnvelope<C: Collection>(_ data: C, _ d: WireDialect, limits: Limits) throws -> Envelope
        where C.Element == UInt8 {
        switch self {
        case .msgpack:
            return try EnvelopeReader.decode(data, d, limits: limits)
        case .json:
            return Envelope(try decode(data, limits: limits), d)
        }
    }

    func decode<C: Collection>(_ data: C, limits: Limits) throws -> MapValue where C.Element == UInt8 {
        switch self {
        case .msgpack:
            return try Framing.decodePayload(data, limits: limits)
        case .json:
            guard case .map(let m) = try WireJSON.parse(data, limits: limits) else {
                throw WireJSONError("expected json object envelope")
            }
            return m
        }
    }
}
