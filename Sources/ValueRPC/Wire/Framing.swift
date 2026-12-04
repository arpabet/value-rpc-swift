//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// The framing of stream transports (TCP, Unix, TLS, a stream of one's own):
/// `[4-byte big-endian length N][N bytes]`, the payload one MessagePack map.
enum Framing {
    /// The default bound on the payload of one inbound frame: 16 MiB. A
    /// 4-byte length would otherwise let a peer ask for a 4 GiB allocation
    /// with a few bytes (Go's BUG-11).
    static let defaultMaxFrameSize = 16 * 1024 * 1024

    /// The most envelopes a writer folds into one write (Go's `MaxCoalesce`).
    static let maxCoalesce = 64

    /// A write buffer that grew beyond this is dropped after the write rather
    /// than kept, so that one huge message does not pin memory on an idle
    /// connection (Go's `reusableWriteBufCap`).
    static let reusableWriteBufferCapacity = 64 * 1024

    /// Appends one frame: the length, then the canonical bytes of the envelope.
    static func appendFrame(_ envelope: OutboundEnvelope, to out: inout [UInt8], _ d: WireDialect) {
        let at = out.count
        out.append(contentsOf: [0, 0, 0, 0])
        envelope.encode(into: &out, d)
        let n = UInt32(truncatingIfNeeded: out.count - at - 4)
        out[at] = UInt8(truncatingIfNeeded: n >> 24)
        out[at + 1] = UInt8(truncatingIfNeeded: n >> 16)
        out[at + 2] = UInt8(truncatingIfNeeded: n >> 8)
        out[at + 3] = UInt8(truncatingIfNeeded: n)
    }

    /// Appends one frame of a map, for frames that are not envelopes of ours.
    static func appendFrame(_ map: MapValue, to out: inout [UInt8]) {
        let at = out.count
        out.append(contentsOf: [0, 0, 0, 0])
        Value.map(map).pack(into: &out)
        let n = UInt32(truncatingIfNeeded: out.count - at - 4)
        out[at] = UInt8(truncatingIfNeeded: n >> 24)
        out[at + 1] = UInt8(truncatingIfNeeded: n >> 16)
        out[at + 2] = UInt8(truncatingIfNeeded: n >> 8)
        out[at + 3] = UInt8(truncatingIfNeeded: n)
    }

    /// The map a payload holds: an error when it is not MessagePack, exceeds
    /// a decoding limit, or is not a map. Bytes after the value are not
    /// looked at, as Go's `value.Unpack` does not.
    static func decodePayload<C: Collection>(_ payload: C, limits: Limits) throws -> MapValue where C.Element == UInt8 {
        let v: Value
        do {
            v = try Value.unpack(payload, limits: limits)
        } catch {
            throw FramingError("msgpack unpack, \(error)")
        }
        guard case .map(let m) = v else {
            throw FramingError("expected msgpack map")
        }
        return m
    }
}

/// A failure to read the frames of a connection; the connection is dropped.
struct FramingError: Error, CustomStringConvertible {
    let description: String

    init(_ description: String) {
        self.description = description
    }
}

/// Reads frames out of bytes that arrive in pieces of any size.
struct FrameDecoder {
    /// The bound on a payload; zero or less for none.
    let maxFrameSize: Int
    let limits: Limits
    private var buffer: [UInt8] = []
    private var start = 0

    init(maxFrameSize: Int = Framing.defaultMaxFrameSize, limits: Limits = .default) {
        self.maxFrameSize = maxFrameSize
        self.limits = limits
    }

    /// The number of bytes received and not yet read as a frame.
    var buffered: Int {
        buffer.count - start
    }

    mutating func append<C: Collection>(_ bytes: C) where C.Element == UInt8 {
        if start > 0 && start == buffer.count {
            buffer.removeAll(keepingCapacity: buffer.capacity <= Framing.reusableWriteBufferCapacity)
            start = 0
        }
        buffer.append(contentsOf: bytes)
    }

    /// The next whole frame's map, or nil when the bytes of one have not all
    /// arrived yet.
    ///
    /// - Throws: `FramingError` when a frame exceeds the limit or is not a map;
    ///   the stream cannot be read further.
    mutating func next() throws -> MapValue? {
        let limits = self.limits
        return try nextFrame { try Framing.decodePayload($0, limits: limits) }
    }

    /// The next whole frame's envelope, read without a map where it can be
    /// (`EnvelopeReader`), or nil when the bytes of one have not all arrived.
    ///
    /// - Throws: as `next()`.
    mutating func nextEnvelope(_ d: WireDialect) throws -> Envelope? {
        let limits = self.limits
        return try nextFrame { try EnvelopeReader.decode($0, d, limits: limits) }
    }

    private mutating func nextFrame<T>(_ read: (ArraySlice<UInt8>) throws -> T) throws -> T? {
        let available = buffer.count - start
        guard available >= 4 else {
            compact()
            return nil
        }
        let n = Int(buffer[start]) << 24 | Int(buffer[start + 1]) << 16 | Int(buffer[start + 2]) << 8 | Int(buffer[start + 3])
        if maxFrameSize > 0 && n > maxFrameSize {
            throw FramingError("frame too large: \(n) bytes (max \(maxFrameSize))")
        }
        guard available - 4 >= n else {
            compact()
            return nil
        }
        let payloadStart = start + 4
        start = payloadStart + n
        return try read(buffer[payloadStart..<(payloadStart + n)])
    }

    /// Moves what is left to the front once more than half the buffer was read.
    private mutating func compact() {
        if start > 0 && start * 2 >= buffer.count {
            buffer.removeSubrange(0..<start)
            start = 0
        }
    }
}
