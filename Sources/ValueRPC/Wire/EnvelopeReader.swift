//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// Reads an envelope straight from the bytes of a frame. The keys of the map
/// are matched against the dialect's names and integers are read in place;
/// only the other values go through `Value.unpack`, each on its own bytes. No
/// `MapValue` is built, which is most of what reading a message otherwise
/// costs (the plan's §5.8).
///
/// What this reader does not take exactly as `Value.unpack` would — a map
/// with a key that is not a field of the dialect, a key that comes twice or
/// is not text, an empty map, anything that is not a map, malformed or
/// truncated bytes, a limit reached — goes to the general path
/// (`Framing.decodePayload`), so the two give the same envelope, or the same
/// error, for the same bytes. Bytes after the map are not looked at, as on
/// the general path.
enum EnvelopeReader {
    /// The envelope of a payload.
    ///
    /// - Throws: what `Framing.decodePayload` throws for the payload.
    static func decode<C: Collection>(_ payload: C, _ d: WireDialect, limits: Limits) throws -> Envelope
        where C.Element == UInt8 {
        if d.fastReadable, let read = payload.withContiguousStorageIfAvailable({ fields($0, d, limits) }),
           let fields = read {
            return Envelope(fields, d)
        }
        return Envelope(try Framing.decodePayload(payload, limits: limits), d)
    }

    /// The fields of the map at the start of `bytes`; nil for the general path.
    static func fields(_ bytes: UnsafeBufferPointer<UInt8>, _ d: WireDialect, _ limits: Limits) -> EnvelopeFields? {
        // The values of the fields are a level down in the map; read on their
        // own, they are allowed one level less.
        var inner = limits
        if limits.maxDepth > 0 {
            if limits.maxDepth < 2 {
                return nil
            }
            inner.maxDepth = limits.maxDepth - 1
        }
        var r = Cursor(bytes)
        guard let code = r.byte() else {
            return nil
        }
        let n: UInt64
        switch code {
        case 0x81...0x8f:
            n = UInt64(code & 0x0f)
        case 0xde:
            guard let x = r.uint(2) else {
                return nil
            }
            n = x
        case 0xdf:
            guard let x = r.uint(4) else {
                return nil
            }
            n = x
        default:
            return nil
        }
        // More entries than fields: one is not a field or comes twice.
        if n == 0 || n > UInt64(EnvelopeField.allCases.count) {
            return nil
        }
        if limits.maxCollectionLength > 0 && n > UInt64(limits.maxCollectionLength) {
            return nil
        }
        var fields = EnvelopeFields()
        var seen: UInt32 = 0
        var next = 0
        for _ in 0..<n {
            guard let field = key(&r, d, limits, &next) else {
                return nil
            }
            let bit = UInt32(1) << UInt32(field.rawValue)
            if seen & bit != 0 {
                return nil
            }
            seen |= bit
            guard let v = value(&r, inner) else {
                return nil
            }
            fields[field] = v
        }
        return fields
    }

    /// The field a text key names. `next` is where in the canonical order the
    /// following key is looked for first: a peer that encodes canonically,
    /// as Go and this library do, sends the keys in that order.
    private static func key(_ r: inout Cursor, _ d: WireDialect, _ limits: Limits, _ next: inout Int) -> EnvelopeField? {
        guard let code = r.byte() else {
            return nil
        }
        let length: UInt64
        switch code {
        case 0xa0...0xbf:
            length = UInt64(code & 0x1f)
        case 0xd9:
            guard let x = r.uint(1) else {
                return nil
            }
            length = x
        case 0xda:
            guard let x = r.uint(2) else {
                return nil
            }
            length = x
        case 0xdb:
            guard let x = r.uint(4) else {
                return nil
            }
            length = x
        default:
            return nil
        }
        if limits.maxByteLength > 0 && length > UInt64(limits.maxByteLength) {
            return nil
        }
        guard let text = r.take(length) else {
            return nil
        }
        let order = d.order
        var i = next
        for _ in 0..<order.count {
            let f = order[i]
            i += 1
            if i == order.count {
                i = 0
            }
            if d.nameBytes[f.rawValue].withUnsafeBufferPointer({ same($0, text) }) {
                next = i
                return f
            }
        }
        return nil
    }

    @inline(__always)
    private static func same(_ a: UnsafeBufferPointer<UInt8>, _ b: UnsafeBufferPointer<UInt8>) -> Bool {
        if a.count != b.count {
            return false
        }
        var i = 0
        while i < a.count {
            if a[i] != b[i] {
                return false
            }
            i += 1
        }
        return true
    }

    /// The value at the cursor: an integer, nil or a boolean read in place,
    /// anything else by `Value.unpack` over its bytes.
    private static func value(_ r: inout Cursor, _ limits: Limits) -> Value? {
        let start = r.pos
        guard let code = r.byte() else {
            return nil
        }
        switch code {
        case 0x00...0x7f:
            return .number(.long(Int64(code)))
        case 0xe0...0xff:
            return .number(.long(Int64(Int8(bitPattern: code))))
        case 0xc0, 0xc1:
            // 0xc1 is never used by MessagePack; Go and value-swift read nil.
            return .null
        case 0xc2:
            return .bool(false)
        case 0xc3:
            return .bool(true)
        case 0xcc:
            return r.uint(1).map { .number(.long(Int64($0))) }
        case 0xcd:
            return r.uint(2).map { .number(.long(Int64($0))) }
        case 0xce:
            return r.uint(4).map { .number(.long(Int64($0))) }
        case 0xd0:
            return r.uint(1).map { .number(.long(Int64(Int8(truncatingIfNeeded: $0)))) }
        case 0xd1:
            return r.uint(2).map { .number(.long(Int64(Int16(truncatingIfNeeded: $0)))) }
        case 0xd2:
            return r.uint(4).map { .number(.long(Int64(Int32(truncatingIfNeeded: $0)))) }
        case 0xd3:
            return r.uint(8).map { .number(.long(Int64(bitPattern: $0))) }
        default:
            // Above the range of a long (0xcf), text, binary, floats,
            // extensions, lists and maps: value-swift reads them.
            guard let end = skip(r.bytes, from: start) else {
                return nil
            }
            guard let v = try? Value.unpack(UnsafeBufferPointer(rebasing: r.bytes[start..<end]), limits: limits) else {
                return nil
            }
            r.pos = end
            return v
        }
    }

    /// Where the value that starts at `start` ends; nil when the bytes end
    /// before it does.
    static func skip(_ b: UnsafeBufferPointer<UInt8>, from start: Int) -> Int? {
        var r = Cursor(b)
        r.pos = start
        // Values still to pass: each takes a byte at least.
        var pending: UInt64 = 1
        while pending > 0 {
            if pending > UInt64(b.count - r.pos) {
                return nil
            }
            pending -= 1
            guard let code = r.byte() else {
                return nil
            }
            var skip: UInt64 = 0
            switch code {
            case 0x00...0x7f, 0xe0...0xff, 0xc0...0xc3:
                break
            case 0x80...0x8f:
                pending += 2 * UInt64(code & 0x0f)
            case 0x90...0x9f:
                pending += UInt64(code & 0x0f)
            case 0xa0...0xbf:
                skip = UInt64(code & 0x1f)
            case 0xc4, 0xd9:
                guard let n = r.uint(1) else {
                    return nil
                }
                skip = n
            case 0xc5, 0xda:
                guard let n = r.uint(2) else {
                    return nil
                }
                skip = n
            case 0xc6, 0xdb:
                guard let n = r.uint(4) else {
                    return nil
                }
                skip = n
            case 0xc7:
                guard let n = r.uint(1) else {
                    return nil
                }
                skip = n + 1
            case 0xc8:
                guard let n = r.uint(2) else {
                    return nil
                }
                skip = n + 1
            case 0xc9:
                guard let n = r.uint(4) else {
                    return nil
                }
                skip = n + 1
            case 0xca, 0xce, 0xd2:
                skip = 4
            case 0xcb, 0xcf, 0xd3:
                skip = 8
            case 0xcc, 0xd0:
                skip = 1
            case 0xcd, 0xd1:
                skip = 2
            case 0xd4:
                skip = 2
            case 0xd5:
                skip = 3
            case 0xd6:
                skip = 5
            case 0xd7:
                skip = 9
            case 0xd8:
                skip = 17
            case 0xdc:
                guard let n = r.uint(2) else {
                    return nil
                }
                pending += n
            case 0xdd:
                guard let n = r.uint(4) else {
                    return nil
                }
                pending += n
            case 0xde:
                guard let n = r.uint(2) else {
                    return nil
                }
                pending += 2 * n
            default: // 0xdf
                guard let n = r.uint(4) else {
                    return nil
                }
                pending += 2 * n
            }
            guard r.take(skip) != nil else {
                return nil
            }
        }
        return r.pos
    }

    /// A position in bytes, read forwards.
    struct Cursor {
        let bytes: UnsafeBufferPointer<UInt8>
        var pos = 0

        init(_ bytes: UnsafeBufferPointer<UInt8>) {
            self.bytes = bytes
        }

        @inline(__always)
        mutating func byte() -> UInt8? {
            guard pos < bytes.count else {
                return nil
            }
            defer { pos += 1 }
            return bytes[pos]
        }

        /// A big-endian unsigned integer of `n` bytes.
        @inline(__always)
        mutating func uint(_ n: Int) -> UInt64? {
            guard bytes.count - pos >= n else {
                return nil
            }
            var v: UInt64 = 0
            for i in 0..<n {
                v = v << 8 | UInt64(bytes[pos + i])
            }
            pos += n
            return v
        }

        /// The next `n` bytes.
        @inline(__always)
        mutating func take(_ n: UInt64) -> UnsafeBufferPointer<UInt8>? {
            guard n <= UInt64(bytes.count - pos) else {
                return nil
            }
            let s = UnsafeBufferPointer(rebasing: bytes[pos..<(pos + Int(n))])
            pos += Int(n)
            return s
        }
    }
}
