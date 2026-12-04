//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// Reads the JSON of the JSON wire codec (what `jsonify()` writes) back into
/// a value, as Go's `valuerpc.ParseJson` reads it:
///
/// - `null`, `true`, `false`: Null, a boolean;
/// - a number in integer syntax: a long, or a big integer beyond 64 bits;
/// - a number with a fraction or an exponent: a double (an infinite one is an
///   error);
/// - a string that starts with `base64,`: binary; one that starts with the
///   extension prefix and carries a base64 payload: that extension, kept
///   opaque whatever its type; any other string: text;
/// - an array, an object: a list, a map (of a key that repeats, the last).
///
/// A byte that is not UTF-8 and an escaped surrogate without its pair read
/// as U+FFFD; a control character in a string is an error; anything but a
/// stray `]` or `}` after the value is an error (Go's `json.Decoder.More`
/// does not count those). The decoding limits apply as in Go: depth, length
/// of an array or object, length of a string value.
///
/// The parser keeps its place on a stack of its own, so hostile nesting
/// never deepens the thread's stack. This is not value-swift's lossless
/// `Value.parseJSON`.
enum WireJSON {
    /// The nesting at which Go's JSON decoder gives up, whatever the limits.
    static let hardDepth = 10_000

    static func parse<C: Collection>(_ data: C, limits: Limits = .default) throws -> Value where C.Element == UInt8 {
        if let v = try data.withContiguousStorageIfAvailable({ buf -> Value in
            var p = JSONParser(buf, limits)
            return try p.document()
        }) {
            return v
        }
        return try Array(data).withUnsafeBufferPointer { buf -> Value in
            var p = JSONParser(buf, limits)
            return try p.document()
        }
    }
}

/// A JSON text the wire codec cannot read.
struct WireJSONError: Error, CustomStringConvertible {
    let description: String

    init(_ description: String) {
        self.description = description
    }
}

private struct JSONParser {
    private enum Container {
        case array([Value])
        case object(entries: [(String, Value)], index: [[UInt8]: Int], key: [UInt8])
    }

    private let b: UnsafeBufferPointer<UInt8>
    private let n: Int
    private let limits: Limits
    private var i = 0
    /// The bytes of the string read last, reused from string to string.
    private var scratch: [UInt8] = []

    init(_ b: UnsafeBufferPointer<UInt8>, _ limits: Limits) {
        self.b = b
        n = b.count
        self.limits = limits
    }

    private func error(_ what: String) -> WireJSONError {
        WireJSONError("value: json decode: \(what) at offset \(i)")
    }

    private var endOfInput: WireJSONError {
        error("unexpected end of JSON input")
    }

    mutating func document() throws -> Value {
        var stack: [Container] = []
        skipSpace()
        var v: Value
        parsing: while true {
            // A value starts at i, inside the containers on the stack.
            let depth = stack.count
            if limits.maxDepth > 0 && depth > limits.maxDepth {
                throw WireJSONError("value: max parse depth \(limits.maxDepth) exceeded")
            }
            guard i < n else {
                throw endOfInput
            }
            switch b[i] {
            case UInt8(ascii: "{"):
                if depth + 1 > WireJSON.hardDepth {
                    throw error("exceeded max depth")
                }
                i += 1
                skipSpace()
                if i < n && b[i] == UInt8(ascii: "}") {
                    i += 1
                    v = .map(MapValue())
                } else {
                    let key = try objectKey()
                    stack.append(.object(entries: [], index: [:], key: key))
                    continue parsing
                }
            case UInt8(ascii: "["):
                if depth + 1 > WireJSON.hardDepth {
                    throw error("exceeded max depth")
                }
                i += 1
                skipSpace()
                if i < n && b[i] == UInt8(ascii: "]") {
                    i += 1
                    v = .list(ListValue())
                } else {
                    stack.append(.array([]))
                    continue parsing
                }
            case UInt8(ascii: "\""):
                try string()
                v = try stringValue()
            case UInt8(ascii: "t"):
                try literal("true")
                v = .bool(true)
            case UInt8(ascii: "f"):
                try literal("false")
                v = .bool(false)
            case UInt8(ascii: "n"):
                try literal("null")
                v = .null
            case UInt8(ascii: "-"), UInt8(ascii: "0")...UInt8(ascii: "9"):
                v = try number()
            default:
                throw error("invalid character looking for beginning of value")
            }
            // v is complete: give it to the container it is in.
            while let top = stack.popLast() {
                switch top {
                case .array(var items):
                    items.append(v)
                    let max = limits.maxCollectionLength
                    if max > 0 && items.count > max {
                        throw WireJSONError("value: json array length exceeds limit \(max)")
                    }
                    skipSpace()
                    guard i < n else {
                        throw endOfInput
                    }
                    let c = b[i]
                    i += 1
                    if c == UInt8(ascii: "]") {
                        v = .list(ListValue(items))
                        continue
                    }
                    if c != UInt8(ascii: ",") {
                        i -= 1
                        throw error("invalid character after array element")
                    }
                    skipSpace()
                    stack.append(.array(items))
                    continue parsing
                case .object(var entries, var index, let key):
                    if let at = index[key] {
                        entries[at].1 = v
                    } else {
                        index[key] = entries.count
                        entries.append((String(decoding: key, as: UTF8.self), v))
                    }
                    let max = limits.maxCollectionLength
                    if max > 0 && entries.count > max {
                        throw WireJSONError("value: json object size exceeds limit \(max)")
                    }
                    skipSpace()
                    guard i < n else {
                        throw endOfInput
                    }
                    let c = b[i]
                    i += 1
                    if c == UInt8(ascii: "}") {
                        v = .map(MapValue(entries: entries))
                        continue
                    }
                    if c != UInt8(ascii: ",") {
                        i -= 1
                        throw error("invalid character after object key:value pair")
                    }
                    skipSpace()
                    let next = try objectKey()
                    stack.append(.object(entries: entries, index: index, key: next))
                    continue parsing
                }
            }
            break parsing
        }
        skipSpace()
        if i < n && b[i] != UInt8(ascii: "]") && b[i] != UInt8(ascii: "}") {
            throw WireJSONError("value: trailing data after JSON value")
        }
        return v
    }

    private mutating func skipSpace() {
        while i < n {
            switch b[i] {
            case UInt8(ascii: " "), UInt8(ascii: "\t"), UInt8(ascii: "\r"), UInt8(ascii: "\n"):
                i += 1
            default:
                return
            }
        }
    }

    private mutating func literal(_ word: StaticString) throws {
        let len = word.utf8CodeUnitCount
        guard i + len <= n else {
            throw endOfInput
        }
        let w = word.utf8Start
        for k in 0..<len where b[i + k] != w[k] {
            throw error("invalid character in literal \(word)")
        }
        i += len
    }

    /// The key at the quote it stands on, and the colon after it; leaves i at
    /// the start of the value.
    private mutating func objectKey() throws -> [UInt8] {
        guard i < n else {
            throw endOfInput
        }
        guard b[i] == UInt8(ascii: "\"") else {
            throw error("invalid character looking for beginning of object key string")
        }
        try string()
        let key = scratch
        skipSpace()
        guard i < n else {
            throw endOfInput
        }
        guard b[i] == UInt8(ascii: ":") else {
            throw error("invalid character after object key")
        }
        i += 1
        skipSpace()
        return key
    }

    private mutating func number() throws -> Value {
        let start = i
        if b[i] == UInt8(ascii: "-") {
            i += 1
        }
        guard i < n else {
            throw endOfInput
        }
        if b[i] == UInt8(ascii: "0") {
            i += 1
        } else if isDigit(b[i]) {
            digits()
        } else {
            throw error("invalid character in numeric literal")
        }
        var integer = true
        if i < n && b[i] == UInt8(ascii: ".") {
            integer = false
            i += 1
            guard i < n, isDigit(b[i]) else {
                throw error("invalid character after decimal point in numeric literal")
            }
            digits()
        }
        if i < n && (b[i] == UInt8(ascii: "e") || b[i] == UInt8(ascii: "E")) {
            integer = false
            i += 1
            if i < n && (b[i] == UInt8(ascii: "+") || b[i] == UInt8(ascii: "-")) {
                i += 1
            }
            guard i < n, isDigit(b[i]) else {
                throw error("invalid character in exponent of numeric literal")
            }
            digits()
        }
        let text = String(decoding: UnsafeBufferPointer(rebasing: b[start..<i]), as: UTF8.self)
        if integer {
            // An integer: a long, and a big integer beyond one, so that no
            // digit is lost.
            if let l = Int64(text) {
                return .number(.long(l))
            }
            return .number(Number.parse(text, limits: .none))
        }
        guard let d = Double(text), d.isFinite else {
            throw WireJSONError("value: invalid json number \"\(text)\": value out of range")
        }
        return .number(.double(d))
    }

    @inline(__always)
    private func isDigit(_ c: UInt8) -> Bool {
        c >= UInt8(ascii: "0") && c <= UInt8(ascii: "9")
    }

    private mutating func digits() {
        while i < n && isDigit(b[i]) {
            i += 1
        }
    }

    /// The value of the string just read into `scratch`: binary, an
    /// extension, or text.
    private func stringValue() throws -> Value {
        let max = limits.maxByteLength
        if max > 0 && scratch.count > max {
            throw WireJSONError("value: json string length \(scratch.count) exceeds limit \(max)")
        }
        let ext = Array(ValueSettings.unknownPrefix.utf8)
        if scratch.starts(with: ext) {
            let rest = scratch[ext.count...]
            if rest.starts(with: ValueSettings.base64Prefix.utf8) {
                let raw = StringValue.parse(String(decoding: rest, as: UTF8.self))
                if raw.type == .raw {
                    let payload = raw.bytes
                    if !payload.isEmpty {
                        return .unknown(ExtensionValue(type: Int8(bitPattern: payload[0]), data: payload[1...]))
                    }
                }
            }
            return .string(StringValue(String(decoding: scratch, as: UTF8.self)))
        }
        return .string(StringValue.parse(String(decoding: scratch, as: UTF8.self)))
    }

    /// Reads the string at the quote it stands on into `scratch`, as UTF-8.
    private mutating func string() throws {
        i += 1
        scratch.removeAll(keepingCapacity: true)
        while true {
            guard i < n else {
                throw endOfInput
            }
            let c = b[i]
            if c == UInt8(ascii: "\"") {
                i += 1
                return
            }
            if c < 0x20 {
                throw error("invalid character in string literal")
            }
            if c == UInt8(ascii: "\\") {
                i += 1
                guard i < n else {
                    throw endOfInput
                }
                let e = b[i]
                i += 1
                switch e {
                case UInt8(ascii: "\""), UInt8(ascii: "\\"), UInt8(ascii: "/"):
                    scratch.append(e)
                case UInt8(ascii: "b"):
                    scratch.append(0x08)
                case UInt8(ascii: "f"):
                    scratch.append(0x0c)
                case UInt8(ascii: "n"):
                    scratch.append(0x0a)
                case UInt8(ascii: "r"):
                    scratch.append(0x0d)
                case UInt8(ascii: "t"):
                    scratch.append(0x09)
                case UInt8(ascii: "u"):
                    try unicodeEscape()
                default:
                    i -= 1
                    throw error("invalid character in string escape code")
                }
                continue
            }
            if c < 0x80 {
                scratch.append(c)
                i += 1
                continue
            }
            utf8Sequence()
        }
    }

    /// The four digits of a `\u` escape, and the escape after them when the
    /// two are a surrogate pair.
    private mutating func unicodeEscape() throws {
        guard let u = hex4(i) else {
            throw error("invalid character in \\u hexadecimal character escape")
        }
        i += 4
        if u < 0xD800 || u > 0xDFFF {
            appendScalar(u)
            return
        }
        if u <= 0xDBFF && i + 6 <= n && b[i] == UInt8(ascii: "\\") && b[i + 1] == UInt8(ascii: "u"),
           let low = hex4(i + 2), low >= 0xDC00 && low <= 0xDFFF {
            i += 6
            appendScalar(0x10000 + ((u - 0xD800) << 10) + (low - 0xDC00))
            return
        }
        // A surrogate without its pair.
        appendScalar(0xFFFD)
    }

    private func hex4(_ at: Int) -> UInt32? {
        guard at + 4 <= n else {
            return nil
        }
        var u: UInt32 = 0
        for k in 0..<4 {
            let c = b[at + k]
            let d: UInt8
            switch c {
            case UInt8(ascii: "0")...UInt8(ascii: "9"): d = c - UInt8(ascii: "0")
            case UInt8(ascii: "a")...UInt8(ascii: "f"): d = c - UInt8(ascii: "a") + 10
            case UInt8(ascii: "A")...UInt8(ascii: "F"): d = c - UInt8(ascii: "A") + 10
            default: return nil
            }
            u = u << 4 | UInt32(d)
        }
        return u
    }

    private mutating func appendScalar(_ cp: UInt32) {
        switch cp {
        case 0..<0x80:
            scratch.append(UInt8(cp))
        case 0x80..<0x800:
            scratch.append(UInt8(0xC0 | (cp >> 6)))
            scratch.append(UInt8(0x80 | (cp & 0x3F)))
        case 0x800..<0x10000:
            scratch.append(UInt8(0xE0 | (cp >> 12)))
            scratch.append(UInt8(0x80 | ((cp >> 6) & 0x3F)))
            scratch.append(UInt8(0x80 | (cp & 0x3F)))
        default:
            scratch.append(UInt8(0xF0 | (cp >> 18)))
            scratch.append(UInt8(0x80 | ((cp >> 12) & 0x3F)))
            scratch.append(UInt8(0x80 | ((cp >> 6) & 0x3F)))
            scratch.append(UInt8(0x80 | (cp & 0x3F)))
        }
    }

    /// The UTF-8 character at i, copied as it is; a byte that does not begin
    /// a valid one is U+FFFD and is passed alone, as Go's decoder does.
    private mutating func utf8Sequence() {
        let c0 = UInt32(b[i])
        let more: Int
        let min: UInt32
        var cp: UInt32
        switch c0 {
        case 0xC2...0xDF:
            more = 1
            min = 0x80
            cp = c0 & 0x1F
        case 0xE0...0xEF:
            more = 2
            min = 0x800
            cp = c0 & 0x0F
        case 0xF0...0xF4:
            more = 3
            min = 0x10000
            cp = c0 & 0x07
        default:
            i += 1
            appendScalar(0xFFFD)
            return
        }
        guard i + more < n else {
            i += 1
            appendScalar(0xFFFD)
            return
        }
        for k in 1...more {
            let c = UInt32(b[i + k])
            guard c & 0xC0 == 0x80 else {
                i += 1
                appendScalar(0xFFFD)
                return
            }
            cp = cp << 6 | (c & 0x3F)
        }
        if cp < min || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF) {
            i += 1
            appendScalar(0xFFFD)
            return
        }
        scratch.append(contentsOf: UnsafeBufferPointer(rebasing: b[i...(i + more)]))
        i += more + 1
    }
}
