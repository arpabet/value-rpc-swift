//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

/// Standard base64 with padding (RFC 4648 §4), for the WebSocket handshake
/// and certificates; Go's `base64.StdEncoding`.
enum Base64 {
    private static let alphabet = Array("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".utf8)

    private static let reverse: [UInt8] = {
        var r = [UInt8](repeating: 0xFF, count: 256)
        for (i, c) in alphabet.enumerated() {
            r[Int(c)] = UInt8(i)
        }
        return r
    }()

    static func encode<C: Collection>(_ data: C) -> String where C.Element == UInt8 {
        let bytes = Array(data)
        var out = [UInt8]()
        out.reserveCapacity((bytes.count + 2) / 3 * 4)
        var i = 0
        while i + 3 <= bytes.count {
            let n = UInt32(bytes[i]) << 16 | UInt32(bytes[i + 1]) << 8 | UInt32(bytes[i + 2])
            out.append(alphabet[Int(n >> 18 & 63)])
            out.append(alphabet[Int(n >> 12 & 63)])
            out.append(alphabet[Int(n >> 6 & 63)])
            out.append(alphabet[Int(n & 63)])
            i += 3
        }
        let rest = bytes.count - i
        if rest == 1 {
            let n = UInt32(bytes[i]) << 16
            out.append(alphabet[Int(n >> 18 & 63)])
            out.append(alphabet[Int(n >> 12 & 63)])
            out.append(UInt8(ascii: "="))
            out.append(UInt8(ascii: "="))
        } else if rest == 2 {
            let n = UInt32(bytes[i]) << 16 | UInt32(bytes[i + 1]) << 8
            out.append(alphabet[Int(n >> 18 & 63)])
            out.append(alphabet[Int(n >> 12 & 63)])
            out.append(alphabet[Int(n >> 6 & 63)])
            out.append(UInt8(ascii: "="))
        }
        return String(decoding: out, as: UTF8.self)
    }

    /// The bytes of padded standard base64; nil for anything else. Line
    /// breaks are skipped, as Go's decoder does.
    static func decode(_ text: String) -> [UInt8]? {
        var symbols = [UInt8]()
        symbols.reserveCapacity(text.utf8.count)
        for c in text.utf8 where c != UInt8(ascii: "\r") && c != UInt8(ascii: "\n") {
            symbols.append(c)
        }
        if symbols.count % 4 != 0 {
            return nil
        }
        var out = [UInt8]()
        out.reserveCapacity(symbols.count / 4 * 3)
        var i = 0
        while i < symbols.count {
            let last = i + 4 == symbols.count
            var n: UInt32 = 0
            var padding = 0
            for j in 0..<4 {
                let c = symbols[i + j]
                if c == UInt8(ascii: "=") {
                    // Only at the end, and only in the last two places.
                    if !last || j < 2 {
                        return nil
                    }
                    padding += 1
                    n <<= 6
                    continue
                }
                if padding > 0 {
                    return nil
                }
                let v = reverse[Int(c)]
                if v == 0xFF {
                    return nil
                }
                n = n << 6 | UInt32(v)
            }
            out.append(UInt8(n >> 16 & 0xFF))
            if padding < 2 {
                out.append(UInt8(n >> 8 & 0xFF))
            }
            if padding < 1 {
                out.append(UInt8(n & 0xFF))
            }
            i += 4
        }
        return out
    }
}
