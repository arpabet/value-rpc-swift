//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

/// The client's reverse hash chain, which authorizes resuming its session.
///
/// `h[0]` is 32 random bytes and `h[i] = SHA-256(h[i−1])`. The client sends
/// the anchor `h[n]` until a handshake is first acknowledged, then reveals
/// one link further down on every reconnect: `h[n−1]`, `h[n−2]`, … A server
/// holding the last link it accepted verifies a new one by hashing it forward
/// (`verifyStep`). A link travels as lower-case hexadecimal. Go's
/// `valuerpc.HashChain`.
final class HashChain: @unchecked Sendable {
    /// The default number of links: 10,000 reconnects per session.
    static let defaultLength = 10_000
    /// How far forward a server hashes a presented link: up to 1024
    /// handshakes may have been lost on the way.
    static let defaultResyncWindow = 1024
    static let linkBytes = 32

    private let lock = Lock()
    private let links: [[UInt8]]
    private var next: Int

    /// A new chain of `n` links (the default length when `n <= 0`).
    convenience init(length n: Int = HashChain.defaultLength) {
        let n = n > 0 ? n : HashChain.defaultLength
        var rng = SystemRandomNumberGenerator()
        var seed = [UInt8](repeating: 0, count: HashChain.linkBytes)
        for i in seed.indices {
            seed[i] = rng.next()
        }
        self.init(seed: seed, length: n)
    }

    /// A chain from a given seed: for tests against fixed vectors.
    init(seed: [UInt8], length n: Int) {
        var links = [[UInt8]]()
        links.reserveCapacity(n + 1)
        links.append(seed)
        for i in 1...n {
            links.append(Digest.sha256(links[i - 1]))
        }
        self.links = links
        next = n - 1
    }

    /// The anchor `h[n]`, sent until a handshake is first acknowledged.
    var anchor: String {
        Hex.encode(links[links.count - 1])
    }

    /// Reveals the next link down, or "" when the chain is used up (the client
    /// must then start a new session).
    func nextLink() -> String {
        lock.withLock {
            guard next >= 0 else {
                return ""
            }
            let link = Hex.encode(links[next])
            next -= 1
            return link
        }
    }

    /// The number of links still to reveal.
    var remaining: Int {
        lock.withLock { next + 1 }
    }

    /// Whether hashing `presented` forward, at most `window` times (the
    /// default window when `window <= 0`), gives `lastVerified`, and after how
    /// many steps. Both must be links: exactly 64 hexadecimal characters, of
    /// either case. Go's `VerifyHashStep`.
    static func verifyStep(presented: String, lastVerified: String, window: Int) -> Int? {
        guard let current = decodeLink(presented), let target = decodeLink(lastVerified) else {
            return nil
        }
        let window = window > 0 ? window : defaultResyncWindow
        var h = current
        for step in 1...window {
            h = Digest.sha256(h)
            if constantTimeEqual(h, target) {
                return step
            }
        }
        return nil
    }

    /// Whether two links are the same link, compared in constant time. Go's
    /// `SameToken`.
    static func sameToken(_ a: String, _ b: String) -> Bool {
        guard let da = decodeLink(a), let db = decodeLink(b) else {
            return false
        }
        return constantTimeEqual(da, db)
    }

    static func decodeLink(_ s: String) -> [UInt8]? {
        let utf8 = Array(s.utf8)
        guard utf8.count == linkBytes * 2 else {
            return nil
        }
        return Hex.decode(utf8)
    }

    static func constantTimeEqual(_ a: [UInt8], _ b: [UInt8]) -> Bool {
        guard a.count == b.count else {
            return false
        }
        var diff: UInt8 = 0
        for i in a.indices {
            diff |= a[i] ^ b[i]
        }
        return diff == 0
    }
}

enum Hex {
    private static let digits = Array("0123456789abcdef".utf8)

    static func encode(_ bytes: [UInt8]) -> String {
        var out = [UInt8]()
        out.reserveCapacity(bytes.count * 2)
        for b in bytes {
            out.append(digits[Int(b >> 4)])
            out.append(digits[Int(b & 0x0f)])
        }
        return String(decoding: out, as: UTF8.self)
    }

    /// The bytes of hexadecimal text of either case, nil when it is not that.
    static func decode(_ text: [UInt8]) -> [UInt8]? {
        guard text.count % 2 == 0 else {
            return nil
        }
        var out = [UInt8]()
        out.reserveCapacity(text.count / 2)
        var i = 0
        while i < text.count {
            guard let hi = nibble(text[i]), let lo = nibble(text[i + 1]) else {
                return nil
            }
            out.append(hi << 4 | lo)
            i += 2
        }
        return out
    }

    private static func nibble(_ c: UInt8) -> UInt8? {
        switch c {
        case UInt8(ascii: "0")...UInt8(ascii: "9"): return c - UInt8(ascii: "0")
        case UInt8(ascii: "a")...UInt8(ascii: "f"): return c - UInt8(ascii: "a") + 10
        case UInt8(ascii: "A")...UInt8(ascii: "F"): return c - UInt8(ascii: "A") + 10
        default: return nil
        }
    }
}
