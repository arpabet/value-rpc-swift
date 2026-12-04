//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

/// The head of an HTTP/1.1 request or response: what the WebSocket opening
/// handshake needs, and no more.
struct HTTPHead: Sendable {
    /// The start line in its parts: method, target, version for a request;
    /// version, status, reason for a response.
    var line: [String]
    var headers: [(name: String, value: String)]

    init(line: [String], headers: [(name: String, value: String)] = []) {
        self.line = line
        self.headers = headers
    }

    /// The values of a header, in order; names compare without case.
    func values(_ name: String) -> [String] {
        let key = name.lowercased()
        return headers.filter { $0.name.lowercased() == key }.map(\.value)
    }

    /// The first value of a header, or "" (as Go's `Header.Get`).
    func value(_ name: String) -> String {
        values(name).first ?? ""
    }

    /// The comma-separated tokens of a header, trimmed.
    func tokens(_ name: String) -> [String] {
        values(name).flatMap { v in
            v.split(separator: ",", omittingEmptySubsequences: false).map { HTTPHead.trim(Substring($0)) }
        }
    }

    /// Whether a header has `token` among its tokens, case aside.
    func hasToken(_ name: String, _ token: String) -> Bool {
        let t = token.lowercased()
        return tokens(name).contains { $0.lowercased() == t }
    }

    /// The head as bytes, ending with the blank line.
    func serialized() -> [UInt8] {
        var s = line.joined(separator: " ") + "\r\n"
        for h in headers {
            s += h.name + ": " + h.value + "\r\n"
        }
        s += "\r\n"
        return Array(s.utf8)
    }

    /// Where the head in `bytes` ends: the index after its blank line.
    static func end(of bytes: ArraySlice<UInt8>) -> Int? {
        var i = bytes.startIndex
        let n = bytes.endIndex
        while i < n {
            if bytes[i] == UInt8(ascii: "\n") {
                // "\n\n" or "\n\r\n"
                if i + 1 < n && bytes[i + 1] == UInt8(ascii: "\n") {
                    return i + 2
                }
                if i + 2 < n && bytes[i + 1] == UInt8(ascii: "\r") && bytes[i + 2] == UInt8(ascii: "\n") {
                    return i + 3
                }
            }
            i += 1
        }
        return nil
    }

    /// Parses a head (up to and including its blank line).
    static func parse(_ bytes: ArraySlice<UInt8>) throws -> HTTPHead {
        // By bytes: in a String "\r\n" is one Character, which "\n" never splits.
        var lines = bytes.split(separator: UInt8(ascii: "\n"), omittingEmptySubsequences: false).map { l -> Substring in
            let line = l.last == UInt8(ascii: "\r") ? l.dropLast() : l
            return Substring(String(decoding: line, as: UTF8.self))
        }
        while let last = lines.last, last.isEmpty {
            lines.removeLast()
        }
        guard let first = lines.first, !first.isEmpty else {
            throw TransportError("malformed HTTP head")
        }
        let parts = first.split(separator: " ", maxSplits: 2, omittingEmptySubsequences: false).map(String.init)
        guard parts.count >= 2 else {
            throw TransportError("malformed HTTP start line \"\(first)\"")
        }
        var head = HTTPHead(line: parts)
        for l in lines.dropFirst() {
            if l.first == " " || l.first == "\t" {
                throw TransportError("malformed HTTP header: obsolete line folding")
            }
            guard let colon = l.firstIndex(of: ":"), colon > l.startIndex else {
                throw TransportError("malformed HTTP header \"\(l)\"")
            }
            let name = String(l[..<colon])
            if name.contains(" ") || name.contains("\t") {
                throw TransportError("malformed HTTP header name \"\(name)\"")
            }
            head.headers.append((name, trim(l[l.index(after: colon)...])))
        }
        return head
    }

    static func trim(_ s: Substring) -> String {
        var t = s
        while let f = t.first, f == " " || f == "\t" {
            t = t.dropFirst()
        }
        while let l = t.last, l == " " || l == "\t" {
            t = t.dropLast()
        }
        return String(t)
    }

    /// The reason phrase of a status code.
    static func reason(_ status: Int) -> String {
        switch status {
        case 101: return "Switching Protocols"
        case 400: return "Bad Request"
        case 403: return "Forbidden"
        case 404: return "Not Found"
        case 405: return "Method Not Allowed"
        case 426: return "Upgrade Required"
        case 431: return "Request Header Fields Too Large"
        case 503: return "Service Unavailable"
        default: return "Status \(status)"
        }
    }

    /// A plain-text error response, as Go's `http.Error` writes it, closing
    /// the connection.
    static func errorResponse(_ status: Int, _ message: String,
                              extra: [(name: String, value: String)] = []) -> [UInt8] {
        let body = Array((message + "\n").utf8)
        var head = HTTPHead(line: ["HTTP/1.1", String(status), reason(status)])
        head.headers = extra + [
            ("Content-Type", "text/plain; charset=utf-8"),
            ("X-Content-Type-Options", "nosniff"),
            ("Content-Length", String(body.count)),
            ("Connection", "close"),
        ]
        return head.serialized() + body
    }
}

/// Go's `%q` for the texts of handshake errors: quotes, with `"` and `\`
/// escaped and control characters written as escapes.
func goQuote(_ s: String) -> String {
    var out = "\""
    for u in s.unicodeScalars {
        switch u {
        case "\"": out += "\\\""
        case "\\": out += "\\\\"
        case "\n": out += "\\n"
        case "\r": out += "\\r"
        case "\t": out += "\\t"
        default:
            if u.value < 0x20 || u.value == 0x7F {
                let hex = String(u.value, radix: 16)
                out += "\\x" + (hex.count < 2 ? "0" + hex : hex)
            } else {
                out.unicodeScalars.append(u)
            }
        }
    }
    return out + "\""
}

/// Go's `path.Match` (and `filepath.Match` on Unix) for origin patterns:
/// `*` any run of characters but `/`, `?` one, `[...]` a class (`^` negates,
/// `a-z` ranges), `\` escapes. Nil for a malformed pattern.
func globMatch(_ pattern: String, _ name: String) -> Bool? {
    let p = Array(pattern.unicodeScalars)
    let s = Array(name.unicodeScalars)

    /// Matches a class starting after "[" at `i`; the index after "]" and
    /// whether `c` is in it, or nil when malformed.
    func matchClass(_ i: Int, _ c: Unicode.Scalar) -> (Int, Bool)? {
        var j = i
        var negated = false
        if j < p.count && p[j] == "^" {
            negated = true
            j += 1
        }
        var matched = false
        var first = true
        while true {
            if j >= p.count {
                return nil
            }
            if p[j] == "]" && !first {
                j += 1
                break
            }
            first = false
            var lo = p[j]
            if lo == "\\" {
                j += 1
                if j >= p.count {
                    return nil
                }
                lo = p[j]
            }
            j += 1
            var hi = lo
            if j + 1 < p.count && p[j] == "-" && p[j + 1] != "]" {
                j += 1
                hi = p[j]
                if hi == "\\" {
                    j += 1
                    if j >= p.count {
                        return nil
                    }
                    hi = p[j]
                }
                j += 1
            }
            if lo.value <= c.value && c.value <= hi.value {
                matched = true
            }
        }
        return (j, matched != negated)
    }

    /// Backtracking over `*`, as Go does.
    func match(_ pi: Int, _ si: Int) -> Bool? {
        var pi = pi
        var si = si
        while pi < p.count {
            let c = p[pi]
            switch c {
            case "*":
                // Collapse runs of stars; try every split that keeps '/' out.
                while pi < p.count && p[pi] == "*" {
                    pi += 1
                }
                if pi == p.count {
                    return !s[si...].contains("/")
                }
                var k = si
                while k <= s.count {
                    guard let r = match(pi, k) else {
                        return nil
                    }
                    if r {
                        return true
                    }
                    if k < s.count && s[k] == "/" {
                        break
                    }
                    k += 1
                }
                return false
            case "?":
                if si >= s.count || s[si] == "/" {
                    return false
                }
                pi += 1
                si += 1
            case "[":
                if si >= s.count {
                    // Go still validates the class.
                    return matchClass(pi + 1, "\u{0}") == nil ? nil : false
                }
                guard let (next, ok) = matchClass(pi + 1, s[si]) else {
                    return nil
                }
                if !ok || s[si] == "/" {
                    return false
                }
                pi = next
                si += 1
            case "\\":
                pi += 1
                if pi >= p.count {
                    return nil
                }
                if si >= s.count || s[si] != p[pi] {
                    return false
                }
                pi += 1
                si += 1
            default:
                if si >= s.count || s[si] != c {
                    return false
                }
                pi += 1
                si += 1
            }
        }
        return si == s.count
    }

    return match(0, 0)
}
