//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The files the Go implementation writes (`conformance/golden`): the Swift
/// side must give the same bytes and the same answers. With VRPC_GOLDEN_DIR
/// set, the files are read from there (a larger corpus written on the spot).
enum Golden {
    static func lines(_ name: String) throws -> [[String]] {
        let url: URL
        if let dir = ProcessInfo.processInfo.environment["VRPC_GOLDEN_DIR"], !dir.isEmpty {
            url = URL(fileURLWithPath: dir).appendingPathComponent(name)
        } else {
            guard let base = Bundle.module.url(forResource: "Resources", withExtension: nil) else {
                throw XCTSkip("no resources")
            }
            url = base.appendingPathComponent("golden").appendingPathComponent(name)
        }
        let text = try String(contentsOf: url, encoding: .utf8)
        return text.split(separator: "\n", omittingEmptySubsequences: true).map { line in
            line.split(separator: "\t", omittingEmptySubsequences: false).map(String.init)
        }
    }

    static func bytes(hex: String) -> [UInt8] {
        Hex.decode(Array(hex.utf8))!
    }

    static func text(base64: String) -> [UInt8] {
        [UInt8](Data(base64Encoded: base64)!)
    }
}

private struct Boom: Error, CustomStringConvertible {
    var description: String { "boom" }
}

final class GoldenEnvelopeTests: XCTestCase {
    private let anchor = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
    private let d = WireDialect.standard

    /// The envelope of each name, built as the Go generator builds it.
    private func envelope(_ name: String) -> OutboundEnvelope? {
        let list: (Value...) -> Value = { .list(ListValue($0)) }
        switch name {
        case "handshake-request":
            return .handshakeRequest(clientId: 712_398_211, token: anchor, auth: nil, d)
        case "handshake-request-no-token":
            return .handshakeRequest(clientId: 1, token: "", auth: nil, d)
        case "handshake-request-auth":
            return .handshakeRequest(clientId: 712_398_211, token: anchor, auth: "secret", d)
        case "handshake-request-auth-map":
            return .handshakeRequest(clientId: 42, token: "", auth: ["user": "ann", "key": .binary([1, 2, 3])], d)
        case "handshake-request-auth-null":
            return .handshakeRequest(clientId: 42, token: "", auth: .null, d)
        case "handshake-request-max-cid":
            return .handshakeRequest(clientId: Int64.max, token: anchor, auth: nil, d)
        case "handshake-response":
            return .handshakeResponse(token: "", d)
        case "handshake-response-token":
            return .handshakeResponse(token: "abc", d)
        case "request-reverse-no-args":
            return .request(.functionRequest, requestId: -1, function: "notify", arguments: nil)
        case "request-reverse-args":
            return .request(.functionRequest, requestId: -2, function: "notify", arguments: list("ping"))
        case "request-reverse-md":
            var e = OutboundEnvelope.request(.functionRequest, requestId: -3, function: "notify", arguments: list(1))
            e.metadata = MetadataCodec.encode(["traceparent": "00-t"])
            return e
        case "request-client":
            return .clientRequest(.functionRequest, requestId: 1, function: "greet", arguments: list("world"),
                                  timeoutMillis: 5000, metadata: nil)
        case "request-client-no-args":
            return .clientRequest(.functionRequest, requestId: 2, function: "ping", arguments: nil,
                                  timeoutMillis: 1000, metadata: nil)
        case "request-client-no-sla":
            return .clientRequest(.functionRequest, requestId: 3, function: "ping", arguments: .null,
                                  timeoutMillis: 0, metadata: nil)
        case "request-client-md":
            return .clientRequest(.functionRequest, requestId: 4, function: "md.echo", arguments: list(),
                                  timeoutMillis: 250, metadata: ["traceparent": "00-t", "extra": "x"])
        case "request-get-stream":
            return .clientRequest(.getStreamRequest, requestId: 5, function: "count", arguments: list(25),
                                  timeoutMillis: 1000, metadata: nil)
        case "request-put-stream":
            return .clientRequest(.putStreamRequest, requestId: 6, function: "upload", arguments: list("batch"),
                                  timeoutMillis: 1000, metadata: nil)
        case "request-chat":
            return .clientRequest(.chatRequest, requestId: 7, function: "chat.echo", arguments: list("room-1"),
                                  timeoutMillis: 1000, metadata: nil)
        case "request-reverse-get-stream":
            return .request(.getStreamRequest, requestId: -4, function: "tail", arguments: list(4))
        case "request-reverse-put-stream":
            return .request(.putStreamRequest, requestId: -5, function: "ingest", arguments: nil)
        case "request-reverse-chat":
            return .request(.chatRequest, requestId: -6, function: "talk", arguments: .null)
        case "result":
            return .functionResult(requestId: 1, result: "Hello, world!")
        case "result-nothing":
            return .functionResult(requestId: 2, result: nil)
        case "result-null":
            return .functionResult(requestId: 3, result: .null)
        case "result-map":
            return .functionResult(requestId: -1, result: ["sum": 55, "count": 10, "ratio": 0.5, "raw": .binary([0, 255])])
        case "error":
            return .functionError(requestId: 3, code: .notFound, message: "function not found no.such.fn")
        case "error-handshake":
            return .functionError(requestId: .long(d.dialect.handshakeRequestId), code: .unauthenticated,
                                  message: "authentication failed")
        case "error-handler-coded":
            return .handlerError(requestId: 4, where: "function fail",
                                 error: VRPCError(.resourceExhausted, "deliberate failure"))
        case "error-handler-plain":
            return .handlerError(requestId: 5, where: "function boom", error: Boom())
        case "stream-ready":
            return .streamReady(requestId: 5)
        case "stream-value":
            return .streamValue(requestId: 5, value: 1)
        case "stream-value-nothing":
            return .streamValue(requestId: 5, value: nil)
        case "stream-value-reverse":
            return .streamValue(requestId: -4, value: "t0")
        case "stream-end":
            return .streamEnd(requestId: 5, value: nil)
        case "stream-end-value":
            return .streamEnd(requestId: 5, value: "last")
        case "cancel":
            return .cancel(requestId: 5)
        case "stream-credit":
            return .streamCredit(requestId: 5, credit: 4096)
        case "stream-credit-reverse":
            return .streamCredit(requestId: -4, credit: 2048)
        default:
            return nil
        }
    }

    func testEnvelopesAreTheBytesGoWrites() throws {
        var checked = 0
        for line in try Golden.lines("frames.tsv") where line[0] == "envelope" {
            let name = line[1]
            guard let e = envelope(name) else {
                XCTFail("no Swift builder for the envelope \(name)")
                continue
            }
            let want = line[2]
            // The direct encoder.
            var direct = [UInt8]()
            e.encode(into: &direct, d)
            XCTAssertEqual(Hex.encode(direct), want, "\(name): direct encoding")
            // The map form, packed by value-swift.
            let map = e.mapValue(d)
            XCTAssertEqual(Hex.encode(Value.map(map).pack()), want, "\(name): map form")
            // The JSON codec.
            let json = String(decoding: Golden.text(base64: line[3]), as: UTF8.self)
            XCTAssertEqual(String(decoding: WireCodec.json.encode(e, d), as: UTF8.self), json, "\(name): JSON")
            // And the bytes read back as the map.
            let back = try Framing.decodePayload(Golden.bytes(hex: want), limits: .default)
            XCTAssertEqual(back, map, "\(name): read back")
            checked += 1
        }
        XCTAssertEqual(checked, 38)
    }

    func testFramesAndBatchesAreTheBytesGoWrites() throws {
        var checked = 0
        for line in try Golden.lines("frames.tsv") where line[0] == "frame" || line[0] == "batch" {
            var out = [UInt8]()
            for name in line[1].split(separator: ",") {
                Framing.appendFrame(envelope(String(name))!, to: &out, d)
            }
            XCTAssertEqual(Hex.encode(out), line[2], line[1])
            // Read back in pieces of every size.
            for piece in [1, 3, 7, out.count] {
                var decoder = FrameDecoder()
                var maps = [MapValue]()
                var at = 0
                while at < out.count {
                    let end = min(at + piece, out.count)
                    decoder.append(out[at..<end])
                    at = end
                    while let m = try decoder.next() {
                        maps.append(m)
                    }
                }
                XCTAssertEqual(maps.count, line[1].split(separator: ",").count)
                XCTAssertEqual(decoder.buffered, 0)
            }
            checked += 1
        }
        XCTAssertEqual(checked, 4)
    }

    func testCodesPrintAsGoPrintsThem() throws {
        let lines = try Golden.lines("codes.tsv")
        XCTAssertEqual(lines.count, 14)
        for line in lines {
            let code = VRPCError.Code(wire: Int64(line[0])!)
            XCTAssertEqual(code.name, line[1])
            XCTAssertEqual(VRPCError(code, "boom").description, String(decoding: Golden.text(base64: line[2]), as: UTF8.self))
        }
    }
}

final class GoldenHashChainTests: XCTestCase {
    func testChainsVerificationAndComparison() throws {
        var chains = 0, verifies = 0, sames = 0
        for line in try Golden.lines("hashchain.tsv") {
            switch line[0] {
            case "chain":
                let seed = Golden.bytes(hex: line[1])
                let n = Int(line[2])!
                let chain = HashChain(seed: seed, length: n)
                XCTAssertEqual(chain.anchor, line[3])
                let revealed = line[4].split(separator: ",").map(String.init)
                XCTAssertEqual(revealed.count, n)
                for link in revealed {
                    XCTAssertEqual(chain.nextLink(), link)
                }
                XCTAssertEqual(chain.nextLink(), "")
                XCTAssertEqual(chain.remaining, 0)
                chains += 1
            case "verify":
                let steps = HashChain.verifyStep(presented: line[1], lastVerified: line[2], window: Int(line[3])!)
                XCTAssertEqual(steps ?? 0, Int(line[4])!, "verify \(line[1]) \(line[2]) \(line[3])")
                verifies += 1
            case "same":
                XCTAssertEqual(HashChain.sameToken(line[1], line[2]), line[3] == "true", "same \(line[1]) \(line[2])")
                sames += 1
            default:
                XCTFail("unknown line \(line[0])")
            }
        }
        XCTAssertGreaterThan(chains, 0)
        XCTAssertGreaterThan(verifies, 0)
        XCTAssertGreaterThan(sames, 0)
    }

    func testSoftwareDigestsAgreeWithTheStandardVectors() {
        let vectors: [(String, String, String)] = [
            ("", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "da39a3ee5e6b4b0d3255bfef95601890afd80709"),
            ("abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "a9993e364706816aba3e25717850c26c9cd0d89d"),
            ("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
             "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
             "84983e441c3bd26ebaae4aa1f95129e5e54670f1"),
        ]
        for (text, sha256, sha1) in vectors {
            let data = Array(text.utf8)
            XCTAssertEqual(Hex.encode(SoftwareSHA256.hash(data)), sha256)
            XCTAssertEqual(Hex.encode(Digest.sha256(data)), sha256)
            XCTAssertEqual(Hex.encode(SoftwareSHA1.hash(data)), sha1)
            XCTAssertEqual(Hex.encode(Digest.sha1(data)), sha1)
        }
        // A million a's, across many blocks.
        let million = [UInt8](repeating: UInt8(ascii: "a"), count: 1_000_000)
        XCTAssertEqual(Hex.encode(SoftwareSHA256.hash(million)),
                       "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0")
        XCTAssertEqual(Hex.encode(SoftwareSHA1.hash(million)), "34aa973cd4c4daa4f61eeb2bdbad27316534016f")
        // Lengths around the padding boundary agree with the system's.
        for n in 50...130 {
            let data = (0..<n).map { UInt8(truncatingIfNeeded: $0 &* 31 &+ 7) }
            XCTAssertEqual(SoftwareSHA256.hash(data), Digest.sha256(data), "length \(n)")
            XCTAssertEqual(SoftwareSHA1.hash(data), Digest.sha1(data), "length \(n)")
        }
    }
}

final class GoldenVerifyTests: XCTestCase {
    private func kind(_ s: Substring) -> Value.Kind {
        Value.Kind(rawValue: String(s))!
    }

    private func required(_ s: Substring) -> Bool {
        s == "req"
    }

    private func typeDef(_ spec: String) -> TypeDef {
        if spec == "any" {
            return .any
        }
        if spec == "void" {
            return .void
        }
        let (form, rest) = spec.split(separator: ":", maxSplits: 1, omittingEmptySubsequences: false).pair
        switch form {
        case "arg":
            let p = rest.split(separator: ":")
            return .arg(kind(p[0]), required: required(p[1]))
        case "list":
            return .list(rest.split(separator: ",").map { item in
                let p = item.split(separator: ":")
                return ArgDef(kind(p[0]), required: required(p[1]))
            })
        case "map":
            return .map(rest.split(separator: ",").map { item in
                let (name, def) = item.split(separator: "=", maxSplits: 1).pair
                let p = def.split(separator: ":")
                return ParamDef(String(name), kind(p[0]), required: required(p[1]))
            })
        default:
            fatalError("unknown spec \(spec)")
        }
    }

    func testVerifyAgreesWithGo() throws {
        let lines = try Golden.lines("verify.tsv")
        XCTAssertEqual(lines.count, 540)
        for line in lines {
            let def = typeDef(line[0])
            let value: Value? = line[1] == "nil" ? nil : try Value.unpack(Golden.bytes(hex: line[1]))
            XCTAssertEqual(def.verify(value), line[2] == "true", "\(line[0]) \(line[1])")
        }
    }
}

final class GoldenJSONTests: XCTestCase {
    func testJSONCodecReadsWhatGoReads() throws {
        var values = 0, errors = 0
        for line in try Golden.lines("json.tsv") {
            let text = Golden.text(base64: line[0])
            let shown = String(decoding: text.prefix(80), as: UTF8.self)
            if line[1] == "error" {
                XCTAssertThrowsError(try WireJSON.parse(text, limits: .default), "should not read: \(shown)")
                errors += 1
            } else {
                do {
                    let v = try WireJSON.parse(text, limits: .default)
                    XCTAssertEqual(v.hex, line[1], "read as: \(shown)")
                } catch {
                    XCTFail("\(shown): \(error)")
                }
                values += 1
            }
        }
        XCTAssertGreaterThan(values, 300)
        XCTAssertGreaterThan(errors, 50)
    }
}

private extension Array where Element == Substring {
    var pair: (Substring, Substring) {
        (self[0], count > 1 ? self[1] : "")
    }
}
