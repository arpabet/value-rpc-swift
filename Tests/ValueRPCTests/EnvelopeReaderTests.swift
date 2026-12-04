//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The fast reader of envelopes (`EnvelopeReader`) against the general path
/// (`Value.unpack` and a `MapValue`): for the same bytes, the same envelope,
/// or the bytes are left to the general path.
final class EnvelopeReaderTests: XCTestCase {
    private let d = WireDialect.standard

    /// A generator of the same numbers on every run (SplitMix64).
    struct Seeded: RandomNumberGenerator {
        var state: UInt64

        mutating func next() -> UInt64 {
            state &+= 0x9e37_79b9_7f4a_7c15
            var z = state
            z = (z ^ (z >> 30)) &* 0xbf58_476d_1ce4_e5b9
            z = (z ^ (z >> 27)) &* 0x94d0_49bb_1331_11eb
            return z ^ (z >> 31)
        }
    }

    /// Reads `bytes` both ways. When the fast reader takes them, the general
    /// path must too, with the same fields, texts and map. True when the
    /// fast reader took them.
    @discardableResult
    private func check(_ bytes: [UInt8], _ d: WireDialect = .standard, limits: Limits = .default,
                       file: StaticString = #filePath, line: UInt = #line) -> Bool {
        let fast = bytes.withUnsafeBufferPointer { EnvelopeReader.fields($0, d, limits) }
        let general = try? Framing.decodePayload(bytes, limits: limits)
        // What the connections use: the fast reader or the general path.
        let decoded = try? EnvelopeReader.decode(bytes, d, limits: limits)
        XCTAssertEqual(decoded == nil, general == nil, "decode and the general path disagree on \(Hex.encode(bytes))",
                       file: file, line: line)
        guard let fast else {
            return false
        }
        guard let general else {
            XCTFail("the fast reader took bytes the general path refuses: \(Hex.encode(bytes))", file: file, line: line)
            return true
        }
        let a = Envelope(fast, d)
        let b = Envelope(general, d)
        for f in EnvelopeField.allCases {
            XCTAssertEqual(a.raw(f).map { $0.pack() }, b.raw(f).map { $0.pack() }, "\(f) of \(Hex.encode(bytes))",
                           file: file, line: line)
            XCTAssertEqual(a.text(f), b.text(f), "text of \(f) of \(Hex.encode(bytes))", file: file, line: line)
        }
        XCTAssertEqual(Value.map(a.map).pack(), Value.map(b.map).pack(), "map of \(Hex.encode(bytes))",
                       file: file, line: line)
        return true
    }

    private func pack(_ entries: [(String, Value)]) -> [UInt8] {
        Value.map(MapValue(entries: entries)).pack()
    }

    /// A random value, `depth` levels deep at most.
    private func randomValue(_ g: inout Seeded, depth: Int) -> Value {
        let kinds = depth > 0 ? 12 : 10
        switch Int.random(in: 0..<kinds, using: &g) {
        case 0:
            return .null
        case 1:
            return .bool(Bool.random(using: &g))
        case 2:
            return .number(.long(Int64.random(in: -40...200, using: &g)))
        case 3:
            let edges: [Int64] = [0, 127, 128, -32, -33, 255, 256, 65535, 65536, Int64(Int32.max), Int64(Int32.min),
                                  Int64(UInt32.max), Int64.max, Int64.min]
            return .number(.long(edges.randomElement(using: &g)!))
        case 4:
            return .number(.long(Int64(bitPattern: g.next())))
        case 5:
            return .number(.double(Double(Int64.random(in: -1_000_000...1_000_000, using: &g)) / 7))
        case 6:
            return .number(Number(UInt64.random(in: UInt64(Int64.max)...UInt64.max, using: &g)))
        case 7:
            let lengths = [0, 1, 5, 31, 32, 40, 255, 256, 300]
            let n = lengths.randomElement(using: &g)!
            let alphabet = Array("abcxyz012 é€😀\"\\\n")
            return .string(StringValue(String((0..<n).map { _ in alphabet.randomElement(using: &g)! })))
        case 8:
            return .binary((0..<Int.random(in: 0...40, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) })
        case 9:
            return .string(StringValue("base64,AAEC"))
        case 10:
            return .list(ListValue((0..<Int.random(in: 0...4, using: &g)).map { _ in randomValue(&g, depth: depth - 1) }))
        default:
            var entries: [(String, Value)] = []
            for i in 0..<Int.random(in: 0...4, using: &g) {
                entries.append(("k\(i)", randomValue(&g, depth: depth - 1)))
            }
            return .map(MapValue(entries: entries))
        }
    }

    /// A map of some of the dialect's fields, with values of any kind.
    private func randomEnvelope(_ g: inout Seeded) -> [UInt8] {
        var entries: [(String, Value)] = []
        for f in EnvelopeField.allCases.shuffled(using: &g).prefix(Int.random(in: 1...16, using: &g)) {
            entries.append((d.name(f), randomValue(&g, depth: 3)))
        }
        return pack(entries)
    }

    func testTheEnvelopesGoWrites() throws {
        var checked = 0
        for line in try Golden.lines("frames.tsv") where line[0] == "envelope" {
            XCTAssertTrue(check(Golden.bytes(hex: line[2])), "\(line[1]) was left to the general path")
            checked += 1
        }
        XCTAssertEqual(checked, 38)
    }

    func testRandomEnvelopes() {
        var g = Seeded(state: 1)
        for _ in 0..<3000 {
            let bytes = randomEnvelope(&g)
            XCTAssertTrue(check(bytes), "left to the general path: \(Hex.encode(bytes))")
        }
    }

    func testMutatedBytes() {
        var g = Seeded(state: 2)
        var fast = 0
        for _ in 0..<4000 {
            var bytes = randomEnvelope(&g)
            for _ in 0..<Int.random(in: 1...3, using: &g) {
                guard !bytes.isEmpty else {
                    break
                }
                let at = Int.random(in: 0..<bytes.count, using: &g)
                switch Int.random(in: 0..<4, using: &g) {
                case 0:
                    bytes[at] = UInt8.random(in: 0...255, using: &g)
                case 1:
                    bytes.removeSubrange(at...)
                case 2:
                    bytes.insert(UInt8.random(in: 0...255, using: &g), at: at)
                default:
                    bytes[at] ^= 1 << UInt8.random(in: 0...7, using: &g)
                }
            }
            if check(bytes) {
                fast += 1
            }
        }
        // Many mutations leave a readable envelope, which both read alike.
        XCTAssertGreaterThan(fast, 500)
    }

    func testKeysInAnyOrder() {
        // Canonical order is by the bytes of the names; the other way round.
        let entries: [(String, Value)] = [("val", 5), ("t", 9), ("rid", 3), ("cr", 7)]
        var bytes: [UInt8] = [0x84]
        for (k, v) in entries {
            Value.string(StringValue(k)).pack(into: &bytes)
            v.pack(into: &bytes)
        }
        XCTAssertTrue(check(bytes))
        // A short key in a longer header than it needs.
        bytes = [0x81, 0xd9, 0x03] + Array("rid".utf8) + [0x07]
        XCTAssertTrue(check(bytes))
    }

    func testWhatGoesToTheGeneralPath() throws {
        // A key that is not a field, a field twice, an empty map: the general
        // path reads them.
        XCTAssertFalse(check(pack([("t", 9), ("rid", 1), ("x", "extra")])))
        var twice: [UInt8] = [0x83]
        for (k, v) in [("rid", Value.number(.long(1))), ("t", 9), ("rid", 2)] {
            Value.string(StringValue(k)).pack(into: &twice)
            v.pack(into: &twice)
        }
        XCTAssertFalse(check(twice))
        XCTAssertEqual(try EnvelopeReader.decode(twice, d, limits: .default).requestId, 1,
                       "the general path answers the first of two")
        XCTAssertFalse(check([0x80]))
        // A key that is a number: a list index makes a list of the map, which
        // is no envelope.
        let indexed: [UInt8] = [0x82, 0x00, 0x09, 0x01, 0x03]
        XCTAssertFalse(check(indexed))
        XCTAssertThrowsError(try EnvelopeReader.decode(indexed, d, limits: .default)) { error in
            XCTAssertEqual("\(error)", "expected msgpack map")
        }
        // Not a map, nothing at all, cut short.
        for bytes: [UInt8] in [[0x93, 1, 2, 3], [], [0x82, 0xa1, 0x74], [0xde, 0x00]] {
            XCTAssertFalse(check(bytes))
            XCTAssertThrowsError(try EnvelopeReader.decode(bytes, d, limits: .default))
        }
    }

    func testTrailingBytesAndBigNumbers() {
        var bytes = pack([("t", 9), ("rid", 3), ("val", .number(Number(UInt64.max)))])
        XCTAssertTrue(check(bytes))
        bytes += [0xc1, 0xff, 0x00]
        XCTAssertTrue(check(bytes), "bytes after the map are not looked at")
    }

    func testLimits() {
        let deep = pack([("t", 2), ("rid", 1), ("args", [[[1]]])])
        for depth in [1, 2, 3, 4, 5] {
            let limits = Limits(maxDepth: depth)
            let fast = check(deep, limits: limits)
            XCTAssertEqual(fast, depth >= 4, "depth \(depth)")
        }
        let three = pack([("t", 9), ("rid", 3), ("val", "abcdef")])
        XCTAssertFalse(check(three, limits: Limits(maxCollectionLength: 2)))
        XCTAssertFalse(check(three, limits: Limits(maxByteLength: 4)))
        XCTAssertTrue(check(three, limits: Limits(maxByteLength: 6)))
        XCTAssertTrue(check(three, limits: .none))
    }

    func testADialectThatNamesTwoFieldsAlike() throws {
        var dialect = Dialect()
        dialect.requestIdField = "t"
        let w = WireDialect(dialect)
        XCTAssertFalse(w.fastReadable)
        let env = try EnvelopeReader.decode(pack([("t", 9)]), w, limits: .default)
        XCTAssertEqual(env.typeNumber, 9)
        XCTAssertEqual(env.requestId, 9)
        // Another dialect's names, read by its own reader.
        var other = Dialect()
        other.messageTypeField = "type"
        other.requestIdField = "id"
        let o = WireDialect(other)
        XCTAssertTrue(o.fastReadable)
        XCTAssertTrue(check(pack([("type", 9), ("id", 4), ("val", "x")]), o))
        XCTAssertFalse(check(pack([("t", 9), ("rid", 4)]), o), "the standard names are no fields of it")
    }

    func testSkipFindsTheEndOfEveryValue() {
        var g = Seeded(state: 3)
        for _ in 0..<3000 {
            let v = randomValue(&g, depth: 4)
            let packed = v.pack()
            let bytes = packed + [0xc0, 0x01]
            let end = bytes.withUnsafeBufferPointer { EnvelopeReader.skip($0, from: 0) }
            XCTAssertEqual(end, packed.count, "\(v)")
            // Cut short, it is no value.
            if packed.count > 1 {
                let cut = Array(packed.dropLast())
                XCTAssertNil(cut.withUnsafeBufferPointer { EnvelopeReader.skip($0, from: 0) }, "\(v)")
            }
        }
    }
}
