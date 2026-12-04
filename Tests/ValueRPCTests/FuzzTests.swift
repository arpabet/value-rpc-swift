//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#endif
import ArpabetValue
import Dispatch
import Foundation
@testable import ValueRPC
import XCTest

/// Hostile bytes, as Go's `valuerpc/fuzz_test.go` feeds them (FuzzReadMessage,
/// FuzzUnpack), and further: through the frame reader with both envelope
/// readers, the JSON codec, and at a live server over TCP and WebSocket and a
/// live client. What is under test is that nothing traps, that the two
/// envelope readers agree, and that a server and a client keep serving.
///
/// The cases come from a seeded generator, the same on every run;
/// `VRPC_FUZZ_SCALE=n` runs n times as many (and other seeds) before a
/// release.
final class FuzzTests: XCTestCase {
    typealias Seeded = EnvelopeReaderTests.Seeded

    static let scale = max(1, Int(ProcessInfo.processInfo.environment["VRPC_FUZZ_SCALE"] ?? "") ?? 1)

    private let d = WireDialect.standard

    // MARK: - Generators

    static func randomString(_ g: inout Seeded) -> String {
        let alphabet = Array("ab z09_.-é€😀\"\\\n\u{0}")
        let n = [0, 1, 3, 8, 31, 32, 70].randomElement(using: &g)!
        return String((0..<n).map { _ in alphabet.randomElement(using: &g)! })
    }

    static func randomValue(_ g: inout Seeded, depth: Int) -> Value {
        switch Int.random(in: 0..<(depth > 0 ? 11 : 9), using: &g) {
        case 0:
            return .null
        case 1:
            return .bool(Bool.random(using: &g))
        case 2:
            return .number(.long(Int64.random(in: -40...300, using: &g)))
        case 3:
            return .number(.long(Int64(bitPattern: g.next())))
        case 4:
            return .number(Number(UInt64.random(in: UInt64(Int64.max)...UInt64.max, using: &g)))
        case 5:
            let d = [0, -0.0, 1.5, .infinity, -.infinity, .nan, 1e300, -1e-300, 0.1].randomElement(using: &g)!
            return .number(.double(d))
        case 6:
            return .string(StringValue(randomString(&g)))
        case 7:
            return .binary((0..<Int.random(in: 0...24, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) })
        case 8:
            return .string(StringValue("base64,AAEC"))
        case 9:
            return .list(ListValue((0..<Int.random(in: 0...4, using: &g)).map { _ in randomValue(&g, depth: depth - 1) }))
        default:
            var entries: [(String, Value)] = []
            for _ in 0..<Int.random(in: 0...4, using: &g) {
                entries.append((randomString(&g), randomValue(&g, depth: depth - 1)))
            }
            return .map(MapValue(entries: entries))
        }
    }

    /// A value for a field: mostly of the kind the field has, at times anything.
    static func fieldValue(_ f: EnvelopeField, _ g: inout Seeded) -> Value {
        if Int.random(in: 0..<5, using: &g) == 0 {
            return randomValue(&g, depth: 2)
        }
        switch f {
        case .messageType:
            return .number(.long(Int64.random(in: -2...20, using: &g)))
        case .requestId, .clientId:
            let ids: [Int64] = [0, 1, 2, 3, -1, -2, Int64.max, Int64.min, Int64.random(in: -5...5, using: &g)]
            return .number(.long(ids.randomElement(using: &g)!))
        case .timeout, .credit, .code, .version:
            let ns: [Int64] = [0, 1, -1, 100, 2048, 4096, Int64.max, Int64.min, Int64.random(in: -9...9, using: &g)]
            return .number(.long(ns.randomElement(using: &g)!))
        case .magic:
            return .bool(Bool.random(using: &g))
        case .functionName:
            return .string(StringValue(["echo", "count", "sum", "chat", "nope", "", randomString(&g)].randomElement(using: &g)!))
        case .sessionToken, .error:
            return .string(StringValue(randomString(&g)))
        case .metadata:
            return .map(MapValue(entries: [(randomString(&g), .string(StringValue(randomString(&g))))]))
        case .auth, .arguments, .result, .value:
            return randomValue(&g, depth: 3)
        }
    }

    /// The MessagePack of an envelope of the standard dialect's fields, at
    /// times with a key of another name.
    static func randomEnvelope(_ g: inout Seeded) -> [UInt8] {
        var entries: [(String, Value)] = []
        for f in EnvelopeField.allCases.shuffled(using: &g).prefix(Int.random(in: 1...6, using: &g)) {
            entries.append((WireDialect.standard.name(f), fieldValue(f, &g)))
        }
        if Int.random(in: 0..<8, using: &g) == 0 {
            entries.append((randomString(&g), randomValue(&g, depth: 1)))
        }
        return Value.map(MapValue(entries: entries)).pack()
    }

    static func mutate(_ input: [UInt8], _ g: inout Seeded) -> [UInt8] {
        var bytes = input
        for _ in 0..<Int.random(in: 1...4, using: &g) {
            guard !bytes.isEmpty else {
                bytes.append(UInt8.random(in: 0...255, using: &g))
                continue
            }
            let at = Int.random(in: 0..<bytes.count, using: &g)
            switch Int.random(in: 0..<6, using: &g) {
            case 0:
                bytes[at] = UInt8.random(in: 0...255, using: &g)
            case 1:
                bytes[at] ^= 1 << UInt8.random(in: 0...7, using: &g)
            case 2:
                bytes.insert(UInt8.random(in: 0...255, using: &g), at: at)
            case 3:
                bytes.remove(at: at)
            case 4:
                bytes.removeSubrange(at...)
            default:
                // A byte that MessagePack gives meaning to.
                bytes[at] = [0xc0, 0xc1, 0xcf, 0xd3, 0xdc, 0xdd, 0xde, 0xdf, 0xdb, 0xc6, 0x80, 0x90, 0xff, 0x7f]
                    .randomElement(using: &g)!
            }
        }
        return bytes
    }

    static func frame(_ payload: [UInt8]) -> [UInt8] {
        let n = UInt32(truncatingIfNeeded: payload.count)
        return [UInt8(n >> 24), UInt8(truncatingIfNeeded: n >> 16), UInt8(truncatingIfNeeded: n >> 8),
                UInt8(truncatingIfNeeded: n)] + payload
    }

    static func frame(_ envelope: OutboundEnvelope) -> [UInt8] {
        var out: [UInt8] = []
        Framing.appendFrame(envelope, to: &out, .standard)
        return out
    }

    /// A stream of frames as a hostile peer may send it.
    static func hostileFrames(_ g: inout Seeded) -> [UInt8] {
        var out: [UInt8] = []
        for _ in 0..<Int.random(in: 1...6, using: &g) {
            switch Int.random(in: 0..<5, using: &g) {
            case 0:
                out += frame(randomEnvelope(&g))
            case 1:
                out += frame(mutate(randomEnvelope(&g), &g))
            case 2:
                out += mutate(frame(randomEnvelope(&g)), &g)
            case 3:
                out += (0..<Int.random(in: 0...40, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) }
            default:
                let rid = Int64.random(in: 1...4, using: &g)
                out += frame(.clientRequest([.functionRequest, .getStreamRequest, .putStreamRequest, .chatRequest]
                                                .randomElement(using: &g)!,
                                            requestId: rid, function: ["echo", "count", "sum", "chat"].randomElement(using: &g)!,
                                            arguments: randomValue(&g, depth: 2), timeoutMillis: 2000, metadata: nil))
                out += frame(.streamCredit(requestId: .long(rid), credit: Int64.random(in: -5...5000, using: &g)))
                out += frame(.streamValue(requestId: .long(rid), value: randomValue(&g, depth: 1)))
                if Bool.random(using: &g) {
                    out += frame(.cancel(requestId: .long(rid)))
                }
            }
        }
        return out
    }

    // MARK: - Decoders

    /// Go: FuzzReadMessage. Reads all the frames of `data`, fed in chunks of
    /// random sizes, with the fast and the general reader: the same frames,
    /// then the same end.
    private func readFrames(_ data: [UInt8], _ g: inout Seeded) {
        var fast = FrameDecoder(maxFrameSize: 1 << 16)
        var general = FrameDecoder(maxFrameSize: 1 << 16)
        var fastFrames: [Envelope] = []
        var generalFrames: [MapValue] = []
        var fastFailed = false
        var generalFailed = false
        var offset = 0
        repeat {
            let n = min(data.count - offset, Bool.random(using: &g) ? Int.random(in: 1...8, using: &g) : data.count)
            fast.append(data[offset..<(offset + n)])
            general.append(data[offset..<(offset + n)])
            offset += n
            while !fastFailed && fastFrames.count < 64 {
                do {
                    guard let e = try fast.nextEnvelope(d) else {
                        break
                    }
                    fastFrames.append(e)
                } catch {
                    fastFailed = true
                }
            }
            while !generalFailed && generalFrames.count < 64 {
                do {
                    guard let m = try general.next() else {
                        break
                    }
                    generalFrames.append(m)
                } catch {
                    generalFailed = true
                }
            }
        } while offset < data.count
        XCTAssertEqual(fastFailed, generalFailed, "\(Hex.encode(data))")
        XCTAssertEqual(fastFrames.count, generalFrames.count, "\(Hex.encode(data))")
        for (e, m) in zip(fastFrames, generalFrames) {
            XCTAssertEqual(Value.map(e.map).pack(), Value.map(m).pack(), "\(Hex.encode(data))")
        }
    }

    func testReadMessage() {
        var g = Seeded(state: 0xF0 &+ UInt64(FuzzTests.scale))
        let valid = FuzzTests.frame(Value.map(MapValue(entries: [("t", 2), ("rid", 1), ("fn", "ping")])).pack())
        let seeds: [[UInt8]] = [
            valid, [0, 0, 0, 0], [0, 0, 0, 5, 1, 2], [0xff, 0xff, 0xff, 0xff], FuzzTests.frame([0xc1]),
            FuzzTests.frame([0x81, 0xc0, 0xc0]), FuzzTests.frame(Value(7).pack()), [],
            // A length past the reader's bound, a map that claims more than is there.
            [0x00, 0x01, 0x00, 0x01] + [UInt8](repeating: 0x80, count: 10), FuzzTests.frame([0xdf, 0xff, 0xff, 0xff, 0xff]),
        ]
        for seed in seeds {
            readFrames(seed, &g)
        }
        for _ in 0..<(3000 * FuzzTests.scale) {
            var data = Int.random(in: 0..<4, using: &g) == 0
                ? seeds.randomElement(using: &g)! : FuzzTests.hostileFrames(&g)
            if Bool.random(using: &g) {
                data = FuzzTests.mutate(data, &g)
            }
            readFrames(data, &g)
        }
    }

    /// Go: FuzzUnpack, and the envelope reader over the same payloads: they
    /// fail or not alike.
    func testUnpack() {
        var g = Seeded(state: 0xF1 &+ UInt64(FuzzTests.scale))
        for i in 0..<(6000 * FuzzTests.scale) {
            let payload: [UInt8]
            switch i % 3 {
            case 0:
                payload = (0..<Int.random(in: 0...48, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) }
            case 1:
                payload = FuzzTests.mutate(FuzzTests.randomEnvelope(&g), &g)
            default:
                payload = FuzzTests.mutate(FuzzTests.randomValue(&g, depth: 3).pack(), &g)
            }
            let general = Result { try Framing.decodePayload(payload, limits: .default) }
            let envelope = Result { try EnvelopeReader.decode(payload, d, limits: .default) }
            XCTAssertEqual(general.isSuccess, envelope.isSuccess, Hex.encode(payload))
        }
    }

    /// The JSON codec on texts that are not quite JSON, or not quite
    /// envelopes: an error or an envelope, never a trap.
    func testJSONCodec() throws {
        var g = Seeded(state: 0xF2 &+ UInt64(FuzzTests.scale))
        var texts: [[UInt8]] = []
        for line in try Golden.lines("frames.tsv") where line[0] == "envelope" && line.count > 3 {
            if let data = Data(base64Encoded: line[3]) {
                texts.append(Array(data))
            }
        }
        XCTAssertFalse(texts.isEmpty)
        texts += [Array("{\"t\":1e999}".utf8), Array("{\"t\":-0,\"rid\":18446744073709551616}".utf8),
                  Array("{\"t\":\"\\ud800\"}".utf8), Array("[".utf8), Array("{\"a\":".utf8), Array("\"\\u12".utf8),
                  Array(repeating: UInt8(ascii: "["), count: 300), Array("{\"val\":\"base64,!!!\"}".utf8)]
        let tokens = Array("{}[]\",:\\0123456789.eE+-tnfu ".utf8)
        for i in 0..<(4000 * FuzzTests.scale) {
            var text = texts[i % texts.count]
            for _ in 0..<Int.random(in: 1...3, using: &g) where !text.isEmpty {
                let at = Int.random(in: 0..<text.count, using: &g)
                switch Int.random(in: 0..<3, using: &g) {
                case 0:
                    text[at] = tokens.randomElement(using: &g)!
                case 1:
                    text.insert(tokens.randomElement(using: &g)!, at: at)
                default:
                    text.remove(at: at)
                }
            }
            let map = Result { try WireCodec.json.decode(text, limits: .default) }
            let envelope = Result { try WireCodec.json.decodeEnvelope(text, d, limits: .default) }
            XCTAssertEqual(map.isSuccess, envelope.isSuccess, String(decoding: text, as: UTF8.self))
        }
    }

    // MARK: - Live ends

    private func makeServer() throws -> VRPCServer {
        let server = VRPCServer()
        try server.addFunction("echo") { _, args in args }
        try server.addOutgoingStream("count") { _, args, out in
            let n = min(2000, max(0, args.list?.value(at: 0).number?.int64Value ?? 3))
            for i in 0..<n {
                try await out.send(.number(.long(i)))
            }
        }
        try server.addIncomingStream("sum") { _, _, input in
            for try await _ in input {}
        }
        try server.addChat("chat") { _, _, input, out in
            for try await v in input {
                try await out.send(v)
            }
        }
        return server
    }

    private func healthy(_ address: String, file: StaticString = #filePath, line: UInt = #line) async throws {
        var options = ClientOptions()
        options.timeout = 5
        let c = try VRPCClient(address: address, options: options)
        defer { c.close() }
        let v = try await c.call("echo", ["still", "here"])
        XCTAssertEqual(v, ["still", "here"], file: file, line: line)
        let stream = try await c.getStream("count", [5])
        var n = 0
        for try await _ in stream {
            n += 1
        }
        XCTAssertEqual(n, 5, file: file, line: line)
    }

    /// A server over TCP keeps serving while connections send it hostile
    /// bytes: none, a handshake and then anything, or anything at all.
    func testServerUnderHostileBytes() async throws {
        let server = try makeServer()
        defer { server.closeNow() }
        let address = try server.listen("127.0.0.1:0")
        let port = UInt16(address.split(separator: ":").last!)!
        try await healthy(address)
        var g = Seeded(state: 0xF3 &+ UInt64(FuzzTests.scale))
        let handshake = FuzzTests.frame(.handshakeRequest(clientId: 77, token: "", auth: nil, d))
        for i in 0..<(150 * FuzzTests.scale) {
            let s = try WebSocketTests.RawSocket(port: port)
            switch i % 4 {
            case 0:
                s.send((0..<Int.random(in: 1...200, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) })
            case 1:
                s.send(FuzzTests.hostileFrames(&g))
            case 2:
                var hs = FuzzTests.frame(.handshakeRequest(clientId: Int64.random(in: 1...Int64.max, using: &g),
                                                           token: FuzzTests.randomString(&g), auth: nil, d))
                hs = Bool.random(using: &g) ? FuzzTests.mutate(hs, &g) : hs
                s.send(hs + FuzzTests.hostileFrames(&g))
            default:
                s.send(handshake + FuzzTests.hostileFrames(&g) + FuzzTests.hostileFrames(&g))
            }
            if i % 25 == 0 {
                try await healthy(address)
            }
        }
        try await healthy(address)
    }

    /// The WebSocket server under hostile upgrades and frames.
    func testWebSocketServerUnderHostileFrames() async throws {
        let server = try makeServer()
        defer { server.closeNow() }
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        let port = WebSocketTests.port(address)
        try await healthy(address)
        var g = Seeded(state: 0xF4 &+ UInt64(FuzzTests.scale))
        let upgrade = Array(WebSocketTests.upgradeRequest(port).utf8)
        for i in 0..<(150 * FuzzTests.scale) {
            let s = try WebSocketTests.RawSocket(port: port)
            switch i % 4 {
            case 0:
                // A request that is not quite an upgrade.
                s.send(FuzzTests.mutate(upgrade, &g))
            case 1:
                s.send(upgrade + (0..<Int.random(in: 1...80, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) })
            case 2:
                var frames: [UInt8] = []
                for _ in 0..<Int.random(in: 1...5, using: &g) {
                    let opcode = [0x0, 0x1, 0x2, 0x8, 0x9, 0xA, 0x3, 0xB].randomElement(using: &g)! as UInt8
                    frames += WebSocketTests.clientFrame(opcode, FuzzTests.hostileFrames(&g), fin: Bool.random(using: &g))
                }
                s.send(upgrade + (Bool.random(using: &g) ? FuzzTests.mutate(frames, &g) : frames))
            default:
                let handshake = WebSocketTests.clientFrame(WebSocketFrame.binary,
                                                           FuzzTests.randomEnvelope(&g))
                let payload = Value.map(MapValue(entries: [("t", 0), ("rid", 0), ("magic", true), ("cid", 5)])).pack()
                s.send(upgrade + WebSocketTests.clientFrame(WebSocketFrame.binary, payload) + handshake
                    + WebSocketTests.clientFrame(WebSocketFrame.binary, FuzzTests.mutate(FuzzTests.randomEnvelope(&g), &g)))
            }
            if i % 25 == 0 {
                try await healthy(address)
            }
        }
        try await healthy(address)
    }

    /// A TCP listener of the test's own that answers the next connection with
    /// `reply`, then closes it.
    private final class HostileServer: @unchecked Sendable {
        let fd: Int32
        let port: UInt16

        init() throws {
            fd = socket(AF_INET, Sys.stream, 0)
            var addr = sockaddr_in()
            addr.sin_family = sa_family_t(AF_INET)
            addr.sin_addr.s_addr = inet_addr("127.0.0.1")
            #if canImport(Darwin)
            addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
            #endif
            var size = socklen_t(MemoryLayout<sockaddr_in>.size)
            let fd = self.fd
            let ok = withUnsafeMutablePointer(to: &addr) { p in
                p.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
                    socketBind(fd, sa, size) == 0 && listen(fd, 8) == 0 && getsockname(fd, sa, &size) == 0
                }
            }
            guard ok else {
                Sys.closeFD(fd)
                throw SocketError("listen")
            }
            port = UInt16(bigEndian: addr.sin_port)
        }

        deinit {
            Sys.closeFD(fd)
        }

        /// Accepts one connection within a second, reads what came, writes
        /// `reply` and closes.
        func answer(_ reply: [UInt8]) async {
            let fd = self.fd
            await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
                DispatchQueue.global().async {
                    defer { c.resume() }
                    var p = pollfd(fd: fd, events: Int16(POLLIN), revents: 0)
                    guard poll(&p, 1, 1000) == 1 else {
                        return
                    }
                    let conn = accept(fd, nil, nil)
                    guard conn >= 0 else {
                        return
                    }
                    defer { Sys.closeFD(conn) }
                    #if canImport(Darwin)
                    var one: Int32 = 1
                    setsockopt(conn, SOL_SOCKET, SO_NOSIGPIPE, &one, socklen_t(MemoryLayout<Int32>.size))
                    #endif
                    var q = pollfd(fd: conn, events: Int16(POLLIN), revents: 0)
                    var scratch = [UInt8](repeating: 0, count: 4096)
                    if poll(&q, 1, 200) == 1 {
                        _ = scratch.withUnsafeMutableBytes { read(conn, $0.baseAddress, $0.count) }
                    }
                    var off = 0
                    while off < reply.count {
                        let n = reply[off...].withUnsafeBytes { socketWrite(conn, $0) }
                        if n <= 0 {
                            break
                        }
                        off += n
                    }
                    // Let the client read it before the end comes.
                    if poll(&q, 1, 20) == 1 {
                        _ = scratch.withUnsafeMutableBytes { read(conn, $0.baseAddress, $0.count) }
                    }
                }
            }
        }
    }

    /// A client whose server answers with hostile bytes fails its call, or
    /// gets an answer, and never traps.
    func testClientUnderHostileServer() async throws {
        var g = Seeded(state: 0xF5 &+ UInt64(FuzzTests.scale))
        let ack = FuzzTests.frame(.handshakeResponse(token: "", d))
        for i in 0..<(60 * FuzzTests.scale) {
            let server = try HostileServer()
            var reply: [UInt8]
            switch i % 4 {
            case 0:
                reply = (0..<Int.random(in: 1...120, using: &g)).map { _ in UInt8.random(in: 0...255, using: &g) }
            case 1:
                reply = FuzzTests.mutate(ack, &g) + FuzzTests.hostileFrames(&g)
            case 2:
                reply = ack + FuzzTests.hostileFrames(&g)
            default:
                // Answers for request 1 of every kind, with fields of any kind.
                reply = ack
                for _ in 0..<Int.random(in: 1...4, using: &g) {
                    var entries: [(String, Value)] = [("t", .number(.long(Int64.random(in: 2...14, using: &g)))), ("rid", 1)]
                    for f in [EnvelopeField.result, .value, .error, .code, .credit].shuffled(using: &g)
                        .prefix(Int.random(in: 0...3, using: &g)) {
                        entries.append((d.name(f), FuzzTests.fieldValue(f, &g)))
                    }
                    reply += FuzzTests.frame(Value.map(MapValue(entries: entries)).pack())
                }
            }
            var options = ClientOptions()
            options.timeout = 0.3
            options.dialTimeout = 1
            let client = try VRPCClient(address: "127.0.0.1:\(server.port)", options: options)
            let bytes = reply
            async let served: Void = server.answer(bytes)
            if i % 2 == 0 {
                _ = try? await client.call("echo", ["x"])
            } else if let stream = try? await client.getStream("count", [3]) {
                while (try? await stream.next()) != nil {}
            }
            await served
            client.close()
        }
    }
}

private extension Result where Failure == Error {
    init(_ body: () throws -> Success) {
        do {
            self = .success(try body())
        } catch {
            self = .failure(error)
        }
    }

    var isSuccess: Bool {
        if case .success = self {
            return true
        }
        return false
    }
}
