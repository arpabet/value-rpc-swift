//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The typed API: `VRPCCodec` and the typed overloads of `Peer` and
/// `Registrar`. Go's valuerpc/codec.go, valueclient/typed.go,
/// valueserver/typed.go and valueclient/typed_example_test.go (value-rpc
/// v1.7.2). Over `mem://`, but for the bytes a client writes, which a pipe
/// records.
final class TypedTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    // MARK: - A domain with codecs of its own (Go's typed_example_test.go)

    struct GetUserReq: Equatable {
        var id: Int64
    }

    struct User: Equatable {
        var id: Int64
        var name: String
        var email: String
    }

    /// What a codec of one's own throws: Go's `xerrors.New`.
    struct CodecFailure: Error, Equatable, CustomStringConvertible {
        let description: String
    }

    static let getUserReqCodec = VRPCCodec<GetUserReq>(
        encode: { r in ["id": .number(.long(r.id))] },
        decode: { v in
            guard let m = v.map else {
                throw CodecFailure(description: "expected a map")
            }
            return GetUserReq(id: m["id"]?.int64 ?? 0)
        })

    static let userCodec = VRPCCodec<User>(
        encode: { u in ["id": .number(.long(u.id)), "name": Value(u.name), "email": Value(u.email)] },
        decode: { v in
            guard let m = v.map else {
                throw CodecFailure(description: "expected a map")
            }
            return User(id: m["id"]?.int64 ?? 0, name: m["name"]?.string ?? "", email: m["email"]?.string ?? "")
        })

    // MARK: - A Codable domain with nested types

    struct Address: Codable, Equatable, Sendable {
        var street: String
        var city: String
        var zip: Int?
    }

    enum Role: String, Codable, Sendable {
        case admin
        case member
    }

    struct Profile: Codable, Equatable, Sendable {
        var id: Int64
        var name: String
        var role: Role
        var home: Address
        var past: [Address]
        var scores: [String: Double]
        var tags: [String]
        var avatar: Data
        var joined: Date
        var nickname: String?
    }

    struct Page: Codable, Sendable {
        var first: Int
        var count: Int
    }

    struct ImportReq: Codable, Sendable {
        var prefix: String
    }

    struct Join: Codable, Sendable {
        var room: String
    }

    struct Message: Codable, Equatable, Sendable {
        var seq: Int
        var text: String
    }

    struct Reply: Codable, Equatable, Sendable {
        var room: String
        var seq: Int
        var text: String
    }

    static let ada = Profile(
        id: 1, name: "Ada", role: .member,
        home: Address(street: "St James's Square", city: "London", zip: nil),
        past: [Address(street: "Piccadilly", city: "London", zip: 1815)],
        scores: ["math": 9.5, "poetry": 7.25], tags: ["engine", "notes"],
        avatar: Data([0xCA, 0xFE]), joined: Date(timeIntervalSince1970: 1_700_000_000), nickname: "Enchantress")

    /// What "profiles.promote" makes of a profile.
    static func promoted(_ p: Profile) -> Profile {
        var q = p
        q.role = .admin
        q.past.append(p.home)
        q.home = Address(street: "Carlton House Terrace", city: "London", zip: 1660)
        q.scores["leadership"] = 10
        q.nickname = nil
        return q
    }

    // MARK: - Helpers

    /// The error `body` throws; fails the test when it throws none.
    private func thrown<T>(file: StaticString = #filePath, line: UInt = #line, _ body: () throws -> T) throws -> Error {
        let v: T
        do {
            v = try body()
        } catch {
            return error
        }
        XCTFail("expected an error, got \(v)", file: file, line: line)
        throw IntegrationFailure("no error")
    }

    /// Every value of a typed stream to its end, failing the test past 3 s.
    private func drain<E>(_ stream: TypedStream<E>, _ what: String = "the typed stream",
                          file: StaticString = #filePath, line: UInt = #line) async throws -> [E] {
        try await h.within(3, what, file: file, line: line) {
            var all: [E] = []
            for try await v in stream {
                all.append(v)
            }
            return all
        }
    }

    // MARK: - Round trips over mem://

    /// Go `TestTypedService`: a typed unary call and a typed server stream
    /// with codecs of one's own; a handler's coded error still carries its
    /// code. `addFunction`/`call` and `addOutgoingStream`/`getStream` with
    /// codecs.
    func testTypedServiceWithCodecs() async throws {
        let db: [Int64: User] = [
            1: User(id: 1, name: "Ada", email: "ada@x.io"),
            2: User(id: 2, name: "Linus", email: "linus@x.io"),
        ]
        let (_, address) = try h.serve { s in
            try s.addFunction("users.get", requestCodec: Self.getUserReqCodec, responseCodec: Self.userCodec) { _, req in
                guard let u = db[req.id] else {
                    throw VRPCError(.notFound, "no user \(req.id)")
                }
                return u
            }
            try s.addOutgoingStream("users.list", requestCodec: Self.getUserReqCodec,
                                    elementCodec: Self.userCodec) { _, _, out in
                for id: Int64 in [1, 2] {
                    try await out.send(db[id]!)
                }
            }
        }
        let c = try h.client(address) { $0.streamWindow = 16 }

        let u = try await c.call("users.get", GetUserReq(id: 1), requestCodec: Self.getUserReqCodec,
                                 responseCodec: Self.userCodec)
        XCTAssertEqual(u, db[1])

        await h.expectError(.notFound, "function users.get: no user 99") {
            try await c.call("users.get", GetUserReq(id: 99), requestCodec: Self.getUserReqCodec,
                             responseCodec: Self.userCodec)
        }

        let users = try await c.getStream("users.list", GetUserReq(id: 0), requestCodec: Self.getUserReqCodec,
                                          elementCodec: Self.userCodec)
        XCTAssertGreaterThan(users.requestId, 0)
        let got = try await drain(users)
        XCTAssertEqual(got.map(\.name), ["Ada", "Linus"])
    }

    /// A `Codable` struct with nested types (an enum, a struct, an array of
    /// structs, a map, binary, a date, an optional) through
    /// `addFunction(_:request:response:_:)` and `call(_:_:as:)`; the typed
    /// function answers an untyped call with the value of its result, as Go's
    /// `Marshal` gives it.
    func testCodableUnaryWithNestedTypes() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("profiles.promote", request: Profile.self, response: Profile.self) { _, p in
                Self.promoted(p)
            }
        }
        let c = try h.client(address)

        let got = try await c.call("profiles.promote", Self.ada, as: Profile.self)
        XCTAssertEqual(got, Self.promoted(Self.ada))

        let raw = try await c.call("profiles.promote", try ValueCodec.default.marshal(Self.ada))
        XCTAssertEqual(raw, try ValueCodec.default.marshal(Self.promoted(Self.ada)))
        XCTAssertEqual(raw["home"]?["zip"]?.int64, 1660)
        XCTAssertEqual(raw["avatar"]?.bytes, [0xCA, 0xFE])
        XCTAssertEqual(raw["role"]?.string, "admin")
    }

    /// `addOutgoingStream(_:request:of:_:)` and `getStream(_:_:of:)`.
    func testCodableOutgoingStream() async throws {
        let (_, address) = try h.serve { s in
            try s.addOutgoingStream("profiles.page", request: Page.self, of: Profile.self) { _, page, out in
                for i in 0..<page.count {
                    var p = Self.ada
                    p.id = Int64(page.first + i)
                    try await out.send(p)
                }
            }
        }
        let c = try h.client(address)
        let stream = try await c.getStream("profiles.page", Page(first: 10, count: 3), of: Profile.self)
        let got = try await drain(stream)
        XCTAssertEqual(got.map(\.id), [10, 11, 12])
        XCTAssertEqual(got.last?.home, Self.ada.home)
    }

    /// `addIncomingStream(_:request:of:_:)` and `putStream(_:_:of:)`.
    func testCodableIncomingStream() async throws {
        let imported = IntegrationBox<[String]?>(nil)
        let (_, address) = try h.serve { s in
            try s.addIncomingStream("profiles.import", request: ImportReq.self, of: Profile.self) { _, req, profiles in
                var names: [String] = []
                for try await p in profiles {
                    names.append(req.prefix + p.name + "#\(p.id)")
                }
                imported.set(names)
            }
        }
        let c = try h.client(address)
        let sink = try await c.putStream("profiles.import", ImportReq(prefix: "imported:"), of: Profile.self)
        XCTAssertGreaterThan(sink.requestId, 0)
        for id: Int64 in 1...3 {
            var p = Self.ada
            p.id = id
            try await sink.send(p)
        }
        try await sink.finish()
        try await h.waitFor("the handler to take the whole stream") { imported.value != nil }
        XCTAssertEqual(imported.value, ["imported:Ada#1", "imported:Ada#2", "imported:Ada#3"])
    }

    /// `addChat(_:request:incoming:outgoing:_:)` and `chat(_:_:incoming:outgoing:)`:
    /// both ways at once; the client half-closes and still gets every reply.
    func testCodableChat() async throws {
        let (_, address) = try h.serve { s in
            try s.addChat("rooms.join", request: Join.self, incoming: Message.self, outgoing: Reply.self) { _, join, input, output in
                for try await m in input {
                    try await output.send(Reply(room: join.room, seq: m.seq, text: m.text.uppercased()))
                }
            }
        }
        let c = try h.client(address) { $0.timeout = 5 }
        let chat = try await c.chat("rooms.join", Join(room: "lovelace"), incoming: Reply.self, outgoing: Message.self)
        XCTAssertEqual(chat.requestId, chat.outgoing.requestId)
        let messages = [Message(seq: 1, text: "notes"), Message(seq: 2, text: "on the"), Message(seq: 3, text: "engine")]
        let sender = Task {
            for m in messages {
                try await chat.outgoing.send(m)
            }
            try await chat.outgoing.finish()
        }
        let replies = try await drain(chat.incoming)
        try await sender.value
        XCTAssertEqual(replies, messages.map { Reply(room: "lovelace", seq: $0.seq, text: $0.text.uppercased()) })
    }

    /// `addIncomingStream`/`putStream` and `addChat`/`chat` with codecs: one
    /// of one's own, `.value` (Go's `ValueCodec()`) and `.codable()`.
    func testCodecIncomingStreamAndChat() async throws {
        let imported = IntegrationBox<[String]?>(nil)
        let (_, address) = try h.serve { s in
            try s.addIncomingStream("users.import", requestCodec: .value, elementCodec: Self.userCodec) { _, batch, users in
                var names: [String] = []
                for try await u in users {
                    names.append((batch.string ?? "?") + u.name)
                }
                imported.set(names)
            }
            try s.addChat("users.rename", requestCodec: VRPCCodec<String>.codable(), incomingCodec: Self.userCodec,
                          outgoingCodec: Self.userCodec) { _, suffix, input, output in
                for try await u in input {
                    try await output.send(User(id: u.id, name: u.name + suffix, email: u.email))
                }
            }
        }
        let c = try h.client(address) { $0.timeout = 5 }
        let ada = User(id: 1, name: "Ada", email: "ada@x.io")
        let linus = User(id: 2, name: "Linus", email: "linus@x.io")

        let sink = try await c.putStream("users.import", Value("batch-1:"), requestCodec: .value,
                                         elementCodec: Self.userCodec)
        try await sink.send(ada)
        try await sink.send(linus)
        try await sink.finish()
        try await h.waitFor("the handler to take the whole stream") { imported.value != nil }
        XCTAssertEqual(imported.value, ["batch-1:Ada", "batch-1:Linus"])

        let chat = try await c.chat("users.rename", " (renamed)", requestCodec: .codable(),
                                    incomingCodec: Self.userCodec, outgoingCodec: Self.userCodec)
        let sender = Task {
            try await chat.outgoing.send(ada)
            try await chat.outgoing.send(linus)
            try await chat.outgoing.finish()
        }
        let renamed = try await drain(chat.incoming)
        try await sender.value
        XCTAssertEqual(renamed.map(\.name), ["Ada (renamed)", "Linus (renamed)"])
        XCTAssertEqual(renamed.map(\.email), [ada.email, linus.email])
    }

    /// The overloads are the `Peer`'s and the `Registrar`'s, so they work the
    /// other way too: a server handler calls its client back through
    /// `RequestContext.peer`, typed, and the client serves it with a typed
    /// handler.
    func testTypedCallBackToTheClient() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("profiles.mine", request: Page.self, response: Profile.self) { ctx, page in
                guard let client = ctx.peer else {
                    throw VRPCError(.internal, "no client in context")
                }
                return try await client.call("client.profile", page, as: Profile.self)
            }
        }
        let c = try h.client(address)
        let ids = IntegrationBox<[Int64]>([])
        try c.addFunction("client.profile", request: Page.self, response: Profile.self) { ctx, page in
            ids.update { $0.append(ctx.requestId) }
            var p = Self.ada
            p.id = Int64(page.first)
            return p
        }
        let p = try await c.call("profiles.mine", Page(first: 42, count: 1), as: Profile.self)
        XCTAssertEqual(p.id, 42)
        XCTAssertEqual(p.name, "Ada")
        XCTAssertEqual(ids.value.count, 1)
        XCTAssertTrue(ids.value.allSatisfy { $0 < 0 }, "the server's request ids: \(ids.value)")
    }

    // MARK: - Decode failures

    /// Go's `AddUnary` and `AddOutgoingStreamTyped` answer a request they
    /// cannot decode with `CodeInvalidArgument` `"decode request: %v"`, which
    /// the server prefixes with the place (`handlerError`): `"function
    /// <name>: decode request: <error>"`, `"out stream <name>: …"`. The
    /// typed incoming streams and chats answer by the same rule. The handler
    /// never runs.
    func testRequestThatFailsToDecodeOnTheServer() async throws {
        let ran = IntegrationBox(0)
        let (_, address) = try h.serve { s in
            try s.addFunction("users.get", requestCodec: Self.getUserReqCodec, responseCodec: Self.userCodec) { _, _ in
                ran.update { $0 += 1 }
                return User(id: 0, name: "", email: "")
            }
            try s.addFunction("profiles.promote", request: Profile.self, response: Profile.self) { _, p in
                ran.update { $0 += 1 }
                return p
            }
            try s.addOutgoingStream("users.list", requestCodec: Self.getUserReqCodec,
                                    elementCodec: Self.userCodec) { _, _, _ in
                ran.update { $0 += 1 }
            }
            try s.addIncomingStream("profiles.import", request: ImportReq.self, of: Profile.self) { _, _, _ in
                ran.update { $0 += 1 }
            }
            try s.addChat("rooms.join", request: Join.self, incoming: Message.self, outgoing: Reply.self) { _, _, _, _ in
                ran.update { $0 += 1 }
            }
        }
        let c = try h.client(address)

        // A codec of one's own: its error, as Go's `%v` prints it.
        await h.expectError(.invalidArgument, "function users.get: decode request: expected a map") {
            try await c.call("users.get", "not a map")
        }

        // value-swift's ValueCodec: its ValueError.
        let partial: Value = ["id": 1, "name": "Ada"]
        let missing = try thrown { try ValueCodec.default.unmarshal(partial, as: Profile.self) }
        XCTAssertTrue(missing is ValueError, "\(type(of: missing))")
        await h.expectError(.invalidArgument, "function profiles.promote: decode request: \(missing)") {
            try await c.call("profiles.promote", partial)
        }
        // A typed call of another type fails the same way.
        let notProfile = try thrown {
            try ValueCodec.default.unmarshal(try ValueCodec.default.marshal(Page(first: 1, count: 2)), as: Profile.self)
        }
        await h.expectError(.invalidArgument, "function profiles.promote: decode request: \(notProfile)") {
            try await c.call("profiles.promote", Page(first: 1, count: 2), as: Profile.self)
        }

        // Streams are refused in place of StreamReady.
        await h.expectError(.invalidArgument, "out stream users.list: decode request: expected a map") {
            try await c.getStream("users.list", "nope", requestCodec: .value, elementCodec: Self.userCodec)
        }
        let notImport = try thrown { try ValueCodec.default.unmarshal(42, as: ImportReq.self) }
        await h.expectError(.invalidArgument, "in stream profiles.import: decode request: \(notImport)") {
            try await c.putStream("profiles.import", 42)
        }
        let notJoin = try thrown { try ValueCodec.default.unmarshal([1, 2], as: Join.self) }
        await h.expectError(.invalidArgument, "chat rooms.join: decode request: \(notJoin)") {
            try await c.chat("rooms.join", [1, 2])
        }
        XCTAssertEqual(ran.value, 0, "a handler ran with a request that does not decode")
    }

    /// Go's `CallUnary` returns the error of `respCodec.Decode` as it is: no
    /// `VRPCError`, the codec's own. `.codable(using:)` takes the options of
    /// value-swift's `ValueCodec` (Go's `AllowMissing`).
    func testResponseThatFailsToDecodeOnTheClient() async throws {
        let (_, address) = try h.serve { s in
            try s.addFunction("echo") { _, args in
                args
            }
        }
        let c = try h.client(address)

        let expected = try thrown { try ValueCodec.default.unmarshal("not a profile", as: Profile.self) }
        do {
            let p = try await c.call("echo", "not a profile", as: Profile.self)
            XCTFail("decoded \(p)")
        } catch {
            XCTAssertEqual(error as? ValueError, expected as? ValueError, "\(error)")
            XCTAssertEqual(VRPCError.code(of: error), .unknown)
        }

        do {
            let u = try await c.call("echo", "not a user", requestCodec: .value, responseCodec: Self.userCodec)
            XCTFail("decoded \(u)")
        } catch {
            XCTAssertEqual(error as? CodecFailure, CodecFailure(description: "expected a map"), "\(error)")
        }

        let street: Value = ["street": "Piccadilly"]
        do {
            let a = try await c.call("echo", street, requestCodec: .value, responseCodec: VRPCCodec<Address>.codable())
            XCTFail("decoded \(a) without its city")
        } catch {
            XCTAssertEqual(error as? ValueError,
                           try thrown { try ValueCodec.default.unmarshal(street, as: Address.self) } as? ValueError)
        }
        let lenient = try await c.call("echo", street, requestCodec: .value,
                                       responseCodec: VRPCCodec<Address>.codable(using: .default.allowMissing()))
        XCTAssertEqual(lenient, Address(street: "Piccadilly", city: "", zip: nil))
    }

    /// Go's `GetStreamTyped`: a value that does not decode stops the stream,
    /// reports the codec's error, and cancels the request, so the server's
    /// handler is cancelled. Swift: the sequence ends with that error (again
    /// on every later `next()`), after the values before it.
    func testTypedStreamThatFailsToDecodeIsCancelled() async throws {
        let seen = IntegrationBox<(error: Error, contextCancelled: Bool)?>(nil)
        let (_, address) = try h.serve { s in
            try s.addOutgoingStream("profiles.feed") { ctx, _, out in
                for id: Int64 in [1, 2] {
                    var p = Self.ada
                    p.id = id
                    try await out.send(try ValueCodec.default.marshal(p))
                }
                try await out.send("not a profile")
                do {
                    try await Task.sleep(nanoseconds: 60_000_000_000)
                } catch {
                    seen.set((error, ctx.isCancelled))
                    throw error
                }
            }
        }
        let c = try h.client(address)
        let expected = try thrown { try ValueCodec.default.unmarshal("not a profile", as: Profile.self) }

        let stream = try await c.getStream("profiles.feed", Value.null, of: Profile.self)
        let (ids, failure) = try await h.within(3, "the typed stream to fail") { () -> ([Int64], Error?) in
            var ids: [Int64] = []
            do {
                for try await p in stream {
                    ids.append(p.id)
                }
                return (ids, nil)
            } catch {
                return (ids, error)
            }
        }
        XCTAssertEqual(ids, [1, 2], "the values before the one that does not decode")
        XCTAssertEqual(failure as? ValueError, expected as? ValueError, "\(String(describing: failure))")
        do {
            let p = try await stream.next()
            XCTFail("the failed stream gave \(String(describing: p))")
        } catch {
            XCTAssertEqual(error as? ValueError, expected as? ValueError, "\(error)")
        }

        try await h.waitFor("the server's handler to be cancelled") { seen.value != nil }
        XCTAssertTrue(seen.value?.error is CancellationError, "\(String(describing: seen.value?.error))")
        XCTAssertEqual(seen.value?.contextCancelled, true)
        // Still held here, so it was the failure, not the release of the last
        // handle, that cancelled the stream.
        XCTAssertGreaterThan(stream.requestId, 0)
    }

    /// In a handler, a value that does not decode is `InvalidArgument
    /// "decode value: <error>"`. Thrown on, it ends the stream and tells the
    /// peer why, as a request that does not decode is answered; passed over,
    /// the stream goes on.
    func testIncomingValueThatFailsToDecode() async throws {
        let failure = IntegrationBox<Error?>(nil)
        let taken = IntegrationBox<[Int]>([])
        let skipped = IntegrationBox<[String]>([])
        let (_, address) = try h.serve { s in
            try s.addIncomingStream("numbers.sum", request: Value.self, of: Int.self) { _, _, numbers in
                do {
                    for try await n in numbers {
                        taken.update { $0.append(n) }
                    }
                } catch {
                    failure.set(error)
                    throw error
                }
            }
            try s.addIncomingStream("numbers.lenient", request: Value.self, of: Int.self) { _, _, numbers in
                while true {
                    do {
                        guard let n = try await numbers.next() else {
                            return
                        }
                        taken.update { $0.append(n) }
                    } catch let e as VRPCError where e.code == .invalidArgument {
                        skipped.update { $0.append(e.message) }
                    }
                }
            }
        }
        let metrics = IntegrationMetrics()
        let c = try h.client(address) { $0.metrics = metrics }
        let sink = try await c.putStream("numbers.sum")
        try await sink.send(1)
        try await sink.send("two")
        try await h.waitFor("the handler's stream to fail") { failure.value != nil }
        let expected = "decode value: \(try thrown { try ValueCodec.default.unmarshal("two", as: Int.self) })"
        XCTAssertEqual(failure.value as? VRPCError, VRPCError(.invalidArgument, expected),
                       "\(String(describing: failure.value))")
        XCTAssertEqual(taken.value, [1])

        try await h.waitFor("the client to be told") { metrics.snapshot.end == 1 }
        XCTAssertEqual(metrics.snapshot.errors, 1)
        do {
            try await sink.finish()
            XCTFail("finished a stream the server ended")
        } catch {
            XCTAssertEqual(error as? VRPCError, VRPCError(.invalidArgument, "in stream numbers.sum: " + expected))
        }

        // Passed over by the handler: the values after it are taken.
        taken.set([])
        let lenient = try await c.putStream("numbers.lenient")
        try await lenient.send(1)
        try await lenient.send("two")
        try await lenient.send(3)
        try await lenient.finish()
        try await h.waitFor("the stream to be read") { taken.value.count == 2 }
        XCTAssertEqual(taken.value, [1, 3])
        XCTAssertEqual(skipped.value, [expected])
    }

    // MARK: - The wire

    /// A client end of a pipe that keeps what the client writes.
    final class RecordingStream: ByteStream, @unchecked Sendable {
        private let end: CustomStreamTests.PipeEnd
        private let lock = NSLock()
        private var bytes: [UInt8] = []

        init(_ end: CustomStreamTests.PipeEnd) {
            self.end = end
        }

        var info: ConnectionInfo {
            end.info
        }

        var written: [UInt8] {
            lock.lock()
            defer { lock.unlock() }
            return bytes
        }

        func read() async throws -> [UInt8] {
            try await end.read()
        }

        private func record(_ b: [UInt8]) {
            lock.lock()
            bytes += b
            lock.unlock()
        }

        func write(_ b: [UInt8]) async throws {
            record(b)
            try await end.write(b)
        }

        func close() {
            end.close()
        }
    }

    /// The frames in `bytes`, each `[4-byte big-endian length][MessagePack map]` as written.
    static func frames(_ bytes: [UInt8]) -> [[UInt8]] {
        var out: [[UInt8]] = []
        var at = 0
        while at + 4 <= bytes.count {
            let n = Int(bytes[at]) << 24 | Int(bytes[at + 1]) << 16 | Int(bytes[at + 2]) << 8 | Int(bytes[at + 3])
            guard at + 4 + n <= bytes.count else {
                break
            }
            out.append(Array(bytes[at..<at + 4 + n]))
            at += 4 + n
        }
        return out
    }

    /// The envelope of a frame.
    static func envelope(_ frame: [UInt8]) throws -> Envelope {
        guard case .map(let m) = try Value.unpack(frame[4...]) else {
            throw IntegrationFailure("a frame that is not a map")
        }
        return Envelope(m, WireDialect.standard)
    }

    /// The request frames a fresh client (always the same id and options)
    /// writes over a pipe to a fresh server while `body` runs.
    private func requestFrames(_ body: (VRPCClient) async throws -> Void) async throws -> [[UInt8]] {
        let (serverEnd, clientEnd) = CustomStreamTests.PipeEnd.pair()
        let recorder = RecordingStream(clientEnd)
        let server = h.server()
        try server.addFunction("profiles.promote", request: Profile.self, response: Profile.self) { _, p in
            Self.promoted(p)
        }
        try server.addFunction("users.get", requestCodec: Self.getUserReqCodec, responseCodec: Self.userCodec) { _, req in
            User(id: req.id, name: "Ada", email: "ada@x.io")
        }
        try server.addOutgoingStream("profiles.page", request: Page.self, of: Profile.self) { _, page, out in
            for _ in 0..<page.count {
                try await out.send(Self.ada)
            }
        }
        try server.serve(.single(serverEnd))
        var options = ClientOptions()
        options.clientId = 7
        options.timeout = 5
        let client = VRPCClient(dialer: .single(recorder), options: options)
        h.onShutdown {
            client.close()
        }
        try await body(client)
        let requests: Set<MessageType> = [.functionRequest, .getStreamRequest, .putStreamRequest, .chatRequest]
        return try Self.frames(recorder.written).filter { frame in
            guard let type = try Self.envelope(frame).type else {
                return false
            }
            return requests.contains(type)
        }
    }

    /// A typed request is the untyped request of the encoded value, byte for
    /// byte, as Go's `CallUnary` is `CallFunction(ctx, name,
    /// reqCodec.Encode(req))` and `GetStreamTyped` is `GetStream` of it.
    func testTypedRequestsWriteTheBytesOfUntypedOnes() async throws {
        let marshalled = try ValueCodec.default.marshal(Self.ada)
        let typed = try await requestFrames { c in
            let p = try await c.call("profiles.promote", Self.ada, as: Profile.self)
            XCTAssertEqual(p, Self.promoted(Self.ada))
        }
        let untyped = try await requestFrames { c in
            _ = try await c.call("profiles.promote", marshalled)
        }
        XCTAssertEqual(typed.count, 1, "request frames: \(typed.count)")
        XCTAssertEqual(typed, untyped, "the typed call wrote other bytes")
        let sent = try Self.envelope(try XCTUnwrap(typed.first))
        XCTAssertEqual(sent.type, .functionRequest)
        XCTAssertEqual(sent.raw(.arguments), marshalled)

        let request = GetUserReq(id: 3)
        let typedCodec = try await requestFrames { c in
            _ = try await c.call("users.get", request, requestCodec: Self.getUserReqCodec, responseCodec: Self.userCodec)
        }
        let untypedCodec = try await requestFrames { c in
            _ = try await c.call("users.get", try Self.getUserReqCodec.encode(request))
        }
        XCTAssertEqual(typedCodec.count, 1)
        XCTAssertEqual(typedCodec, untypedCodec, "the call with codecs wrote other bytes")

        let page = Page(first: 1, count: 2)
        let typedStream = try await requestFrames { c in
            let s = try await c.getStream("profiles.page", page, of: Profile.self)
            let got = try await self.drain(s)
            XCTAssertEqual(got.count, 2)
        }
        let untypedStream = try await requestFrames { c in
            let s = try await c.getStream("profiles.page", try ValueCodec.default.marshal(page))
            for try await _ in s {}
        }
        XCTAssertEqual(typedStream.count, 1)
        XCTAssertEqual(typedStream, untypedStream, "the typed stream's request wrote other bytes")
        XCTAssertEqual(try Self.envelope(typedStream[0]).type, .getStreamRequest)
    }
}
