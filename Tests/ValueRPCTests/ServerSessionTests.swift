//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Sessions: the handshake's authenticator, resumption by the next link of
/// the client's hash chain, its binding to the principal, and the reaping of
/// a session whose client does not come back. Go's
/// `valueserver/session_test.go` and `valueserver/session_reap_test.go`.
///
/// Go's reap tests run over WebSocket, which this port does not have yet;
/// reaping does not depend on the transport, so they run over TCP here.
final class ServerSessionTests: XCTestCase {

    // MARK: - Helpers (also used by the other Server*Tests)

    /// Waits until `condition` holds, polling every 2 ms, at most `seconds`:
    /// whether it held.
    static func eventually(within seconds: Double = 5, _ condition: @escaping () -> Bool) async -> Bool {
        let deadline = DispatchTime.now().uptimeNanoseconds &+ UInt64(seconds * 1e9)
        while true {
            if condition() {
                return true
            }
            if DispatchTime.now().uptimeNanoseconds >= deadline {
                return false
            }
            try? await Task.sleep(nanoseconds: 2_000_000)
        }
    }

    /// A value behind a lock, for what handlers and the test share.
    final class Box<T>: @unchecked Sendable {
        private let lock = NSLock()
        private var value: T

        init(_ value: T) {
            self.value = value
        }

        var get: T {
            lock.lock()
            defer { lock.unlock() }
            return value
        }

        func set(_ v: T) {
            lock.lock()
            value = v
            lock.unlock()
        }
    }

    /// A connection of the test's own to a server, as Go's tests dial a bare
    /// `MsgConn`: it sends the envelopes it is given and keeps what arrives,
    /// so that a test can play a peer at the wire level.
    final class RawPeer: ConnectionReceiver, @unchecked Sendable {
        enum Event {
            case message(MapValue)
            case closed(Error?)
        }

        /// The server's answer to a handshake (Go's `readHandshakeReply`).
        enum Reply: CustomStringConvertible {
            /// A `HandshakeResponse`.
            case accepted
            /// An `ErrorResponse` on the handshake's request id.
            case refused(VRPCError)
            /// The connection closed with no answer.
            case closed
            /// Nothing within the wait.
            case silent
            case unexpected(MapValue)

            var isAccepted: Bool {
                if case .accepted = self {
                    return true
                }
                return false
            }

            var description: String {
                switch self {
                case .accepted: return "accepted"
                case .refused(let e): return "refused: \(e)"
                case .closed: return "closed without an answer"
                case .silent: return "no answer"
                case .unexpected(let m): return "unexpected answer \(m)"
                }
            }
        }

        let conn: MessageConnection
        let wire: WireDialect
        private let lock = NSLock()
        private var events: [Event] = []

        private init(_ conn: MessageConnection, _ wire: WireDialect) {
            self.conn = conn
            self.wire = wire
        }

        /// Dials `address`, speaking `dialect`; reading starts at once.
        static func dial(_ address: String, dialect: Dialect = .standard) async throws -> RawPeer {
            let wire = WireDialect(dialect)
            let settings = DialSettings(dialect: wire, capacity: 64, writeTimeout: 10,
                                        maxFrameSize: Framing.defaultMaxFrameSize, keepAlive: 0,
                                        wireCodec: .msgpack)
            let conn = try await AddressDialer(address: VRPCAddress(parsing: address)).dial(timeout: 5, settings)
            let peer = RawPeer(conn, wire)
            conn.start(peer)
            return peer
        }

        func received(_ message: Envelope, on connection: MessageConnection) {
            lock.lock()
            events.append(.message(message.map))
            lock.unlock()
        }

        func closed(_ connection: MessageConnection, error: Error?) {
            lock.lock()
            events.append(.closed(error))
            lock.unlock()
        }

        func send(_ envelope: OutboundEnvelope) {
            conn.trySend(envelope)
        }

        private func take() -> Event? {
            lock.lock()
            defer { lock.unlock() }
            return events.isEmpty ? nil : events.removeFirst()
        }

        /// The next message or the close, waiting at most `seconds`.
        func next(within seconds: Double) async -> Event? {
            let deadline = DispatchTime.now().uptimeNanoseconds &+ UInt64(seconds * 1e9)
            while true {
                if let e = take() {
                    return e
                }
                if DispatchTime.now().uptimeNanoseconds >= deadline {
                    return nil
                }
                try? await Task.sleep(nanoseconds: 2_000_000)
            }
        }

        /// Sends a handshake for `clientId` presenting `token` (and
        /// `credential`), and reads the server's answer for at most 2 s, as
        /// Go's `rawHandshakeAuth` and `readHandshakeReply` do.
        func handshake(clientId: Int64, token: String, credential: Value? = Optional<Value>.none) async -> Reply {
            send(.handshakeRequest(clientId: clientId, token: token, auth: credential, wire))
            switch await next(within: 2) {
            case .message(let m)?:
                let env = Envelope(m, wire)
                if env.type == .handshakeResponse {
                    return .accepted
                }
                if env.type == .errorResponse && env.requestId == wire.dialect.handshakeRequestId {
                    return .refused(env.vrpcError)
                }
                return .unexpected(m)
            case .closed?:
                return .closed
            case nil:
                return .silent
            }
        }

        var isClosed: Bool {
            !conn.isOpen
        }

        /// Writes bytes as they are, past the framing.
        func writeBytes(_ bytes: [UInt8]) {
            (conn as? FramedConnection)?.channel.write(bytes) { _ in }
        }

        /// Ends the connection with a reset (`SO_LINGER` 0) rather than an
        /// orderly close.
        func reset() {
            if let framed = conn as? FramedConnection, let socket = framed.channel as? SocketChannel {
                var l = linger(l_onoff: 1, l_linger: 0)
                _ = setsockopt(socket.fd, SOL_SOCKET, SO_LINGER, &l, socklen_t(MemoryLayout<linger>.size))
            }
            conn.close()
        }

        func close() {
            conn.close()
        }
    }

    /// A server on a free TCP port with what `setup` registers (Go's
    /// `newServer`), closed at the end of the test.
    func serve(_ configure: (inout ServerOptions) -> Void = { _ in },
               _ setup: (VRPCServer) throws -> Void) throws -> (server: VRPCServer, address: String) {
        var options = ServerOptions()
        configure(&options)
        let server = VRPCServer(options: options)
        addTeardownBlock { server.closeNow() }
        try setup(server)
        let address = try server.listen("127.0.0.1:0")
        return (server, address)
    }

    /// A client of `address`, closed at the end of the test.
    func client(_ address: String, _ configure: (inout ClientOptions) -> Void = { _ in }) throws -> VRPCClient {
        var options = ClientOptions()
        configure(&options)
        let c = try VRPCClient(address: address, options: options)
        addTeardownBlock { c.close() }
        return c
    }

    /// A bare connection to `address`, closed at the end of the test.
    func rawPeer(_ address: String, dialect: Dialect = .standard) async throws -> RawPeer {
        let p = try await RawPeer.dial(address, dialect: dialect)
        addTeardownBlock { p.close() }
        return p
    }

    /// A resumption the server must refuse: not accepted, and when it says
    /// why, `Unauthenticated "session resume rejected"`.
    func assertRefusedResume(_ reply: RawPeer.Reply, _ what: String, file: StaticString = #filePath, line: UInt = #line) {
        switch reply {
        case .accepted:
            XCTFail("server accepted \(what)", file: file, line: line)
        case .refused(let e):
            XCTAssertEqual(e.code, .unauthenticated, "\(what): \(e)", file: file, line: line)
            XCTAssertEqual(e.message, "session resume rejected", "\(what): \(e)", file: file, line: line)
        case .unexpected(let m):
            XCTFail("\(what): unexpected answer \(m)", file: file, line: line)
        case .closed, .silent:
            break
        }
    }

    struct BadCredential: Error {}

    func addPing(_ server: VRPCServer) throws {
        try server.addFunction("ping") { _, _ in "pong" }
    }

    // MARK: - session_test.go

    /// TestAuthenticatorGatesHandshake: a client with no credential is refused
    /// with a code a caller can branch on (Unauthenticated, not an opaque
    /// end of stream), and one with the right credential is let in and calls.
    func testAuthenticatorGatesHandshake() async throws {
        let secret = "s3cret"
        let (_, address) = try serve { s in
            s.setAuthenticator { _, credential in
                guard let text = credential?.string, text == secret else {
                    throw BadCredential()
                }
                return "user"
            }
            try addPing(s)
        }

        let bad = try client(address) { $0.timeout = 0.5 }
        do {
            try await bad.connect()
            XCTFail("connect without the required credential should fail")
        } catch {
            XCTAssertEqual(VRPCError.code(of: error), .unauthenticated, "connect error: \(error)")
        }
        do {
            let v = try await bad.call("ping")
            XCTFail("call without the required credential should fail, got \(v)")
        } catch {
            // refused, as expected
        }

        let good = try client(address)
        good.setCredential(.string(StringValue(secret)))
        try await good.connect()
        let res = try await good.call("ping")
        XCTAssertEqual(res.string, "pong")
    }

    /// TestSessionResumptionRequiresToken: a first handshake presents the
    /// chain's anchor and is accepted; resuming the same client id is let in
    /// only with the next link of that chain. A peer that reuses the id with
    /// a bogus link, or with none, is refused: it cannot take over (and
    /// close) another client's session by guessing its id.
    func testSessionResumptionRequiresToken() async throws {
        let (_, address) = try serve { try addPing($0) }
        let cid: Int64 = 0xABCDEF
        let chain = HashChain(length: 100)

        let c1 = try await rawPeer(address)
        let first = await c1.handshake(clientId: cid, token: chain.anchor)
        XCTAssertTrue(first.isAccepted, "first handshake (anchor): \(first)")

        let c2 = try await rawPeer(address)
        let resumed = await c2.handshake(clientId: cid, token: chain.nextLink())
        XCTAssertTrue(resumed.isAccepted, "resume with the next pre-image: \(resumed)")

        let c3 = try await rawPeer(address)
        let bogus = await c3.handshake(clientId: cid, token: String(repeating: "ab", count: 32))
        assertRefusedResume(bogus, "a handshake with a bogus resumption link (hijack)")

        let c4 = try await rawPeer(address)
        let none = await c4.handshake(clientId: cid, token: "")
        assertRefusedResume(none, "a handshake reusing an existing client id with no resumption link (hijack)")
    }

    /// TestSessionResumptionToleratesDroppedHandshakes: the client advances
    /// its chain on every attempt, even one the network drops, so the server
    /// hashes a presented link forward to catch up rather than demand the
    /// very next one; an earlier link it has gone past is refused.
    func testSessionResumptionToleratesDroppedHandshakes() async throws {
        let (_, address) = try serve { try addPing($0) }
        let cid: Int64 = 0xD0D0
        let chain = HashChain(length: 100)

        // The anchor is accepted: the server's last link is h[100].
        let c1 = try await rawPeer(address)
        let first = await c1.handshake(clientId: cid, token: chain.anchor)
        XCTAssertTrue(first.isAccepted, "first handshake: \(first)")

        // Three reconnects the network dropped: h[99], h[98], h[97].
        _ = chain.nextLink()
        _ = chain.nextLink()
        _ = chain.nextLink()

        // The fourth arrives with h[96]: four hashes forward give h[100].
        let c2 = try await rawPeer(address)
        let healed = await c2.handshake(clientId: cid, token: chain.nextLink())
        XCTAssertTrue(healed.isAccepted, "resume after dropped handshakes (no self-heal): \(healed)")

        // The anchor is behind the chain now: a link sniffed and replayed is worth nothing.
        let c3 = try await rawPeer(address)
        let stale = await c3.handshake(clientId: cid, token: chain.anchor)
        assertRefusedResume(stale, "a stale earlier link after the chain advanced (replay)")
    }

    /// TestResumptionBoundToPrincipal: a valid link is not enough to resume;
    /// a peer that authenticates as another principal cannot resume the
    /// session even with its owner's next link.
    func testResumptionBoundToPrincipal() async throws {
        let (_, address) = try serve { s in
            s.setAuthenticator { _, credential in
                guard let key = credential?.string else {
                    throw BadCredential()
                }
                switch key {
                case "alice-key": return "alice"
                case "bob-key": return "bob"
                default: throw BadCredential()
                }
            }
            try addPing(s)
        }
        let cid: Int64 = 0x1234
        let chain = HashChain(length: 100)

        let c1 = try await rawPeer(address)
        let alice = await c1.handshake(clientId: cid, token: chain.anchor, credential: "alice-key")
        XCTAssertTrue(alice.isAccepted, "alice's first handshake: \(alice)")

        let c2 = try await rawPeer(address)
        let again = await c2.handshake(clientId: cid, token: chain.nextLink(), credential: "alice-key")
        XCTAssertTrue(again.isAccepted, "alice's own resume: \(again)")
        c2.close()

        // Bob authenticates, as another principal, with alice's next link.
        let leaked = chain.nextLink()
        let c3 = try await rawPeer(address)
        let bob = await c3.handshake(clientId: cid, token: leaked, credential: "bob-key")
        assertRefusedResume(bob, "a different principal resuming the session with a leaked pre-image")
    }

    /// TestHijackAttemptLeavesVictimIntact: a refused impersonation does not
    /// disturb the real client: its session goes on working.
    func testHijackAttemptLeavesVictimIntact() async throws {
        let (_, address) = try serve { try addPing($0) }
        let victim = try client(address)
        let before = try await victim.call("ping")
        XCTAssertEqual(before.string, "pong")

        let attacker = try await rawPeer(address)
        let reply = await attacker.handshake(clientId: victim.clientId, token: "")
        assertRefusedResume(reply, "an impersonating handshake without the session token")

        let after = try await victim.call("ping")
        XCTAssertEqual(after.string, "pong", "victim call after the hijack attempt")
        // The client reconnects by itself: a disturbed session would show here.
        XCTAssertTrue(victim.isConnected)
        XCTAssertEqual(victim.reconnects, 0, "the victim's connection was dropped by the hijack attempt")
    }

    // MARK: - session_reap_test.go

    /// Waits for the server to hold `want` sessions (Go's `waitForSessions`).
    func waitForSessions(_ server: VRPCServer, _ want: Int, within seconds: Double,
                         file: StaticString = #filePath, line: UInt = #line) async {
        let ok = await ServerSessionTests.eventually(within: seconds) { server.sessionCount == want }
        XCTAssertTrue(ok, "session count = \(server.sessionCount), want \(want) within \(seconds) s", file: file, line: line)
    }

    /// TestSessionReapedAfterDisconnect: the session of a client that goes
    /// away for good is dropped after the retention time.
    func testSessionReapedAfterDisconnect() async throws {
        let (server, address) = try serve({ $0.sessionRetention = 0.15 }) { s in
            try s.addFunction("ping", args: .void, result: .string) { _, _ in "pong" }
        }
        let c = try client(address)
        try await c.connect()
        let res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong")
        await waitForSessions(server, 1, within: 1)

        c.close() // the client goes away and never comes back
        await waitForSessions(server, 0, within: 2)
    }

    /// TestReconnectCancelsReap: a reconnect within the retention time keeps
    /// the session (its reap is called off), each time, and a connected
    /// session is not reaped.
    ///
    /// Go forces the reconnects with the client's `Reconnect()`, as the
    /// test does with `reconnect()`: each resumes the session with the next
    /// link of the client's chain.
    func testReconnectCancelsReap() async throws {
        let retention = 0.2
        let (server, address) = try serve({ $0.sessionRetention = retention }) { s in
            try s.addFunction("ping", args: .void, result: .string) { _, _ in "pong" }
        }
        let c = try client(address)
        try await c.connect()
        _ = try await c.call("ping")
        await waitForSessions(server, 1, within: 1)

        for i in 0..<3 {
            try await c.reconnect()
            do {
                let res = try await c.call("ping")
                XCTAssertEqual(res.string, "pong", "call after reconnect \(i)")
            } catch {
                XCTFail("call after reconnect \(i): \(error)")
            }
        }
        XCTAssertEqual(c.reconnects, 3, "reconnections the client made")
        XCTAssertEqual(server.sessionCount, 1, "session count after reconnects")

        // Past the retention time the connected session is still there.
        try await Task.sleep(nanoseconds: UInt64((retention + 0.15) * 1e9))
        XCTAssertEqual(server.sessionCount, 1, "session count past the retention time, connected")
        let res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong")
        XCTAssertEqual(c.reconnects, 3, "the session was lost past the retention time")
    }

    /// TestReapingDisabled: a negative retention keeps sessions until the
    /// server closes.
    func testReapingDisabled() async throws {
        let (server, address) = try serve({ $0.sessionRetention = -1 }) { s in
            try s.addFunction("ping", args: .void, result: .string) { _, _ in "pong" }
        }
        let c = try client(address)
        try await c.connect()
        _ = try await c.call("ping")
        await waitForSessions(server, 1, within: 1)
        c.close()

        // The server has seen the client go; a reaper (if any) has its chance to (wrongly) fire.
        let gone = await ServerSessionTests.eventually { server.connectionCount == 0 }
        XCTAssertTrue(gone, "the server did not see the client's connection end")
        try await Task.sleep(nanoseconds: 300_000_000)
        XCTAssertEqual(server.sessionCount, 1, "session count with reaping disabled (retained)")
    }
}
