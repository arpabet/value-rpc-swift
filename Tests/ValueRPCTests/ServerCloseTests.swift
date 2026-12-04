//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The end of a server and of its connections: `close()` writes the answers
/// that are queued before it closes the connections, for a bounded time; a
/// session's flush answers once what was queued is written; and how the end
/// of a connection is logged. Go's `valueserver/server_close_flush_test.go`,
/// `sender_flush_test.go` and `client_close_test.go`.
final class ServerCloseTests: XCTestCase {
    typealias Box<T> = ServerSessionTests.Box<T>
    typealias RawPeer = ServerSessionTests.RawPeer

    struct Failure: Error, CustomStringConvertible {
        let description: String

        init(_ description: String) {
            self.description = description
        }
    }

    func eventually(within seconds: Double = 5, _ condition: @escaping () -> Bool) async -> Bool {
        await ServerSessionTests.eventually(within: seconds, condition)
    }

    // MARK: - server_close_flush_test.go

    /// Hands what arrives on a transport connection to the gated connection
    /// built on it.
    final class Relay: ConnectionReceiver, @unchecked Sendable {
        weak var outer: MessageConnection?

        func received(_ message: Envelope, on connection: MessageConnection) {
            outer?.deliver(message)
        }

        func closed(_ connection: MessageConnection, error: Error?) {
            outer?.close(error: error)
        }
    }

    /// A server connection with a gate in front of its writes, over a real
    /// one (Go's `heldConn`): from `hold()` on, a write waits at the gate
    /// until `open()`, and a close fails it. It also hears the server ask it
    /// to write what is queued (`flush`): where Go's test listens to the
    /// server's log line "write the queued messages before the connections
    /// close", which the Swift server does not log.
    final class GatedConnection: MessageConnection, @unchecked Sendable {
        private let inner: MessageConnection
        private let relay = Relay()
        private let gate = NSLock()
        private var holding = false
        private var opened = false
        private var held: (batch: [OutboundEnvelope], completion: @Sendable (Error?) -> Void)?
        /// A write is between the gate and its end.
        private var writing = false
        private var arrivals = 0
        private var flushCalls = 0
        private var closedUnderWrite = false

        init(_ inner: MessageConnection) {
            self.inner = inner
            super.init(info: inner.info, dialect: inner.dialect, capacity: inner.capacity, writeTimeout: 0)
            relay.outer = self
        }

        private func locked<T>(_ body: () -> T) -> T {
            gate.lock()
            defer { gate.unlock() }
            return body()
        }

        /// The writes that came to the gate while it held.
        var arrived: Int {
            locked { arrivals }
        }

        /// The times the server asked for what is queued to be written.
        var flushes: Int {
            locked { flushCalls }
        }

        /// Whether the connection was closed while a write was between the
        /// gate and its end.
        var underWrite: Bool {
            locked { closedUnderWrite }
        }

        /// Writes wait at the gate from now on.
        func hold() {
            locked { holding = true }
        }

        /// Lets the writes go on.
        func open() {
            let h: (batch: [OutboundEnvelope], completion: @Sendable (Error?) -> Void)? = locked {
                opened = true
                let h = held
                held = nil
                return h
            }
            if let h {
                pass(h.batch, h.completion)
            }
        }

        override func startReading() {
            inner.start(relay)
        }

        override func write(_ batch: [OutboundEnvelope], completion: @escaping @Sendable (Error?) -> Void) {
            gate.lock()
            if holding {
                writing = true
                if !opened {
                    arrivals += 1
                    held = (batch, completion)
                    gate.unlock()
                    return
                }
            }
            gate.unlock()
            pass(batch, completion)
        }

        private func pass(_ batch: [OutboundEnvelope], _ completion: @escaping @Sendable (Error?) -> Void) {
            inner.write(batch) { [self] error in
                locked { writing = false }
                completion(error)
            }
        }

        override func flush(timeout: Double) async -> Bool {
            locked { flushCalls += 1 }
            return await super.flush(timeout: timeout)
        }

        override func closeTransport() {
            let h: (batch: [OutboundEnvelope], completion: @Sendable (Error?) -> Void)? = locked {
                if writing {
                    closedUnderWrite = true
                }
                let h = held
                held = nil
                return h
            }
            // A held write fails with the close, as Go's fails with net.ErrClosed.
            h?.completion(TransportError("connection closed"))
            inner.close()
        }
    }

    /// Hears of the end of a method's call on the server: its handler has
    /// returned and the server has made its answer (Go's `endOf`).
    struct EndOf: VRPCMetrics {
        let method: String
        let ended: Box<Bool>

        func requestBegin(_ method: String) {}

        func requestEnd(_ method: String, code: VRPCError.Code, elapsed: Double) {
            if method == self.method {
                ended.set(true)
            }
        }

        func streamValue(_ method: String) {}

        func reconnect() {}
    }

    /// A server with one call whose handler has returned and whose answer
    /// the server is writing, held at the connection's gate: an answer that
    /// is queued when the server closes. A second call is in its handler
    /// still, waiting for its cancellation. Go's `heldAnswer`.
    final class HeldAnswer: @unchecked Sendable {
        let server: VRPCServer
        let listener: SocketListener
        let conn: GatedConnection
        /// The outcome of the call whose answer is held.
        let work: Box<Result<Value, Error>?>
        /// The context of the call that is still running.
        let running: RequestContext
        /// That call has ended on the server.
        let ended: Box<Bool>
        /// The server's `close()` has returned.
        let closed = Box(false)

        init(server: VRPCServer, listener: SocketListener, conn: GatedConnection,
             work: Box<Result<Value, Error>?>, running: RequestContext, ended: Box<Bool>) {
            self.server = server
            self.listener = listener
            self.conn = conn
            self.work = work
            self.running = running
            self.ended = ended
        }

        /// Closes the server in a task of its own, the listener first, as
        /// Go's `Close` does.
        func startClose() {
            listener.close()
            let server = self.server
            let closed = self.closed
            Task {
                await server.close()
                closed.set(true)
            }
        }
    }

    func heldAnswer(closeFlushTimeout: Double) async throws -> HeldAnswer {
        let ended = Box(false)
        var options = ServerOptions()
        options.closeFlushTimeout = closeFlushTimeout
        options.metrics = EndOf(method: "wait", ended: ended)
        let server = VRPCServer(options: options)
        addTeardownBlock { server.closeNow() }

        let entered = Box(false)
        let release = Box(false)
        try server.addFunction("work", args: .void, result: .string) { _, _ in
            entered.set(true)
            while !release.get {
                try await Task.sleep(nanoseconds: 1_000_000)
            }
            return "done"
        }
        let contexts = Box<RequestContext?>(nil)
        try server.addFunction("wait", args: .void, result: .string) { ctx, _ in
            contexts.set(ctx)
            try await Task.sleep(nanoseconds: 60_000_000_000) // until the call is cancelled
            return "late"
        }

        // The server's connection comes from a listener of the test's own,
        // so that it has a gate in front of its writes (Go's heldListener).
        let listener = try SocketListener.tcp(host: "127.0.0.1", port: 0)
        addTeardownBlock { listener.close() }
        let accepted = Box<GatedConnection?>(nil)
        listener.start(keepAlive: 0, accepted: { channel in
            let inner = FramedConnection(channel, dialect: server.wire,
                                         capacity: max(1, server.options.sendQueueCapacity),
                                         writeTimeout: 0, maxFrameSize: server.options.maxFrameSize)
            let gated = GatedConnection(inner)
            accepted.set(gated)
            server.accepted(gated)
        }, failed: { _, _ in })

        var clientOptions = ClientOptions()
        clientOptions.timeout = 10
        let client = try VRPCClient(address: listener.address, options: clientOptions)
        addTeardownBlock { client.close() }
        try await client.connect()
        guard await eventually({ accepted.get != nil }), let conn = accepted.get else {
            throw Failure("the server did not accept the client's connection")
        }
        // At the end whatever is at the gate goes on, so that nothing of
        // this test runs into the next one.
        addTeardownBlock { conn.open() }

        let work = Box<Result<Value, Error>?>(nil)
        Task {
            do {
                work.set(.success(try await client.call("work")))
            } catch {
                work.set(.failure(error))
            }
        }
        guard await eventually({ entered.get }) else {
            throw Failure("the call did not come to its handler")
        }
        Task {
            _ = try? await client.call("wait")
        }
        guard await eventually({ contexts.get != nil }), let running = contexts.get else {
            throw Failure("the second call did not come to its handler")
        }
        // The first handler returns, and its answer stops at the gate.
        conn.hold()
        release.set(true)
        guard await eventually({ conn.arrived > 0 }) else {
            throw Failure("the answer did not come to the connection")
        }
        return HeldAnswer(server: server, listener: listener, conn: conn, work: work, running: running, ended: ended)
    }

    /// TestCloseWritesWhatIsQueued: an answer the server had queued for a
    /// connection when it was closed is written before the connection
    /// closes, and its call ends with it. A handler that is still running is
    /// cancelled, and only once what was ready is written.
    func testCloseWritesWhatIsQueued() async throws {
        let h = try await heldAnswer(closeFlushTimeout: 60)
        h.startClose()
        let came = await eventually { h.conn.flushes > 0 || h.closed.get }
        XCTAssertTrue(came, "Close neither returned nor came to write what is queued within 5 s")
        XCTAssertGreaterThan(h.conn.flushes, 0, "Close returned with an answer queued, and did not write it")
        // Close is writing what is queued: it does not return meanwhile.
        try await Task.sleep(nanoseconds: 100_000_000)
        XCTAssertFalse(h.closed.get, "Close returned while the answer was being written")
        XCTAssertFalse(h.running.isCancelled,
                       "the handler that is still running was cancelled before the queued answer was written")

        h.conn.open()
        let answered = await eventually { h.work.get != nil }
        XCTAssertTrue(answered, "the call did not end within 5 s")
        switch h.work.get {
        case .success(let v)?:
            XCTAssertEqual(v.string, "done", "the call's answer")
        case .failure(let e)?:
            XCTFail("the call the server had finished: \(e)")
        case nil:
            break
        }
        let returned = await eventually { h.closed.get }
        XCTAssertTrue(returned, "Close did not return within 5 s")
        XCTAssertFalse(h.conn.underWrite, "the connection was closed while the answer was being written")
        XCTAssertTrue(h.running.isCancelled, "Close returned and the handler that is still running was not cancelled")
        let ended = await eventually { h.ended.get }
        XCTAssertTrue(ended, "the call that was still running did not end on the server")
    }

    /// TestCloseDoesNotWaitForAPeerForGood: the wait for what is queued is
    /// bounded. A connection whose write does not go on is closed under it
    /// when the bound has passed (`bound` > 0), and at once when the wait is
    /// switched off (0).
    func closeDoesNotWaitForAPeerForGood(bound: Double, file: StaticString = #filePath, line: UInt = #line) async throws {
        let h = try await heldAnswer(closeFlushTimeout: bound)
        let started = DispatchTime.now().uptimeNanoseconds
        h.startClose()
        let returned = await eventually { h.closed.get }
        XCTAssertTrue(returned, "Close, the answer's write holding still: not within 5 s", file: file, line: line)
        let waited = Double(DispatchTime.now().uptimeNanoseconds - started) / 1e9
        XCTAssertGreaterThanOrEqual(waited, bound, "Close returned after \(waited) s; it waits \(bound) s for what is queued",
                                    file: file, line: line)
        XCTAssertTrue(h.conn.underWrite, "the gate was not held when the connection closed: the test proved nothing",
                      file: file, line: line)
        if bound > 0 {
            XCTAssertGreaterThan(h.conn.flushes, 0, "Close did not come to write what is queued", file: file, line: line)
        } else {
            XCTAssertEqual(h.conn.flushes, 0, "Close waited for what is queued with the wait switched off",
                           file: file, line: line)
        }
        let ended = await eventually { h.work.get != nil }
        XCTAssertTrue(ended, "the call did not end within 5 s", file: file, line: line)
        if case .success(let v)? = h.work.get {
            XCTFail("the call was answered \(v) through a connection that was closed under the answer", file: file, line: line)
        }
        let done = await eventually { h.ended.get }
        XCTAssertTrue(done, "the call that was still running did not end on the server", file: file, line: line)
    }

    /// TestCloseDoesNotWaitForAPeerForGood, "after the bound".
    func testCloseDoesNotWaitForAPeerForGoodAfterTheBound() async throws {
        try await closeDoesNotWaitForAPeerForGood(bound: 0.2)
    }

    /// TestCloseDoesNotWaitForAPeerForGood, "at once without the wait".
    func testCloseDoesNotWaitForAPeerAtOnceWithoutTheWait() async throws {
        try await closeDoesNotWaitForAPeerForGood(bound: 0)
    }

    // MARK: - sender_flush_test.go

    /// A connection whose writes go on one at a time, when the test says so
    /// (Go's `stepConn`). It reads nothing.
    final class StepConnection: MessageConnection, @unchecked Sendable {
        private let gate = NSLock()
        private var waiting: [(batch: [OutboundEnvelope], completion: @Sendable (Error?) -> Void)] = []
        private var writtenIds: [Int64] = []
        private var arrivals = 0
        private var released = false

        init() {
            super.init(info: ConnectionInfo(transport: "step", remoteAddress: "step"), dialect: .standard,
                       capacity: 64, writeTimeout: 0)
        }

        private func locked<T>(_ body: () -> T) -> T {
            gate.lock()
            defer { gate.unlock() }
            return body()
        }

        /// The writes that came to the connection so far.
        var arrived: Int {
            locked { arrivals }
        }

        /// The request ids of the envelopes written so far, in order.
        var written: [Int64] {
            locked { writtenIds }
        }

        override func startReading() {}

        override func write(_ batch: [OutboundEnvelope], completion: @escaping @Sendable (Error?) -> Void) {
            gate.lock()
            arrivals += 1
            if released {
                writtenIds += batch.map { $0.requestId.int64Value }
                gate.unlock()
                completion(nil)
                return
            }
            waiting.append((batch, completion))
            gate.unlock()
        }

        /// Lets the write at the connection go on.
        func step() {
            gate.lock()
            guard !waiting.isEmpty else {
                gate.unlock()
                return
            }
            let w = waiting.removeFirst()
            writtenIds += w.batch.map { $0.requestId.int64Value }
            gate.unlock()
            w.completion(nil)
        }

        /// Lets every write go on, from now on.
        func release() {
            gate.lock()
            released = true
            let ws = waiting
            waiting = []
            for w in ws {
                writtenIds += w.batch.map { $0.requestId.int64Value }
            }
            gate.unlock()
            for w in ws {
                w.completion(nil)
            }
        }

        override func closeTransport() {
            release()
        }
    }

    /// TestSenderFlushWritesWhatIsQueued: a session's flush is answered only
    /// when the messages queued behind the write in progress are on the
    /// connection, in their order (the server closes a connection on that
    /// answer). A flush of an empty queue is answered, and one whose caller
    /// stops waiting says that it was not.
    ///
    /// Go's sender writes one message at a time; the Swift connection's
    /// outbox folds what is queued into one write (up to 64), so the second
    /// and the third answers reach the connection in one write.
    func testSenderFlushWritesWhatIsQueued() async throws {
        let server = VRPCServer()
        addTeardownBlock { server.closeNow() }
        let conn = StepConnection()
        let session = Session(server, clientId: 1, token: "", principal: "", conn: conn)
        addTeardownBlock {
            conn.release() // whatever is at the connection goes on, and the sender ends
            session.close()
        }
        func answer(_ id: Int64) -> OutboundEnvelope {
            .functionResult(requestId: .long(id), result: "ok")
        }

        // The sender is in the write of the first answer; two more are queued.
        _ = try await conn.send(answer(1), cancellable: false)
        var ok = await eventually { conn.arrived == 1 }
        XCTAssertTrue(ok, "the first answer at the connection")
        for id: Int64 in [2, 3] {
            _ = try await conn.send(answer(id), cancellable: false)
        }
        let asked = Box(false)
        let ack = Box<Bool?>(nil)
        Task {
            asked.set(true)
            ack.set(await session.flush(timeout: 30))
        }
        ok = await eventually { asked.get }
        XCTAssertTrue(ok, "the flush was not asked for")
        try await Task.sleep(nanoseconds: 10_000_000)
        conn.step()

        // The flush is being served: the queued answers are at the
        // connection, and the flush is not answered while they are not written.
        ok = await eventually { conn.arrived == 2 }
        XCTAssertTrue(ok, "the queued answers at the connection")
        try await Task.sleep(nanoseconds: 50_000_000)
        XCTAssertNil(ack.get, "the flush was answered with \(conn.written) written and two answers queued")
        conn.step()
        ok = await eventually { ack.get != nil }
        XCTAssertTrue(ok, "the flush was not answered within 5 s")
        XCTAssertEqual(ack.get, true, "the flush's answer")
        XCTAssertEqual(conn.written, [1, 2, 3], "written at the flush's answer")

        // A flush of an empty queue is answered...
        let empty = await session.flush(timeout: 30)
        XCTAssertTrue(empty, "the flush of an empty queue was not answered")
        // ...and one whose caller stops waiting (its timeout) says that it was not.
        _ = try await conn.send(answer(4), cancellable: false)
        ok = await eventually { conn.arrived == 3 }
        XCTAssertTrue(ok, "the fourth answer at the connection")
        let gaveUp = await session.flush(timeout: 0.05)
        XCTAssertFalse(gaveUp, "a flush whose caller had stopped waiting reported the queue written, the sender held in a write")
    }

    // MARK: - client_close_test.go

    /// What a server logs, kept for the test to read.
    final class LogLines: VRPCLogger, @unchecked Sendable {
        let level: VRPCLogLevel = .debug
        private let lock = NSLock()
        private var lines: [(level: VRPCLogLevel, message: String)] = []

        func log(_ level: VRPCLogLevel, _ message: String) {
            lock.lock()
            lines.append((level, message))
            lock.unlock()
        }

        var all: [(level: VRPCLogLevel, message: String)] {
            lock.lock()
            defer { lock.unlock() }
            return lines
        }

        func since(_ mark: Int) -> [(level: VRPCLogLevel, message: String)] {
            Array(all.dropFirst(mark))
        }

        /// The lines that say a connection ended as a close.
        var closes: Int {
            all.filter { $0.message.hasPrefix("connection closed") }.count
        }

        /// The lines that say a connection ended, closed or failed.
        var ends: Int {
            all.filter { $0.message.hasPrefix("connection closed") || $0.message.hasPrefix("connection failed") }.count
        }
    }

    /// The server `loggedServer` made last.
    var lastServer: VRPCServer?

    func loggedServer(_ log: LogLines) throws -> String {
        var options = ServerOptions()
        options.logger = log
        let server = VRPCServer(options: options)
        lastServer = server
        addTeardownBlock { server.closeNow() }
        try server.addFunction("ping") { _, _ in "pong" }
        return try server.listen("127.0.0.1:0")
    }

    func rawPeer(_ address: String, dialect: Dialect = .standard) async throws -> RawPeer {
        let p = try await RawPeer.dial(address, dialect: dialect)
        addTeardownBlock { p.close() }
        return p
    }

    /// TestIsClientClose, the ordinary ends: a peer that hangs up (the end
    /// of the stream, a reset, its connection closed under the reader when a
    /// reconnect replaces it) is logged as a close (Info), never as a failure.
    ///
    /// Go pins this with its internal `isClientClose`; the test looks at
    /// what the server logs (`VRPCServer.isClientClose` is pinned below).
    /// The WebSocket close frame has a test of its own; a broken pipe (a
    /// write to a peer that is gone, which a test cannot reliably make the
    /// server meet before it reads the end of the stream) is not covered.
    func testAPeerThatHangsUpIsLoggedAsAClose() async throws {
        let log = LogLines()
        let address = try loggedServer(log)

        // A client that closes its connection: the server reads the end of the stream.
        let c = try VRPCClient(address: address)
        addTeardownBlock { c.close() }
        _ = try await c.call("ping")
        c.close()
        var ok = await eventually { log.closes == 1 }
        XCTAssertTrue(ok, "the end of a client's connection was not logged: \(log.all)")

        // A peer that resets its connection.
        let reset = try await rawPeer(address)
        var reply = await reset.handshake(clientId: 7, token: HashChain(length: 4).anchor)
        XCTAssertTrue(reply.isAccepted, "handshake: \(reply)")
        reset.reset()
        ok = await eventually { log.closes == 2 }
        XCTAssertTrue(ok, "the reset of a connection was not logged: \(log.all)")
        XCTAssertTrue(log.all.contains { $0.message.hasPrefix("connection closed") && $0.message.contains("reset by peer") },
                      "the server did not see the reset (the test proved nothing): \(log.all)")

        // A connection replaced by its client's reconnect: the server closes it under its reader.
        let chain = HashChain(length: 4)
        let first = try await rawPeer(address)
        reply = await first.handshake(clientId: 8, token: chain.anchor)
        XCTAssertTrue(reply.isAccepted, "handshake: \(reply)")
        let second = try await rawPeer(address)
        reply = await second.handshake(clientId: 8, token: chain.nextLink())
        XCTAssertTrue(reply.isAccepted, "resume: \(reply)")
        ok = await eventually { log.closes == 3 && first.isClosed }
        XCTAssertTrue(ok, "the end of the replaced connection was not logged: \(log.all)")
        second.close()
        ok = await eventually { log.closes == 4 }
        XCTAssertTrue(ok, "the end of the resumed connection was not logged: \(log.all)")

        let loud = log.all.filter { $0.level >= .warning }
        XCTAssertTrue(loud.isEmpty, "an ordinary end of a connection was logged as a failure: \(loud)")
        let closes = log.all.filter { $0.message.hasPrefix("connection closed") }
        XCTAssertEqual(closes.filter { $0.level == .info }.count, 4, "the ends of the connections: \(closes)")
    }

    /// TestIsClientClose, the failures: an end that is not a peer hanging up
    /// (a frame too large, a handshake with the wrong magic) is logged as an
    /// error, so that a real failure cannot hide among the closes. Go logs
    /// it at Error as "connection failed".
    func testAConnectionThatFailsIsLoggedAsAnError() async throws {
        let log = LogLines()
        let address = try loggedServer(log)

        // A peer that announces a frame beyond the server's limit (16 MiB).
        var mark = log.all.count
        let big = try await rawPeer(address)
        big.writeBytes([0x7f, 0xff, 0xff, 0xff])
        var ok = await eventually { log.ends == 1 && big.isClosed }
        XCTAssertTrue(ok, "the connection with a frame too large was not dropped: \(log.all)")
        var lines = log.since(mark)
        XCTAssertTrue(lines.contains { $0.level == .error && $0.message.hasPrefix("connection failed")
                          && $0.message.contains("frame too large") },
                      "a connection dropped for a frame too large was not logged as an error; logged: \(lines)")

        // A peer whose handshake has the wrong magic.
        mark = log.all.count
        var other = Dialect()
        other.magic = "nope"
        let wrong = try await rawPeer(address, dialect: other)
        wrong.send(.handshakeRequest(clientId: 9, token: "", auth: Optional<Value>.none, wrong.wire))
        ok = await eventually { log.ends == 2 && wrong.isClosed }
        XCTAssertTrue(ok, "the connection with the wrong magic was not dropped: \(log.all)")
        lines = log.since(mark)
        XCTAssertTrue(lines.contains { $0.level == .error && $0.message.hasPrefix("connection failed")
                          && $0.message.hasSuffix("on handshake, unsupported client version") },
                      "a connection dropped for a handshake with the wrong magic was not logged as an error; logged: \(lines)")
        XCTAssertEqual(log.closes, 0, "a failure was also logged as a close: \(log.all)")
    }

    /// TestIsClientClose's list: what means the peer hung up, and what not.
    func testIsClientClose() {
        XCTAssertTrue(VRPCServer.isClientClose(EndOfStream()))
        for text in ["failed to read: received close frame: status = 4000 and reason = \"bye\"",
                     "read: connection reset by peer", "write: broken pipe",
                     "read: use of closed network connection"] {
            XCTAssertTrue(VRPCServer.isClientClose(TransportError(text)), text)
        }
        for text in ["frame too large: 2147483647 bytes (max 16777216)", "handshake: wrong magic",
                     "on handshake, unsupported client version", "write timeout", "handshake timeout",
                     "connection rejected by authorizer: no"] {
            XCTAssertFalse(VRPCServer.isClientClose(TransportError(text)), text)
        }
    }

    /// A WebSocket peer that closes with a code of its own (not a normal
    /// closure) hung up: Go's "received close frame", logged as a close.
    func testAWebSocketCloseFrameIsLoggedAsAClose() async throws {
        let log = LogLines()
        var options = ServerOptions()
        options.logger = log
        let server = VRPCServer(options: options)
        addTeardownBlock { server.closeNow() }
        let address = try server.listen("ws://127.0.0.1:0/rpc")
        let port = WebSocketTests.port(address)
        let s = try WebSocketTests.RawSocket(port: port)
        s.send(WebSocketTests.upgradeRequest(port))
        XCTAssertTrue(s.readHead().hasPrefix("HTTP/1.1 101"))
        s.send(WebSocketTests.clientFrame(WebSocketFrame.binary, WebSocketTests.handshake()))
        XCTAssertEqual(s.readData()?.opcode, WebSocketFrame.binary, "the handshake response")

        // 4000, "bye".
        s.send(WebSocketTests.clientFrame(WebSocketFrame.close, [0x0F, 0xA0] + Array("bye".utf8)))
        let ok = await eventually { log.ends == 1 }
        XCTAssertTrue(ok, "the end of the connection was not logged: \(log.all)")
        let end = log.all.first { $0.message.hasPrefix("connection") && !$0.message.hasPrefix("connection open") }
        XCTAssertEqual(end?.level, .info, "\(log.all)")
        XCTAssertTrue(end?.message.hasPrefix("connection closed") == true, "\(log.all)")
        XCTAssertTrue(end?.message.contains("received close frame: status = 4000") == true, "\(log.all)")
    }

    /// Go returns the authorizer's refusal as the connection's error: an
    /// error line, "connection failed".
    func testAuthorizerRefusalIsLoggedAsAFailure() async throws {
        let log = LogLines()
        var options = ServerOptions()
        options.logger = log
        let server = VRPCServer(options: options)
        addTeardownBlock { server.closeNow() }
        server.setConnectAuthorizer { _ in throw TransportError("not on the list") }
        let address = try server.listen("127.0.0.1:0")
        let peer = try await rawPeer(address)
        let ok = await eventually { log.ends == 1 && peer.isClosed }
        XCTAssertTrue(ok, "the refused connection was not dropped: \(log.all)")
        XCTAssertTrue(log.all.contains { $0.level == .error
                          && $0.message.hasPrefix("connection failed")
                          && $0.message.hasSuffix("connection rejected by authorizer: not on the list") },
                      "\(log.all)")
    }

    /// The ends the shutdown makes are not news: Debug, as Go's "connection
    /// closed on shutdown".
    func testShutdownClosesAreLoggedAtDebug() async throws {
        let log = LogLines()
        let address = try loggedServer(log)
        let c = try VRPCClient(address: address)
        addTeardownBlock { c.close() }
        _ = try await c.call("ping")
        let server = try XCTUnwrap(lastServer)
        await server.close()
        let ok = await eventually { log.all.contains { $0.message.hasPrefix("connection closed on shutdown") } }
        XCTAssertTrue(ok, "\(log.all)")
        XCTAssertFalse(log.all.contains { $0.level >= .info && $0.message.hasPrefix("connection closed") },
                       "a shutdown close was logged at Info: \(log.all)")
        let shutdown = log.all.firstIndex { $0.message == "shutdown vRPC server" }
        let flush = log.all.firstIndex { $0.message.hasPrefix("write the queued messages before the connections close") }
        XCTAssertNotNil(shutdown, "\(log.all)")
        XCTAssertNotNil(flush, "\(log.all)")
        if let shutdown, let flush {
            XCTAssertLessThan(shutdown, flush, "Go says it shuts down first: \(log.all)")
        }
    }
}
