//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Regressions of Go's client, against the Swift client: requests retired
/// on cancel and timeout, no timer for a zero timeout, no connect after
/// close, coded handshake refusals (Go's `regression_fixes_test.go`), and
/// requests ended exactly once whatever the order of their two halves
/// (Go's `request_bug_test.go`). Go reads its request map; here the
/// initiator's `inFlight` count and the metrics' `requestEnd` say the same.
final class ClientRegressionTests: XCTestCase {

    // MARK: - Helpers

    /// State shared with handlers and tasks, behind a lock.
    final class Box<T>: @unchecked Sendable {
        private let lock = NSLock()
        private var value: T

        init(_ value: T) {
            self.value = value
        }

        @discardableResult
        func with<R>(_ body: (inout T) throws -> R) rethrows -> R {
            lock.lock()
            defer { lock.unlock() }
            return try body(&value)
        }

        var get: T {
            with { $0 }
        }
    }

    /// A latch a handler waits on, deaf to cancellation, as a Go handler
    /// blocked on a channel is deaf to its context.
    final class Gate: @unchecked Sendable {
        private let lock = NSLock()
        private var isOpen = false
        private var waiters: [CheckedContinuation<Void, Never>] = []

        func wait() async {
            await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
                lock.lock()
                if isOpen {
                    lock.unlock()
                    c.resume()
                    return
                }
                waiters.append(c)
                lock.unlock()
            }
        }

        func open() {
            lock.lock()
            isOpen = true
            let ws = waiters
            waiters = []
            lock.unlock()
            for w in ws {
                w.resume()
            }
        }
    }

    /// The ends of requests a client reports to its metrics, by function.
    final class Ends: VRPCMetrics, @unchecked Sendable {
        private let lock = NSLock()
        private var ended: [(method: String, code: VRPCError.Code)] = []

        func requestBegin(_ method: String) {}

        func requestEnd(_ method: String, code: VRPCError.Code, elapsed: Double) {
            lock.lock()
            ended.append((method, code))
            lock.unlock()
        }

        func streamValue(_ method: String) {}

        func reconnect() {}

        func codes(of method: String) -> [VRPCError.Code] {
            lock.lock()
            defer { lock.unlock() }
            return ended.filter { $0.method == method }.map { $0.code }
        }
    }

    /// An operation running in a task of its own, whose outcome a test waits
    /// for with a deadline rather than for ever.
    final class Running<T>: @unchecked Sendable {
        private let box = Box<Result<T, Error>?>(nil)
        private var task: Task<Void, Never>?

        init(_ body: @escaping @Sendable () async throws -> T) {
            let box = self.box
            task = Task.detached {
                let r: Result<T, Error>
                do {
                    r = .success(try await body())
                } catch {
                    r = .failure(error)
                }
                box.with { $0 = r }
            }
        }

        func cancel() {
            task?.cancel()
        }

        /// The outcome, waiting at most `seconds` for it; nil when there is none by then.
        func outcome(within seconds: Double) async -> Result<T, Error>? {
            let deadline = Date().addingTimeInterval(seconds)
            while true {
                if let r = box.get {
                    return r
                }
                if Date() >= deadline {
                    return nil
                }
                try? await Task.sleep(nanoseconds: 2_000_000)
            }
        }
    }

    /// Waits until `condition` holds, polling; a failure when it does not
    /// within `seconds`. Go's `waitFor`.
    @discardableResult
    func eventually(_ what: String, within seconds: Double = 2, file: StaticString = #filePath, line: UInt = #line,
                    _ condition: () async -> Bool) async -> Bool {
        let deadline = Date().addingTimeInterval(seconds)
        while !(await condition()) {
            if Date() >= deadline {
                XCTFail("timed out waiting for \(what)", file: file, line: line)
                return false
            }
            try? await Task.sleep(nanoseconds: 5_000_000)
        }
        return true
    }

    /// A server with the handlers `setup` registers, listening on a fresh
    /// in-memory name. Go's `fixServe`.
    func startServer(_ setup: (VRPCServer) throws -> Void) throws -> (VRPCServer, String) {
        let server = VRPCServer()
        do {
            try setup(server)
            return (server, try server.listen("mem://client-regression-" + UUID().uuidString))
        } catch {
            server.closeNow()
            throw error
        }
    }

    /// A client of `address`, connected.
    func connectedClient(_ address: String,
                         _ configure: (inout ClientOptions) -> Void = { _ in }) async throws -> VRPCClient {
        var options = ClientOptions()
        configure(&options)
        let client = try VRPCClient(address: address, options: options)
        do {
            try await client.connect()
        } catch {
            client.close()
            throw error
        }
        return client
    }

    // MARK: - regression_fixes_test.go

    /// Go's TestCancelledStreamRetiresRequestEntry: a cancelled stream is
    /// retired on a live connection (the server does not acknowledge a
    /// cancel), and the stream ends, so a draining consumer exits. Go
    /// cancels the stream's context; here the stream is cancelled, and then,
    /// the other way a stream is let go, a live stream's last handle dropped.
    func testCancelledStreamRetiresRequestEntry() async throws {
        let (server, address) = try startServer { s in
            try s.addOutgoingStream("ticks") { _, _, out in
                var i: Int64 = 0
                while !Task.isCancelled {
                    try await out.send(.number(.long(i)))
                    i += 1
                }
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address)
        defer { c.close() }

        let ticks = try await c.getStream("ticks")
        let first = try await ticks.next()
        XCTAssertNotNil(first, "the stream is live")
        ticks.cancel()
        await eventually("request map to drain after cancel") { c.initiator.inFlight == 0 }

        let drain = Running { () -> Int in
            var n = 0
            while try await ticks.next() != nil {
                n += 1
            }
            return n
        }
        guard let drained = await drain.outcome(within: 2) else {
            drain.cancel()
            XCTFail("timed out waiting for the stream to end after cancel")
            return
        }
        if case .failure(let e) = drained {
            XCTAssertEqual(VRPCError.code(of: e), .canceled, "the stream ends with: \(e)")
        }

        var dropped: ValueStream? = try await c.getStream("ticks")
        let live = try await dropped?.next()
        XCTAssertNotNil(live, "the stream is live")
        XCTAssertEqual(c.initiator.inFlight, 1)
        dropped = nil
        await eventually("request map to drain after the stream is dropped") { c.initiator.inFlight == 0 }
    }

    /// Go's TestUnaryTimeoutRetiresRequestEntry: a unary call that times out
    /// is retired even though its handler never answers.
    func testUnaryTimeoutRetiresRequestEntry() async throws {
        let release = Gate()
        let (server, address) = try startServer { s in
            try s.addFunction("stuck") { _, _ in
                await release.wait() // deaf to its deadline, on purpose
                return .null
            }
        }
        defer { server.closeNow() }
        defer { release.open() }
        let c = try await connectedClient(address)
        defer { c.close() }
        c.timeout = 0.05

        do {
            _ = try await c.call("stuck")
            XCTFail("call to a stuck handler should time out")
        } catch {
            XCTAssertEqual(VRPCError.code(of: error), .deadlineExceeded, "\(error)")
        }
        await eventually("request map to drain after timeout") { c.initiator.inFlight == 0 }
    }

    /// Go's TestSetTimeoutZeroDisablesClientTimer: a zero timeout is no
    /// client-side timer (and no deadline sent), not one that expires at
    /// once. Go bounds the call with a 5 s context; here the test waits 5 s
    /// at most.
    func testSetTimeoutZeroDisablesClientTimer() async throws {
        let seen = Box<(called: Bool, remaining: Double?)>((false, nil))
        let (server, address) = try startServer { s in
            try s.addFunction("slow") { ctx, _ in
                seen.with { $0 = (true, ctx.remainingTime) }
                try await Task.sleep(nanoseconds: 100_000_000)
                return "done"
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address)
        defer { c.close() }
        c.timeout = 0

        let call = Running { try await c.call("slow") }
        guard let outcome = await call.outcome(within: 5) else {
            call.cancel()
            XCTFail("the call did not end within 5 s")
            return
        }
        XCTAssertEqual(try outcome.get().string, "done", "call with timeout 0")
        XCTAssertTrue(seen.get.called)
        XCTAssertNil(seen.get.remaining, "no deadline travels with the call")
    }

    /// Go's TestConnectAfterCloseFails: a closed client does not connect again.
    func testConnectAfterCloseFails() async throws {
        let (server, address) = try startServer { _ in }
        defer { server.closeNow() }
        let c = try await connectedClient(address)
        defer { c.close() }
        c.close()

        do {
            try await c.connect()
            XCTFail("Connect on a closed client should fail")
        } catch let e as VRPCError {
            XCTAssertEqual(e, VRPCError.clientClosed, "Go's ErrClientClosed")
        } catch {
            XCTFail("Connect on a closed client: \(error), want client closed")
        }
        XCTAssertFalse(c.isConnected, "closed client must not report an active connection")
    }

    /// Go's TestHandshakeRejectionSurfacesCodedError: a refused handshake is
    /// the server's coded error, not an end of stream.
    func testHandshakeRejectionSurfacesCodedError() async throws {
        struct Nope: Error {}
        let (server, address) = try startServer { s in
            s.setAuthenticator { _, _ in
                throw Nope()
            }
        }
        defer { server.closeNow() }
        let c = try VRPCClient(address: address)
        defer { c.close() }

        do {
            try await c.connect()
            XCTFail("connect should be rejected by the authenticator")
        } catch {
            XCTAssertEqual(VRPCError.code(of: error), .unauthenticated, "connect error: \(error)")
        }
    }

    // MARK: - request_bug_test.go

    /// Go's TestRequestCtx_ChatClosesOnce_GetThenPut: the server's half of a
    /// chat ends first, then the client's. The stream ends once: its reader
    /// sees one end, the request is retired once, and finishing the other
    /// half afterwards is harmless.
    func testChatClosesOnceGetThenPut() async throws {
        let ends = Ends()
        let (server, address) = try startServer { s in
            try s.addChat("talk") { _, _, _, out in
                try await out.send("x") // and returns without reading: its half ends first
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address) { $0.metrics = ends }
        defer { c.close() }

        let chat = try await c.chat("talk")
        let x = try await chat.incoming.next()
        XCTAssertEqual(x, "x")
        let end = try await chat.incoming.next()
        XCTAssertNil(end, "the get half ends with the server's end")
        try await chat.outgoing.finish()
        let still = try await chat.incoming.next()
        XCTAssertNil(still, "the end stays the end")
        XCTAssertEqual(c.initiator.inFlight, 0)
        XCTAssertEqual(ends.codes(of: "talk"), [.ok], "the chat ends once")
    }

    /// Go's TestRequestCtx_ChatClosesOnce_PutThenGet: the client's half ends
    /// first; the chat is not over until the server's half ends too, and
    /// then it ends once.
    func testChatClosesOncePutThenGet() async throws {
        let ends = Ends()
        let reply = Gate()
        let inputEnded = Box(false)
        let (server, address) = try startServer { s in
            try s.addChat("talk") { _, _, input, out in
                var n: Int64 = 0
                for try await _ in input {
                    n += 1
                }
                inputEnded.with { $0 = true }
                await reply.wait()
                try await out.send(.number(.long(n)))
            }
        }
        defer { server.closeNow() }
        defer { reply.open() }
        let c = try await connectedClient(address) { $0.metrics = ends }
        defer { c.close() }

        let chat = try await c.chat("talk")
        try await chat.outgoing.send("a")
        try await chat.outgoing.finish()
        await eventually("the server to see the end of the client's half") { inputEnded.get }
        XCTAssertEqual(c.initiator.inFlight, 1, "chat is not finished until the server's half also ends")
        XCTAssertEqual(ends.codes(of: "talk"), [])

        reply.open()
        let n = try await chat.incoming.next()
        XCTAssertEqual(n, 1)
        let end = try await chat.incoming.next()
        XCTAssertNil(end)
        XCTAssertEqual(c.initiator.inFlight, 0, "chat must be finished once both halves end")
        XCTAssertEqual(ends.codes(of: "talk"), [.ok], "the chat ends once")
    }

    /// Go's TestRequestCtx_GetStreamClosesOnGet: a get stream is over when
    /// the server's half ends.
    func testGetStreamClosesOnGet() async throws {
        let ends = Ends()
        let (server, address) = try startServer { s in
            try s.addOutgoingStream("one") { _, _, out in
                try await out.send("v")
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address) { $0.metrics = ends }
        defer { c.close() }

        let stream = try await c.getStream("one")
        let v = try await stream.next()
        XCTAssertEqual(v, "v")
        let end = try await stream.next()
        XCTAssertNil(end)
        XCTAssertEqual(c.initiator.inFlight, 0, "get-stream is finished when the get side closes")
        XCTAssertEqual(ends.codes(of: "one"), [.ok])
    }

    /// Go's TestRequestCtx_PutStreamClosesOnPut: a put stream is over when
    /// the client's half ends.
    func testPutStreamClosesOnPut() async throws {
        let ends = Ends()
        let got = Box<[Value]>([])
        let (server, address) = try startServer { s in
            try s.addIncomingStream("sink") { _, _, input in
                for try await v in input {
                    got.with { $0.append(v) }
                }
            }
        }
        defer { server.closeNow() }
        let c = try await connectedClient(address) { $0.metrics = ends }
        defer { c.close() }

        let sink = try await c.putStream("sink")
        try await sink.send("v")
        XCTAssertEqual(c.initiator.inFlight, 1)
        try await sink.finish()
        XCTAssertEqual(c.initiator.inFlight, 0, "put-stream is finished when the put side closes")
        XCTAssertEqual(ends.codes(of: "sink"), [.ok])
        await eventually("the server to take the value") { got.get == ["v"] }
    }

    /// Go's TestRequestCtx_UnaryCloseIsIdempotent: the answer of a unary call
    /// (a `Promise`) is settled once; closing it again, or a late answer,
    /// changes nothing.
    func testUnaryCloseIsIdempotent() async throws {
        let answer = Promise<Value>()
        XCTAssertFalse(answer.isResolved)
        XCTAssertTrue(answer.resolve(.failure(VRPCError.clientClosed)))
        XCTAssertFalse(answer.resolve(.failure(VRPCError.clientClosed)), "a second close is a no-op")
        XCTAssertFalse(answer.resolve(.success(42)), "and so is a late answer")
        XCTAssertTrue(answer.isResolved)
        for _ in 0..<2 {
            do {
                let v = try await answer.wait(onCancel: {})
                XCTFail("expected the close, got \(v)")
            } catch let e as VRPCError {
                XCTAssertEqual(e, VRPCError.clientClosed)
            }
        }
    }

    /// Go's TestRequestCtx_UnaryNotifyVsCloseRace: the answer of a unary
    /// call arriving as the call is retired (a timeout, a cancel, the client
    /// closing): whichever comes first wins, once, and the caller gets that
    /// and nothing else. Go runs it under -race.
    func testUnaryNotifyVsCloseRace() async throws {
        let queue = DispatchQueue.global()
        for i in 0..<2000 {
            let answer = Promise<Value>()
            let caller = Task.detached { try await answer.wait(onCancel: {}) }
            let winners = Box<[String]>([])
            let start = DispatchSemaphore(value: 0)
            let group = DispatchGroup()
            queue.async(group: group) {
                start.wait()
                if answer.resolve(.success(42)) { // the response loop's delivery
                    winners.with { $0.append("answer") }
                }
            }
            queue.async(group: group) {
                start.wait()
                if answer.resolve(.failure(VRPCError.clientClosed)) { // the call retired
                    winners.with { $0.append("close") }
                }
            }
            start.signal()
            start.signal()
            await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
                group.notify(queue: queue) {
                    c.resume()
                }
            }
            let won = winners.get
            let result = await caller.result
            switch (won, result) {
            case (["answer"], .success(let v)):
                XCTAssertEqual(v, 42, "iteration \(i)")
            case (["close"], .failure(let e)):
                XCTAssertEqual(e as? VRPCError, VRPCError.clientClosed, "iteration \(i)")
            default:
                XCTFail("iteration \(i): won by \(won), the caller got \(result)")
                return
            }
        }
    }
}
