//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The reverse direction when things go wrong: a cancelled call back, a
/// client closed with requests in flight, a client over its limit of calls
/// from the server, a reconnect that takes over the connection of calls in
/// flight, and request ids of the wrong sign on either side. Ports of Go's
/// `valueserver/reverse_reconnect_test.go`, `hardening_reverse_test.go` and
/// `valueclient/reverse_id_test.go`, over mem://; where Go pokes at a session
/// or a client from inside, a connection of the test's own speaks the wire.
final class ReverseHardeningTests: XCTestCase {

    // MARK: - reverse_reconnect_test.go

    /// Go `TestReverseUnaryCancelPropagates` (R5): when the server gives up a
    /// call to its client, the client's handler is cancelled (the client is
    /// sent a CancelRequest) rather than run to completion for nothing.
    func testReverseUnaryCancelPropagates() async throws {
        let observed = ReverseLocked<String?>(nil)
        let began = ReverseGate()
        addTeardownBlock {
            began.open()
        }
        let (_, address) = try ReverseSupport.serve(self, "cancel") { server in
            try server.addFunction("triggerReverse") { ctx, _ in
                guard let peer = ctx.peer else {
                    throw VRPCError(.internal, "no peer")
                }
                let call = Task {
                    try await peer.call("blockUntilCanceled")
                }
                // The call back is cancelled while the client runs it (Go cancels it
                // 50 ms after making it, which races with its delivery).
                await began.wait()
                call.cancel()
                _ = try await call.value
                return "done"
            }
        }
        let client = try ReverseSupport.client(self, address)
        try client.addFunction("blockUntilCanceled") { ctx, _ in
            began.open()
            do {
                try await Task.sleep(nanoseconds: 5_000_000_000)
            } catch {
                observed.set(ctx.isCancelled ? "cancelled" : "interrupted without a cancel: \(error)")
                throw error
            }
            observed.set("ran to completion")
            return "should-not-happen"
        }
        try await client.connect()

        _ = try? await client.call("triggerReverse")
        await ReverseSupport.eventually("the client's handler to be cancelled (R5 cancel did not propagate)") {
            observed.value != nil
        }
        XCTAssertEqual(observed.value, "cancelled")
    }

    /// Go `TestClientCloseUnblocksInFlight` (R7): closing the client fails a
    /// unary call in flight with Unavailable and ends a stream in flight,
    /// rather than leaving their callers waiting.
    func testClientCloseUnblocksInFlight() async throws {
        let hanging = ReverseLocked(false)
        let (_, address) = try ReverseSupport.serve(self, "client-close") { server in
            try server.addFunction("hang") { _, _ in
                hanging.set(true)
                try await ReverseSupport.untilCancelled()
                return .null
            }
            try server.addOutgoingStream("slowfeed") { _, _, out in
                // Go's handler hands back its channel at once: the stream is taken,
                // and nothing is ever sent on it until it is torn down.
                out.establish()
                try await ReverseSupport.untilCancelled()
            }
        }
        let client = try ReverseSupport.client(self, address) { $0.timeout = 10 }
        try await client.connect()

        // A unary call in flight.
        let unary = Task {
            try await client.call("hang")
        }
        // A stream in flight, read until it ends.
        let feed = try await client.getStream("slowfeed")
        let reader = Task { () -> Int in
            var n = 0
            for try await _ in feed {
                n += 1
            }
            return n
        }
        await ReverseSupport.eventually("the unary call to reach its handler") { hanging.value }
        try await Task.sleep(nanoseconds: 50_000_000) // and the reader to wait for a value
        client.close()

        switch await ReverseSupport.outcome(of: unary, within: 2) {
        case nil:
            XCTFail("in-flight unary did not unblock on close (R7)")
        case .success(let v)?:
            XCTFail("in-flight unary answered \(v) after close; want Unavailable")
        case .failure(let e)?:
            XCTAssertEqual(VRPCError.code(of: e), .unavailable, "in-flight unary: \(e)")
        }
        switch await ReverseSupport.outcome(of: reader, within: 2) {
        case nil:
            XCTFail("in-flight stream did not end on close (R7)")
        case .success?:
            break // ended, as Go closes the channel
        case .failure(let e)?:
            XCTAssertEqual(VRPCError.code(of: e), .unavailable, "in-flight stream: \(e)")
        }
    }

    /// Go `TestReverseCallConcurrencyBound` (R6): a client refuses calls from
    /// its server over its limit with ResourceExhausted, rather than running
    /// any number of handlers at once.
    func testReverseCallConcurrencyBound() async throws {
        let release = ReverseGate()
        addTeardownBlock {
            release.open()
        }
        let admitted = ReverseLocked(0)
        let refused = ReverseLocked<[String]>([])
        let otherwise = ReverseLocked<[String]>([])
        let (_, address) = try ReverseSupport.serve(self, "concurrency-bound") { server in
            try server.addFunction("fanout") { ctx, _ in
                guard let peer = ctx.peer else {
                    throw VRPCError(.internal, "no peer")
                }
                // Several calls back at once; some must be refused.
                await withTaskGroup(of: Void.self) { group in
                    for _ in 0..<4 {
                        group.addTask {
                            do {
                                _ = try await peer.call("slowClient")
                            } catch let e as VRPCError where e.code == .resourceExhausted {
                                refused.mutate { $0.append(e.message) }
                            } catch {
                                otherwise.mutate { $0.append("\(error)") }
                            }
                        }
                    }
                }
                return "ok"
            }
        }
        let client = try ReverseSupport.client(self, address) { o in
            o.maxConcurrentReverseCalls = 2
            o.timeout = 5
        }
        try client.addFunction("slowClient") { _, _ in
            admitted.mutate { $0 += 1 }
            await release.wait() // holds its slot, so the concurrency is real
            return "v"
        }
        try await client.connect()

        let fanout = Task {
            try await client.call("fanout")
        }
        // Each of the four is taken or refused before the ones taken may finish.
        await ReverseSupport.eventually("the four calls back to be taken or refused") {
            admitted.value + refused.value.count + otherwise.value.count >= 4
        }
        release.open()
        switch await ReverseSupport.outcome(of: fanout, within: 2) {
        case nil:
            XCTFail("the server's handler did not end")
        case .success(let v)?:
            XCTAssertEqual(v, "ok")
        case .failure(let e)?:
            XCTFail("fanout: \(e)")
        }

        XCTAssertGreaterThanOrEqual(refused.value.count, 1,
                                    "expected at least one call back refused over the limit; taken \(admitted.value)")
        XCTAssertLessThanOrEqual(admitted.value, 2, "handlers run at once over a limit of 2")
        for message in refused.value {
            XCTAssertEqual(message, "client busy: too many concurrent reverse calls (max 2)")
        }
        XCTAssertEqual(otherwise.value, [])
    }

    // MARK: - hardening_reverse_test.go

    /// Go `TestReplaceConnFailsReverseInFlight` (R2): when a reconnect of the
    /// client takes over its session's connection, the server's calls to the
    /// client in flight on the old one (a unary call awaiting its answer and
    /// an open stream from the client) fail at once with Unavailable, rather
    /// than waiting until a deadline or for values that will never come.
    /// Go swaps the connection of a session made by hand; here a client of the
    /// test's own comes back on a second connection with the next link of its
    /// hash chain while the server still holds the first.
    func testReplaceConnFailsReverseInFlight() async throws {
        let kept = ReverseLocked<(any Peer)?>(nil)
        let (_, address) = try ReverseSupport.serve(self, "replace") { server in
            try server.addFunction("keep") { ctx, _ in
                kept.set(ctx.peer)
                return .null
            }
        }
        let chain = HashChain(length: 4)
        let clientId = Int64.random(in: 1...Int64.max)
        let first = try ReverseSupport.rawClient(self, address)
        try await ReverseSupport.handshake(first, clientId: clientId, token: chain.anchor)
        first.send(.clientRequest(.functionRequest, requestId: 1, function: "keep", arguments: nil,
                                  timeoutMillis: 0, metadata: nil))
        _ = try await ReverseSupport.expect(first, .functionResponse, 1)
        let peer = try XCTUnwrap(kept.value, "the handler's peer")

        // A call to the client awaiting its answer.
        let call = Task {
            try await peer.call("notify")
        }
        _ = try await ReverseSupport.expect(first, .functionRequest, -1)
        // A stream from the client awaiting its values.
        let opening = Task {
            try await peer.getStream("tail")
        }
        _ = try await ReverseSupport.expect(first, .getStreamRequest, -2)
        first.send(.streamReady(requestId: .long(-2)))
        guard case .success(let stream)? = await ReverseSupport.outcome(of: opening, within: 2) else {
            XCTFail("the stream from the client was not established")
            return
        }
        let reading = Task {
            try await stream.next()
        }

        // The client reconnects: the session takes the new connection.
        let second = try ReverseSupport.rawClient(self, address)
        try await ReverseSupport.handshake(second, clientId: clientId, token: chain.nextLink())

        let replaced = VRPCError(.unavailable, "connection replaced by reconnect; reverse request cannot complete")
        switch await ReverseSupport.outcome(of: call, within: 2) {
        case nil:
            XCTFail("the call to the client was not failed on reconnect (it would wait for ever: it has no deadline)")
        case .success(let v)?:
            XCTFail("the call to the client answered \(v)")
        case .failure(let e)?:
            XCTAssertEqual(VRPCError.code(of: e), .unavailable, "reverse call: \(e)")
            XCTAssertEqual(e as? VRPCError, replaced)
        }
        switch await ReverseSupport.outcome(of: reading, within: 2) {
        case nil:
            XCTFail("the reader of the stream from the client was not unblocked on reconnect")
        case .success(let v)?:
            XCTFail("the stream from the client gave \(String(describing: v)); want it failed with Unavailable")
        case .failure(let e)?:
            XCTAssertEqual(VRPCError.code(of: e), .unavailable, "reverse stream: \(e)")
            XCTAssertEqual(e as? VRPCError, replaced)
        }
        // Neither is left registered, and the old connection is closed.
        let session = try XCTUnwrap(peer as? Session)
        XCTAssertEqual(session.initiator.inFlight, 0, "reverse requests still registered after reconnect")
        await ReverseSupport.eventually("the replaced connection to be closed") { first.isClosed }

        // What the server asks from now on goes on the new connection, numbered on.
        let again = Task {
            try await peer.call("notify")
        }
        _ = try await ReverseSupport.expect(second, .functionRequest, -3)
        second.send(.functionResult(requestId: .long(-3), result: "here"))
        switch await ReverseSupport.outcome(of: again, within: 2) {
        case nil:
            XCTFail("the call on the new connection did not end")
        case .success(let v)?:
            XCTAssertEqual(v, "here")
        case .failure(let e)?:
            XCTFail("the call on the new connection: \(e)")
        }
    }

    /// Go `TestServeNewRequestRejectsNonPositiveId` (R4, server side): a new
    /// request of the client with an id that is not positive (0 is the
    /// handshake's, the negative ones the server's own) is refused, not served
    /// under an id that would collide with the server's calls back. Go's
    /// server refuses it with `InvalidArgument "client-initiated request id
    /// must be positive"` (Appendix A.5 of the plan).
    func testServeNewRequestRejectsNonPositiveId() async throws {
        let ran = ReverseLocked<[Int64]>([])
        let logs = ReverseLogLines()
        let (_, address) = try ReverseSupport.serve(self, "non-positive", configure: { o in
            o.logger = logs
        }) { server in
            try server.addFunction("whatever") { ctx, _ in
                ran.mutate { $0.append(ctx.requestId) }
                return "served"
            }
        }
        let raw = try ReverseSupport.rawClient(self, address)
        try await ReverseSupport.handshake(raw, clientId: Int64.random(in: 1...Int64.max),
                                           token: HashChain(length: 2).anchor)

        for badId: Int64 in [0, -5] {
            raw.send(.clientRequest(.functionRequest, requestId: badId, function: "whatever", arguments: nil,
                                    timeoutMillis: 0, metadata: nil))
            guard let answer = await raw.next(within: 2) else {
                XCTFail("new request with id \(badId) was not refused; the server logged \(logs.lines)")
                continue
            }
            XCTAssertEqual(answer.type, .errorResponse, "answer to id \(badId): \(answer.map)")
            XCTAssertEqual(answer.requestId, badId, "answer to id \(badId): \(answer.map)")
            XCTAssertEqual(answer.vrpcError, VRPCError(.invalidArgument, "client-initiated request id must be positive"))
        }

        // A request numbered as it should be is served, and is the only one the handler saw.
        raw.send(.clientRequest(.functionRequest, requestId: 1, function: "whatever", arguments: nil,
                                timeoutMillis: 0, metadata: nil))
        let served = try await ReverseSupport.expect(raw, .functionResponse, 1)
        XCTAssertEqual(served.raw(.result), "served")
        XCTAssertEqual(ran.value, [1], "a request with an id that is not positive reached its handler")
    }

    // MARK: - valueclient/reverse_id_test.go

    /// Go `TestServeInboundRejectsNonNegativeId` (R4, client side): a request
    /// of the server (a call or a stream) with an id that is not negative,
    /// which could be one of the client's own, is a protocol error: not
    /// served, not answered. Go calls the client's inbound dispatch directly;
    /// here a server of the test's own sends the requests.
    func testServeInboundRejectsNonNegativeId() async throws {
        let fake = try ReverseSupport.fakeServer(self)
        let logs = ReverseLogLines()
        let client = try ReverseSupport.client(self, fake.address) { o in
            o.logger = logs
            o.timeout = 5
        }
        let handled = ReverseLocked<[Int64]>([])
        try client.addFunction("rev") { ctx, _ in
            handled.mutate { $0.append(ctx.requestId) }
            return .null
        }
        let connecting = Task {
            try await client.connect()
        }
        let server = try await fake.accepted()
        _ = try await ReverseSupport.expect(server, .handshakeRequest, 0)
        server.send(.handshakeResponse(token: "", .standard))
        if case .failure(let e)? = await ReverseSupport.outcome(of: connecting, within: 2) {
            throw e
        }

        // The client's own request 1, which the server leaves unanswered for now.
        let own = Task {
            try await client.call("mine")
        }
        _ = try await ReverseSupport.expect(server, .functionRequest, 1)

        // Calls and stream opens with ids that are not negative, one of them the
        // id of the client's own request in flight.
        let bad: [(MessageType, Int64)] = [
            (.functionRequest, 7), (.getStreamRequest, 3), (.functionRequest, 0), (.getStreamRequest, 0),
            (.functionRequest, 1),
        ]
        for (i, (type, id)) in bad.enumerated() {
            server.send(.request(type, requestId: id, function: "rev", arguments: nil))
            await ReverseSupport.eventually("a protocol error for \(type) \(id); logged: \(logs.lines)") {
                logs.protocolErrors.count > i
            }
        }
        // Go's ErrReverseIdNotNegative, for each of them.
        for line in logs.protocolErrors {
            XCTAssertTrue(line.contains("server-initiated request must use a negative request id"), line)
        }

        // The client's own request is not disturbed.
        server.send(.functionResult(requestId: .long(1), result: "mine"))
        switch await ReverseSupport.outcome(of: own, within: 2) {
        case nil:
            XCTFail("the client's own call did not end")
        case .success(let v)?:
            XCTAssertEqual(v, "mine")
        case .failure(let e)?:
            XCTFail("the client's own call: \(e)")
        }
        // Nothing was served or answered: a request numbered as it should be is
        // served, and its answer is the next thing the client sends.
        server.send(.request(.functionRequest, requestId: -9, function: "rev", arguments: nil))
        _ = try await ReverseSupport.expect(server, .functionResponse, -9)
        XCTAssertEqual(handled.value, [-9], "a server request with an id that is not negative was served")
    }
}
