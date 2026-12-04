//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Go's valueserver/integration_test.go (value-rpc v1.7.2), part 4: the
/// client's reconnect policy against a Swift server: back-off, fail-fast,
/// replay of idempotent unary calls.
///
/// Go's tests drop the connection with `cli.Reconnect()`: `reconnect()`
/// here, which drops it and makes a new one.
final class IntegrationReconnectTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// Drops the client's connection and makes a new one: Go's `cli.Reconnect()`.
    private func dropConnection(_ c: VRPCClient) async throws {
        try await c.reconnect()
    }

    private func registerPing(_ s: VRPCServer) throws {
        try s.addFunction("ping") { _, _ in
            "pong"
        }
    }

    /// Go: TestReconnectBackoff, over `wire`: with a back-off policy the
    /// client re-establishes the connection by itself after an outage, without
    /// a request driving the dial; a replacement server comes up at the same
    /// address.
    private func checkBackoff(_ wire: IntegrationWire) async throws {
        let first = h.server()
        try registerPing(first)
        let address = try wire.listen(first) // a stable address for the replacement
        let c = try h.client(address) { o in
            o.reconnect = ReconnectPolicy(initialBackoff: 0.02, maxBackoff: 0.1, maxAttempts: -1, jitter: true)
        }
        try await c.connect()
        let before = try await c.call("ping")
        XCTAssertEqual(before.string, "pong")

        // Stopping the server drops the connection; a replacement comes up at
        // the same address a moment later.
        await first.close()
        try await h.waitFor("the client to notice the outage") { !c.isConnected }
        try await Task.sleep(nanoseconds: 150_000_000)
        let second = h.server()
        try registerPing(second)
        let deadline = Date().addingTimeInterval(3)
        while true {
            do {
                try second.listen(address)
                break
            } catch {
                if Date() > deadline {
                    XCTFail("the replacement server could not listen on \(address): \(error)")
                    throw error
                }
                try await Task.sleep(nanoseconds: 20_000_000)
            }
        }

        // The back-off loop reconnects by itself: no call is made until it has
        // (a call would dial and hide the back-off).
        try await h.waitFor("the client to reconnect by itself (back-off)") { c.isConnected }
        XCTAssertGreaterThanOrEqual(c.reconnects, 1)
        // And it is usable once reconnected.
        let after = try await c.call("ping")
        XCTAssertEqual(after.string, "pong")
    }

    /// Go: TestReconnectBackoff, over TCP as in Go (the replacement server
    /// binds the same port).
    func testReconnectBackoff() async throws {
        try await checkBackoff(.tcp)
    }

    /// Go: TestReconnectBackoff, over `mem://` (the replacement registers the
    /// same name).
    func testReconnectBackoffOverMem() async throws {
        try await checkBackoff(.mem)
    }

    /// Go: TestReconnectFailFast: by default a call in flight when the
    /// connection drops fails at once with `Unavailable` (Go's
    /// ErrConnectionLost) rather than waiting for its timeout.
    func testReconnectFailFast() async throws {
        let hold = IntegrationGate()
        defer { hold.open() }
        let started = IntegrationGate()
        let (_, address) = try h.serve { s in
            try s.addFunction("hold") { _, _ in
                started.open()
                await hold.wait()
                return "late"
            }
        }
        // A long timeout: failing fast proves the policy, not the call timer.
        let c = try h.client(address) { $0.timeout = 10 }
        try await c.connect()
        let call = Task {
            try await c.call("hold")
        }
        try await h.waitFor("the request to be in flight on the server") { started.isOpen }
        try await dropConnection(c)
        let outcome = try await h.within(2, "the in-flight call to fail fast on reconnect (it hung)") {
            await call.result
        }
        switch outcome {
        case .success(let v):
            XCTFail("the in-flight call succeeded with \(v) across a dropped connection")
        case .failure(let e):
            XCTAssertEqual(e as? VRPCError, VRPCError(.unavailable, "connection lost during reconnect"),
                           "\(type(of: e)): \(e)")
        }
    }

    /// Go: TestReconnectReplayIdempotent, with the first attempt's handler
    /// `cooperative` (it heeds its cancellation) or not (it pays no attention
    /// to its context, as Go's, and is still running when the replay arrives).
    private func checkReplay(cooperative: Bool) async throws {
        let calls = IntegrationBox(0)
        let firstHold = IntegrationGate()
        defer { firstHold.open() }
        let started = IntegrationGate()
        let firstCancelled = IntegrationGate()
        let serverLog = IntegrationLogger()
        let (_, address) = try h.serve(options: { $0.logger = serverLog }) { s in
            try s.addFunction("idem") { _, _ in
                if calls.update({ n -> Int in
                    n += 1
                    return n
                }) == 1 {
                    started.open()
                    // The first attempt is abandoned by the reconnect.
                    if cooperative {
                        do {
                            try await Task.sleep(nanoseconds: 60_000_000_000)
                        } catch {
                            firstCancelled.open()
                            throw error
                        }
                    } else {
                        await firstHold.wait()
                    }
                    return "first"
                }
                return "pong" // the replayed attempt succeeds
            }
        }
        let c = try h.client(address) { o in
            o.timeout = 10
            o.reconnect = ReconnectPolicy(replayUnary: { $0 == "idem" })
        }
        try await c.connect()
        let call = Task {
            try await c.call("idem")
        }
        try await h.waitFor("the first attempt to run") { started.isOpen }
        try await dropConnection(c)
        guard let raced = try await h.race(3, { await call.result }) else {
            let dropped = serverLog.entries.map(\.message).filter { $0.contains("processMessage") }
            XCTFail("the replayed call did not complete within 3 s (timeout 10 s); the handler ran \(calls.value) "
                + "time(s); the server's protocol errors: \(dropped)")
            return
        }
        switch try raced.get() {
        case .success(let v):
            XCTAssertEqual(v.string, "pong", "replayed result")
        case .failure(let e):
            XCTFail("the idempotent call should have been replayed, got \(e)")
        }
        XCTAssertEqual(calls.value, 2, "attempts the handler saw")
        if cooperative {
            try await h.waitFor("the first attempt to be cancelled with its connection") { firstCancelled.isOpen }
        }
    }

    /// Go: TestReconnectReplayIdempotent: with a replay policy, an idempotent
    /// unary call in flight when the connection drops is sent again on the
    /// new connection and completes. As in Go, the first attempt's handler
    /// pays no attention to its context and is still running when the
    /// replay arrives.
    func testReconnectReplayIdempotent() async throws {
        try await checkReplay(cooperative: false)
    }

    /// TestReconnectReplayIdempotent with a first attempt that heeds its
    /// cancellation: the server cancels the handlers of the dropped
    /// connection (F5), and the replay completes.
    func testReconnectReplayIdempotentCooperativeHandler() async throws {
        try await checkReplay(cooperative: true)
    }
}
