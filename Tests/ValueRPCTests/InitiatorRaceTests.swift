//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// A connection taken out of use (lost, replaced, dropped by a reconnect)
/// after it was handed to a call and before the call registered its request
/// on it: its requests were failed or set aside without that one, so the
/// request must go on the next connection and not wait for an answer that
/// cannot come. Found by `StressTests.testReconnectsInTheMiddleOfCalls`; made
/// deterministic here with a host that takes the connection out of use as it
/// hands it out.
final class InitiatorRaceTests: XCTestCase {
    /// The far end of a connection: what arrived on it.
    final class Far: ConnectionReceiver, @unchecked Sendable {
        let lock = NSLock()
        var arrived: [Envelope] = []

        func received(_ message: Envelope, on connection: MessageConnection) {
            lock.lock()
            arrived.append(message)
            lock.unlock()
        }

        func closed(_ connection: MessageConnection, error: Error?) {}

        var count: Int {
            lock.lock()
            defer { lock.unlock() }
            return arrived.count
        }
    }

    /// Hands out `first` once, taking it out of use on the way (`retire`),
    /// and `second` from then on; routes what comes back to the initiator.
    final class Host: InitiatorHost, ConnectionReceiver, @unchecked Sendable {
        var initiator: Initiator!
        let first: MessageConnection
        let second: MessageConnection
        let retire: (Initiator, MessageConnection) -> Void
        private let lock = NSLock()
        private var handed = 0

        init(_ first: MessageConnection, _ second: MessageConnection,
             retire: @escaping (Initiator, MessageConnection) -> Void) {
            self.first = first
            self.second = second
            self.retire = retire
        }

        private func next() -> Int {
            lock.lock()
            defer { lock.unlock() }
            handed += 1
            return handed
        }

        func connectionForRequest(until deadline: UInt64?) async throws -> MessageConnection {
            if next() == 1 {
                retire(initiator, first)
                return first
            }
            return second
        }

        var closedError: VRPCError? {
            nil
        }

        func protocolError(_ message: Envelope, _ problem: String) {}

        func received(_ message: Envelope, on connection: MessageConnection) {
            if let type = message.type, let id = message.requestId {
                initiator.received(message, type, id)
            }
        }

        func closed(_ connection: MessageConnection, error: Error?) {}
    }

    private func run(dialing: Bool, retire: @escaping (Initiator, MessageConnection) -> Void) async throws {
        let d = WireDialect.standard
        let (a1, b1) = MemConnection.pair(dialect: d, capacity: (64, 64), writeTimeout: 5, names: ("a1", "b1"))
        let (a2, b2) = MemConnection.pair(dialect: d, capacity: (64, 64), writeTimeout: 5, names: ("a2", "b2"))
        defer {
            a1.close()
            a2.close()
        }
        let far1 = Far()
        let far2 = Far()
        b1.start(far1)
        b2.start(far2)
        let timers = TimerQueue()
        defer { timers.close() }
        let host = Host(a1, a2, retire: retire)
        let initiator = Initiator(Initiator.Setup(
            dialing: dialing, dialect: d, metrics: NoMetrics(), timers: timers, window: 16,
            defaultTimeout: { 5 }, establishTimeout: 5, metadata: nil), host: host)
        host.initiator = initiator
        a1.start(host)
        a2.start(host)

        let call = Task {
            try await initiator.call("f", ["x"], CallOptions(timeout: 5))
        }
        // The request comes on the second connection; answer it there.
        let deadline = Date().addingTimeInterval(3)
        while far2.count == 0 && Date() < deadline {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(far1.count, 0, "a request went on a connection taken out of use")
        guard let request = far2.arrived.first else {
            call.cancel()
            XCTFail("the request did not go on the next connection")
            return
        }
        b2.trySend(.functionResult(requestId: request.requestId.map { Number.long($0) } ?? .long(0), result: "done"))
        let started = Date()
        let answer = try await call.value
        XCTAssertEqual(answer, "done")
        XCTAssertLessThan(Date().timeIntervalSince(started), 2)
        XCTAssertEqual(initiator.inFlight, 0)
    }

    /// A client's reconnect (`detach`) between the two steps.
    func testAReconnectBetweenHandingOutAndRegistering() async throws {
        try await run(dialing: true) { initiator, conn in
            _ = initiator.detach(conn, replay: { _ in false })
        }
    }

    /// A server's session losing its connection, or having it replaced
    /// (`failOn`), between the two steps.
    func testAReplacedConnectionBetweenHandingOutAndRegistering() async throws {
        try await run(dialing: false) { initiator, conn in
            initiator.failOn(conn)
        }
    }

    /// A call set aside for replay on a connection that is itself taken out
    /// of use before the replay: it fails, rather than wait on it.
    func testAReplayOntoAConnectionTakenOutOfUse() async throws {
        let d = WireDialect.standard
        let (a1, b1) = MemConnection.pair(dialect: d, capacity: (64, 64), writeTimeout: 5, names: ("a1", "b1"))
        let (a2, b2) = MemConnection.pair(dialect: d, capacity: (64, 64), writeTimeout: 5, names: ("a2", "b2"))
        defer {
            a1.close()
            a2.close()
        }
        let far1 = Far()
        let far2 = Far()
        b1.start(far1)
        b2.start(far2)
        let timers = TimerQueue()
        defer { timers.close() }
        let host = Host(a1, a2) { _, _ in }
        let initiator = Initiator(Initiator.Setup(
            dialing: true, dialect: d, metrics: NoMetrics(), timers: timers, window: 16,
            defaultTimeout: { 5 }, establishTimeout: 5, metadata: nil), host: host)
        host.initiator = initiator
        let call = Task {
            try await initiator.call("f", ["x"], CallOptions(timeout: 5))
        }
        let deadline = Date().addingTimeInterval(3)
        while far1.count == 0 && Date() < deadline {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(far1.count, 1)
        let replay = initiator.detach(a1, replay: { _ in true })
        XCTAssertEqual(replay.count, 1)
        // The next connection goes too, before the replay gets to it.
        _ = initiator.detach(a2, replay: { _ in true })
        initiator.replay(replay, on: a2)
        let started = Date()
        do {
            _ = try await call.value
            XCTFail("expected the call to fail")
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, .unavailable, "\(e)")
        }
        XCTAssertLessThan(Date().timeIntervalSince(started), 2)
        XCTAssertEqual(far2.count, 0)
    }
}
