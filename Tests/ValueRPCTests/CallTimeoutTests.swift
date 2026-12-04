//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#endif
import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The time a call may take: timeouts that are no numbers, or too long to
/// count, and a call's own timeout over the wait for the connection.
final class CallTimeoutTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// A server whose "left" answers the seconds its handler has, -1 for no
    /// deadline.
    private func serveLeft() throws -> String {
        try h.serve { s in
            try s.addFunction("left") { ctx, _ in
                Value(ctx.remainingTime ?? -1)
            }
        }.1
    }

    private func left(_ c: VRPCClient, _ options: CallOptions = CallOptions()) async throws -> Double {
        try await c.call("left", .null, options: options).number?.doubleValue ?? .nan
    }

    func testNoLimitsThatAreNoNumbers() async throws {
        let c = try h.client(try serveLeft()) { $0.timeout = 2 }
        // None of these is a limit: no timer, no SLA, and no trap.
        for t in [Double.infinity, -.infinity, .nan, 0, -1] {
            let left = try await left(c, CallOptions(timeout: t))
            XCTAssertEqual(left, -1, "timeout \(t)")
        }
        for t in [Double.infinity, .nan, 0] {
            c.timeout = t
            let left = try await left(c)
            XCTAssertEqual(left, -1, "client timeout \(t)")
        }
        c.timeout = 2
        let two = try await left(c)
        XCTAssertTrue(two > 1.5 && two <= 2, "\(two)")
    }

    func testTheLongestLimitIsGos() async throws {
        let c = try h.client(try serveLeft())
        // Longer than Go's longest duration counts as that: an SLA a Go
        // server can multiply into nanoseconds.
        for t in [1e300, Double.greatestFiniteMagnitude, 9_223_372_036.854_775_807 * 2] {
            let left = try await left(c, CallOptions(timeout: t))
            XCTAssertEqual(left, 9_223_372_036.854, accuracy: 1, "timeout \(t)")
        }
        XCTAssertEqual(Initiator.limit(1e300) * 1000, 9_223_372_036_854)
        XCTAssertLessThanOrEqual(Int64(Initiator.limit(1e300) * 1000), Int64.max / 1_000_000)
        XCTAssertEqual(Initiator.limit(0.25), 0.25)
        XCTAssertEqual(TimerQueue.nanoseconds(.nan), 0)
        XCTAssertEqual(TimerQueue.nanoseconds(-.infinity), 0)
        XCTAssertEqual(TimerQueue.nanoseconds(.infinity), 1_000_000_000_000_000_000)
        XCTAssertEqual(TimerQueue.nanoseconds(1.5), 1_500_000_000)
    }

    func testAServersCallWithoutLimits() async throws {
        let answered = IntegrationBox<[Value]>([])
        let (server, address) = try h.serve { s in
            try s.addFunction("ask") { ctx, _ in
                let peer = try XCTUnwrap(ctx.peer)
                for t in [Double.infinity, .nan, 1e300] {
                    let v = try await peer.call("mine", .null, options: CallOptions(timeout: t))
                    answered.update { $0.append(v) }
                }
                return "asked"
            }
        }
        _ = server
        let c = try h.client(address)
        try c.addFunction("mine") { _, _ in "yours" }
        let res = try await c.call("ask", .null, options: CallOptions(timeout: 5))
        XCTAssertEqual(res, "asked")
        XCTAssertEqual(answered.value, ["yours", "yours", "yours"])
    }

    func testAnOwnTimeoutBoundsConnecting() async throws {
        let c = try h.client(try h.silentListener()) { $0.dialTimeout = 30 }
        let started = Date()
        let e = await h.expectError(.deadlineExceeded, "timeout error") {
            try await c.call("x", .null, options: CallOptions(timeout: 0.3))
        }
        XCTAssertNotNil(e)
        let took = Date().timeIntervalSince(started)
        XCTAssertGreaterThan(took, 0.25)
        XCTAssertLessThan(took, 3, "the call's own timeout did not bound the dial")
        // So does it for a stream.
        let s = Date()
        await h.expectError(.deadlineExceeded, "timeout error") {
            _ = try await c.getStream("x", .null, options: CallOptions(timeout: 0.3))
        }
        XCTAssertLessThan(Date().timeIntervalSince(s), 3)
    }

    func testTheClientsTimeoutCountsFromTheRequest() async throws {
        // As Go's client timer: the dial has its own timeout.
        let c = try h.client(try h.silentListener()) {
            $0.dialTimeout = 0.6
            $0.timeout = 0.1
        }
        let started = Date()
        let e = await h.expectError(.deadlineExceeded, "handshake: i/o timeout") {
            try await c.call("x")
        }
        XCTAssertNotNil(e)
        XCTAssertGreaterThan(Date().timeIntervalSince(started), 0.5)
    }

    func testCallersWaitingForOneDial() async throws {
        // Several calls share a dial: one that gives up leaves the others
        // waiting, the last one that gives up ends the dial.
        let c = try h.client(try h.silentListener()) { $0.dialTimeout = 1 }
        async let short: Result<Value, Error> = Result { try await c.call("x", .null, options: CallOptions(timeout: 0.2)) }
        async let long: Result<Value, Error> = Result { try await c.call("x", .null, options: CallOptions(timeout: 10)) }
        let started = Date()
        let (a, b) = await (short, long)
        XCTAssertEqual(VRPCError.code(of: a.error), .deadlineExceeded)
        XCTAssertEqual((a.error as? VRPCError)?.message, "timeout error")
        // The long one waits for the dial, which fails on its own timeout.
        XCTAssertEqual((b.error as? VRPCError)?.message, "handshake: i/o timeout")
        XCTAssertGreaterThan(Date().timeIntervalSince(started), 0.8)
    }
}

private extension Result where Failure == Error {
    init(_ body: () async throws -> Success) async {
        do {
            self = .success(try await body())
        } catch {
            self = .failure(error)
        }
    }

    var error: Error? {
        if case .failure(let e) = self {
            return e
        }
        return nil
    }
}

extension IntegrationHarness {
    /// A TCP listener that never accepts: the kernel takes the connection,
    /// and the client's handshake is never answered.
    func silentListener() throws -> String {
        let l = socket(AF_INET, Sys.stream, 0)
        guard l >= 0 else {
            throw SocketError("socket")
        }
        var addr = sockaddr_in()
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_addr.s_addr = inet_addr("127.0.0.1")
        #if canImport(Darwin)
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        #endif
        var size = socklen_t(MemoryLayout<sockaddr_in>.size)
        let listening = withUnsafeMutablePointer(to: &addr) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
                socketBind(l, sa, size) == 0 && listen(l, 16) == 0 && getsockname(l, sa, &size) == 0
            }
        }
        guard listening else {
            Sys.closeFD(l)
            throw SocketError("listen")
        }
        onShutdown {
            Sys.closeFD(l)
        }
        return "127.0.0.1:\(UInt16(bigEndian: addr.sin_port))"
    }
}
