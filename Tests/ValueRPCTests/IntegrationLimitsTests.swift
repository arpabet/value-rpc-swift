//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Go's valueserver/integration_test.go (value-rpc v1.7.2), part 3: the
/// server's limits on concurrent requests and streams and on the size of a
/// frame, set per server. Go sets the first two through package variables
/// (`valueserver.MaxConcurrentRequests`, `MaxConcurrentStreams`); Swift has
/// only the per-server `ServerOptions`, which take their place.
final class IntegrationLimitsTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// Calls `name` `n` times at once on `c`; the tasks, and the errors as
    /// they come.
    private func flood(_ c: VRPCClient, _ name: String, _ n: Int,
                       errors: IntegrationBox<[Error]>, ok: IntegrationBox<Int>) -> [Task<Void, Never>] {
        (0..<n).map { _ in
            Task {
                do {
                    _ = try await c.call(name)
                    ok.update { $0 += 1 }
                } catch {
                    errors.update { $0.append(error) }
                }
            }
        }
    }

    /// Go: TestMaxConcurrentRequestsRejectsFlood: over the cap, requests are
    /// refused at once (not queued); the accepted ones complete; no more
    /// handlers than the cap ever run at once.
    func testMaxConcurrentRequestsRejectsFlood() async throws {
        let cap = 4
        let release = IntegrationGate()
        defer { release.open() }
        let active = IntegrationBox((now: 0, max: 0))
        let (_, address) = try h.serve(options: { $0.maxConcurrentRequests = cap }) { s in
            try s.addFunction("hold") { _, _ in
                active.update { a in
                    a.now += 1
                    a.max = Swift.max(a.max, a.now)
                }
                await release.wait() // holds the slot until the test releases it
                active.update { $0.now -= 1 }
                return "ok"
            }
        }
        let c = try h.client(address) { $0.timeout = 5 }
        try await c.connect()

        let n = 12
        let errors = IntegrationBox<[Error]>([])
        let ok = IntegrationBox(0)
        let calls = flood(c, "hold", n, errors: errors, ok: ok)
        // The requests over the cap are refused promptly.
        try await h.waitFor("\(n - cap) refusals", timeout: 4) { errors.value.count >= n - cap }
        release.open() // lets the accepted handlers finish
        try await h.within(4, "the accepted calls") {
            for t in calls {
                await t.value
            }
        }
        XCTAssertEqual(ok.value, cap, "accepted")
        XCTAssertEqual(errors.value.count, n - cap, "refused")
        XCTAssertLessThanOrEqual(active.value.max, cap, "handlers that ran at once")
        for e in errors.value {
            XCTAssertEqual(e as? VRPCError,
                           VRPCError(.resourceExhausted, "server busy: too many concurrent requests (max \(cap))"))
        }
    }

    /// Go: TestMaxConcurrentStreamsRejectsExcess: streams beyond the cap are
    /// refused; a stream that ends frees its slot.
    func testMaxConcurrentStreamsRejectsExcess() async throws {
        let cap = 3
        let release = IntegrationGate()
        defer { release.open() }
        let (_, address) = try h.serve(options: { $0.maxConcurrentStreams = cap }) { s in
            try s.addOutgoingStream("hold") { _, _, out in
                out.establish() // Go's handler returns its channel at once: the stream is open
                try await release.waitOrCancel() // held open until the test releases it
            }
        }
        let c = try h.client(address) { $0.timeout = 5 }

        // Exactly `cap` streams, each held open by its handler. The handles
        // are kept: dropping one would cancel its stream.
        var open: [ValueStream] = []
        for i in 0..<cap {
            do {
                open.append(try await c.getStream("hold"))
            } catch {
                XCTFail("stream \(i) should open under the cap: \(error)")
                return
            }
        }
        // One more is refused.
        await h.expectError(.resourceExhausted, "server busy: too many concurrent streams (max \(cap))") {
            try await c.getStream("hold")
        }

        // Releasing the held streams frees their slots; a new stream then opens.
        release.open()
        let deadline = Date().addingTimeInterval(4)
        var last: Error?
        while true {
            do {
                let s = try await c.getStream("hold")
                withExtendedLifetime(s) {}
                break
            } catch {
                last = error
            }
            if Date() > deadline {
                XCTFail("stream slot not freed after the streams ended: \(String(describing: last))")
                return
            }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        withExtendedLifetime(open) {}
    }

    /// Go: TestServerOptionPerInstance (#12): the limit is the server's own,
    /// read at construction. Go checks it against the package default; here
    /// a second server with the default options takes the same flood.
    func testServerOptionPerInstance() async throws {
        let limit = 2
        let n = 6
        let release = IntegrationGate()
        defer { release.open() }
        let running = IntegrationBox(0)
        let register: (VRPCServer) throws -> Void = { s in
            try s.addFunction("hold") { _, _ in
                running.update { $0 += 1 }
                await release.wait()
                return "ok"
            }
        }
        let (_, limited) = try h.serve(options: { $0.maxConcurrentRequests = limit }, register)
        let (_, unlimited) = try h.serve(register)
        let a = try h.client(limited) { $0.timeout = 5 }
        let b = try h.client(unlimited) { $0.timeout = 5 }

        let errorsA = IntegrationBox<[Error]>([])
        let okA = IntegrationBox(0)
        let callsA = flood(a, "hold", n, errors: errorsA, ok: okA)
        try await h.waitFor("\(n - limit) refusals: the per-server limit applied", timeout: 4) {
            errorsA.value.count >= n - limit
        }
        let errorsB = IntegrationBox<[Error]>([])
        let okB = IntegrationBox(0)
        let callsB = flood(b, "hold", n, errors: errorsB, ok: okB)
        // All of B's calls run at once (with A's two): B's limit is the default.
        try await h.waitFor("every handler of the server with default options to run", timeout: 4) {
            running.value == limit + n
        }
        XCTAssertEqual(errorsB.value.count, 0, "the default server refused: \(errorsB.value)")

        release.open()
        try await h.within(4, "the accepted calls") {
            for t in callsA + callsB {
                await t.value
            }
        }
        XCTAssertEqual(okA.value, limit)
        XCTAssertEqual(errorsA.value.count, n - limit)
        XCTAssertEqual(okB.value, n)
        for e in errorsA.value {
            XCTAssertEqual(e as? VRPCError,
                           VRPCError(.resourceExhausted, "server busy: too many concurrent requests (max \(limit))"))
        }
    }

    /// Go: TestServerMaxFrameSizeOption: the server's own frame limit is
    /// enforced on what it reads. Over TCP: frames exist on a byte stream
    /// only. A frame over the limit costs the client its connection, so the
    /// call fails fast as on any lost connection (Go's ErrConnectionLost).
    func testServerMaxFrameSizeOption() async throws {
        let echo: (VRPCServer) throws -> Void = { s in
            try s.addFunction("echo") { _, args in
                args
            }
        }
        let (_, address) = try h.serve(over: .tcp, options: { $0.maxFrameSize = 256 }, echo)
        let c = try h.client(address) { $0.timeout = 1 }

        // A small message is under the limit and round-trips.
        let small = try await c.call("echo", "hi")
        XCTAssertEqual(small.string, "hi")
        // A message over the server's 256 bytes is refused by its frame check.
        let big = Value(String(repeating: "x", count: 4096))
        await h.expectError(.unavailable, "connection lost during reconnect") {
            try await c.call("echo", big)
        }

        // Under the default limit (16 MiB) the same message goes through.
        let (_, roomy) = try h.serve(over: .tcp, echo)
        let d = try h.client(roomy) { $0.timeout = 1 }
        let echoed = try await d.call("echo", big)
        XCTAssertEqual(echoed, big)
    }
}
