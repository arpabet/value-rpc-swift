//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
import ValueRPC
import ValueRPCResilience
import XCTest

/// The policies of `ValueRPCResilience` in a Swift client against the Go
/// conformance server over TCP: what Go's handlers answer and what they see
/// of a call the policies shaped.
final class ResilienceGoInteropTests: XCTestCase {
    private func client(_ interceptors: [ClientInterceptor]) throws -> VRPCClient {
        let server = try GoServer.get()
        var options = ClientOptions()
        options.timeout = 5
        options.interceptors = interceptors
        return try VRPCClient(address: server.tcp, options: options)
    }

    private func failure(_ body: () async throws -> Value) async -> VRPCError? {
        do {
            let v = try await body()
            XCTFail("expected a failure, got \(v)")
            return nil
        } catch let e as VRPCError {
            return e
        } catch {
            XCTFail("expected a VRPCError, got \(error)")
            return nil
        }
    }

    /// Go's "flaky" fails with `.unavailable` until it has been called often
    /// enough: the default predicate retries it.
    func testRetryOverAServerThatWarmsUp() async throws {
        let c = try client([Resilience.retry(maxAttempts: 4, baseBackoff: 0.005, maxBackoff: 0.02)])
        defer { c.close() }
        let key = "swift-retry-" + UUID().uuidString
        let n = try await c.call("flaky", [Value(key), 2])
        XCTAssertEqual(n, 3, "the third attempt answers")

        let few = try client([Resilience.retry(maxAttempts: 2, baseBackoff: 0.005)])
        defer { few.close() }
        let other = "swift-retry-" + UUID().uuidString
        let e = await failure { try await few.call("flaky", [Value(other), 5]) }
        XCTAssertEqual(e, VRPCError(.unavailable, "function flaky: warming up, call 2"))
        // Go's "boom" fails as Internal, which is not retried.
        let boom = await failure { try await c.call("boom") }
        XCTAssertEqual(boom?.code, .internal)
    }

    /// The policy's bound travels as the SLA, which is the Go handler's
    /// deadline, and ends a call that takes longer.
    func testTimeoutIsTheDeadlineOfGosHandler() async throws {
        let c = try client([Resilience.timeout(0.3)])
        defer { c.close() }
        let left = try await c.call("deadline").number?.int64Value ?? -2
        XCTAssertTrue(left > 200 && left <= 300, "\(left) ms")
        let started = Date()
        let e = await failure { try await c.call("slow") }
        // The client's timer and Go's deadline (both 300 ms) race.
        XCTAssertEqual(e?.code, .deadlineExceeded, "\(String(describing: e))")
        XCTAssertTrue(["timeout error", "function slow: context deadline exceeded"].contains(e?.message ?? ""),
                      "\(String(describing: e))")
        XCTAssertLessThan(Date().timeIntervalSince(started), 3)
        // A call's own sooner timeout stands.
        let own = try await c.call("deadline", .null, options: CallOptions(timeout: 0.1)).number?.int64Value ?? -2
        XCTAssertTrue(own > 0 && own <= 100, "\(own) ms")
    }

    /// Go's "fail" answers `.resourceExhausted`, which counts for the
    /// breaker: it opens after the threshold and fails fast, with Go's text.
    func testBreakerOverGosFailures() async throws {
        let c = try client([Resilience.circuitBreaker(failureThreshold: 2, cooldown: 60)])
        defer { c.close() }
        for _ in 0..<2 {
            let e = await failure { try await c.call("fail") }
            XCTAssertEqual(e, VRPCError(.resourceExhausted, "function fail: deliberate failure"))
        }
        let open = await failure { try await c.call("fail") }
        XCTAssertEqual(open, VRPCError(.unavailable, "circuit breaker open for \"fail\""))
        // A breaker per method: the others still go through.
        let sum = try await c.call("add", [2, 3])
        XCTAssertEqual(sum, 5)
    }

    /// The fallback answers in place of Go's failure.
    func testFallbackOverGosFailure() async throws {
        let c = try client([Resilience.fallback { method, _, _, error in
            Value("fallback for \(method): \(VRPCError.code(of: error))")
        }])
        defer { c.close() }
        let v = try await c.call("fail")
        XCTAssertEqual(v, "fallback for fail: ResourceExhausted")
        let greeting = try await c.call("greet", ["Swift"])
        XCTAssertEqual(greeting, "Hello, Swift!")
    }
}
