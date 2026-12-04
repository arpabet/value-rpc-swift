//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
import ValueRPC
import ValueRPCResilience
import XCTest

/// Go's resilience/integration_test.go (value-rpc v1.7.2): the policies in
/// a real client, over a real connection to a real server (Swift's, over
/// `mem://`, as Go's `NewMemServer`/`NewMemClient`), through the public API
/// with the system clock.
final class IntegrationTests: XCTestCase {

    /// Go: TestRetryEndToEnd. Wires `retry` into a real client with
    /// `ClientOptions.interceptors` (Go's `WithInterceptors`) and confirms it
    /// transparently recovers a transient failure over an actual connection.
    func testRetryEndToEnd() async throws {
        let calls = Counter()
        let server = VRPCServer()
        defer { server.closeNow() }
        try server.addFunction("flaky") { _, _ in
            if calls.increment() < 3 {
                throw VRPCError(.unavailable, "transient")
            }
            return "ok"
        }
        let address = try server.listen("mem://resilience-e2e-" + UUID().uuidString)

        var options = ClientOptions()
        options.interceptors = [
            Resilience.retry(maxAttempts: 5, baseBackoff: 0.001, maxBackoff: 0.005),
        ]
        let client = try VRPCClient(address: address, options: options)
        defer { client.close() }
        try await client.connect()

        let res = try await client.call("flaky")
        XCTAssertEqual(res.string, "ok")
        XCTAssertEqual(calls.value, 3, "server saw \(calls.value) calls, want 3 (2 transient + 1 success)")
    }
}

/// Go's resilience/example_test.go (value-rpc v1.7.2): its two examples, as
/// tests of what they print (Go's `// Output:`).
final class ExampleTests: XCTestCase {

    /// Go: Example. Wires a governance chain into a client and shows `retry`
    /// transparently recovering a transient failure. The chain is, outermost
    /// first: circuit breaker → retry → per-attempt timeout → the call.
    ///
    /// ```swift
    /// var options = ClientOptions()
    /// options.interceptors = [
    ///     Resilience.circuitBreaker(),
    ///     Resilience.retry(maxAttempts: 5, baseBackoff: 0.001, maxBackoff: 0.01),
    ///     Resilience.timeout(1),
    /// ]
    /// let client = try VRPCClient(address: address, options: options)
    /// let res = try await client.call("getQuote")
    /// ```
    func testExample() async throws {
        let server = VRPCServer()
        defer { server.closeNow() }
        let attempts = Counter()
        try server.addFunction("getQuote") { _, _ in
            if attempts.increment() < 3 {
                throw VRPCError(.unavailable, "warming up") // transient
            }
            return "hello"
        }
        let address = try server.listen("mem://resilience-example-" + UUID().uuidString)

        var options = ClientOptions()
        options.interceptors = [
            Resilience.circuitBreaker(),
            Resilience.retry(maxAttempts: 5, baseBackoff: 0.001, maxBackoff: 0.01),
            Resilience.timeout(1),
        ]
        let client = try VRPCClient(address: address, options: options)
        defer { client.close() }
        try await client.connect()

        let res = try await client.call("getQuote")
        var output = ""
        print(res.string ?? "\(res)", to: &output)
        print("server attempts:", attempts.value, to: &output)
        XCTAssertEqual(output, "hello\nserver attempts: 3\n")
    }

    /// Go: Example_fallback. Returns a default value when the call fails
    /// instead of surfacing the error to the caller.
    ///
    /// ```swift
    /// options.interceptors = [
    ///     Resilience.fallback { _, _, _, _ in "cached" },
    /// ]
    /// ```
    func testExampleFallback() async throws {
        let server = VRPCServer()
        defer { server.closeNow() }
        try server.addFunction("risky") { _, _ in
            throw VRPCError(.internal, "boom")
        }
        let address = try server.listen("mem://resilience-fallback-" + UUID().uuidString)

        var options = ClientOptions()
        options.interceptors = [
            Resilience.fallback { _, _, _, _ in "cached" },
        ]
        let client = try VRPCClient(address: address, options: options)
        defer { client.close() }
        try await client.connect()

        let res = try await client.call("risky")
        var output = ""
        print(res.string ?? "\(res)", to: &output)
        XCTAssertEqual(output, "cached\n")
    }
}
