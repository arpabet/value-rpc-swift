//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// `VRPCClient.reconnect()`, Go's `Reconnect()`: what sets a reconnect made
/// on purpose apart from a lost connection.
final class ClientReconnectTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    func testReconnect() async throws {
        let (server, address) = try h.serve(over: .tcp) { s in
            try s.addFunction("ping") { _, _ in "pong" }
        }
        let recorder = ClientErrorHandlerTests.Recorder()
        let c = try h.client(address) { $0.errorHandler = recorder }

        // Without a connection it connects; nothing is counted.
        try await c.reconnect()
        XCTAssertTrue(c.isConnected)
        XCTAssertEqual(c.reconnects, 0)

        // A new connection, the same session (resumed with the next link).
        try await c.reconnect()
        XCTAssertEqual(c.reconnects, 1)
        var res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong")

        // At once: each takes the connection it finds, or shares the dial.
        async let a: Void = c.reconnect()
        async let b: Void = c.reconnect()
        _ = try await (a, b)
        XCTAssertTrue((2...3).contains(c.reconnects), "reconnects: \(c.reconnects)")
        res = try await c.call("ping")
        XCTAssertEqual(res.string, "pong")
        XCTAssertEqual(server.sessionCount, 1, "every reconnect resumed the one session")
        let settled = await ServerSessionTests.eventually { server.connectionCount == 1 }
        XCTAssertTrue(settled, "the server still holds replaced connections: \(server.connectionCount)")

        // On purpose: not a bad connection.
        XCTAssertTrue(recorder.all.isEmpty, "\(recorder.all)")

        c.close()
        do {
            try await c.reconnect()
            XCTFail("a closed client reconnected")
        } catch let e as VRPCError {
            XCTAssertEqual(e, VRPCError.clientClosed)
        }
    }
}
