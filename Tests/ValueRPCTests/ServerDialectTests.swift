//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// A wire dialect of one's own end to end, and a mismatch: a server and a
/// client with the same custom field names and magic talk, and a peer
/// speaking the standard dialect is refused at the handshake, so a dialect
/// makes the protocol incompatible by design. Go's
/// `valueserver/dialect_test.go`.
///
/// Go installs its dialect process-wide (`valuerpc.DefaultDialect`); here a
/// dialect is an option of each server and client.
final class ServerDialectTests: XCTestCase {
    typealias RawPeer = ServerSessionTests.RawPeer

    /// TestCustomDialectEndToEnd.
    func testCustomDialectEndToEnd() async throws {
        var custom = Dialect()
        custom.magic = "ZZ"
        custom.magicField = "z"
        custom.messageTypeField = "q"
        custom.requestIdField = "r"
        custom.functionNameField = "f9"
        custom.argumentsField = "a9"
        custom.resultField = "x9"

        var serverOptions = ServerOptions()
        serverOptions.dialect = custom
        let server = VRPCServer(options: serverOptions)
        addTeardownBlock { server.closeNow() }
        try server.addFunction("echo") { _, args in args }
        let address = try server.listen("127.0.0.1:0")

        // (a) A matching client round-trips over the custom dialect.
        var clientOptions = ClientOptions()
        clientOptions.dialect = custom
        let c = try VRPCClient(address: address, options: clientOptions)
        addTeardownBlock { c.close() }
        let res = try await c.call("echo", "hi")
        XCTAssertEqual(res.string, "hi", "echo under the custom dialect")

        // (b) A standard-dialect handshake gets no answer from the custom-dialect server.
        let raw = try await RawPeer.dial(address, dialect: .standard)
        addTeardownBlock { raw.close() }
        raw.send(.handshakeRequest(clientId: 1, token: "", auth: Optional<Value>.none, raw.wire))
        switch await raw.next(within: 2) {
        case .message(let m)?:
            XCTFail("custom-dialect server answered a standard-dialect handshake (dialects should be incompatible): \(m)")
        case .closed?:
            break // refused with silence and the close, as a probe must be
        case nil:
            XCTFail("custom-dialect server neither answered nor closed a standard-dialect handshake within 2 s")
        }

        // (c) The same through the public API: a standard client does not get in.
        let standard = try VRPCClient(address: address)
        addTeardownBlock { standard.close() }
        do {
            try await standard.connect()
            XCTFail("a standard-dialect client connected to a custom-dialect server")
        } catch {
            // refused, as expected
        }
    }
}
