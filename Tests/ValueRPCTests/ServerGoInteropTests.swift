//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import VRPCConformance
import XCTest

/// The Go client driver (`conformance/client`, value-rpc v1.7.2) against the
/// Swift server with the functions of the Go conformance server, over TCP;
/// the subclasses run the same over WebSocket, with either codec.
/// `VRPC_GO_CLIENT` may name a driver built beforehand; the tests skip when
/// Go is not installed.
class ServerGoInteropTests: XCTestCase {
    /// Where the server listens.
    var listenAddress: String {
        "127.0.0.1:0"
    }

    /// The driver's arguments to reach the address the server returned.
    func target(_ address: String) -> [String] {
        ["-tcp", address]
    }

    /// Settings of the transport.
    func configureServer(_ options: inout ServerOptions) throws {}

    static let driver: Result<String, Error> = Result {
        if let given = ProcessInfo.processInfo.environment["VRPC_GO_CLIENT"] {
            return given
        }
        let binary = NSTemporaryDirectory() + "vrpc-go-conformance-client-\(getpid())"
        try GoServer.run(["go", "build", "-o", binary, "./client"], in: GoServer.conformanceDirectory)
        return binary
    }

    func driver() throws -> String {
        switch ServerGoInteropTests.driver {
        case .success(let path):
            return path
        case .failure(let e):
            throw XCTSkip("Go conformance client unavailable: \(e)")
        }
    }

    /// Serves the conformance functions on a fresh TCP port for `body`.
    func serving(_ configure: (inout ServerOptions) -> Void = { _ in },
                 _ body: (String) async throws -> Void) async throws {
        var options = ServerOptions()
        try configureServer(&options)
        configure(&options)
        let server = VRPCServer(options: options)
        try register(server, Shared())
        let address = try server.listen(listenAddress)
        do {
            try await body(address)
        } catch {
            await server.close()
            throw error
        }
        await server.close()
    }

    /// Runs the driver with `arguments`; its exit status and output.
    func drive(_ arguments: [String]) async throws -> (status: Int32, output: String) {
        let path = try driver()
        return try await withCheckedThrowingContinuation { continuation in
            let p = Process()
            p.executableURL = URL(fileURLWithPath: path)
            p.arguments = arguments
            let out = Pipe()
            p.standardOutput = out
            p.standardError = out
            let collected = Collected()
            out.fileHandleForReading.readabilityHandler = { h in
                let chunk = h.availableData
                if chunk.isEmpty {
                    h.readabilityHandler = nil
                } else {
                    collected.append(chunk)
                }
            }
            p.terminationHandler = { p in
                out.fileHandleForReading.readabilityHandler = nil
                let rest = out.fileHandleForReading.readDataToEndOfFile()
                collected.append(rest)
                continuation.resume(returning: (p.terminationStatus, collected.text))
            }
            do {
                try p.run()
            } catch {
                continuation.resume(throwing: error)
            }
        }
    }

    /// Runs `scenarios` and expects each of them reported as passed.
    func expectPassing(_ address: String, _ scenarios: [String], extra: [String] = [],
                       file: StaticString = #filePath, line: UInt = #line) async throws {
        let (status, output) = try await drive(target(address) + extra + scenarios)
        XCTAssertEqual(status, 0, output, file: file, line: line)
        for s in scenarios {
            let expected = "OK " + s.replacingOccurrences(of: ":", with: " ")
            XCTAssertTrue(output.split(separator: "\n").contains { $0.hasPrefix(expected) },
                          "\(expected) missing in:\n\(output)", file: file, line: line)
        }
    }

    func testCallsAndStreams() async throws {
        try await serving { address in
            try await expectPassing(address, [
                "calls", "sequential:200", "concurrent:16x50", "big:1048576", "chatend:6000", "typed",
                "streams", "upload:20000", "chat", "metadata", "whoami:", "deadline", "cancel",
            ])
        }
    }

    func testResumeAndReverse() async throws {
        try await serving { address in
            try await expectPassing(address, ["resume", "reverse"])
        }
    }

    func testCredential() async throws {
        try await serving { address in
            try await expectPassing(address, ["whoami:tester"], extra: ["-credential", "secret"])
            let (status, output) = try await drive(target(address) + ["-credential", "wrong", "whoami:tester"])
            XCTAssertEqual(status, 1, output)
            XCTAssertTrue(output.contains("handshake: vrpc Unauthenticated: authentication failed"), output)
        }
    }

    func testDialect() async throws {
        // The driver speaks the standard dialect: a server with other field
        // names cannot understand its handshake and closes the connection.
        var dialect = Dialect()
        dialect.messageTypeField = "type"
        dialect.requestIdField = "id"
        try await serving({ o in
            o.dialect = dialect
            o.handshakeTimeout = 1
        }) { address in
            let (status, output) = try await drive(target(address) + ["-connect-timeout", "2000", "calls"])
            XCTAssertNotEqual(status, 0, output)
        }
    }
}

/// The same over WebSocket with MessagePack.
final class ServerGoWebSocketTests: ServerGoInteropTests {
    override var listenAddress: String {
        "ws://127.0.0.1:0/rpc"
    }

    override func target(_ address: String) -> [String] {
        ["-ws", address]
    }
}

/// The same over WebSocket with JSON.
final class ServerGoWebSocketJSONTests: ServerGoInteropTests {
    override var listenAddress: String {
        "ws://127.0.0.1:0/rpc"
    }

    override func target(_ address: String) -> [String] {
        ["-ws", address, "-codec", "json"]
    }
}

#if os(macOS)
/// The same over TLS, with the test authority's certificates; the driver
/// trusts the authority. (Its WebSocket client has no TLS settings, so
/// `wss://` is the Swift client's to test against the Go server.)
class ServerGoTLSTests: ServerGoInteropTests {
    override var listenAddress: String {
        "tls://127.0.0.1:0"
    }

    override func target(_ address: String) -> [String] {
        let pki = try? TestPKI.get()
        return ["-tls", String(address.dropFirst("tls://".count)), "-ca", pki?.path("root.pem") ?? ""]
    }

    override func configureServer(_ options: inout ServerOptions) throws {
        options.tls = VRPCTLS(identity: try TestPKI.get().server)
    }
}

/// The same over mutual TLS: the server requires the client's certificate,
/// whose name `tls.cn` reads.
final class ServerGoMutualTLSTests: ServerGoTLSTests {
    override func target(_ address: String) -> [String] {
        let pki = try? TestPKI.get()
        return super.target(address) + ["-cert", pki?.path("client.pem") ?? "", "-key", pki?.path("client.key") ?? ""]
    }

    override func configureServer(_ options: inout ServerOptions) throws {
        let pki = try TestPKI.get()
        options.tls = VRPCTLS(trustedRoots: [pki.rootDER], identity: pki.server, clientAuthentication: .require)
    }

    func testCommonName() async throws {
        try await serving { address in
            try await expectPassing(address, ["tlscn:vrpc-test-client"])
        }
    }
}
#endif

/// Bytes a pipe's handler collects while the test waits.
final class Collected: @unchecked Sendable {
    private let lock = NSLock()
    private var data = Data()

    func append(_ chunk: Data) {
        lock.lock()
        data.append(chunk)
        lock.unlock()
    }

    var text: String {
        lock.lock()
        defer { lock.unlock() }
        return String(decoding: data, as: UTF8.self)
    }
}
