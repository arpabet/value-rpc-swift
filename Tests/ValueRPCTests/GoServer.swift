//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import Foundation
import XCTest

/// The Go conformance server (`conformance/server`, value-rpc v1.7.2), built
/// and started once per test run. Its standard input is a pipe; it exits when
/// the test process does. Tests that need it skip when Go is not installed.
/// `VRPC_GO_SERVER` may name a binary built beforehand. The Go programs are
/// built with `-buildvcs=false`: a checkout that git refuses to read, as in a
/// CI container where it belongs to another user, fails Go's VCS stamping.
final class GoServer: @unchecked Sendable {
    static let shared: Result<GoServer, Error> = Result { try GoServer() }

    /// The started server, or a skip when there is none.
    static func get() throws -> GoServer {
        switch shared {
        case .success(let s):
            return s
        case .failure(let e):
            throw XCTSkip("Go conformance server unavailable: \(e)")
        }
    }

    let process: Process
    private let input: Pipe
    private(set) var listening: [String: String] = [:]
    private(set) var tls: [String: String] = [:]

    var tcp: String { listening["tcp"]! }
    var ws: String { listening["ws"]! }
    var wss: String { listening["wss"]! }
    var tlsAddress: String { listening["tls"]! }
    /// The authority of the TLS listeners' certificates, DER.
    var caDER: [UInt8] { Array(Data(base64Encoded: tls["ca"]!)!) }

    static var conformanceDirectory: URL {
        URL(fileURLWithPath: #filePath).deletingLastPathComponent().deletingLastPathComponent()
            .deletingLastPathComponent().appendingPathComponent("conformance")
    }

    private init() throws {
        let binary: String
        if let given = ProcessInfo.processInfo.environment["VRPC_GO_SERVER"] {
            binary = given
        } else {
            binary = try GoServer.build("server")
        }
        process = Process()
        process.executableURL = URL(fileURLWithPath: binary)
        input = Pipe()
        let output = Pipe()
        process.standardInput = input
        process.standardOutput = output
        process.standardError = FileHandle.standardError
        try process.run()
        var text = ""
        let reader = output.fileHandleForReading
        while !text.contains("READY\n") {
            let chunk = reader.availableData
            if chunk.isEmpty {
                throw TestError("conformance server exited before READY: \(text)")
            }
            text += String(decoding: chunk, as: UTF8.self)
        }
        for line in text.split(separator: "\n") {
            let parts = line.split(separator: " ", maxSplits: 2).map(String.init)
            if parts.count == 3 && parts[0] == "LISTENING" {
                listening[parts[1]] = parts[2]
            } else if parts.count == 3 && parts[0] == "TLS" {
                tls[parts[1]] = parts[2]
            }
        }
    }

    /// Builds the Go program of `conformance/<package>` into the temporary
    /// directory, from where it is deleted when the test process exits.
    static func build(_ package: String) throws -> String {
        let binary = NSTemporaryDirectory() + "vrpc-go-conformance-\(package)-\(getpid())"
        BuiltPrograms.removeAtExit(binary)
        try run(["go", "build", "-buildvcs=false", "-o", binary, "./" + package], in: conformanceDirectory)
        return binary
    }

    static func run(_ arguments: [String], in directory: URL) throws {
        let p = Process()
        p.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        p.arguments = arguments
        p.currentDirectoryURL = directory
        try p.run()
        p.waitUntilExit()
        if p.terminationStatus != 0 {
            throw TestError("\(arguments.joined(separator: " ")) failed: \(p.terminationStatus)")
        }
    }
}

/// The Go programs a test run built (13 MB each), deleted when it exits,
/// where before they piled up in the temporary directory run after run. A
/// program still running then is not disturbed: it was unlinked, not stopped.
private enum BuiltPrograms {
    private static let lock = NSLock()
    private static var paths: [String] = []
    private static let registered: Void = {
        atexit {
            BuiltPrograms.removeAll()
        }
    }()

    static func removeAtExit(_ path: String) {
        _ = registered
        lock.lock()
        paths.append(path)
        lock.unlock()
    }

    static func removeAll() {
        lock.lock()
        let all = paths
        paths = []
        lock.unlock()
        for path in all {
            unlink(path)
        }
    }
}

struct TestError: Error, CustomStringConvertible {
    let description: String

    init(_ description: String) {
        self.description = description
    }
}
