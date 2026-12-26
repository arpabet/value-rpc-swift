//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if os(macOS)
import ArpabetValue
import Foundation
import Security
@testable import ValueRPC
import XCTest

/// Certificates for the tests, made with openssl once per run: an authority,
/// an intermediate of it that signed the server's certificate (127.0.0.1 and
/// localhost), a client's certificate, a client's of an authority nobody
/// trusts, and a server's that nobody signed and that carries no name.
/// `VRPC_OPENSSL` may name the openssl to use. The tests skip without
/// one, and before macOS 15 (PKCS #12 import without the keychain).
final class TestPKI: @unchecked Sendable {
    static let password = "vrpc"
    static let shared: Result<TestPKI, Error> = Result { try TestPKI() }

    static func get() throws -> TestPKI {
        guard #available(macOS 15.0, *) else {
            throw XCTSkip("PKCS #12 import without the keychain needs macOS 15")
        }
        switch shared {
        case .success(let pki):
            return pki
        case .failure(let e):
            throw XCTSkip("test certificates unavailable: \(e)")
        }
    }

    /// Where the files are: root.pem, client.pem and client.key among them.
    let directory: URL
    let rootDER: [UInt8]
    /// 127.0.0.1 and localhost, by the intermediate, which comes with it.
    let server: VRPCIdentity
    /// "vrpc-test-client", by the authority.
    let client: VRPCIdentity
    /// "vrpc-stranger", by an authority of its own.
    let stranger: VRPCIdentity
    /// "vrpc-bare": signed by itself, for no host name and no address — a
    /// server known by its key alone.
    let bare: VRPCIdentity

    func path(_ file: String) -> String {
        directory.appendingPathComponent(file).path
    }

    /// The DER of the certificate in a PEM file of the directory.
    func der(_ file: String) throws -> [UInt8] {
        let text = try String(contentsOf: directory.appendingPathComponent(file), encoding: .utf8)
        let body = text.split(separator: "\n").filter { !$0.hasPrefix("-----") }.joined()
        guard let data = Data(base64Encoded: body) else {
            throw TestError("\(file): not PEM")
        }
        return Array(data)
    }

    private init() throws {
        let openssl = try TestPKI.openssl()
        let dir = URL(fileURLWithPath: NSTemporaryDirectory())
            .appendingPathComponent("vrpc-test-pki-\(getpid())-\(UUID().uuidString.prefix(8))")
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let extensions = [
            "ca.ext": "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign,digitalSignature\n",
            "intermediate.ext":
                "basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign,cRLSign,digitalSignature\n",
            "server.ext": "basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                + "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\n",
            "client.ext": "basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n",
            "bare.ext": "basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n",
        ]
        for (name, text) in extensions {
            try text.write(to: dir.appendingPathComponent(name), atomically: true, encoding: .utf8)
        }
        func run(_ arguments: [String]) throws {
            let p = Process()
            p.executableURL = URL(fileURLWithPath: openssl)
            p.arguments = arguments
            p.currentDirectoryURL = dir
            let errors = Pipe()
            p.standardOutput = FileHandle.nullDevice
            p.standardError = errors
            try p.run()
            let text = String(decoding: errors.fileHandleForReading.readDataToEndOfFile(), as: UTF8.self)
            p.waitUntilExit()
            if p.terminationStatus != 0 {
                throw TestError("openssl \(arguments.joined(separator: " ")): \(text)")
            }
        }
        // EC P-256 by name (LibreSSL writes the curve's parameters otherwise).
        func certificate(_ name: String, _ commonName: String, by signer: String?, _ ext: String, _ serial: Int) throws {
            try run(["genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256",
                     "-pkeyopt", "ec_param_enc:named_curve", "-out", name + ".key"])
            try run(["req", "-new", "-key", name + ".key", "-subj", "/CN=" + commonName, "-out", name + ".csr"])
            var sign = ["x509", "-req", "-in", name + ".csr", "-days", "2", "-sha256", "-extfile", ext,
                        "-set_serial", String(serial), "-out", name + ".pem"]
            if let signer {
                sign += ["-CA", signer + ".pem", "-CAkey", signer + ".key"]
            } else {
                sign += ["-signkey", name + ".key"]
            }
            try run(sign)
        }
        func identity(_ name: String, with more: [String] = []) throws -> VRPCIdentity {
            try run(["pkcs12", "-export", "-inkey", name + ".key", "-in", name + ".pem",
                     "-passout", "pass:" + TestPKI.password, "-out", name + ".p12"] + more)
            let data = try Data(contentsOf: dir.appendingPathComponent(name + ".p12"))
            return try VRPCIdentity.pkcs12(Array(data), password: TestPKI.password)
        }
        try certificate("root", "vrpc-test-ca", by: nil, "ca.ext", 1)
        try certificate("intermediate", "vrpc-test-intermediate", by: "root", "intermediate.ext", 2)
        try certificate("server", "127.0.0.1", by: "intermediate", "server.ext", 3)
        try certificate("client", "vrpc-test-client", by: "root", "client.ext", 4)
        try certificate("stranger-ca", "vrpc-stranger-ca", by: nil, "ca.ext", 5)
        try certificate("stranger", "vrpc-stranger", by: "stranger-ca", "client.ext", 6)
        try certificate("bare", "vrpc-bare", by: nil, "bare.ext", 7)
        try run(["x509", "-in", "root.pem", "-outform", "DER", "-out", "root.der"])
        directory = dir
        rootDER = Array(try Data(contentsOf: dir.appendingPathComponent("root.der")))
        server = try identity("server", with: ["-certfile", "intermediate.pem"])
        client = try identity("client")
        stranger = try identity("stranger")
        bare = try identity("bare")
    }

    static func openssl() throws -> String {
        if let given = ProcessInfo.processInfo.environment["VRPC_OPENSSL"] {
            return given
        }
        for p in ["/opt/homebrew/bin/openssl", "/usr/local/bin/openssl", "/usr/bin/openssl"]
            where FileManager.default.isExecutableFile(atPath: p) {
            return p
        }
        throw TestError("no openssl")
    }
}

/// `tls://` and `wss://` between a Swift client and a Swift server, on
/// Network.framework: Go's `NewTLSServer`, `NewTLSClient`, mutual TLS with
/// `PeerCertificates`, and the failures Go logs and returns.
final class TLSTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    /// A server of echo, count and upper on `address`, with the server's
    /// certificate; the server and the address bound.
    private func serve(_ address: String = "tls://127.0.0.1:0",
                       _ configure: (inout ServerOptions) -> Void = { _ in }) throws -> (server: VRPCServer, address: String) {
        let pki = try TestPKI.get()
        let server = h.server { o in
            o.tls = VRPCTLS(identity: pki.server)
            configure(&o)
        }
        try server.addFunction("echo") { _, args in args }
        try server.addOutgoingStream("count") { _, args, out in
            let n = args.list?.value(at: 0).number?.int64Value ?? 0
            for i in 0..<n {
                try await out.send(.number(.long(i)))
            }
        }
        try server.addChat("upper") { _, _, input, out in
            for try await v in input {
                try await out.send(.string(StringValue((v.string ?? "").uppercased())))
            }
        }
        return (server, try server.listen(address))
    }

    /// A client of `address` that trusts the test authority.
    private func client(_ address: String, _ configure: (inout ClientOptions) -> Void = { _ in }) throws -> VRPCClient {
        let pki = try TestPKI.get()
        return try h.client(address) { o in
            o.timeout = 10
            o.dialTimeout = 5
            o.tls = VRPCTLS(trustedRoots: [pki.rootDER])
            configure(&o)
        }
    }

    /// Calls, a big message, a stream and a chat.
    private func exercise(_ c: VRPCClient, file: StaticString = #filePath, line: UInt = #line) async throws {
        let value: Value = ["text": "over TLS", "n": 42, "list": [1.5, true]]
        let echoed = try await c.call("echo", value)
        XCTAssertEqual(echoed, value, file: file, line: line)
        let big = Value.string(StringValue(String(repeating: "x", count: 1 << 20)))
        let bigEcho = try await c.call("echo", big)
        XCTAssertEqual(bigEcho, big, file: file, line: line)
        let stream = try await c.getStream("count", [20_000])
        var n: Int64 = 0
        for try await v in stream {
            if v.number?.int64Value != n {
                XCTFail("value \(n): \(v)", file: file, line: line)
                break
            }
            n += 1
        }
        XCTAssertEqual(n, 20_000, file: file, line: line)
        let chat = try await c.chat("upper")
        try await chat.outgoing.send("abc")
        let first = try await chat.incoming.next()
        XCTAssertEqual(first, "ABC", file: file, line: line)
        try await chat.outgoing.finish()
        let end = try await chat.incoming.next()
        XCTAssertNil(end, file: file, line: line)
    }

    /// Expects a call to `address` to fail with an error that contains `text`.
    private func expectFailure(_ address: String, contains text: String, file: StaticString = #filePath,
                               line: UInt = #line, _ configure: (inout ClientOptions) -> Void) async throws {
        let c = try client(address, configure)
        do {
            _ = try await c.call("echo", "x")
            XCTFail("the call went through", file: file, line: line)
        } catch {
            XCTAssertTrue("\(error)".contains(text), "\(error)", file: file, line: line)
        }
        c.close()
    }

    func testRoundTrip() async throws {
        let seen = IntegrationBox<ConnectionInfo?>(nil)
        let (_, address) = try serve { o in
            o.connectAuthorizer = { info in seen.set(info) }
        }
        XCTAssertTrue(address.hasPrefix("tls://127.0.0.1:"), address)
        XCTAssertNotEqual(address, "tls://127.0.0.1:0")
        let c = try client(address)
        try await exercise(c)
        let info = try XCTUnwrap(seen.value)
        XCTAssertEqual(info.transport, "tls")
        XCTAssertTrue(info.remoteAddress.hasPrefix("127.0.0.1:"), info.remoteAddress)
        XCTAssertEqual("tls://" + info.localAddress, address)
        XCTAssertTrue(info.peerCertificates.isEmpty, "no client certificate was asked for")
        XCTAssertNil(info.peerCommonName)
    }

    func testServerNames() async throws {
        let (_, address) = try serve()
        let port = address.split(separator: ":").last!
        // By the name in the address, which the certificate carries.
        var c = try client("tls://localhost:\(port)")
        var res = try await c.call("echo", "localhost")
        XCTAssertEqual(res, "localhost")
        c.close()
        // By a name of one's own: the certificate's, or not.
        c = try client(address) { $0.tls?.serverName = "localhost" }
        res = try await c.call("echo", "named")
        XCTAssertEqual(res, "named")
        c.close()
        try await expectFailure(address, contains: "dial tls 127.0.0.1:\(port): tls: failed to verify certificate: ") {
            $0.tls?.serverName = "example.com"
        }
    }

    func testUntrustedServer() async throws {
        let (_, address) = try serve()
        let hostPort = address.dropFirst("tls://".count)
        // The system's roots, which do not hold the test authority.
        try await expectFailure(address, contains: "dial tls \(hostPort): tls: failed to verify certificate: ") {
            $0.tls = nil
        }
        // Another authority in place of the system's roots.
        let pki = try TestPKI.get()
        let other = try pki.der("stranger-ca.pem")
        try await expectFailure(address, contains: "dial tls \(hostPort): tls: failed to verify certificate: ") {
            $0.tls = VRPCTLS(trustedRoots: [other])
        }
        // Not verifying at all.
        let c = try client(address) { o in
            o.tls = VRPCTLS(insecureSkipVerify: true)
        }
        let res = try await c.call("echo", "anyway")
        XCTAssertEqual(res, "anyway")
    }

    func testMutualTLS() async throws {
        let pki = try TestPKI.get()
        let seen = IntegrationBox<[ConnectionInfo]>([])
        let logger = IntegrationLogger()
        let (_, address) = try serve { o in
            o.tls?.clientAuthentication = .require
            o.tls?.trustedRoots = [pki.rootDER]
            o.logger = logger
            o.connectAuthorizer = { info in
                seen.update { $0.append(info) }
                if info.peerCommonName != "vrpc-test-client" {
                    throw VRPCError(.unauthenticated, "not the test client")
                }
            }
        }
        let c = try client(address) { $0.tls?.identity = pki.client }
        try await exercise(c)
        let info = try XCTUnwrap(seen.value.first)
        XCTAssertEqual(info.peerCommonName, "vrpc-test-client")
        XCTAssertEqual(info.peerCertificates.count, 1, "the client sends its own certificate")
        XCTAssertEqual(seen.value.count, 1)

        // Without a certificate, and with one of an authority not trusted:
        // the server's handshake fails, which it logs as Go does.
        for identity in [nil, pki.stranger] {
            let before = logger.entries.count
            let bad = try client(address) { o in
                o.tls?.identity = identity
                o.dialTimeout = 3
                o.timeout = 3
            }
            do {
                _ = try await bad.call("echo", "x")
                XCTFail("a client without a trusted certificate was served")
            } catch {}
            bad.close()
            try await h.waitFor("the failed handshake logged") {
                logger.entries.dropFirst(before).contains { $0.level == .error && $0.message.contains("connection failed") }
            }
            let failure = logger.entries.dropFirst(before).first { $0.level == .error }!.message
            XCTAssertTrue(failure.contains("from 127.0.0.1:"), failure)
            XCTAssertTrue(failure.contains(": tls handshake: tls: "), failure)
        }
        XCTAssertEqual(seen.value.count, 1, "the authorizer sees only verified clients")
    }

    /// A server known by its key: nobody signed its certificate and it names
    /// no host, so the system's verification has nothing to say for it. The
    /// client skips that and holds the certificate to its own check.
    func testVerifyPeerCertificatePinsAKey() async throws {
        let pki = try TestPKI.get()
        let pinned = try pki.der("bare.pem")
        let (_, address) = try serve { $0.tls = VRPCTLS(identity: pki.bare) }
        let hostPort = address.dropFirst("tls://".count)
        // Without a check of one's own it is not a server to talk to.
        try await expectFailure(address, contains: "dial tls \(hostPort): tls: failed to verify certificate: ") { _ in }

        for scheme in ["tls", "wss"] {
            let (_, address) = try serve(scheme == "tls" ? "tls://127.0.0.1:0" : "wss://127.0.0.1:0/rpc") {
                $0.tls = VRPCTLS(identity: pki.bare)
            }
            let hostPort = address.dropFirst(scheme.count + 3).split(separator: "/")[0]
            let shown = IntegrationBox<[[[UInt8]]]>([])
            let c = try client(address) { o in
                o.tls = VRPCTLS(insecureSkipVerify: true, verifyPeerCertificate: { chain in
                    shown.update { $0.append(chain) }
                    return chain.first == pinned
                })
            }
            if scheme == "tls" {
                try await exercise(c)
            } else {
                let res = try await c.call("echo", "pinned")
                XCTAssertEqual(res, "pinned")
            }
            c.close()
            XCTAssertEqual(shown.value.count, 1, "asked once a handshake")
            XCTAssertEqual(shown.value.first?.first, pinned, "the chain begins with the server's own certificate")

            // Another key under the same address is not that server.
            let asked = IntegrationBox(0)
            try await expectFailure(address, contains: "\(hostPort): tls: failed to verify certificate: refused by verifyPeerCertificate") { o in
                o.dialTimeout = 3
                o.tls = VRPCTLS(insecureSkipVerify: true, verifyPeerCertificate: { chain in
                    asked.update { $0 += 1 }
                    return chain.first == pki.rootDER
                })
            }
            XCTAssertGreaterThanOrEqual(asked.value, 1)
        }
        // …and the refusal is said as one.
        try await expectFailure(address, contains: "dial tls \(hostPort): tls: failed to verify certificate: refused by verifyPeerCertificate") { o in
            o.tls = VRPCTLS(insecureSkipVerify: true, verifyPeerCertificate: { _ in false })
        }
    }

    /// With the system's verification on, the check comes after it: it is
    /// asked about a chain that passed, and never about one that did not.
    func testVerifyPeerCertificateAfterVerification() async throws {
        let pki = try TestPKI.get()
        let (_, address) = try serve()
        let hostPort = address.dropFirst("tls://".count)
        let leaf = try pki.der("server.pem")
        let shown = IntegrationBox<[[[UInt8]]]>([])
        let c = try client(address) { o in
            o.tls?.verifyPeerCertificate = { chain in
                shown.update { $0.append(chain) }
                return true
            }
        }
        let res = try await c.call("echo", "verified, then checked")
        XCTAssertEqual(res, "verified, then checked")
        c.close()
        let chain = try XCTUnwrap(shown.value.first)
        XCTAssertEqual(chain.first, leaf)
        XCTAssertTrue(chain.contains(try pki.der("intermediate.pem")), "the intermediate the server sent is in the chain")

        // Verified, and refused all the same.
        try await expectFailure(address, contains: "dial tls \(hostPort): tls: failed to verify certificate: refused by verifyPeerCertificate") { o in
            o.tls?.verifyPeerCertificate = { _ in false }
        }
        // Not verified: the check is not asked, and the error is the verification's.
        let asked = IntegrationBox(0)
        let other = try pki.der("stranger-ca.pem")
        let c2 = try client(address) { o in
            o.tls = VRPCTLS(trustedRoots: [other], verifyPeerCertificate: { _ in
                asked.update { $0 += 1 }
                return true
            })
        }
        do {
            _ = try await c2.call("echo", "x")
            XCTFail("a server of an authority not trusted was talked to")
        } catch {
            XCTAssertTrue("\(error)".contains("tls: failed to verify certificate: "), "\(error)")
            XCTAssertFalse("\(error)".contains("verifyPeerCertificate"), "\(error)")
        }
        c2.close()
        XCTAssertEqual(asked.value, 0, "a chain that failed verification is not shown to the check")
    }

    /// A server's check of its clients' certificates, when it requires one.
    func testVerifyPeerCertificateOnAServer() async throws {
        let pki = try TestPKI.get()
        let clientDER = try pki.der("client.pem")
        let allowed = IntegrationBox(true)
        let shown = IntegrationBox<[[UInt8]]>([])
        let logger = IntegrationLogger()
        let (_, address) = try serve { o in
            o.tls?.clientAuthentication = .require
            o.tls?.trustedRoots = [pki.rootDER]
            o.tls?.verifyPeerCertificate = { chain in
                shown.update { $0.append(chain.first ?? []) }
                return allowed.value
            }
            o.logger = logger
        }
        let c = try client(address) { $0.tls?.identity = pki.client }
        let res = try await c.call("echo", "a client the server checked")
        XCTAssertEqual(res, "a client the server checked")
        c.close()
        XCTAssertEqual(shown.value, [clientDER])

        allowed.set(false)
        let before = logger.entries.count
        let bad = try client(address) { o in
            o.tls?.identity = pki.client
            o.dialTimeout = 3
            o.timeout = 3
        }
        do {
            _ = try await bad.call("echo", "x")
            XCTFail("a client the server's check refused was served")
        } catch {}
        bad.close()
        try await h.waitFor("the refused handshake logged") {
            logger.entries.dropFirst(before).contains { $0.level == .error && $0.message.contains("tls handshake") }
        }
        XCTAssertEqual(shown.value.count, 2)
    }

    /// A dial as the client makes it, for what it keeps of the server.
    private func dial(_ port: UInt16, _ tls: VRPCTLS?, secure: Bool = true) async throws -> ConnectionInfo {
        let channel = try await NetworkTLS.connect(host: "127.0.0.1", port: port, tls: tls, secure: secure, timeout: 10,
                                                   keepAlive: 0, transport: secure ? "tls" : "tcp",
                                                   what: "dial \(secure ? "tls" : "tcp") 127.0.0.1:\(port)")
        defer { channel.close() }
        return channel.info
    }

    /// What a dial keeps of the server's certificates, for the client's own
    /// `ConnectionInfo`: the chain as the server showed it — its certificate
    /// and the intermediate that came with it — and not the authority the
    /// system chained them to, which `verifyPeerCertificate` is shown.
    func testADialKeepsTheChainTheServerShowed() async throws {
        let pki = try TestPKI.get()
        let (_, address) = try serve()
        let port = UInt16(address.split(separator: ":").last!)!
        let leaf = try pki.der("server.pem")
        let intermediate = try pki.der("intermediate.pem")

        let checked = IntegrationBox<[[[UInt8]]]>([])
        var info = try await dial(port, VRPCTLS(trustedRoots: [pki.rootDER], verifyPeerCertificate: { chain in
            checked.update { $0.append(chain) }
            return true
        }))
        XCTAssertEqual(info.peerCertificates, [leaf, intermediate])
        XCTAssertEqual(info.peerCommonName, "127.0.0.1")
        XCTAssertEqual(checked.value, [[leaf, intermediate, pki.rootDER]], "the check sees the chain the system made")

        // The same without a check of one's own, and without verification:
        // what was shown is kept whoever accepted it.
        info = try await dial(port, VRPCTLS(trustedRoots: [pki.rootDER]))
        XCTAssertEqual(info.peerCertificates, [leaf, intermediate])
        info = try await dial(port, VRPCTLS(insecureSkipVerify: true))
        XCTAssertEqual(info.peerCertificates, [leaf, intermediate])

        // A server known by its key shows its one certificate.
        let (_, bareAddress) = try serve { $0.tls = VRPCTLS(identity: pki.bare) }
        let barePort = UInt16(bareAddress.split(separator: ":").last!)!
        let bare = try pki.der("bare.pem")
        info = try await dial(barePort, VRPCTLS(insecureSkipVerify: true, verifyPeerCertificate: { $0.first == bare }))
        XCTAssertEqual(info.peerCertificates, [bare])
        XCTAssertEqual(info.peerCommonName, "vrpc-bare")

        // A server that is refused leaves no connection to ask.
        do {
            _ = try await dial(port, VRPCTLS(trustedRoots: [pki.rootDER], verifyPeerCertificate: { _ in false }))
            XCTFail("a refused server was dialed")
        } catch {
            XCTAssertTrue("\(error)".contains("refused by verifyPeerCertificate"), "\(error)")
        }

        // Without TLS there is no certificate.
        let plain = h.server()
        let plainPort = UInt16(try plain.listen("127.0.0.1:0").split(separator: ":").last!)!
        info = try await dial(plainPort, nil, secure: false)
        XCTAssertEqual(info.transport, "tcp")
        XCTAssertTrue(info.peerCertificates.isEmpty)
    }

    /// Every dial of many has the server's chain, whole: of this server, and
    /// of a Go server, which sends a TLS 1.3 session ticket with its first
    /// flight. The system takes the ticket in as the connection becomes
    /// ready and rebuilds the connection's metadata for it, so a chain read
    /// from the metadata just then — as it was until 0.2.0 — is read while
    /// it is freed: on iOS some dials came out without a chain, and one in
    /// about a thousand ended the process. The chain is kept during the
    /// handshake instead (`NetworkTLS.clientOptions`). On macOS the old read
    /// was not seen to fail, so this holds the behaviour more than the bug.
    func testEveryDialHasTheServersChain() async throws {
        let pki = try TestPKI.get()
        let (_, address) = try serve()
        var servers: [(name: String, port: UInt16, tls: VRPCTLS, rounds: Int)] = [
            ("Swift", UInt16(address.split(separator: ":").last!)!, VRPCTLS(trustedRoots: [pki.rootDER]), 20),
        ]
        if case .success(let go) = GoServer.shared {
            servers.append(("Go", UInt16(go.tlsAddress.split(separator: ":").last!)!, VRPCTLS(trustedRoots: [go.caDER]), 50))
        }
        for server in servers {
            let first = try await dial(server.port, server.tls).peerCertificates
            XCTAssertFalse(first.isEmpty, "\(server.name): no chain")
            var dials = 0
            for _ in 0..<server.rounds {
                try await withThrowingTaskGroup(of: [[UInt8]].self) { group in
                    for _ in 0..<8 {
                        group.addTask { try await self.dial(server.port, server.tls).peerCertificates }
                    }
                    for try await chain in group {
                        dials += 1
                        if chain != first {
                            XCTFail("\(server.name), dial \(dials): \(chain.count) certificate(s), not the \(first.count) of the first dial")
                        }
                    }
                }
            }
            XCTAssertEqual(dials, server.rounds * 8)
        }
    }

    func testWebSocketOverTLS() async throws {
        for codec in [WireCodec.msgpack, .json] {
            let seen = IntegrationBox<ConnectionInfo?>(nil)
            let (server, address) = try serve("wss://127.0.0.1:0/rpc") { o in
                o.connectAuthorizer = { info in seen.set(info) }
            }
            XCTAssertTrue(address.hasPrefix("wss://127.0.0.1:"), address)
            XCTAssertTrue(address.hasSuffix("/rpc"), address)
            let c = try client(address) { $0.wireCodec = codec }
            if codec == .msgpack {
                try await exercise(c)
            } else {
                let res = try await c.call("echo", ["json": true])
                XCTAssertEqual(res, ["json": true])
            }
            let info = try XCTUnwrap(seen.value)
            XCTAssertEqual(info.transport, "wss")
            XCTAssertEqual(info.wireCodec, codec)
            c.close()
            server.closeNow()
        }
    }

    func testListenNeedsCertificate() throws {
        let server = h.server()
        for (address, scheme) in [("tls://127.0.0.1:0", "tls"), ("wss://127.0.0.1:0/rpc", "wss")] {
            XCTAssertThrowsError(try server.listen(address)) { error in
                XCTAssertEqual("\(error)", "\(scheme):// server needs TLS with a certificate: set ServerOptions.tls")
            }
        }
    }

    func testHandshakeTimeout() async throws {
        let logger = IntegrationLogger()
        let (server, address) = try serve { o in
            o.handshakeTimeout = 0.3
            o.logger = logger
        }
        let port = UInt16(address.split(separator: ":").last!)!
        // A peer that never says hello.
        let silent = try WebSocketTests.RawSocket(port: port)
        let started = Date()
        XCTAssertFalse(silent.fill(), "the server closes the connection")
        XCTAssertLessThan(Date().timeIntervalSince(started), 2.5)
        try await h.waitFor("the timeout logged") {
            logger.entries.contains { $0.level == .error && $0.message.contains("tls handshake: i/o timeout") }
        }
        let entry = logger.entries.first { $0.level == .error }!.message
        XCTAssertTrue(entry.hasPrefix("connection failed, server \(address.dropFirst("tls://".count)), from 127.0.0.1:"),
                      entry)

        // One in its handshake when the server closes is let go without a word.
        let count = logger.entries.filter { $0.level == .error }.count
        let other = try WebSocketTests.RawSocket(port: port)
        try await Task.sleep(nanoseconds: 50_000_000)
        server.closeNow()
        let closing = Date()
        XCTAssertFalse(other.fill())
        XCTAssertLessThan(Date().timeIntervalSince(closing), 2.5)
        XCTAssertEqual(logger.entries.filter { $0.level == .error }.count, count)
    }

    func testPlainAndTLSMismatch() async throws {
        let logger = IntegrationLogger()
        let (_, address) = try serve { $0.logger = logger }
        let hostPort = String(address.dropFirst("tls://".count))
        // A plain client of a TLS server: its frame is no TLS record.
        let plain = try h.client(hostPort) { o in
            o.dialTimeout = 3
            o.timeout = 3
        }
        let started = Date()
        do {
            _ = try await plain.call("echo", "x")
            XCTFail("a plain client was served over TLS")
        } catch {}
        XCTAssertLessThan(Date().timeIntervalSince(started), 2.5, "the server closes; the dial does not wait it out")
        try await h.waitFor("the failed handshake logged") {
            logger.entries.contains { $0.level == .error && $0.message.contains("tls handshake") }
        }

        // A TLS client of a plain server: the hello is a frame too large.
        let tcp = h.server()
        let plainAddress = try tcp.listen("127.0.0.1:0")
        let started2 = Date()
        try await expectFailure("tls://" + plainAddress, contains: "dial tls \(plainAddress): ") { $0.dialTimeout = 3 }
        XCTAssertLessThan(Date().timeIntervalSince(started2), 2.5)
    }

    func testClosesAreLoggedAsCloses() async throws {
        let logger = IntegrationLogger()
        let (_, address) = try serve { $0.logger = logger }
        let c = try client(address)
        let res = try await c.call("echo", "x")
        XCTAssertEqual(res, "x")
        c.close()
        try await h.waitFor("the close logged") {
            logger.entries.contains { $0.message.hasPrefix("connection closed") }
        }
        let close = logger.entries.first { $0.message.hasPrefix("connection closed") }!
        XCTAssertEqual(close.level, .info, close.message)
        XCTAssertFalse(logger.entries.contains { $0.level == .error }, "\(logger.entries)")
    }

    func testPKCS12Refusals() throws {
        let pki = try TestPKI.get()
        let data = Array(try Data(contentsOf: URL(fileURLWithPath: pki.path("client.p12"))))
        XCTAssertThrowsError(try VRPCIdentity.pkcs12(data, password: "wrong")) { error in
            XCTAssertTrue("\(error)".hasPrefix("PKCS #12 import: "), "\(error)")
        }
        XCTAssertThrowsError(try VRPCIdentity.pkcs12([1, 2, 3], password: "x")) { error in
            XCTAssertTrue("\(error)".hasPrefix("PKCS #12 import: "), "\(error)")
        }
        XCTAssertEqual(pki.server.chain.count, 1, "the intermediate comes with the server's certificate")
        XCTAssertTrue(pki.client.chain.isEmpty)
    }
}
#endif
