//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Security)
import Foundation
@preconcurrency import Security
#endif

/// TLS for `tls://` and `wss://` addresses: the parts of Go's `*tls.Config` a
/// vRPC connection uses. A client without it verifies the server against the
/// system's roots, with the name from the address (Go's nil config); a server
/// needs it, with its certificate, to listen on a TLS address.
///
/// TLS runs on Network.framework, on Apple platforms; elsewhere a TLS address
/// fails with "TLS is not supported on this platform".
///
///     var options = ClientOptions()
///     options.tls = VRPCTLS(trustedRoots: [caDER])
///     let client = try VRPCClient(address: "tls://127.0.0.1:9000", options: options)
public struct VRPCTLS: Sendable {
    /// Whether a server asks a client for a certificate: Go's `ClientAuth`,
    /// of which Network.framework has these two (it cannot ask for one
    /// without requiring it).
    public enum ClientAuthentication: Sendable {
        /// None is asked for. Go's `NoClientCert`.
        case none
        /// One is required, and verified. Go's `RequireAndVerifyClientCert`.
        case require
    }

    /// The lowest protocol version accepted. Go's `MinVersion`.
    public enum Version: Sendable, Comparable {
        case v1_2
        case v1_3
    }

    /// The certificates to trust in place of the system's roots, DER-encoded:
    /// an authority of one's own. A client verifies the server with them (Go's
    /// `RootCAs`), a server its clients (Go's `ClientCAs`, which the system's
    /// roots stand for when empty). Empty for the system's roots.
    public var trustedRoots: [[UInt8]]

    /// The certificate, with its key, shown to the peer: a server's, or a
    /// client's for mutual TLS. Go's `Certificates`.
    public var identity: VRPCIdentity?

    /// A client: the name the server's certificate must carry; the host of
    /// the address when nil. Go's `ServerName`.
    public var serverName: String?

    /// A server: whether to ask for a client's certificate.
    public var clientAuthentication: ClientAuthentication

    /// No verification of the peer's certificate at all: for tests only.
    /// Go's `InsecureSkipVerify`.
    public var insecureSkipVerify: Bool

    /// TLS 1.2 unless raised, as Go's default.
    public var minimumVersion: Version

    /// A check of one's own of the peer's certificate, during the handshake:
    /// called with the chain the peer showed (DER, its own certificate
    /// first, then those the system chained it with) once the verification
    /// above has passed — or in its place, with `insecureSkipVerify`: a
    /// pinned key, say, for a peer whose certificate no authority signed and
    /// which carries no name. The handshake fails when it returns false. A
    /// server calls it for a client's certificate, when it requires one.
    /// Go's `VerifyPeerCertificate`.
    ///
    ///     // The server is whoever holds the key with this pin, and nobody else.
    ///     options.tls = VRPCTLS(insecureSkipVerify: true,
    ///                           verifyPeerCertificate: { chain in chain.first.map(pin) == expected })
    public var verifyPeerCertificate: (@Sendable ([[UInt8]]) -> Bool)?

    public init(trustedRoots: [[UInt8]] = [], identity: VRPCIdentity? = nil, serverName: String? = nil,
                clientAuthentication: ClientAuthentication = .none, insecureSkipVerify: Bool = false,
                minimumVersion: Version = .v1_2,
                verifyPeerCertificate: (@Sendable ([[UInt8]]) -> Bool)? = nil) {
        self.trustedRoots = trustedRoots
        self.identity = identity
        self.serverName = serverName
        self.clientAuthentication = clientAuthentication
        self.insecureSkipVerify = insecureSkipVerify
        self.minimumVersion = minimumVersion
        self.verifyPeerCertificate = verifyPeerCertificate
    }
}

/// A certificate with its private key, for TLS: Go's `tls.Certificate`. On
/// Apple platforms a `SecIdentity`, from the keychain or a PKCS #12 file.
public struct VRPCIdentity: @unchecked Sendable {
    #if canImport(Security)
    /// The identity (certificate and private key).
    public let secIdentity: SecIdentity
    /// Certificates sent after the identity's own: intermediates to a root.
    public let chain: [SecCertificate]

    /// An identity of the keychain's, or one made otherwise.
    public init(_ identity: SecIdentity, chain: [SecCertificate] = []) {
        secIdentity = identity
        self.chain = chain
    }

    /// The identity in PKCS #12 data (a `.p12` file), with the certificates
    /// that come with it as its chain. Kept in memory: on macOS this needs
    /// macOS 15 (before it the system imports into the keychain, which this
    /// refuses to do; import it there and pass the `SecIdentity` instead).
    public static func pkcs12(_ data: [UInt8], password: String) throws -> VRPCIdentity {
        var options: [String: Any] = [kSecImportExportPassphrase as String: password]
        #if os(macOS)
        if #available(macOS 15.0, *) {
            options[kSecImportToMemoryOnly as String] = true
        } else {
            throw TransportError("PKCS #12 import without the keychain needs macOS 15; "
                + "import the identity into the keychain and pass its SecIdentity")
        }
        #endif
        var items: CFArray?
        let status = SecPKCS12Import(Data(data) as CFData, options as CFDictionary, &items)
        guard status == errSecSuccess else {
            throw TransportError("PKCS #12 import: \(TLSText.status(status))")
        }
        let all = (items as? [[String: Any]]) ?? []
        guard let index = all.firstIndex(where: { $0[kSecImportItemIdentity as String] != nil }) else {
            throw TransportError("PKCS #12 import: no identity in the data")
        }
        let identity = all[index][kSecImportItemIdentity as String] as! SecIdentity
        var leaf: SecCertificate?
        SecIdentityCopyCertificate(identity, &leaf)
        // The identity's chain, and the certificates that came without a key
        // of their own (as LibreSSL writes intermediates), in the file's
        // order; after the leaf, which the identity sends itself.
        var seen: Set<Data> = Set(leaf.map { [SecCertificateCopyData($0) as Data] } ?? [])
        var chain: [SecCertificate] = []
        for (i, item) in all.enumerated() where i == index || item[kSecImportItemIdentity as String] == nil {
            for c in (item[kSecImportItemCertChain as String] as? [SecCertificate]) ?? [] {
                if seen.insert(SecCertificateCopyData(c) as Data).inserted {
                    chain.append(c)
                }
            }
        }
        return VRPCIdentity(identity, chain: chain)
    }
    #else
    private init() {}
    #endif
}

extension ConnectionInfo {
    /// The common name of the subject of the peer's certificate (the first
    /// of `peerCertificates`), as Go reads `Subject.CommonName`; nil without
    /// one, or where the platform cannot read certificates.
    public var peerCommonName: String? {
        #if canImport(Security)
        guard let der = peerCertificates.first,
              let certificate = SecCertificateCreateWithData(nil, Data(der) as CFData) else {
            return nil
        }
        var name: CFString?
        guard SecCertificateCopyCommonName(certificate, &name) == errSecSuccess, let name else {
            return nil
        }
        return name as String
        #else
        return nil
        #endif
    }
}

#if canImport(Security)
/// Texts of Security's statuses.
enum TLSText {
    static func status(_ status: OSStatus) -> String {
        if let s = SecCopyErrorMessageString(status, nil) {
            return "\(s as String) (\(status))"
        }
        return "OSStatus \(status)"
    }
}
#endif
