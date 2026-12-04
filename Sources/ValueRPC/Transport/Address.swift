//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

/// A vRPC address: `host:port` or `tcp://host:port` (TCP), `unix:///path`,
/// `mem://name` (in-process), `ws://host:port/path`, `wss://…`, `tls://host:port`.
/// Go's `ParseAddress`: a missing scheme means TCP.
public enum VRPCAddress: Sendable, Hashable, CustomStringConvertible {
    case tcp(host: String, port: UInt16)
    case unix(path: String)
    case mem(name: String)
    /// A WebSocket URL, `ws://` or `wss://`.
    case webSocket(url: String)
    case tls(host: String, port: UInt16)

    public init(parsing address: String) throws {
        let network: String
        let rest: String
        if let r = address.range(of: "://") {
            network = String(address[..<r.lowerBound])
            rest = String(address[r.upperBound...])
        } else {
            network = "tcp"
            rest = address
        }
        switch network {
        case "tcp", "tcp4", "tcp6":
            let (host, port) = try VRPCAddress.splitHostPort(rest, address)
            self = .tcp(host: host, port: port)
        case "unix", "unixpacket":
            self = .unix(path: rest)
        case "mem":
            self = .mem(name: rest)
        case "ws", "wss":
            self = .webSocket(url: address)
        case "tls":
            let (host, port) = try VRPCAddress.splitHostPort(rest, address)
            self = .tls(host: host, port: port)
        case "quic":
            throw TransportError("quic:// is not provided by this library")
        default:
            throw TransportError("unsupported network \"\(network)\" in address \"\(address)\"")
        }
    }

    public var description: String {
        switch self {
        case .tcp(let host, let port): return "tcp://" + VRPCAddress.joinHostPort(host, port)
        case .unix(let path): return "unix://" + path
        case .mem(let name): return "mem://" + name
        case .webSocket(let url): return url
        case .tls(let host, let port): return "tls://" + VRPCAddress.joinHostPort(host, port)
        }
    }

    /// `host:port`, `[v6]:port` or `:port` into its parts.
    static func splitHostPort(_ s: String, _ address: String) throws -> (String, UInt16) {
        let host: Substring
        let portText: Substring
        if s.hasPrefix("[") {
            guard let close = s.firstIndex(of: "]") else {
                throw TransportError("address \(address): missing ']'")
            }
            host = s[s.index(after: s.startIndex)..<close]
            let after = s[s.index(after: close)...]
            guard after.hasPrefix(":") else {
                throw TransportError("address \(address): missing port")
            }
            portText = after.dropFirst()
        } else {
            guard let colon = s.lastIndex(of: ":") else {
                throw TransportError("address \(address): missing port")
            }
            host = s[..<colon]
            portText = s[s.index(after: colon)...]
            if host.contains(":") {
                throw TransportError("address \(address): too many colons")
            }
        }
        guard let port = UInt16(portText) else {
            throw TransportError("address \(address): invalid port \"\(portText)\"")
        }
        return (String(host), port)
    }

    static func joinHostPort(_ host: String, _ port: UInt16) -> String {
        host.contains(":") ? "[\(host)]:\(port)" : "\(host):\(port)"
    }
}

/// The settings of a connection a dialer makes.
struct DialSettings: Sendable {
    let dialect: WireDialect
    let capacity: Int
    let writeTimeout: Double
    let maxFrameSize: Int
    let keepAlive: Double
    let wireCodec: WireCodec
    var tls: VRPCTLS? = nil
}

/// Makes the connections of a client.
protocol Dialer: Sendable {
    func dial(timeout: Double, _ settings: DialSettings) async throws -> MessageConnection
}

/// How a client makes a TCP connection (of `tcp://` and `ws://`).
enum TCPDialing: Sendable {
    /// A POSIX socket.
    case posix
    /// An `NWConnection` (Network.framework).
    case network

    /// Network.framework on iOS, tvOS, watchOS and visionOS, where a BSD
    /// socket does not bring up the cellular radio or a VPN on demand (S6);
    /// POSIX sockets on macOS and Linux.
    static var platform: TCPDialing {
        #if canImport(Network) && !os(macOS)
        return .network
        #else
        return .posix
        #endif
    }
}

/// Dials an address.
struct AddressDialer: Dialer {
    let address: VRPCAddress
    var tcp: TCPDialing = .platform

    func dial(timeout: Double, _ s: DialSettings) async throws -> MessageConnection {
        switch address {
        case .tcp(let host, let port):
            let channel = try await Transports.connectTCP(host: host.isEmpty ? "localhost" : host, port: port,
                                                          timeout: timeout, keepAlive: s.keepAlive, tcp)
            return FramedConnection(channel, dialect: s.dialect, capacity: s.capacity,
                                    writeTimeout: s.writeTimeout, maxFrameSize: s.maxFrameSize)
        case .unix(let path):
            let channel = try await Resolver.connectUnix(path: path, timeout: timeout)
            return FramedConnection(channel, dialect: s.dialect, capacity: s.capacity,
                                    writeTimeout: s.writeTimeout, maxFrameSize: s.maxFrameSize)
        case .mem(let name):
            guard let listener = MemRegistry.shared.find(name) else {
                throw TransportError("dial mem \(name): no such listener")
            }
            return try listener.dial(dialect: s.dialect, capacity: s.capacity, writeTimeout: s.writeTimeout)
        case .webSocket(let url):
            let u = try WebSocketURL(url)
            let started = TimerQueue.now()
            let host = u.host.isEmpty ? "localhost" : u.host
            let channel: any ByteChannel = u.secure
                ? try await Transports.connectTLS(host: host, port: u.port, timeout: timeout, s)
                : try await Transports.connectTCP(host: host, port: u.port, timeout: timeout, keepAlive: s.keepAlive, tcp)
            let ws = WebSocketConnection(channel, role: .client, codec: s.wireCodec, dialect: s.dialect,
                                         capacity: s.capacity, writeTimeout: s.writeTimeout,
                                         readLimit: s.maxFrameSize, keepAlive: s.keepAlive)
            var left = 0.0
            if timeout > 0 {
                left = max(0.001, timeout - Double(TimerQueue.now() &- started) / 1e9)
            }
            do {
                try await ws.clientHandshake(authority: u.authority, target: u.target, timeout: left)
            } catch {
                ws.close()
                throw error
            }
            return ws
        case .tls(let host, let port):
            let channel = try await Transports.connectTLS(host: host.isEmpty ? "localhost" : host, port: port,
                                                          timeout: timeout, s)
            return FramedConnection(channel, dialect: s.dialect, capacity: s.capacity,
                                    writeTimeout: s.writeTimeout, maxFrameSize: s.maxFrameSize)
        }
    }
}

/// The transports a platform may lack.
enum Transports {
    /// TCP to `host:port`, as `dialing` says; a platform without
    /// Network.framework has POSIX sockets only.
    static func connectTCP(host: String, port: UInt16, timeout: Double, keepAlive: Double,
                           _ dialing: TCPDialing) async throws -> any ByteChannel {
        #if canImport(Network)
        if dialing == .network {
            return try await NetworkTLS.connect(host: host, port: port, tls: nil, secure: false, timeout: timeout,
                                                keepAlive: keepAlive, transport: "tcp",
                                                what: "dial tcp " + VRPCAddress.joinHostPort(host, port))
        }
        #endif
        return try await Resolver.connectTCP(host: host, port: port, timeout: timeout, keepAlive: keepAlive)
    }

    /// TLS over TCP to `host:port`: Network.framework where it exists.
    static func connectTLS(host: String, port: UInt16, timeout: Double, _ s: DialSettings) async throws -> any ByteChannel {
        #if canImport(Network)
        return try await NetworkTLS.connect(host: host, port: port, tls: s.tls, timeout: timeout,
                                            keepAlive: s.keepAlive, transport: "tls",
                                            what: "dial tls " + VRPCAddress.joinHostPort(host, port))
        #else
        throw TransportError("tls://\(VRPCAddress.joinHostPort(host, port)): TLS is not supported on this platform")
        #endif
    }

    /// A TLS listener on `host:port`, with the server's certificate.
    static func listenTLS(host: String, port: UInt16, tls: VRPCTLS?, keepAlive: Double, handshakeTimeout: Double,
                          scheme: String) throws -> any ChannelListener {
        guard let tls, tls.identity != nil else {
            throw TransportError("\(scheme):// server needs TLS with a certificate: set ServerOptions.tls")
        }
        #if canImport(Network)
        return try NWTLSListener.bind(host: host, port: port, tls: tls, keepAlive: keepAlive,
                                      handshakeTimeout: handshakeTimeout)
        #else
        throw TransportError("\(scheme)://\(VRPCAddress.joinHostPort(host, port)): TLS is not supported on this platform")
        #endif
    }
}
