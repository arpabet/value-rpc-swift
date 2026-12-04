//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// A client's session on the server: the requests it makes (served by its
/// responder), the calls the server makes back (its initiator), and the
/// link of its hash chain that a reconnect must hash forward to. It
/// outlives a connection for the retention time. It is the `Peer` a
/// handler finds in `RequestContext.peer`. Go's `servingClient`.
final class Session: Peer, @unchecked Sendable {
    let clientId: Int64
    let principal: String
    unowned let server: VRPCServer
    private let lock = Lock()
    private var resumeToken: String
    private var connection: MessageConnection?
    private var reaped = false
    private var closedFlag = false
    private var reapTimer: TimerQueue.Timer?
    private var initiatorRef: Initiator?
    private var responderRef: Responder?

    init(_ server: VRPCServer, clientId: Int64, token: String, principal: String, conn: MessageConnection) {
        self.server = server
        self.clientId = clientId
        resumeToken = token
        self.principal = principal
        connection = conn
        let o = server.options
        initiatorRef = Initiator(Initiator.Setup(
            dialing: false, dialect: server.wire, metrics: o.metrics, timers: server.timers,
            window: max(1, o.streamWindow), defaultTimeout: { 0 },
            establishTimeout: o.reverseStreamEstablishTimeout, metadata: nil), host: self)
        responderRef = Responder(Responder.Setup(
            accepting: true, dialect: server.wire, registry: server.registry, metrics: o.metrics,
            timers: server.timers, maxRequests: max(0, o.maxConcurrentRequests),
            maxStreams: max(0, o.maxConcurrentStreams), window: max(1, o.streamWindow),
            metadataExtractor: o.metadataExtractor), host: self)
    }

    var initiator: Initiator {
        initiatorRef!
    }

    var responder: Responder {
        responderRef!
    }

    /// Accepts a presented link when it hashes forward to the last one
    /// accepted (and advances to it), or is that same link (a retried
    /// handshake). Go's `authorizeResume`.
    func authorizeResume(_ presented: String) throws {
        try lock.withLock {
            if HashChain.verifyStep(presented: presented, lastVerified: resumeToken,
                                    window: HashChain.defaultResyncWindow) != nil {
                resumeToken = presented
                return
            }
            if HashChain.sameToken(presented, resumeToken) {
                return
            }
            throw VRPCError(.unauthenticated, "handshake rejected: resumption token mismatch for client \(clientId)")
        }
    }

    /// A reconnect takes over the session: false when it was reaped meanwhile.
    func replace(_ conn: MessageConnection) -> Bool {
        let old: MessageConnection? = lock.withLock {
            if reaped || closedFlag {
                return nil
            }
            server.timers.cancel(reapTimer)
            reapTimer = nil
            let o = connection
            connection = conn
            return o ?? conn
        }
        guard let old else {
            return false
        }
        if old !== conn {
            old.close()
            responder.lost(old, "connection replaced by reconnect")
            initiator.failOn(old, VRPCError(.unavailable,
                                            "connection replaced by reconnect; reverse request cannot complete"))
        }
        return true
    }

    func received(_ message: Envelope, on conn: MessageConnection) {
        let current = lock.withLock { connection === conn }
        guard current else {
            return
        }
        Router.route(message, on: conn, accepting: true, initiator: initiator,
                     responder: responder, protocolError: protocolError)
    }

    /// The connection dropped: its requests end, and the session waits for
    /// the client to come back, for the retention time.
    func closed(_ conn: MessageConnection, error: Error?) {
        let current: Bool = lock.withLock {
            if connection === conn {
                connection = nil
                return true
            }
            return false
        }
        guard current else {
            return
        }
        responder.lost(conn, "connection lost")
        initiator.failOn(conn, VRPCError(.unavailable, "connection lost; reverse request cannot complete"))
        scheduleReap()
    }

    private func scheduleReap() {
        let retention = server.options.sessionRetention
        if retention < 0 {
            return
        }
        let wait = retention == 0 ? 120 : retention
        lock.withLock {
            if reaped || closedFlag || connection != nil {
                return
            }
            server.timers.cancel(reapTimer)
            reapTimer = server.timers.schedule(after: wait) { [weak self] in
                self?.reap()
            }
        }
    }

    private func reap() {
        let go: Bool = lock.withLock {
            if reaped || closedFlag || connection != nil {
                return false
            }
            reaped = true
            return true
        }
        if go {
            server.remove(self)
            close()
        }
    }

    /// Writes what is queued on the connection, at most `timeout` seconds.
    func flush(timeout: Double) async -> Bool {
        guard let c = lock.withLock({ connection }) else {
            return true
        }
        return await c.flush(timeout: timeout)
    }

    func close() {
        let conn: MessageConnection? = lock.withLock {
            if closedFlag {
                return nil
            }
            closedFlag = true
            reaped = true
            server.timers.cancel(reapTimer)
            reapTimer = nil
            let c = connection
            connection = nil
            return c
        }
        responder.closeAll("session closed")
        initiator.failAll(VRPCError.clientClosed)
        conn?.close()
    }

    // MARK: - Peer (calls to the client)

    func call(_ function: String, _ args: Value, options: CallOptions) async throws -> Value {
        try await initiator.call(function, args, options)
    }

    func getStream(_ function: String, _ args: Value, options: CallOptions) async throws -> ValueStream {
        try await initiator.getStream(function, args, options)
    }

    func putStream(_ function: String, _ args: Value, options: CallOptions) async throws -> ValueSink {
        try await initiator.putStream(function, args, options)
    }

    func chat(_ function: String, _ args: Value, options: CallOptions) async throws -> ChatStream {
        try await initiator.chat(function, args, options)
    }
}

extension Session: InitiatorHost {
    /// The session's connection: a server's call does not wait for one.
    func connectionForRequest(until deadline: UInt64?) async throws -> MessageConnection {
        try lock.withLock {
            if closedFlag {
                throw VRPCError.clientClosed
            }
            guard let c = connection else {
                throw VRPCError(.unavailable, "connection lost; reverse request cannot complete")
            }
            return c
        }
    }

    var closedError: VRPCError? {
        lock.withLock { closedFlag ? VRPCError.clientClosed : nil }
    }

    func protocolError(_ message: Envelope, _ problem: String) {
        server.log(.debug, "processMessage, client \(clientId): \(problem): \(message.map)")
    }
}

extension Session: ResponderHost {
    var peer: (any Peer)? {
        self
    }

    func handlerFailure(_ place: String, _ error: Error) {
        server.log(.error, "\(place) failed: \(error)")
    }
}
