//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

// What the ports of Go's valueserver/integration_test.go and matrix_test.go
// share: a harness that starts servers and clients and closes them after each
// test, and small thread-safe helpers for handlers to report to the test.

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// A transport the integration tests run over.
enum IntegrationWire: String, CaseIterable, Sendable {
    case mem
    case tcp
    case unix

    /// Makes `server` listen on a fresh address of this transport; returns the
    /// address a client dials.
    func listen(_ server: VRPCServer) throws -> String {
        switch self {
        case .mem:
            return try server.listen("mem://integration-" + UUID().uuidString)
        case .tcp:
            return try server.listen("127.0.0.1:0")
        case .unix:
            return try server.listen("unix://" + IntegrationWire.socketPath())
        }
    }

    /// A short socket path under the temporary directory (`sun_path` has 104
    /// bytes on macOS).
    static func socketPath() -> String {
        URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent("vi-\(UUID().uuidString.prefix(8)).sock").path
    }
}

/// Starts servers and clients for one test and closes them all at its end,
/// also when it fails; waits for conditions with a deadline.
final class IntegrationHarness: @unchecked Sendable {
    private let lock = NSLock()
    private var servers: [VRPCServer] = []
    private var clients: [VRPCClient] = []
    private var closers: [() -> Void] = []

    /// A server with the functions `register` adds, listening on `wire`; the
    /// server and the address to dial.
    func serve(over wire: IntegrationWire = .mem, options configure: (inout ServerOptions) -> Void = { _ in },
               _ register: (VRPCServer) throws -> Void) throws -> (server: VRPCServer, address: String) {
        var options = ServerOptions()
        configure(&options)
        let server = VRPCServer(options: options)
        track(server)
        try register(server)
        let address = try wire.listen(server)
        return (server, address)
    }

    /// A server that listens nowhere yet.
    func server(_ configure: (inout ServerOptions) -> Void = { _ in }) -> VRPCServer {
        var options = ServerOptions()
        configure(&options)
        let server = VRPCServer(options: options)
        track(server)
        return server
    }

    func track(_ server: VRPCServer) {
        lock.lock()
        servers.append(server)
        lock.unlock()
    }

    /// A client of `address`, not connected yet; `tcp` says how it makes TCP
    /// connections (the platform's way when nil).
    func client(_ address: String, tcp: TCPDialing? = nil,
                _ configure: (inout ClientOptions) -> Void = { _ in }) throws -> VRPCClient {
        var options = ClientOptions()
        configure(&options)
        let client: VRPCClient
        if let tcp {
            client = VRPCClient(dialer: AddressDialer(address: try VRPCAddress(parsing: address), tcp: tcp),
                                options: options)
        } else {
            client = try VRPCClient(address: address, options: options)
        }
        lock.lock()
        clients.append(client)
        lock.unlock()
        return client
    }

    /// Something else to close at the end of the test.
    func onShutdown(_ close: @escaping () -> Void) {
        lock.lock()
        closers.append(close)
        lock.unlock()
    }

    private func takeAll() -> ([VRPCClient], [VRPCServer], [() -> Void]) {
        lock.lock()
        defer { lock.unlock() }
        let all = (clients, servers, closers)
        clients = []
        servers = []
        closers = []
        return all
    }

    /// Closes every client, server and raw connection the test opened.
    func shutdown() async {
        let (cs, ss, others) = takeAll()
        for c in cs {
            c.close()
        }
        for o in others {
            o()
        }
        for s in ss {
            s.closeNow()
        }
    }

    // MARK: - Waiting

    /// Waits until `condition` holds; fails the test after `timeout` seconds.
    func waitFor(_ what: String, timeout: Double = 3, file: StaticString = #filePath, line: UInt = #line,
                 _ condition: () -> Bool) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        while !condition() {
            if Date() > deadline {
                XCTFail("timed out after \(timeout) s waiting for \(what)", file: file, line: line)
                throw IntegrationTimeout(what)
            }
            try await Task.sleep(nanoseconds: 2_000_000)
        }
    }

    /// What `body` returns, or a failure of the test when it takes longer than
    /// `seconds`. `body` runs in a task of its own, so that a body that does
    /// not heed cancellation cannot hold the test past the deadline.
    func within<T>(_ seconds: Double, _ what: String, file: StaticString = #filePath, line: UInt = #line,
                   _ body: @escaping @Sendable () async throws -> T) async throws -> T {
        guard let r = try await race(seconds, body) else {
            XCTFail("\(what) did not complete within \(seconds) s", file: file, line: line)
            throw IntegrationTimeout(what)
        }
        return try r.get()
    }

    /// What `body` returns or throws, or nil when it takes longer than
    /// `seconds` (then it is cancelled). The caller decides what a timeout means.
    func race<T>(_ seconds: Double, _ body: @escaping @Sendable () async throws -> T) async throws -> Result<T, Error>? {
        let outcome = IntegrationBox<Result<T, Error>?>(nil)
        let task = Task {
            do {
                outcome.set(.success(try await body()))
            } catch {
                outcome.set(.failure(error))
            }
        }
        let deadline = Date().addingTimeInterval(seconds)
        while true {
            if let r = outcome.value {
                return r
            }
            if Date() > deadline {
                task.cancel()
                return nil
            }
            try await Task.sleep(nanoseconds: 2_000_000)
        }
    }

    // MARK: - Errors

    /// Expects `body` to throw a `VRPCError` of `code` (and of `message`, when
    /// given); returns it.
    @discardableResult
    func expectError<T>(_ code: VRPCError.Code, _ message: String? = nil, file: StaticString = #filePath,
                        line: UInt = #line, _ body: () async throws -> T) async -> VRPCError? {
        do {
            let v = try await body()
            XCTFail("expected vrpc \(code), got the result \(v)", file: file, line: line)
            return nil
        } catch let e as VRPCError {
            XCTAssertEqual(e.code, code, "\(e)", file: file, line: line)
            if let message {
                XCTAssertEqual(e.message, message, file: file, line: line)
            }
            return e
        } catch {
            XCTFail("expected VRPCError \(code), got \(type(of: error)): \(error)", file: file, line: line)
            return nil
        }
    }
}

/// A test waited too long.
struct IntegrationTimeout: Error, CustomStringConvertible {
    let what: String

    init(_ what: String) {
        self.what = what
    }

    var description: String {
        "timed out: \(what)"
    }
}

/// An error that is not a `VRPCError`: what a Go handler's `xerrors.New` is.
struct IntegrationFailure: Error, CustomStringConvertible {
    let description: String

    init(_ description: String) {
        self.description = description
    }
}

/// A value behind a lock, for handlers and the test to share.
final class IntegrationBox<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var stored: T

    init(_ value: T) {
        stored = value
    }

    var value: T {
        lock.lock()
        defer { lock.unlock() }
        return stored
    }

    func set(_ value: T) {
        lock.lock()
        stored = value
        lock.unlock()
    }

    @discardableResult
    func update<R>(_ body: (inout T) -> R) -> R {
        lock.lock()
        defer { lock.unlock() }
        return body(&stored)
    }
}

/// A gate that opens once: Go's `close(ch)` and `<-ch`.
final class IntegrationGate: @unchecked Sendable {
    private let lock = NSLock()
    private var opened = false
    private var plain: [CheckedContinuation<Void, Never>] = []
    private var cancellable: [Int: CheckedContinuation<Void, Error>] = [:]
    private var nextId = 0

    init() {}

    var isOpen: Bool {
        lock.lock()
        defer { lock.unlock() }
        return opened
    }

    func open() {
        lock.lock()
        if opened {
            lock.unlock()
            return
        }
        opened = true
        let ps = plain
        plain = []
        let cs = Array(cancellable.values)
        cancellable = [:]
        lock.unlock()
        for p in ps {
            p.resume()
        }
        for c in cs {
            c.resume()
        }
    }

    /// Waits until the gate opens, whatever happens to the task: a Go handler
    /// blocked on `<-ch` that ignores its context.
    func wait() async {
        await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
            lock.lock()
            if opened {
                lock.unlock()
                c.resume()
                return
            }
            plain.append(c)
            lock.unlock()
        }
    }

    /// Waits until the gate opens, or throws `CancellationError` when the task
    /// is cancelled first: Go's `select` on the channel and `ctx.Done()`.
    private func newId() -> Int {
        lock.lock()
        defer { lock.unlock() }
        nextId += 1
        return nextId
    }

    func waitOrCancel() async throws {
        let id = newId()
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (c: CheckedContinuation<Void, Error>) in
                lock.lock()
                if opened {
                    lock.unlock()
                    c.resume()
                    return
                }
                if Task.isCancelled {
                    lock.unlock()
                    c.resume(throwing: CancellationError())
                    return
                }
                cancellable[id] = c
                lock.unlock()
            }
        } onCancel: {
            lock.lock()
            let c = cancellable.removeValue(forKey: id)
            lock.unlock()
            c?.resume(throwing: CancellationError())
        }
    }
}

/// A recording `VRPCMetrics`: Go's `metricsRec`.
final class IntegrationMetrics: VRPCMetrics, @unchecked Sendable {
    struct Snapshot: Equatable, CustomStringConvertible {
        var begin = 0
        var end = 0
        var errors = 0
        var stream = 0
        var inFlight = 0
        var reconnects = 0

        var description: String {
            "begin=\(begin) end=\(end) errors=\(errors) stream=\(stream) inFlight=\(inFlight) reconnects=\(reconnects)"
        }
    }

    private let lock = NSLock()
    private var counts = Snapshot()

    init() {}

    var snapshot: Snapshot {
        lock.lock()
        defer { lock.unlock() }
        return counts
    }

    func requestBegin(_ method: String) {
        lock.lock()
        counts.begin += 1
        counts.inFlight += 1
        lock.unlock()
    }

    func requestEnd(_ method: String, code: VRPCError.Code, elapsed: Double) {
        lock.lock()
        counts.end += 1
        counts.inFlight -= 1
        if code != .ok {
            counts.errors += 1
        }
        lock.unlock()
    }

    func streamValue(_ method: String) {
        lock.lock()
        counts.stream += 1
        lock.unlock()
    }

    func reconnect() {
        lock.lock()
        counts.reconnects += 1
        lock.unlock()
    }
}

/// A recording `VRPCLogger` at the debug level: Go's zap observer.
final class IntegrationLogger: VRPCLogger, @unchecked Sendable {
    let level: VRPCLogLevel = .debug
    private let lock = NSLock()
    private var recorded: [(level: VRPCLogLevel, message: String)] = []

    init() {}

    var entries: [(level: VRPCLogLevel, message: String)] {
        lock.lock()
        defer { lock.unlock() }
        return recorded
    }

    func log(_ level: VRPCLogLevel, _ message: String) {
        lock.lock()
        recorded.append((level, message))
        lock.unlock()
    }
}

/// A connection of the test's own to an in-memory server: it writes envelopes
/// of its own making (what a well-behaved client never sends) and reads what
/// the server answers. Go's raw `valuerpc.NewDialer(...).Dial`.
final class IntegrationRawPeer: ConnectionReceiver, @unchecked Sendable {
    let conn: MessageConnection
    let wire = WireDialect.standard
    let clientId = Int64.random(in: 1...Int64.max)
    private let lock = NSLock()
    private var inbox: [MapValue] = []
    private var closedFlag = false

    /// Dials the server at `mem://name`.
    init(mem address: String) throws {
        let name = String(address.dropFirst("mem://".count))
        guard let listener = MemRegistry.shared.find(name) else {
            throw IntegrationFailure("no mem listener named \(name)")
        }
        conn = try listener.dial(dialect: WireDialect.standard, capacity: 1024, writeTimeout: 10)
        conn.start(self)
    }

    func received(_ message: Envelope, on connection: MessageConnection) {
        lock.lock()
        inbox.append(message.map)
        lock.unlock()
    }

    func closed(_ connection: MessageConnection, error: Error?) {
        lock.lock()
        closedFlag = true
        lock.unlock()
    }

    var isClosed: Bool {
        lock.lock()
        defer { lock.unlock() }
        return closedFlag
    }

    func send(_ envelope: OutboundEnvelope) {
        conn.trySend(envelope)
    }

    private func popFirst() -> MapValue? {
        lock.lock()
        defer { lock.unlock() }
        return inbox.isEmpty ? nil : inbox.removeFirst()
    }

    /// The next message from the server, or nil when none comes in `timeout` seconds.
    func next(_ timeout: Double = 5) async throws -> Envelope? {
        let deadline = Date().addingTimeInterval(timeout)
        while true {
            if let m = popFirst() {
                return Envelope(m, wire)
            }
            if Date() > deadline {
                return nil
            }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
    }

    /// Shakes hands as a client that does not resume, and waits to be let in.
    func shake(file: StaticString = #filePath, line: UInt = #line) async throws {
        send(.handshakeRequest(clientId: clientId, token: "", auth: nil, wire))
        let answer = try await next()
        XCTAssertEqual(answer?.type, .handshakeResponse, "handshake answer: \(String(describing: answer?.map))",
                       file: file, line: line)
    }

    func close() {
        conn.close()
    }
}
