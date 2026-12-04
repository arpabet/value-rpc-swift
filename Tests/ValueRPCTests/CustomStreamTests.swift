//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// The "bring your own connection" seam: `ByteStream`, `VRPCDialer`,
/// `VRPCListener`. Go's valueserver/transport_conn_test.go and
/// valuerpc/transport_conn_test.go.
final class CustomStreamTests: XCTestCase {
    /// One direction of an in-memory duplex pipe.
    final class Buffer: @unchecked Sendable {
        private let lock = NSLock()
        private var data: [UInt8] = []
        private var closed = false
        private var waiter: CheckedContinuation<[UInt8], Error>?

        func write(_ bytes: [UInt8]) throws {
            lock.lock()
            if closed {
                lock.unlock()
                throw TestError("pipe closed")
            }
            if let w = waiter {
                waiter = nil
                lock.unlock()
                w.resume(returning: bytes)
                return
            }
            data += bytes
            lock.unlock()
        }

        func read() async throws -> [UInt8] {
            try await withCheckedThrowingContinuation { (c: CheckedContinuation<[UInt8], Error>) in
                lock.lock()
                if !data.isEmpty {
                    let d = data
                    data = []
                    lock.unlock()
                    c.resume(returning: d)
                } else if closed {
                    lock.unlock()
                    c.resume(returning: [])
                } else {
                    waiter = c
                    lock.unlock()
                }
            }
        }

        func close() {
            lock.lock()
            closed = true
            let w = waiter
            waiter = nil
            lock.unlock()
            w?.resume(returning: [])
        }
    }

    /// One end of an in-memory duplex pipe.
    final class PipeEnd: ByteStream, @unchecked Sendable {
        let inbound: Buffer
        let outbound: Buffer
        let name: String

        init(_ inbound: Buffer, _ outbound: Buffer, _ name: String) {
            self.inbound = inbound
            self.outbound = outbound
            self.name = name
        }

        static func pair() -> (PipeEnd, PipeEnd) {
            let a = Buffer()
            let b = Buffer()
            return (PipeEnd(a, b, "server"), PipeEnd(b, a, "client"))
        }

        var info: ConnectionInfo {
            ConnectionInfo(transport: "pipe", remoteAddress: name == "server" ? "client-end" : "server-end")
        }

        func read() async throws -> [UInt8] {
            try await inbound.read()
        }

        func write(_ bytes: [UInt8]) async throws {
            try outbound.write(bytes)
        }

        func close() {
            inbound.close()
            outbound.close()
        }
    }

    /// Hands out the server ends of the pipes the client dials.
    final class Rendezvous: @unchecked Sendable {
        private let lock = NSLock()
        private var ready: [PipeEnd] = []
        private var waiter: CheckedContinuation<PipeEnd, Error>?
        private var closed = false
        private(set) var dials = 0

        func dial() -> PipeEnd {
            let (server, client) = PipeEnd.pair()
            lock.lock()
            dials += 1
            if let w = waiter {
                waiter = nil
                lock.unlock()
                w.resume(returning: server)
            } else {
                ready.append(server)
                lock.unlock()
            }
            return client
        }

        func accept() async throws -> any ByteStream {
            try await withCheckedThrowingContinuation { (c: CheckedContinuation<PipeEnd, Error>) in
                lock.lock()
                if closed {
                    lock.unlock()
                    c.resume(throwing: TransportError.listenerClosed)
                } else if !ready.isEmpty {
                    let s = ready.removeFirst()
                    lock.unlock()
                    c.resume(returning: s)
                } else {
                    waiter = c
                    lock.unlock()
                }
            }
        }

        func stop() {
            lock.lock()
            closed = true
            let w = waiter
            waiter = nil
            lock.unlock()
            w?.resume(throwing: TransportError.listenerClosed)
        }

        var dialCount: Int {
            lock.lock()
            defer { lock.unlock() }
            return dials
        }
    }

    func makeServer() throws -> VRPCServer {
        let server = VRPCServer()
        try server.addFunction("echo", args: .list(.string), result: .string) { _, args in
            .string(StringValue("t:" + (args.list?.value(at: 0).string ?? "")))
        }
        try server.addFunction("where") { ctx, _ in
            .string(StringValue(ctx.connection.transport + " " + ctx.connection.remoteAddress))
        }
        try server.addFunction("kick") { ctx, _ in
            // After the answer is written, as the conformance server does.
            Task {
                try? await Task.sleep(nanoseconds: 20_000_000)
                ctx.closeConnection()
            }
            return "kicked"
        }
        try server.addOutgoingStream("count") { _, args, out in
            let n = args.list?.value(at: 0).number?.int64Value ?? 0
            for i in 0..<n {
                try await out.send(.number(.long(i)))
            }
        }
        return server
    }

    func testSingleConnRoundTrip() async throws {
        let (serverEnd, clientEnd) = PipeEnd.pair()
        let server = try makeServer()
        try server.serve(.single(serverEnd))
        var options = ClientOptions()
        options.timeout = 5
        let client = VRPCClient(dialer: .single(clientEnd), options: options)
        defer {
            client.close()
            server.closeNow()
        }
        try await client.connect()
        let echoed = try await client.call("echo", ["hi"])
        XCTAssertEqual(echoed, "t:hi")
        let place = try await client.call("where")
        XCTAssertEqual(place, "pipe client-end")
        // Large enough to need flow control and several writes.
        let stream = try await client.getStream("count", [20_000])
        var n: Int64 = 0
        for try await v in stream {
            XCTAssertEqual(v.number?.int64Value, n)
            n += 1
        }
        XCTAssertEqual(n, 20_000)
    }

    func testSingleDialerIsConsumedOnce() async throws {
        let (_, clientEnd) = PipeEnd.pair()
        let dialer = VRPCDialer.single(clientEnd)
        let first = try await dialer.make(1)
        XCTAssertTrue((first as? StreamChannel)?.stream as AnyObject === clientEnd, "the stream given, framed")
        do {
            _ = try await dialer.make(1)
            XCTFail("a second dial must fail")
        } catch let e as TransportError {
            XCTAssertEqual(e.description, "value-rpc: connection already consumed")
        }
    }

    func testSingleDialerCannotReconnect() async throws {
        let (serverEnd, clientEnd) = PipeEnd.pair()
        let server = try makeServer()
        try server.serve(.single(serverEnd))
        var options = ClientOptions()
        options.timeout = 5
        let client = VRPCClient(dialer: .single(clientEnd), options: options)
        defer {
            client.close()
            server.closeNow()
        }
        let kicked = try await client.call("kick")
        XCTAssertEqual(kicked, "kicked")
        for _ in 0..<200 where client.isConnected {
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        do {
            _ = try await client.call("echo", ["again"])
            XCTFail("the call needs a new connection, which the single dialer cannot make")
        } catch {
            XCTAssertTrue("\(error)".contains("value-rpc: connection already consumed"), "\(error)")
        }
    }

    func testFuncDialerReconnects() async throws {
        let rendezvous = Rendezvous()
        let server = try makeServer()
        let listener = VRPCListener(address: "rendezvous", accept: { try await rendezvous.accept() },
                                    stop: { rendezvous.stop() })
        try server.serve(listener)
        var options = ClientOptions()
        options.timeout = 5
        let client = VRPCClient(dialer: .connecting { rendezvous.dial() }, options: options)
        defer {
            client.close()
            server.closeNow()
        }
        let first = try await client.call("echo", ["one"])
        XCTAssertEqual(first, "t:one")
        XCTAssertEqual(rendezvous.dialCount, 1)
        _ = try await client.call("kick")
        // The client dials again as soon as the stream ends.
        for _ in 0..<400 where rendezvous.dialCount < 2 {
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        let second = try await client.call("echo", ["two"])
        XCTAssertEqual(second, "t:two")
        XCTAssertEqual(rendezvous.dialCount, 2)
        // The session was resumed over the new stream.
        XCTAssertEqual(server.sessionCount, 1)
    }

    func testSingleListenerLifecycle() async throws {
        let (serverEnd, _) = PipeEnd.pair()
        let listener = VRPCListener.single(serverEnd, address: "out-of-band")
        let first = try await listener.accept()
        XCTAssertTrue((first as? StreamChannel)?.stream as AnyObject === serverEnd, "the stream given, framed")
        let second = Task {
            try await listener.accept()
        }
        try await Task.sleep(nanoseconds: 20_000_000)
        listener.close()
        do {
            _ = try await second.value
            XCTFail("accept after close must fail")
        } catch let e as TransportError {
            XCTAssertEqual(e.description, "value-rpc: listener closed")
        }
        // Closing again is harmless.
        listener.close()
    }

    func testServerCloseStopsListenerAndConnections() async throws {
        let rendezvous = Rendezvous()
        let server = try makeServer()
        try server.serve(VRPCListener(accept: { try await rendezvous.accept() }, stop: { rendezvous.stop() }))
        var options = ClientOptions()
        options.timeout = 5
        let client = VRPCClient(dialer: .connecting { rendezvous.dial() }, options: options)
        defer { client.close() }
        _ = try await client.call("echo", ["x"])
        await server.close()
        for _ in 0..<200 where client.isConnected {
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        XCTAssertFalse(client.isConnected)
        do {
            try server.serve(VRPCListener(accept: { try await rendezvous.accept() }))
            XCTFail("a closed server serves nothing")
        } catch let e as VRPCError {
            XCTAssertEqual(e.message, "server closed")
        }
    }
}
