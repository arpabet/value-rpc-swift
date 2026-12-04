//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// Load and churn over TCP: many calls and streams at once on one
/// connection, reconnects and clients coming and going in the middle of
/// calls, and what is left once everything is closed: nothing in flight, no
/// session, and the client, the server and their streams freed.
final class StressTests: XCTestCase {
    private let h = IntegrationHarness()

    override func tearDown() async throws {
        await h.shutdown()
        try await super.tearDown()
    }

    private func register(_ s: VRPCServer) throws {
        try s.addFunction("square") { _, args in
            let n = args.list?.value(at: 0).number?.int64Value ?? 0
            return Value(n &* n)
        }
        try s.addOutgoingStream("count") { _, args, out in
            let n = args.list?.value(at: 0).number?.int64Value ?? 0
            for i in 0..<n {
                try await out.send(.number(.long(i)))
            }
        }
        try s.addIncomingStream("sum") { ctx, _, input in
            var total: Int64 = 0
            for try await v in input {
                total += v.number?.int64Value ?? 0
            }
            _ = ctx
            if total < 0 {
                throw VRPCError(.invalidArgument, "negative")
            }
        }
        try s.addChat("double") { _, _, input, out in
            for try await v in input {
                try await out.send(Value((v.number?.int64Value ?? 0) * 2))
            }
        }
    }

    func testTenThousandCallsAtOnce() async throws {
        let (_, address) = try h.serve(over: .tcp) { try register($0) }
        let c = try h.client(address) { $0.timeout = 60 }
        let n = 10_000
        let wrong = try await h.within(60, "\(n) calls") {
            try await withThrowingTaskGroup(of: Int.self) { g in
                for i in 0..<n {
                    g.addTask {
                        let r = try await c.call("square", [Value(i)])
                        return r.number?.int64Value == Int64(i * i) ? 0 : 1
                    }
                }
                var wrong = 0
                for try await w in g {
                    wrong += w
                }
                return wrong
            }
        }
        XCTAssertEqual(wrong, 0, "answers routed to the wrong call")
        XCTAssertEqual(c.initiator.inFlight, 0)
        XCTAssertEqual(c.requests, Int64(n) + 0)
    }

    func testManyStreamsAtOnce() async throws {
        let (_, address) = try h.serve(over: .tcp) { try register($0) }
        let c = try h.client(address) { $0.timeout = 60 }
        let values = 1000
        let failures = try await h.within(60, "streams") {
            try await withThrowingTaskGroup(of: String?.self) { g in
                for _ in 0..<200 {
                    g.addTask {
                        var got: Int64 = 0
                        for try await v in try await c.getStream("count", [Value(values)]) {
                            if v.number?.int64Value != got {
                                return "count: \(v) at \(got)"
                            }
                            got += 1
                        }
                        return got == values ? nil : "count: \(got) values"
                    }
                }
                for _ in 0..<50 {
                    g.addTask {
                        let sink = try await c.putStream("sum")
                        for i in 0..<values {
                            try await sink.send(Value(i))
                        }
                        try await sink.finish()
                        return nil
                    }
                }
                for k in 0..<50 {
                    g.addTask {
                        let chat = try await c.chat("double")
                        let sender = Task {
                            for i in 0..<100 {
                                try await chat.outgoing.send(Value(k * 1000 + i))
                            }
                            try await chat.outgoing.finish()
                        }
                        var i = 0
                        for try await v in chat.incoming {
                            if v.number?.int64Value != Int64((k * 1000 + i) * 2) {
                                return "chat \(k): \(v) at \(i)"
                            }
                            i += 1
                        }
                        try await sender.value
                        return i == 100 ? nil : "chat \(k): \(i) messages"
                    }
                }
                var failures: [String] = []
                for try await f in g {
                    if let f {
                        failures.append(f)
                    }
                }
                return failures
            }
        }
        XCTAssertEqual(failures, [])
        try await h.waitFor("no request in flight") { c.initiator.inFlight == 0 }
    }

    func testReconnectsInTheMiddleOfCalls() async throws {
        let (server, address) = try h.serve(over: .tcp) { try register($0) }
        let c = try h.client(address) { $0.timeout = 10 }
        let stop = IntegrationBox(false)
        let unexpected = IntegrationBox<[String]>([])
        let answered = IntegrationBox(0)
        let callers = (0..<8).map { w in
            Task {
                var i = 0
                while !stop.value {
                    i += 1
                    do {
                        let r = try await c.call("square", [Value(w * 100_000 + i)])
                        if r.number?.int64Value != Int64((w * 100_000 + i) * (w * 100_000 + i)) {
                            unexpected.update { $0.append("wrong answer \(r)") }
                        }
                        answered.update { $0 += 1 }
                    } catch let e as VRPCError where e.code == .unavailable {
                        // lost in a reconnect, not replayed: allowed
                    } catch {
                        unexpected.update { $0.append("\(error)") }
                    }
                }
            }
        }
        for _ in 0..<40 {
            try await c.reconnect()
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        stop.set(true)
        for t in callers {
            await t.value
        }
        XCTAssertEqual(unexpected.value, [])
        XCTAssertGreaterThan(answered.value, 40)
        let r = try await c.call("square", [7])
        XCTAssertEqual(r, 49)
        XCTAssertEqual(c.initiator.inFlight, 0)
        // One session for the client, resumed each time.
        try await h.waitFor("one session") { server.sessionCount == 1 }
    }

    func testClientsComingAndGoing() async throws {
        let (server, address) = try h.serve(over: .tcp) { try register($0) }
        let failures = try await h.within(60, "clients") {
            try await withThrowingTaskGroup(of: String?.self) { g in
                for k in 0..<100 {
                    g.addTask {
                        var options = ClientOptions()
                        options.timeout = 10
                        let c = try VRPCClient(address: address, options: options)
                        // Some close in the middle of a call or a stream.
                        if k % 3 == 0 {
                            let stream = try await c.getStream("count", [1_000_000])
                            _ = try await stream.next()
                            c.close()
                            return nil
                        }
                        let r = try await c.call("square", [Value(k)])
                        if k % 3 == 1 {
                            let pending = Task { try await c.call("square", [1]) }
                            c.close()
                            _ = try? await pending.value
                        } else {
                            c.close()
                        }
                        return r.number?.int64Value == Int64(k * k) ? nil : "client \(k): \(r)"
                    }
                }
                var failures: [String] = []
                for try await f in g {
                    if let f {
                        failures.append(f)
                    }
                }
                return failures
            }
        }
        XCTAssertEqual(failures, [])
        // Every connection ends with its client; the sessions wait for a
        // resumption for the retention time, as Go's do.
        try await h.waitFor("no connection left", timeout: 10) { server.connectionCount == 0 }
        XCTAssertLessThanOrEqual(server.sessionCount, 100)
    }

    /// Once closed, nothing keeps a client, a server, a connection or a
    /// stream alive: no cycle, no task or timer that outlives them.
    func testNothingIsLeftAfterClose() async throws {
        weak var weakServer: VRPCServer?
        weak var weakClient: VRPCClient?
        weak var weakStream: ValueStream?
        weak var weakSink: ValueSink?
        try await {
            let server = VRPCServer()
            try register(server)
            let address = try server.listen("127.0.0.1:0")
            var options = ClientOptions()
            options.timeout = 10
            let client = try VRPCClient(address: address, options: options)
            _ = try await client.call("square", [3])
            // A stream read to its end, one abandoned in the middle, a sink
            // left open, a chat finished: each must go with the rest.
            for try await _ in try await client.getStream("count", [100]) {}
            let abandoned = try await client.getStream("count", [100_000])
            _ = try await abandoned.next()
            let sink = try await client.putStream("sum")
            try await sink.send(1)
            let chat = try await client.chat("double")
            try await chat.outgoing.send(4)
            _ = try await chat.incoming.next()
            try await chat.outgoing.finish()
            weakServer = server
            weakClient = client
            weakStream = abandoned
            weakSink = sink
            client.close()
            await server.close()
        }()
        let deadline = Date().addingTimeInterval(5)
        while (weakServer != nil || weakClient != nil || weakStream != nil || weakSink != nil) && Date() < deadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertNil(weakClient, "the client outlived its close")
        XCTAssertNil(weakServer, "the server outlived its close")
        XCTAssertNil(weakStream, "a stream outlived its client")
        XCTAssertNil(weakSink, "a sink outlived its client")
    }
}
