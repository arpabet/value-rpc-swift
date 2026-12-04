//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Foundation
@testable import ValueRPC
import XCTest

/// `ClientOptions.errorHandler`: Go's `ErrorHandler` (`SetErrorHandler`).
final class ClientErrorHandlerTests: XCTestCase {
    final class Recorder: ClientErrorHandler, @unchecked Sendable {
        private let lock = NSLock()
        private var events: [String] = []

        func protocolError(_ message: MapValue, _ problem: String) {
            add("protocol: \(problem)")
        }

        func streamError(_ requestId: Int64, _ error: Error) {
            add("stream \(requestId): \(error)")
        }

        func badConnection(_ error: Error?) {
            add("connection: \(error.map { "\($0)" } ?? "closed")")
        }

        private func add(_ e: String) {
            lock.lock()
            events.append(e)
            lock.unlock()
        }

        var all: [String] {
            lock.lock()
            defer { lock.unlock() }
            return events
        }
    }

    func testEventsReachTheHandler() async throws {
        let fake = try ReverseSupport.fakeServer(self)
        let recorder = Recorder()
        let client = try ReverseSupport.client(self, fake.address) { o in
            o.errorHandler = recorder
            o.timeout = 5
        }
        let connecting = Task {
            try await client.connect()
        }
        let server = try await fake.accepted()
        _ = try await ReverseSupport.expect(server, .handshakeRequest, 0)
        server.send(.handshakeResponse(token: "", .standard))
        if case .failure(let e)? = await ReverseSupport.outcome(of: connecting, within: 2) {
            throw e
        }

        // A message for a request that does not exist, and a call with a
        // positive id: both dropped, both reported.
        server.send(.streamValue(requestId: .long(42), value: 1))
        server.send(.request(.functionRequest, requestId: 5, function: "x", arguments: nil))
        await ReverseSupport.eventually("two protocol errors: \(recorder.all)") {
            recorder.all.filter { $0.hasPrefix("protocol: ") }.count == 2
        }
        XCTAssertEqual(recorder.all.filter { $0.hasPrefix("protocol: ") },
                       ["protocol: request not found",
                        "protocol: server-initiated request must use a negative request id"])

        // A stream the server fails.
        let opening = Task {
            try await client.getStream("s")
        }
        _ = try await ReverseSupport.expect(server, .getStreamRequest, 1)
        server.send(.streamReady(requestId: .long(1)))
        let stream = try await opening.value
        server.send(.functionError(requestId: .long(1), code: .internal, message: "broken"))
        do {
            _ = try await stream.next()
            XCTFail("the stream failed")
        } catch let e as VRPCError {
            XCTAssertEqual(e.message, "broken")
        }
        // Reported on the connection's thread, just after the reader was woken.
        await ReverseSupport.eventually("a stream error: \(recorder.all)") {
            recorder.all.contains("stream 1: vrpc Internal: broken")
        }

        // The connection drops.
        server.conn.close()
        await ReverseSupport.eventually("a bad connection: \(recorder.all)") {
            recorder.all.contains { $0.hasPrefix("connection: ") }
        }
    }
}
