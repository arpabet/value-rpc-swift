//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

// vrpc-bench: the Swift client in the shapes of the Go implementation's
// benchmarks, the same as the Go client driver's "bench" scenario
// (conformance/client), so that the four pairs of the two clients and the two
// servers can be compared: a unary call one at a time and from as many tasks
// as there are processors, the values of a stream from the server and of one
// to it, and messages through a chat. It prints a line a shape,
//
//	BENCH unary-serial 24750
//
// the nanoseconds an operation took.
//
//	swift run -c release vrpc-bench [-seconds 2] [-only shape] [address]
//
// Without an address it serves the conformance functions itself, over TCP on
// loopback, in this process; with one, the server there has to have them
// (the Go conformance server or the Swift twin).

import ArpabetValue
import Dispatch
import ValueRPC
import VRPCConformance
#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

@main
struct Bench {
    static func now() -> UInt64 {
        DispatchTime.now().uptimeNanoseconds
    }

    static func report(_ shape: String, _ start: UInt64, _ n: Int) {
        let ns = Double(now() - start) / Double(max(1, n))
        print("BENCH \(shape) \(Int(ns.rounded()))")
        // nil flushes every stream, stdout among them: glibc's `stdout` is a
        // mutable global, which the Swift 6 language mode does not let code read.
        fflush(nil)
    }

    static func main() async throws {
        // Off the main actor, where an async main runs: every resumption
        // there would hop to the main thread.
        try await Task.detached {
            try await run()
        }.value
    }

    static func run() async throws {
        var seconds = 2
        var address: String?
        var only: String?
        var args = CommandLine.arguments.dropFirst()
        while let a = args.popFirst() {
            if a == "-seconds", let v = args.popFirst(), let n = Int(v), n > 0 {
                seconds = n
            } else if a == "-only", let v = args.popFirst() {
                only = v
            } else {
                address = a
            }
        }
        func runs(_ shape: String) -> Bool {
            only == nil || only == shape
        }
        var server: VRPCServer?
        if address == nil {
            let s = VRPCServer(options: ServerOptions())
            try register(s, Shared())
            address = try s.listen("127.0.0.1:0")
            server = s
        }
        var options = ClientOptions()
        options.timeout = 60
        let client = try VRPCClient(address: address!, options: options)
        let d = UInt64(seconds) * 1_000_000_000
        let arg: Value = [1]

        for _ in 0..<2000 {
            _ = try await client.call("echo", arg)
        }
        if runs("unary-serial") {
            try await unarySerial(client, arg, d)
        }
        if runs("unary-parallel") {
            try await unaryParallel(client, arg, d)
        }
        if runs("stream-recv") {
            try await streamRecv(client, 500_000 * seconds)
        }
        if runs("stream-send") {
            try await streamSend(client, 500_000 * seconds)
        }
        if runs("chat-echo") {
            try await chatEcho(client, 200_000 * seconds)
        }

        client.close()
        if let server {
            await server.close()
        }
    }

    /// One call at a time, for `d` nanoseconds.
    static func unarySerial(_ client: VRPCClient, _ arg: Value, _ d: UInt64) async throws {
        var n = 0
        let start = now()
        while now() - start < d {
            for _ in 0..<100 {
                _ = try await client.call("echo", arg)
            }
            n += 100
        }
        report("unary-serial", start, n)
    }

    /// Calls from as many tasks as there are processors, for `d` nanoseconds.
    static func unaryParallel(_ client: VRPCClient, _ arg: Value, _ d: UInt64) async throws {
        let workers = max(1, Int(sysconf(Int32(_SC_NPROCESSORS_ONLN))))
        let start = now()
        let total = try await withThrowingTaskGroup(of: Int.self) { g in
            for _ in 0..<workers {
                g.addTask {
                    var k = 0
                    while now() - start < d {
                        for _ in 0..<50 {
                            _ = try await client.call("echo", arg)
                        }
                        k += 50
                    }
                    return k
                }
            }
            var t = 0
            for try await k in g {
                t += k
            }
            return t
        }
        report("unary-parallel", start, total)
    }

    /// `values` values of a stream from the server.
    static func streamRecv(_ client: VRPCClient, _ values: Int) async throws {
        let start = now()
        let stream = try await client.getStream("count", [.number(.long(Int64(values)))])
        var got = 0
        for try await _ in stream {
            got += 1
        }
        if got != values {
            throw VRPCError(.internal, "count: \(got) of \(values) values")
        }
        report("stream-recv", start, values)
    }

    /// `values` values of a stream to the server, until its end is queued:
    /// the completion Go's `PutStreamWait` signals.
    static func streamSend(_ client: VRPCClient, _ values: Int) async throws {
        let start = now()
        let sink = try await client.putStream("upload", ["bench"])
        for i in 1...values {
            try await sink.send(.number(.long(Int64(i))))
        }
        try await sink.finish()
        report("stream-send", start, values)
    }

    /// `messages` messages through a chat that echoes them.
    static func chatEcho(_ client: VRPCClient, _ messages: Int) async throws {
        let start = now()
        let chat = try await client.chat("chat.echo")
        let sender = Task {
            for _ in 0..<messages {
                try await chat.outgoing.send("ping")
            }
            try await chat.outgoing.finish()
        }
        var got = 0
        for try await _ in chat.incoming {
            got += 1
        }
        try await sender.value
        if got != messages {
            throw VRPCError(.internal, "chat.echo: \(got) of \(messages) messages")
        }
        report("chat-echo", start, messages)
    }
}
