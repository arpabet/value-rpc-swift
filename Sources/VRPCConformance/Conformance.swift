//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

// The functions of the Go conformance server (conformance/server/main.go), for
// the Swift twin of that server and for the tests.

import ArpabetValue
import ValueRPC
#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

/// What the functions of every listener have in common.
public final class Shared: @unchecked Sendable {
    private var lock = pthread_mutex_t()
    private var sum: Int64 = 0
    private var count: Int64 = 0
    private var flaky: [String: Int64] = [:]

    public init() {
        pthread_mutex_init(&lock, nil)
    }

    func with<T>(_ body: (Shared) -> T) -> T {
        pthread_mutex_lock(&lock)
        defer { pthread_mutex_unlock(&lock) }
        return body(self)
    }

    func add(_ n: Int64) {
        with { s in
            s.sum += n
            s.count += 1
        }
    }

    func stats() -> Value {
        with { s in ["sum": .number(.long(s.sum)), "count": .number(.long(s.count))] }
    }

    func reset() {
        with { s in
            s.sum = 0
            s.count = 0
        }
    }

    func flake(_ key: String) -> Int64 {
        with { s in
            s.flaky[key, default: 0] += 1
            return s.flaky[key]!
        }
    }
}

/// A text behind a lock: the latest of something.
final class Latest: @unchecked Sendable {
    private var lock = pthread_mutex_t()
    private var text = ""

    init() {
        pthread_mutex_init(&lock, nil)
    }

    func set(_ value: String) {
        pthread_mutex_lock(&lock)
        text = value
        pthread_mutex_unlock(&lock)
    }

    var value: String {
        pthread_mutex_lock(&lock)
        defer { pthread_mutex_unlock(&lock) }
        return text
    }
}

public func env(_ name: String, _ fallback: String) -> String {
    if let v = getenv(name) {
        return String(cString: v)
    }
    return fallback
}

func long(_ v: Value) -> Int64 {
    v.number?.int64Value ?? 0
}

/// Registers the functions of the Go conformance server on `server`.
public func register(_ server: VRPCServer, _ state: Shared) throws {
    // The name on the certificate the client of the latest connection
    // showed, when it showed one.
    let lastCN = Latest()
    server.setConnectAuthorizer { info in
        lastCN.set(info.peerCommonName ?? "")
    }

    server.setAuthenticator { _, credential in
        guard let credential, !credential.isNull else {
            return ""
        }
        if credential.string == "secret" {
            return "tester"
        }
        throw VRPCError(.unauthenticated, "bad credential")
    }

    try server.addFunction("greet") { _, args in
        var name = "?"
        if let l = args.list, l.count > 0 {
            name = l.value(at: 0).description
        }
        return .string(StringValue("Hello, " + name + "!"))
    }

    try server.addFunction("add") { _, args in
        let l = args.list
        return .number(.long(long(l?.value(at: 0) ?? .null) &+ long(l?.value(at: 1) ?? .null)))
    }

    try server.addFunction("echo") { _, args in
        args
    }

    try server.addFunction("nothing") { _, _ in
        .null
    }

    try server.addFunction("typed", args: .list(.string, .numberOpt), result: .string) { _, _ in
        "ok"
    }

    try server.addFunction("fail") { _, _ in
        throw VRPCError(.resourceExhausted, "deliberate failure")
    }

    try server.addFunction("boom") { _, _ in
        throw Boom()
    }

    try server.addFunction("slow") { _, _ in
        try await Task.sleep(nanoseconds: 5_000_000_000)
        return "late"
    }

    try server.addFunction("deadline") { ctx, _ in
        guard let left = ctx.remainingTime else {
            return -1
        }
        return .number(.long(Int64(left * 1000)))
    }

    try server.addFunction("md.echo") { ctx, _ in
        .map(MapValue(entries: ctx.metadata.map { ($0.key, Value.string(StringValue($0.value))) }))
    }

    try server.addFunction("whoami") { ctx, _ in
        .string(StringValue(ctx.principal))
    }

    try server.addFunction("tls.cn") { _, _ in
        .string(StringValue(lastCN.value))
    }

    try server.addFunction("flaky") { _, args in
        guard let l = args.list, l.count >= 2 else {
            throw VRPCError(.invalidArgument, "flaky wants [key, failures]")
        }
        let n = state.flake(l.value(at: 0).description)
        if n <= long(l.value(at: 1)) {
            throw VRPCError(.unavailable, "warming up, call \(n)")
        }
        return .number(.long(n))
    }

    try server.addFunction("kick") { ctx, _ in
        Task {
            try await Task.sleep(nanoseconds: 50_000_000) // let the answer leave first
            ctx.closeConnection()
        }
        return "kicking"
    }

    try server.addOutgoingStream("count") { _, args, out in
        let n = args.list.map { long($0.value(at: 0)) } ?? 0
        if n < 0 {
            throw VRPCError(.invalidArgument, "count must not be negative")
        }
        var i: Int64 = 1
        while i <= n {
            try await out.send(.number(.long(i)))
            i += 1
        }
    }

    try server.addIncomingStream("upload") { _, _, input in
        for try await v in input {
            if let n = v.number {
                state.add(n.int64Value)
            }
        }
    }

    try server.addFunction("upload.stats") { _, _ in
        state.stats()
    }

    try server.addFunction("upload.reset") { _, _ in
        state.reset()
        return .null
    }

    try server.addChat("chat.echo") { _, _, input, out in
        for try await v in input {
            try await out.send(.string(StringValue("echo:" + v.description)))
        }
    }

    try server.addChat("chat.sink") { _, _, input, out in
        try await out.finish()
        for try await v in input {
            if let n = v.number {
                state.add(n.int64Value)
            }
        }
    }

    try server.addFunction("reverse.call") { ctx, args in
        guard let peer = ctx.peer else {
            throw VRPCError(.internal, "no peer")
        }
        return try await peer.call("notify", args)
    }

    try server.addFunction("reverse.pull") { ctx, args in
        guard let peer = ctx.peer else {
            throw VRPCError(.internal, "no peer")
        }
        var list: [Value] = []
        for try await v in try await peer.getStream("tail", args) {
            list.append(v)
        }
        return .list(ListValue(list))
    }

    try server.addFunction("reverse.push") { ctx, args in
        guard let peer = ctx.peer else {
            throw VRPCError(.internal, "no peer")
        }
        let sink = try await peer.putStream("ingest", args)
        for i in Int64(1)...3 {
            try await sink.send(.number(.long(i * 100)))
        }
        try await sink.finish()
        return "pushed"
    }
}

struct Boom: Error, CustomStringConvertible {
    var description: String {
        "boom"
    }
}

