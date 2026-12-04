//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

// The examples of the README as one program, so that they compile and run:
// a server and a client in one process, over TCP on loopback.
//
//   swift run vrpc-example

import ArpabetValue
import ValueRPC
import ValueRPCResilience

struct GetUser: Codable, Sendable {
    var id: Int64
}

struct User: Codable, Sendable {
    var id: Int64
    var name: String
}

@main
struct Example {
    static func main() async throws {
        let server = VRPCServer()

        // A unary function: a value in, a value out.
        try server.addFunction("greet") { _, args in
            Value("Hello, \(args.string ?? "stranger")!")
        }

        // The same with Codable types, mapped through ArpabetValue's ValueCodec.
        let users: [Int64: User] = [1: User(id: 1, name: "Ada")]
        try server.addFunction("users.get", request: GetUser.self, response: User.self) { _, request in
            guard let user = users[request.id] else {
                throw VRPCError(.notFound, "no user \(request.id)")
            }
            return user
        }

        // A stream the client receives...
        try server.addOutgoingStream("count") { _, args, out in
            for i in 0..<(args.int64 ?? 0) {
                try await out.send(Value(i))
            }
        }

        // ...one it sends...
        try server.addIncomingStream("log") { _, _, input in
            for try await line in input {
                print("server got:", line.string ?? "")
            }
        }

        // ...and one both ways.
        try server.addChat("upper") { _, _, input, out in
            for try await word in input {
                try await out.send(Value((word.string ?? "").uppercased()))
            }
        }

        // A handler that calls back the client that called it.
        try server.addFunction("whoami") { context, _ in
            guard let caller = context.peer else {
                throw VRPCError(.internal, "no caller")
            }
            return try await caller.call("client.name")
        }

        let address = try server.listen("127.0.0.1:0")

        var options = ClientOptions()
        options.timeout = 5
        options.interceptors = [
            Resilience.circuitBreaker(),
            Resilience.retry(maxAttempts: 3),
        ]
        let client = try VRPCClient(address: address, options: options)

        // What the server may call on the client, registered before it connects.
        try client.addFunction("client.name") { _, _ in "example client" }

        let greeting = try await client.call("greet", "world")
        print(greeting.string ?? "")                          // Hello, world!

        let ada = try await client.call("users.get", GetUser(id: 1), as: User.self)
        print(ada.name)                                       // Ada
        do {
            _ = try await client.call("users.get", GetUser(id: 2), as: User.self)
        } catch let error as VRPCError where error.code == .notFound {
            print(error.message)                              // function users.get: no user 2
        }

        for try await n in try await client.getStream("count", 3) {
            print(n.int64 ?? -1)                              // 0, 1, 2
        }

        let log = try await client.putStream("log")
        try await log.send("first")
        try await log.send("second")
        try await log.finish()

        let chat = try await client.chat("upper")
        try await chat.outgoing.send("hello")
        print(try await chat.incoming.next()?.string ?? "")   // HELLO
        try await chat.outgoing.finish()

        print(try await client.call("whoami").string ?? "")   // example client

        // A call with a timeout of its own, in place of the client's.
        let again = try await client.call("greet", "again", options: CallOptions(timeout: 0.5))
        print(again.string ?? "")                             // Hello, again!

        client.close()
        await server.close()
    }
}
