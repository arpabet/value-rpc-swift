# value-rpc-swift

**vRPC for Swift**: the Swift implementation of
[`go.arpabet.com/value-rpc`](https://github.com/arpabet/value-rpc), on top of
[value-swift](https://github.com/arpabet/value-swift) (`ArpabetValue`). It
speaks the wire protocol of the Go implementation, which is the reference: the
same envelopes, byte for byte, and the same conversation. It talks to Go,
to [value-rpc-java](https://github.com/arpabet/value-rpc-java) and to the
TypeScript client `@arpabet/vrpc`.

It has the client and the server, requests in both directions, the three
kinds of stream with flow control, TCP, Unix sockets, WebSocket and TLS, and
the resilience policies of the Go module. The decisions, the wire contract and
what is left are in [MIGRATION_PLAN.md](MIGRATION_PLAN.md).

## Using it

With Swift Package Manager:

```swift
dependencies: [
    .package(url: "https://github.com/arpabet/value-rpc-swift.git", from: "0.1.0"),
],
targets: [
    .target(name: "MyApp", dependencies: [
        .product(name: "ValueRPC", package: "value-rpc-swift"),            // the client and the server
        .product(name: "ValueRPCResilience", package: "value-rpc-swift"),  // retry, circuit breaker and the other policies
    ]),
]
```

`ValueRPC` brings value-swift and nothing else; `ValueRPCResilience` nothing
of its own. It needs Swift 6.0 or later, and is compiled in the Swift 6
language mode, with its data-race checks. It builds for macOS 10.15, iOS 13,
tvOS 13, watchOS 6 and visionOS or later, and runs its tests on macOS.
On iOS, tvOS, watchOS and visionOS a client's TCP runs on Network.framework,
which brings up the cellular radio or a VPN on demand where a BSD socket
would not. On watchOS, Apple allows such networking only in some cases
([TN3135](https://developer.apple.com/documentation/technotes/tn3135-low-level-networking-on-watchos));
there, `mem://` and streams of one's own always work. The code is written for
Linux too, without TLS: the CI workflow builds and tests it there, and it is
not yet confirmed (see the table).

It speaks the protocol of value-rpc v1.7, and is tested against the Go
implementation v1.7.2: the Swift client with the Go server and the Go client
with the Swift server, each called back by the other end, over TCP, TLS and
WebSocket in both codecs. The Swift client passes the same scenarios against
the Java server of value-rpc-java.

## What is there

| | State |
|---|---|
| The protocol: envelopes, codes, hash chain, argument checks, framing, MessagePack and JSON wire codecs | done; byte-identical to fixtures the Go implementation writes |
| Client: calls, timeouts, cancellation, metadata, credentials, interceptors, metrics, reconnect with session resumption and replay of idempotent calls | done; checked against the Go server |
| Server: calls and streams, deadlines, cancellation, metadata, an authenticator and a connect-authorizer, sessions that a client resumes, limits, a close that writes what is queued | done; checked against the Go client and the JS client |
| The three kinds of stream, with credit-based flow control | done; both ends checked against Go |
| [Both directions](#both-directions): a server calls its clients, by every pattern | done; checked in every pairing with Go |
| [Typed calls](#typed-calls): `Codable` or codecs of one's own (Go's `typed.go`) | done |
| Transports: TCP, Unix sockets (with peer credentials), in-process, a byte stream or socket of one's own | done; a client's TCP on Network.framework on iOS, tvOS, watchOS and visionOS, checked on macOS against the Swift and Go servers |
| WebSocket: client and server, both codecs by subprotocol, origins, ping | done; checked against Go both ways and against the JS client, whose conformance suite passes whole (19 scenarios in each codec) |
| [TLS](#tls): `tls://` and `wss://`, to dial and to listen on, mutual TLS | done on Apple platforms (Network.framework); checked against Go both ways |
| [Resilience](#resilience): retry, circuit breaker, timeout, fallback, bulkhead, rate limit (`ValueRPCResilience`) | done; the tests of the Go module, and checked against the Go server |
| Linux | written for it, not yet confirmed: the CI workflow builds and tests it with Swift 6.0 and 6.2 |
| TLS on Linux, QUIC | not yet |

## A server

```swift
import ArpabetValue
import ValueRPC

let server = VRPCServer()

// A unary function: a value in, a value out.
try server.addFunction("greet") { _, args in
    Value("Hello, \(args.string ?? "stranger")!")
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

let address = try server.listen("127.0.0.1:9000")   // port 0 picks a free one; the address bound is returned
// ...
await server.close()   // writes what is queued (at most closeFlushTimeout), then closes
```

A handler that throws a `VRPCError` sends its code and its message, which
the server prefixes with the function's name (`function users.get: no user
2`), as Go's does; any other error is `.internal`. A handler can declare the
types of its arguments and result (`addFunction(_:args:result:_:)` with a
`TypeDef`), which the server checks, as Go's does.

`ServerOptions` has the limits (`maxConnections`, `maxConcurrentRequests`,
`maxConcurrentStreams`, `maxFrameSize`), the timeouts (`handshakeTimeout`,
`sessionRetention`, `closeFlushTimeout`, `writeTimeout`, `keepAlive`), the
hooks (`authenticator`, `connectAuthorizer`, `metadataExtractor`), `metrics`,
`logger`, `tls` and `webSocketOrigins`, with the defaults of the Go server. A
handler gets a `RequestContext`: its metadata, the principal the authenticator
named, the connection, the time left and the peer to call back.

## A client

```swift
var options = ClientOptions()
options.timeout = 5                       // seconds, for each call
options.credential = "secret"             // for the server's authenticator
let client = try VRPCClient(address: "127.0.0.1:9000", options: options)

let greeting = try await client.call("greet", "world")   // "Hello, world!"

do {
    _ = try await client.call("user.get", 42, options: CallOptions(timeout: 0.25))
} catch let error as VRPCError where error.code == .notFound {
    // the code the server sent
}

let report = Task { try await client.call("report") }
report.cancel()                           // the call throws CancellationError; the server is told

client.close()
```

A client connects at its first call (or at `connect()`), and again after its
connection is lost: it then shows the server the next link of its hash chain,
and the server takes it for the same session. Calls in flight on a lost
connection fail with `.unavailable`, but for those `ClientOptions.reconnect`
names as safe to send again (`replayUnary`).

A call fails with a `VRPCError` and its code (`.notFound`,
`.deadlineExceeded`, `.unavailable`, …); with a `TransportError` when the
client cannot connect, in Go's words (`dial tcp 127.0.0.1:1: connect:
connection refused`); or with `CancellationError` when its task was
cancelled. A call's `CallOptions.timeout` takes the place of the client's for
that call, waiting for the connection included; when it passes the call fails
with `.deadlineExceeded`, and the server got it as the request's deadline.

## Streams

```swift
for try await n in try await client.getStream("count", 3) {
    print(n.int64 ?? -1)                  // 0, 1, 2
}

let log = try await client.putStream("log")
try await log.send("first")
try await log.send("second")
try await log.finish()

let chat = try await client.chat("upper")
try await chat.outgoing.send("hello")
print(try await chat.incoming.next()?.string ?? "")   // HELLO
try await chat.outgoing.finish()
```

A `ValueStream` is an `AsyncSequence`; a `ValueSink`'s `send` waits while the
receiver has no room (its credit, `streamWindow` values), so a slow reader
slows the writer down instead of filling its memory. `cancel()` ends a stream
on either side and tells the other.

## Typed calls

`Codable` types go through value-swift's `ValueCodec`; a `VRPCCodec` of one's
own maps anything else. The server answers a request that does not decode
with `.invalidArgument`, as Go's `valueserver.AddUnary` does.

```swift
struct GetUser: Codable, Sendable { var id: Int64 }
struct User: Codable, Sendable { var id: Int64; var name: String }

try server.addFunction("users.get", request: GetUser.self, response: User.self) { _, request in
    guard let user = users[request.id] else {
        throw VRPCError(.notFound, "no user \(request.id)")
    }
    return user
}

let ada = try await client.call("users.get", GetUser(id: 1), as: User.self)
```

The streams have typed forms too: `getStream(_:_:of:)` gives a
`TypedStream<Element>`, `putStream` a `TypedSink`, `chat` a `TypedChatStream`,
and the server's `addOutgoingStream`, `addIncomingStream` and `addChat` take
the same types.

## Both directions

A client serves what its server calls, by every pattern, on the same
connection; a server handler reaches the client that called it through
`context.peer`.

```swift
try server.addFunction("whoami") { context, _ in
    guard let caller = context.peer else {
        throw VRPCError(.internal, "no caller")
    }
    return try await caller.call("client.name")
}

// On the client, registered before it connects:
try client.addFunction("client.name") { _, _ in "example client" }
print(try await client.call("whoami").string ?? "")   // example client
```

## Addresses

| Address | |
|---|---|
| `host:port`, `tcp://host:port` | TCP |
| `unix:///path/to.sock` | a Unix socket; the server sees the peer's credentials |
| `ws://host:port/path` | WebSocket: MessagePack in binary frames, or JSON in text frames (`ClientOptions.wireCodec = .json`) |
| `tls://host:port`, `wss://host:port/path` | TLS, on Apple platforms |
| `mem://name` | in the same process |

`VRPCClient(dialer:)` and `VRPCServer.serve(_:)` take connections of one's
own: a `ByteStream` (Go's `io.ReadWriteCloser`) or a connected socket
(`VRPCDialer.single(socket:)`, `VRPCListener.single(socket:)`).

## TLS

```swift
// A server with its certificate (PKCS #12), asking clients for theirs.
var serverOptions = ServerOptions()
serverOptions.tls = VRPCTLS(trustedRoots: [caDER],
                            identity: try .pkcs12(p12, password: "secret"),
                            clientAuthentication: .require)
let server = VRPCServer(options: serverOptions)
try server.listen("tls://0.0.0.0:9443")

// A client that trusts an authority of its own.
var options = ClientOptions()
options.tls = VRPCTLS(trustedRoots: [caDER], identity: try .pkcs12(clientP12, password: "secret"))
let client = try VRPCClient(address: "tls://example.com:9443", options: options)
```

Without `trustedRoots` the system's roots are trusted. The server's handlers
see the client's certificate in `context.connection.peerCertificates`
(`peerCommonName` reads its name). TLS runs on Network.framework; elsewhere a
TLS address fails with "TLS is not supported on this platform".

## Resilience

The policies of Go's `resilience` package, as client interceptors, with its
defaults and the codes and texts of its failures:

```swift
import ValueRPCResilience

var options = ClientOptions()
options.interceptors = [
    Resilience.rateLimit(perSecond: 100, burst: 20),  // outermost
    Resilience.circuitBreaker(),
    Resilience.retry(maxAttempts: 3),
    Resilience.timeout(2),                            // innermost: each attempt
]
```

The first interceptor is the outermost. By default `retry` tries again only
calls that failed with `.unavailable` or `.resourceExhausted`, which the
server did not run, so it is safe for a call that is not idempotent. Where
Go's policies read the call's context, these read its `CallOptions.timeout`
and the cancellation of its task. They wrap unary calls; streams do not go
through them.

## Differences from Go

What a Swift program sees differently, by design (the full list, with the
reasons, is §5.5 of [MIGRATION_PLAN.md](MIGRATION_PLAN.md)):

- `async` functions in place of a `context.Context`: a call's deadline is its
  `CallOptions.timeout`, its cancellation that of its task.
- A timeout has a code: it is `.deadlineExceeded "timeout error"`, where
  Go's `ErrTimeoutError` and the context's errors have none.
- A call's timeout takes the place of the client's, where a Go context's
  deadline only shortens it; it bounds waiting for the connection too, and
  only the establishment of a stream.
- A timeout that is not a number, infinite, zero or less means none; one
  longer than about 292 years counts as that, where the Go server overflows.

## Performance

Nanoseconds an operation took over TCP on loopback, release builds, 2 s a
shape, on one Apple-silicon Mac; the Go side is value-rpc v1.7.2:

| client → server | unary, serial | unary, a caller a core | receive a stream value | send a stream value | chat round trip |
|---|---|---|---|---|---|
| Go → Go | 27199 | 5598 | 536 | 448 | 919 |
| Go → Swift | 29877 | 5879 | 348 | 410 | 1072 |
| Swift → Go | 30706 | 6679 | 538 | 477 | 1024 |
| Swift → Swift | 35823 | 6975 | 366 | 446 | 1025 |

Every shape is within 1.32× of Go, and a Swift server moves stream values
faster than Go's, in both directions. `conformance/bench.sh [seconds]` runs
the four pairs (it needs Go).

## Building and testing

```sh
swift build
swift test                 # with Go installed, the interop suites run too
swift run vrpc-example     # the examples of this page, as one program
```

What the tests prove the port against:

- **Go's fixtures**: envelopes, frames and hash chains the Go implementation
  writes (`conformance/golden`), byte for byte.
- **Go's tests**, ported, most with the id of the bug they pin down.
- **Live interop**: the tests build the Go conformance server and client
  driver (`conformance/`) and run every scenario in both pairings; they skip
  when Go is absent. `vrpc-conformance-server` is the Swift twin of the Go
  server.
- **The JS client's conformance suite**: in `value-rpc-js/packages/vrpc`,
  `VRPC_CONFORMANCE_SERVER='swift run --package-path <this package>
  vrpc-conformance-server' npx vitest run test/conformance.test.ts`.
- **Fuzzing** of the frame, envelope and JSON decoders and of the server and
  client under hostile bytes (Go's fuzz targets among them); `VRPC_FUZZ_SCALE=20
  swift test --filter FuzzTests` runs twenty times as many cases.
- **Stress and leaks**: 10,000 calls at once, hundreds of streams, reconnects
  in the middle of calls, clients coming and going, and nothing left alive
  after a close.

## Layout

| | |
|---|---|
| `Sources/ValueRPC` | the library: `Protocol` (envelopes, codes, hash chain), `Wire` (framing, codecs, the envelope reader), `Transport`, `Engine` (calls, streams, flow control), `Client`, `Server`, `Typed.swift` |
| `Sources/ValueRPCResilience` | the resilience policies |
| `Sources/VRPCConformance`, `Sources/vrpc-conformance-server` | the Swift twin of the Go conformance server |
| `Sources/vrpc-bench` | the Swift client in the shapes of Go's benchmarks |
| `Sources/vrpc-example` | the examples of this page |
| `conformance/` | the Go programs: the fixture writer, the conformance server, the client driver |

## License

[BUSL-1.1](LICENSE), as the Go implementation. © Karagatan LLC.
