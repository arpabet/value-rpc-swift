# value-rpc-swift — migration plan

Port of `go.arpabet.com/value-rpc` (Go) to Swift on top of
[value-swift](https://github.com/arpabet/value-swift) (`ArpabetValue`),
wire-compatible with the Go implementation, with value-rpc-java and with
`@arpabet/vrpc` (value-rpc-js).

Written 2026-12-04, after the research of §2. The implementation follows the
phases of §7; the progress table below is kept up to date as they land.

## Progress

| Phase | State | Notes |
|---|---|---|
| 0 Scaffolding and conformance tooling | done | package (tools 6.0, Swift 6 mode, value-swift 0.1.1), licence, `conformance/` (golden writer, Go server, Go client driver) pinned to value-rpc v1.7.2, fixtures committed. CI moved to phase 7 |
| 1 Protocol core | done | envelopes byte-identical to Go's fixtures on both paths; hash chain, JSON codec, verify, codes |
| 2 Transports: seam, mem, stream, POSIX TCP/Unix, Network.framework TCP | done | mem, streams of one's own, a socket handed over (`VRPCDialer.single(socket:)`, `VRPCListener.single(socket:)`), POSIX TCP and Unix with peer credentials; the client's TCP on Network.framework on iOS, tvOS, watchOS and visionOS (S6, done in phase 7), checked on macOS against the Swift and Go servers |
| 3 Engine and client | done | Swift client ↔ Go server, every scenario; `reconnect()` (Go's `Reconnect`); typed calls and streams (`VRPCCodec`, `Codable` overloads, Go's `typed.go`) |
| 4 Server and the reverse direction | done | Go client driver → Swift server, every scenario; Go's behavioural tests ported; Go's log levels for closes and failures; `metadataExtractor` (Go's `WithMetadataExtractor`) |
| 5 TLS and WebSocket | done | WebSocket client and server, both codecs; `tls://`, mutual TLS and `wss://` on Network.framework (Apple). Swift client → Go `tls`/`wss` (both codecs), Go driver → Swift `tls` and mutual TLS, Swift ↔ Swift; the value-rpc-js suite 38/38 against the Swift server |
| 6 Resilience | done | `ValueRPCResilience`: `retry`, `circuitBreaker`, `timeout`, `fallback`, `bulkhead`, `rateLimit` with Go's defaults and failure texts; Go's 14 tests (12 tests, 2 examples) one for one, 13 of the port's own, 4 against the Go server. A call's own timeout bounds connecting too; timeouts that are no numbers no longer trap (S12) |
| 7 Hardening, performance, release | in progress | benchmarks next to Go's (§5.8: every shape within 1.32× of Go, the Swift receive paths as fast as Go's or faster); the fast envelope reader (§5.8 item 3) and batched wake-ups (item 6); fuzzing (`FuzzTests`, §8 layer 5) and stress and leak checks (`StressTests`), which found a race on reconnects, fixed (S13); the Network.framework TCP dialer (S6); builds for iOS, tvOS, watchOS and visionOS (§5.1); a CI workflow for macOS and Linux; README, CHANGELOG and the README's examples as a program (`vrpc-example`). 381 tests pass on macOS. The Swift client passes its interop suites against the Java conformance server too (§8 layer 4). 0.1.0 is tagged. Its CI run failed on Linux at the build, and the fixes are in (CHANGELOG, Unreleased): Linux now cross-compiles here with Swift 6.0.3 and 6.2.4 (§5.1). To do: a CI run that builds and tests Linux; the Java client against the Swift server (no Java client driver yet); a soak |

---

## 1. Summary

- **Feasible, no blockers.** value-swift 0.1.1 is `value` v1.7.1 in Swift
  (v1.7.1 changed nothing on the wire since v1.7.0, the version value-rpc
  v1.7.2 pins). It has what the wire needs: canonical MessagePack with an
  append-into-buffer entry point (`Value.pack(into:)`), `Value.unpack` over
  contiguous bytes without a copy, `MapValue.value(forKey:)` with Go's
  "absent is Null", a `jsonify()` that is JSON for every value (F2, fixed
  upstream), `StringValue.parse`, decode `Limits`, and every type `Sendable`.
  The one gap is a raw SHA-256 (S1), which is small to fill.
- **Scope: about 8,700 lines of Go** (non-test): `valuerpc` 3,141,
  `valueclient` 2,441, `valueserver` 2,731, `resilience` 418; 183 test
  functions in those four. QUIC (690 lines, its own module) is deferred.
- **There is no normative protocol spec.** The contract is extracted from the
  code (Appendix A) and was cross-checked against the Java port, which
  extracted it independently and passes against Go. **The Go implementation
  is the reference**: where another implementation differs, it is the one
  that changes. Golden fixtures written by Go plus live interop are the
  definition of "compatible" (§3). The Go tooling the Java port built for
  this (fixture writer, conformance server, client driver) is reused as is,
  so the Swift port is held to the very same Go behaviour.
- **Shape:** Swift 6 language mode (data races are compile errors); an
  `async`/`await` API; **one symmetric engine** shared by client and server,
  built on locks and continuations, with no actor hop on the hot path and no
  task per stream; a core with no dependency beyond value-swift and the OS:
  POSIX sockets on every platform, Network.framework on Apple platforms for
  TLS and the system's network policy, a WebSocket implementation of its own
  over either. Resilience is a second product. Linux TLS and QUIC are
  deferred behind the same transport seam. Licence BUSL-1.1, as the Go
  framework.

## 2. Sources researched

| Repo (under `/Users/ashvid/web/arpabet`) | Version | Role | Size |
|---|---|---|---|
| `value-rpc` | v1.7.2 | the original and the reference | `valuerpc` 3,141, `valueclient` 2,441, `valueserver` 2,731, `resilience` 418, `quic` 690 lines; 58 + 28 + 85 + 12 + 27 test functions |
| `value` | v1.7.1 | Go serialization library | reference for JSON rendering and limits |
| `value-swift` | 0.1.1 | Swift serialization library, **the dependency** | Swift 5.9 tools, macOS 10.15 / iOS 13 / tvOS 13 / watchOS 6 / Linux, no dependencies, ~10,000 lines |
| `value-rpc-java` | 0.2.1 | the second port: client, server, both directions, TCP/TLS/WS/mem/QUIC, resilience | its `MIGRATION_PLAN.md`, its Go `conformance/` module and its golden fixtures are reused here |
| `value-rpc-js` | 0.6.0 | TypeScript WebSocket client | its conformance suite (19 scenarios × 2 codecs) runs against any server named by `VRPC_CONFORMANCE_SERVER` |
| `value-rpc-swift` | initial commit | target | empty |

Local toolchain: Swift 6.2.4 (Xcode, arm64 macOS 15), Go 1.27.1, Node 24.

## 3. What "fully compatible" means

The port is done when all four hold:

1. **Bytes.** Every envelope the Swift side builds is byte-identical to the
   Go one (MessagePack, and JSON text for the JSON codec), checked against
   fixtures the Go implementation writes. This holds for the fast encoder of
   §5.8 and for the generic `MapValue` form.
2. **Live interop.** Every scenario passes in every pairing over every shared
   transport: Swift client → Go server, Go client → Swift server, JS client →
   Swift server, Java ↔ Swift, Swift ↔ Swift.
3. **Behaviour.** The Go test suite, ported where it tests behaviour rather
   than Go internals, is green: limits, cancellation, flow control, reconnect,
   resumption, shutdown, the reverse direction.
4. **Defaults.** The same default values as Go (Appendix D).

## 4. Scope

| In | Deferred (seam kept) | Out |
|---|---|---|
| Wire protocol, all 4 patterns, both call directions (peer symmetry) | TLS on Linux (a SwiftNIO companion package, so that the core keeps no dependency) | Obfuscation transports |
| Credit-based flow control, cancellation, timeouts/SLA | QUIC (Network.framework has QUIC streams from macOS 12 / iOS 15; a module of its own later) | Code generation |
| Handshake, authenticator, connect-authorizer, principal | permessage-deflate | |
| Hash-chain session resumption, reconnect policy, unary replay | Mounting the WebSocket endpoint in Vapor / Hummingbird | |
| Transports: TCP and Unix (POSIX, every platform), TCP/TLS/mTLS/Unix (Network.framework, Apple), WebSocket client and server (`ws`, and `wss` where TLS exists), in-memory, bring-your-own stream | | |
| Wire codecs: MessagePack everywhere, JSON on WebSocket | | |
| TypeDef/Verify, typed helpers (`Codable` through value-swift's `ValueCodec`), interceptors, metrics, metadata, dialect | | |
| `ValueRPCResilience` (retry, breaker, timeout, fallback, bulkhead, rate limit) | | |
| Conformance server executable, examples, README, CI (macOS + Linux) | | |

## 5. Design decisions (Go → Swift)

### 5.1 Toolchain and platforms

- **swift-tools-version 6.0, Swift 6 language mode.** Complete concurrency
  checking turns a data race into a compile error, which is the strongest
  tool available for the class of bugs that dominate Go's `FINDINGS.md` and
  `REVERSE.md`. Shared mutable state lives behind one small lock type and is
  marked `@unchecked Sendable` only there, each with its lock order written
  down. Building needs Swift 6.0 or later (Xcode 16+), which App Store
  submissions require anyway.
- **Platforms: those of value-swift** — macOS 10.15, iOS 13, tvOS 13,
  watchOS 6, Linux. Swift concurrency back-deploys to these. Both libraries
  build for iOS (device and simulator) and tvOS with Xcode 26.2, and
  cross-compile with SwiftPM for watchOS (`arm64_32`) and visionOS, which
  the manifest does not name (so its minimum is SwiftPM's); the tests run on
  macOS. There is no Docker or Linux machine where the port was written, so
  Linux is cross-compiled there, with swift.org's toolchains and their
  static Linux SDK (musl): every target, the tests against a stand-in for
  XCTest, which that SDK lacks. What musl cannot show is left to the CI
  workflow (glibc, Swift 6.0 and 6.2): glibc's socket constants are enums
  where musl's are macros, glibc hides `struct ucred` without `_GNU_SOURCE`,
  and its `stdout` is a mutable global, which the Swift 6 mode refuses (0.1.0
  stumbled on the first two and would have on the third). The tests run on
  Linux only there. Nothing in the
  core API needs a newer OS: deadlines and timeouts are `TimeInterval`
  (seconds, as Foundation's APIs) rather than `Duration` (macOS 13+), the lock
  is `os_unfair_lock` / `pthread_mutex_t` rather than `Mutex` (macOS 15+).
  Overloads that take `Duration` can be added behind `@available`.
- **Dependency:** `value-swift` from 0.1.1, up to the next minor (0.1.x): a
  0.x minor may break.

### 5.2 Package layout

| Product / target | Contents | Depends on |
|---|---|---|
| `ValueRPC` | protocol, envelopes, wire codecs, framing, engine, client, server, transports (mem, stream, POSIX TCP/Unix, and on Apple platforms Network.framework TCP/TLS/Unix), WebSocket | `ArpabetValue` and the OS (Foundation, Dispatch, Darwin/Glibc, Network and CryptoKit where they exist) |
| `ValueRPCResilience` | the six policies of Go's `resilience` | `ValueRPC` |
| `vrpc-conformance-server` (executable) | the Swift twin of the Go conformance server, for the Go client driver and the JS suite | `ValueRPC` |
| `ValueRPCTests`, `ValueRPCResilienceTests` | unit, golden, engine, transport and live-interop tests | |
| `conformance/` (Go module, not part of the package) | fixture writer, Go conformance server, Go client driver, pinned to value-rpc v1.7.2 | |

Network.framework and CryptoKit are system frameworks, so they cost no
package dependency and stay in the core behind `#if canImport(...)`. A user
imports one module and every address scheme the platform supports works.

### 5.3 Architecture: one symmetric engine

Go implements each role twice: the initiator as `rpcRequestCtx` (client) and
`clientStream` + `pendingCalls` (server), the responder as `servingRequest`
(server) and `clientServingRequest` (client). The Swift port has **one
`Initiator` and one `Responder`**, parameterized by the sign of the request
ids and by a role policy, and used by both ends, as the Java port does.
Client and server differ only in what is theirs: dial / reconnect /
handshake-initiate on one side, accept / session registry / handshake-accept
on the other. The differences between Go's two copies that are visible on the
wire or to a caller (Appendix A.9) become fields of the role policy.

```
transport (bytes) ──► MessageConnection ──► Dispatcher ──► Initiator (ids of our sign)
                       framing / WS / mem        │         Responder (ids of the peer's sign)
                              ▲                  │
                              └──── Outbox ◄─────┘  (coalescing writer, back-pressure)
```

### 5.4 Concurrency mapping

| Go | Swift |
|---|---|
| reader goroutine per connection | the transport's read callback (a `DispatchSource` on the connection's serial queue for POSIX, the `NWConnection` receive completion on Apple) hands each decoded message to the engine synchronously. The engine never awaits there and never runs user code; it updates state, resumes continuations and enqueues replies |
| sender goroutine + bounded channel, coalescing ≤ 64 frames | `Outbox`: a lock-protected FIFO drained on the connection's queue, up to 64 envelopes encoded into **one reused buffer** and written with one `write`/`send`. Callers (`call`, `send` on a sink) **suspend** while the queue is at capacity (client 1024, server 4096). Replies the reader produces itself (credit, refusals, cancels) never wait; instead **reading pauses** while the queue is over capacity and resumes when the writer drains it — Go's read loop blocks on the full channel, which is the same back-pressure on the peer, without Java's dropping of replies |
| handler goroutine per request | one `Task` per inbound request; over the concurrency limit the request is refused, not queued, as in Go |
| `StreamPump` goroutine per receiving stream | **none**: `StreamBuffer` (deque + one waiting continuation). The reader appends without blocking (overflow beyond the window fails the stream with `ResourceExhausted`); the consumer's `next()` takes values and replenishes credit in batches of half the window |
| `streamOut` goroutine per sending stream | **none**: `ValueSink.send` suspends on the `CreditGate` |
| `time.Timer` per call, `time.AfterFunc` | one `TimerQueue` per client / server: a binary heap of deadlines served by a single `DispatchSourceTimer`, re-armed to the earliest deadline; cancelling is O(1) (lazy removal). No task and no dispatch source per call |
| `context.Context` cancellation | Swift task cancellation (`withTaskCancellationHandler`) for callers and handlers, plus `RequestContext` (deadline, metadata, principal, peer) |
| `sync.Map`, `atomic.*`, `sync.Once` | state behind `Lock` (`os_unfair_lock` on Darwin, `pthread_mutex_t` on Linux), held for short, non-suspending sections only |
| write deadline | a `TimerQueue` entry armed per pending write batch; when it fires the connection is closed (Go: `SetWriteDeadline`) |
| read deadline (handshake timeout) | a `TimerQueue` entry that closes the connection |

Nothing in the library blocks a thread: every wait is a continuation, so the
cooperative thread pool is never starved, whatever the number of streams.
I/O runs on Dispatch queues (POSIX) or Network.framework's queues.

### 5.5 Public API mapping

| Go | Swift |
|---|---|
| `valueclient.New(addr, opts...)` | `VRPCClient(address:options:)`, `ClientOptions` struct (every Go option is a property) |
| `valueserver.New(opts...)`, `Run`, `Close` | `VRPCServer(options:)`, `listen(_ address:)` / `serve(_ listener:)`, `close()`; `ServerOptions` struct |
| `Peer.CallFunction` | `call(_ name:, _ args:, options:) async throws -> Value` |
| `Peer.GetStream` → `<-chan value.Value` | `getStream(...) async throws -> ValueStream`; `ValueStream` is an `AsyncSequence` of `Value`, carries the terminal error, `cancel()` before the end sends `CancelRequest` (so does dropping the last reference) |
| `Peer.PutStream(putCh)`, `PutStreamWait` | `putStream(...) async throws -> ValueSink`; `send(_:)` suspends on credit and throws once the stream was torn down; `finish()` queues `StreamEnd` and returns, which is the completion `PutStreamWait` signals (a clean drain); a stream torn down before makes `send`/`finish` throw its error |
| `Peer.Chat` | `chat(...) async throws -> ChatStream` (`.incoming: ValueStream`, `.outgoing: ValueSink`) |
| `receiveCap` argument | dropped: the buffer is the credit window |
| `Registrar` (`AddFunction`, `AddOutgoingStream`, `AddIncomingStream`, `AddChat`) | the same four methods on both `VRPCClient` and `VRPCServer` |
| handler types | `@Sendable async throws` closures: unary `(RequestContext, Value) -> Value`, outgoing `(RequestContext, Value, ValueSink)`, incoming `(RequestContext, Value, ValueStream)`, chat `(RequestContext, Value, ValueStream, ValueSink)` |
| `MetadataFromContext`, `PrincipalFromContext`, `PeerFromContext`, ctx deadline | `RequestContext`: `metadata`, `principal`, `peer`, `deadline`, `isCancelled` |
| `valuerpc.Error`, `Code`, `CodeOf` | `VRPCError` (`code`, `message`, prints `vrpc <Name>: <message>`), `VRPCError.Code` keeps any wire number (unknown ones print `Unknown`), `VRPCError.code(of:)` |
| `TypeDef`, `Any`, `Void`, `Arg`, `List`, `Map`, `Param`, `Verify` | `TypeDef` enum with the same constants and factories, `TypeDef.verify(_:)` |
| `Codec[T]`, `CallUnary`, `GetStreamTyped`, … | `VRPCCodec<T>`, a value of two closures (`.value`, `.codable(using:)` over value-swift's `ValueCodec`, or a mapping of one's own); `TypedStream`, `TypedSink`, `TypedChatStream`; overloads of the `Peer` calls and the four registrar methods that take a codec or a `Codable` type. A value a handler's typed stream cannot decode fails that read with `InvalidArgument "decode value: …"`, which the handler may catch and skip; on the caller's side it ends the stream |
| a call's context deadline, `SetTimeout` | `CallOptions.timeout` for one call, `ClientOptions.timeout` / `VRPCClient.timeout` for the client (S12) |
| `ClientInterceptor`, `Invoker`, `ChainClientInterceptors` | same names; first interceptor outermost |
| `resilience.Retry`, `CircuitBreaker`, `Timeout`, `Fallback`, `Bulkhead`, `RateLimit` and their options | `Resilience.retry(maxAttempts:baseBackoff:maxBackoff:jitter:retryable:)`, `.circuitBreaker(failureThreshold:cooldown:halfOpenProbes:isFailure:)`, `.timeout(_:)`, `.fallback(_:)`, `.bulkhead(maxConcurrent:)`, `.rateLimit(perSecond:burst:)`: each Go option a parameter with Go's default; a positive `CallOptions.timeout` is the context's deadline, cancelling the task its cancellation |
| `Metrics`, `NopMetrics` | `VRPCMetrics` protocol with a no-op default |
| `*zap.Logger` | `VRPCLogger` protocol, silent by default |
| `Dialect`, `DefaultDialect` | `Dialect` struct, `Dialect.standard` |
| `ConnectAuthorizer`, `Authenticator`, `PeerCredOf`, `PeerCertificates` | same hooks; `ConnectionInfo` carries the remote address, peer credentials (Unix) and the verified TLS chain (`peerCertificates`, DER, the peer's own first; `peerCommonName`) |
| `NewTLSClient(addr, *tls.Config)`, `NewTLSServer(addr, *tls.Config)` | `ClientOptions.tls`, `ServerOptions.tls`: a `VRPCTLS` (trusted roots, identity, server name, client authentication, `insecureSkipVerify`, minimum version); a client without one verifies against the system's roots (Go's nil config) |
| `tls.Certificate` | `VRPCIdentity`: a `SecIdentity` with its chain, or `VRPCIdentity.pkcs12(_:password:)` |
| `Client.Reconnect()` | `VRPCClient.reconnect()`: drops the connection, fails or replays what was in flight, connects; not a lost connection to the error handler |
| `WithMetadataExtractor` | `ServerOptions.metadataExtractor`: runs around the handler, with the request's metadata, when it has any (to bind a trace span as a task-local) |
| `NewSingleConnDialer(conn)`, `NewSingleConnListener(conn)` on a `net.Conn` | `VRPCDialer.single(socket:)`, `VRPCListener.single(socket:)` on a connected descriptor (TCP or Unix; a pipe or a datagram socket is refused), besides the forms over a stream of one's own |

**Handlers run to completion.** A Go streaming handler returns a channel at
once and leaves a goroutine behind; a Swift handler is an `async` function
that runs for the life of the stream. To keep the wire the same, `StreamReady`
is sent **lazily**: on the handler's first read or first `send`, or when it
returns, whichever comes first. A handler that throws before that produces the
`ErrorResponse` Go would have sent in place of `StreamReady`, so the caller's
`getStream`/`putStream` fails exactly as it does against Go. The handler slot
counted against the request limit is released when the stream is established
(in Go the handler has returned by then); from there it counts against the
stream limit. A handler that returns before the end of a stream it receives
has the peer sent `CancelRequest`. An interrupted handler answers as a Go
handler that returns its context's error: `DeadlineExceeded "context deadline
exceeded"` when its deadline passed, `Canceled "context canceled"` otherwise.
This is the Java port's resolution, proven against Go and the JS suite.

### 5.6 Transports

Two layers. A **byte stream** (POSIX socket, `NWConnection`, a stream of the
user's own, an in-process pipe for tests) is wrapped by a **message
connection** that knows the wire framing: 4-byte length + MessagePack, or
WebSocket. `mem://` skips both and hands `MapValue`s over by reference.

| Go | Swift | Platforms | Notes |
|---|---|---|---|
| `tcp://`, bare `host:port` | POSIX sockets, non-blocking, on Dispatch sources | all: every listener, the dialer on macOS and Linux | `TCP_NODELAY` (Go sets it), keepalive 15 s (`TCP_KEEPALIVE`/`TCP_KEEPIDLE`, `TCP_KEEPINTVL`), `SO_NOSIGPIPE`/`MSG_NOSIGNAL` |
| `tcp://` and `ws://` dialed on iOS, tvOS, watchOS, visionOS | `NWConnection` (`Transports.connectTCP` by `TCPDialing`, `NWChannel`) | Apple but macOS | done (phase 7): the dialer there, where BSD sockets do not bring up the cellular radio or a VPN on demand (S6); the same `NWChannel` and TCP options as TLS, without TLS. Its failures read as a socket's (`dial tcp …: connect: connection refused`). Checked on macOS, where tests choose it: Go's matrix, the Go server's scenarios over TCP and WebSocket, and `NetworkTCPTests` (frames up to 12 MiB, flow control, 2,000 calls at once, reconnects, a server that goes away, IPv6) |
| `unix://` | POSIX `AF_UNIX`; peer credentials via `getpeereid` (Darwin) / `SO_PEERCRED` (Linux); stale-socket cleanup that refuses a non-socket file | all | as `peercred_*.go` |
| `tls://`, mTLS | `NWConnection` / `NWListener` with `NWProtocolTLS.Options` (`NetworkTLS`, `NWTLSListener`, `NWChannel`): the server's name checked by default (SNI only for a name, not an address), roots of one's own through the verify block (Go's "tls: failed to verify certificate: …" with Security's reason), a `VRPCIdentity` for either end, the verified chain in `ConnectionInfo`. A server's TLS handshake has the handshake timeout and a failed one is logged as Go's "connection failed" | Apple | Linux: deferred (SwiftNIO companion); "TLS is not supported on this platform" there |
| `ws://`, `wss://` client and server | RFC 6455 written in the library over any byte stream: HTTP upgrade, masked frames, fragments, ping/pong, close; subprotocols offered and required (A.10); path, origin check, read limit | all (`wss` where TLS exists) | one implementation everywhere, so the behaviour (path routing, origin, close handshake) is the same on every platform, unlike Network.framework's WebSocket, whose listener does not expose the request path |
| `mem://` | in-process registry, rendezvous hand-off of the `MapValue` | all | |
| `NewFuncDialer`, `NewSingleConnDialer`, `NewAcceptListener`, `NewSingleConnListener` | the same four over a `ByteStream` of the user's own | all | the seam for custom transports |
| `quic://` | — | — | deferred; the address gives the "provided by a separate module" error, as Go's core does |

### 5.7 JSON wire codec

JSON is optional to use and compatible when used (WebSocket text frames,
subprotocol `vrpc.json`).

- **Encoding is value-swift's `jsonify()`**, which is Go's `Jsonify` of value
  v1.7.0+ and JSON for every value. No emitter of our own.
- **Decoding is a port of Go's `ParseJson`** (`valuerpc/wirecodec.go`), via
  the Java port's `WireJson`, which reproduces its quirks: integer syntax → a
  long, a big integer beyond 64 bits; fraction or exponent → a double (an
  infinite one is an error); a string through `StringValue.parse`
  (`"base64,…"` → binary); `"data:application/x-msgpack-ext;base64,<type
  byte + data>"` → an opaque extension, kept as Go keeps it (`.unknown`) —
  the Java port interprets known types there, which is a difference this
  port does not copy; the last of a repeated key; invalid UTF-8 and lone
  surrogates → U+FFFD; control characters refused; trailing data refused
  except a stray `]`/`}` (Go's `json.Decoder.More` quirk); depth and size
  limits. value-swift's `Value.parseJSON` is the *lossless* reader and is
  not used for the wire.

### 5.8 Performance design

Go's numbers to compare with (its README, same machine class): unary serial
over TCP ≈ 25 µs, parallel ≈ 5 µs, a stream ≈ 2 µs per value. Where the time
goes in a naive port, and what is done about it:

1. **Envelope encoding without a `MapValue`.** Building a `MapValue` sorts
   entries and makes `Text` keys for every message. The `Envelope` struct is
   encoded directly: the dialect precomputes, per message type, the canonical
   key order (by key bytes) and the key bytes themselves; scalars are written
   by a tiny MessagePack writer identical to value-swift's canonical integer,
   double and string forms, and payload values (`args`, `res`, `val`, `auth`,
   `md`) with `Value.pack(into:)`. The generic `MapValue` form stays for
   `mem://`, JSON and as the oracle: both paths are checked byte for byte
   against the Go fixtures.
2. **Frames packed in place.** The writer reserves the 4-byte length, packs
   the payload after it, patches the length, and repeats for up to 64
   envelopes in one reused buffer: one syscall per batch, no intermediate
   array per message.
3. **Envelope decoding without a `MapValue`.** A frame is parsed by a reader
   that walks the top-level map, matches keys against the dialect's key bytes,
   reads scalar fields directly, and hands only the payload fields to
   `Value.unpack` over a slice of the frame (no copy). Anything unusual (a
   repeated known key, a key of another type, malformed bytes) falls back to
   the generic path (`Value.unpack` + `MapValue`), so the semantics are by
   construction those of value-swift. Differentially tested: both paths on
   the fixtures and on random envelopes, and the generic path on fuzzed bytes.
4. **No task, no timer source, no actor hop per message.** Locks are held for
   a few instructions; a continuation is resumed only when someone waits.
5. **Credit in batches** of half the window, as Go: one `StreamCredit` per
   2048 values by default.
6. **One wake-up a read, not a value** (`ReadBatch`). The values one read of
   a connection delivers to streams are queued at once, and a consumer
   waiting on a stream is woken once, after the read, with all that came for
   it; a value delivered outside a read wakes its consumer at once. The
   in-memory transport's pump batches the same way.

Status (phase 7): items 2 and 4–6 as described. Item 1 as described but for
the scalars, which go through `Value.pack(into:)` as the payloads do: a writer
of their own is not worth it, encoding taking under 2% of the samples of a
busy server. Item 3 is `EnvelopeReader`; it reads a map of the dialect's
fields with integers, nil and booleans in place and hands the other values to
`Value.unpack`, and leaves anything else to the general path (a key that is
not a field or comes twice, an empty map, a limit reached, malformed bytes).
`EnvelopeReaderTests` hold it to the general path on the 38 envelopes of Go's
fixtures, 3,000 random envelopes and 4,000 mutated or truncated ones.

**Benchmarks.** `vrpc-bench` (the Swift client) and the Go client driver's
`bench` scenario run the same shapes against any server: a unary call one at
a time and from as many tasks as there are processors, the values of a stream
from the server (`count`) and to it (`upload`), and messages through a chat
(`chat.echo`). `conformance/bench.sh [seconds]` builds both clients and both
servers and runs the four pairs. Nanoseconds an operation, TCP on loopback,
release builds, 2 s a shape, one Apple-silicon Mac (2026-12-04):

| Client → server | unary serial | unary parallel | stream recv | stream send | chat echo |
|---|---|---|---|---|---|
| Go → Go | 27,199 | 5,598 | 536 | 448 | 919 |
| Go → Swift | 29,877 | 5,879 | 348 | 410 | 1,072 |
| Swift → Go | 30,706 | 6,679 | 538 | 477 | 1,024 |
| Swift → Swift | 35,823 | 6,975 | 366 | 446 | 1,025 |

Every shape is within 1.32× of Go → Go (the bar is 2×), and a Swift end
receives a stream as fast as Go's or faster: before items 3 and 6 it took
800–850 ns a value. A unary call one at a time is a round trip on loopback;
each Swift end adds about 3 µs of hand-offs between the connection's thread
and the cooperative pool, where a resumed task runs.

### 5.9 What value-swift could add (optional, not blocking)

- A public raw SHA-256 (its `SHA256Digest` is internal), which would remove
  S1's fallback.
- A streaming `Unpacker` over borrowed bytes (it copies its input today);
  not needed with per-frame `Value.unpack`.

## 6. Findings that affect the port

Inherited from the Java port's research (all still true at value-rpc v1.7.2;
F1 and F2 were fixed upstream on 2026-11-24):

- **F1.** WebSocket clients offer their codec's subprotocol and require the
  echo; a server echoes the codec it is offered and serves MessagePack to a
  client that offers nothing.
- **F2.** `jsonify()` is JSON for every value since value v1.7.0;
  value-swift mirrors it. No emitter of our own.
- **F3.** A Null `StreamValue` is dropped by receivers but costs the sender a
  credit: `ValueSink.send(.null)` is refused.
- **F4.** `StreamEnd` may carry a final value; receivers deliver it.
- **F5.** On a reconnect the Go server keeps the forward requests of the
  session. Here, as in Java, the requests of a connection end with it
  (the client has failed them on its side in every implementation).
- **F6.** Presence must never be read with `number(forKey:)` /
  `string(forKey:)`, which give 0 / "" for a missing key: optional fields are
  read with presence-checking accessors only.
- **F7.** The handshake version is a double on the wire but JSON turns it
  into the integer 1: any number ≤ 1.0 is accepted.
- **F8.** The Go server opens reverse streams with the default window, not
  the configured one. Here the configured one is used (as Java); invisible on
  the wire beyond the credit amount.

Found for Swift:

- **S1. No public raw SHA-256 in value-swift.** `Value.sha256()` hashes the
  canonical bytes of a value. The hash chain uses CryptoKit on Apple
  platforms and a small SHA-256 of its own elsewhere; both are tested against
  the FIPS 180-4 vectors and Go's hash-chain fixtures on every platform (the
  fallback is reachable from tests on macOS too). The WebSocket handshake
  needs SHA-1 the same way.
- **S2. `MapValue` keeps repeated keys** and answers the first one in input
  order; the fast decoder of §5.8 falls back to it on any repeated key rather
  than choosing a rule of its own.
- **S3. `Unpacker` copies its input**; framing uses `Value.unpack` on a slice
  of the receive buffer per frame instead.
- **S4. A synchronous wait inside an `async` function blocks a cooperative
  thread** and can deadlock the pool. The engine never waits synchronously;
  handlers are documented to do the same.
- **S5. Task cancellation is cooperative**, as Go's context is: a handler
  that never checks keeps running after a cancel. Same contract as Go.
- **S6. BSD sockets on iOS do not activate cellular or on-demand VPN**, so
  the TCP dialer on iOS, tvOS, watchOS and visionOS is Network.framework
  (§5.6). macOS keeps POSIX sockets, which the benchmarks measure. On
  watchOS Apple allows such networking in some cases only (TN3135, "Low-level
  networking on watchOS"); `mem://` and streams of one's own work there
  regardless.
- **S7. Network.framework's WebSocket listener does not expose the request
  path** (nor give full control of the close handshake), hence the
  WebSocket of our own (§5.6).
- **S8. An identity for TLS on Apple platforms is a `SecIdentity`**; one
  cannot be made from a DER certificate and a PKCS#8 key without the
  keychain or a PKCS#12 import. `VRPCIdentity` takes a `SecIdentity` or
  PKCS#12 data; the import keeps it in memory, which macOS allows from
  macOS 15 (before it, import into the keychain and pass the `SecIdentity`).
  The tests make their authority, an intermediate, server and client
  certificates with openssl (OpenSSL or LibreSSL) and skip without it. A
  PKCS#12 file of LibreSSL's carries the intermediates apart from the key;
  the import gathers them into the chain.
- **S9. Network.framework cannot ask for a client certificate without
  requiring it**: `sec_protocol_options_set_peer_authentication_optional` is
  unavailable on every Apple OS. Go's `RequestClientCert` and
  `VerifyClientCertIfGiven` have no counterpart; `VRPCTLS.ClientAuthentication`
  is `.none` or `.require` (Go's `RequireAndVerifyClientCert`).
- **S10. The TLS handshake is done before a connection is handed over.** Go
  makes it lazily, on the first read or in `PeerCertificates`, under the
  handshake deadline. Here the listener bounds it with the handshake timeout
  and then the server's handshake timeout starts, so a slow peer has at most
  twice the timeout. In TLS 1.3 a client learns that the server refused its
  certificate only on its first read: as in Go, the dial succeeds and the
  vRPC handshake fails ("handshake: read: tls: …").
- **S11. The Go driver's WebSocket client has no TLS settings** (and Go on
  macOS verifies with the platform, ignoring `SSL_CERT_FILE`), so Go client
  → Swift `wss://` cannot run with a test authority; `wss://` is covered by
  Swift → Go (both codecs) and Swift ↔ Swift.
- **S12. A call's own timeout takes the place of the client's.** Go has no
  timeout for one call: a call's context can only shorten the client's
  (`SetTimeout`), the SLA being the lesser of the two. `CallOptions.timeout`
  replaces `ClientOptions.timeout` for one call, longer or shorter, as the
  Java port's `CallOptions.timeoutMillis` does (D8), and so does
  `Resilience.timeout`. A call's own timeout bounds the wait for the
  connection too, as a context's deadline bounds Go's dial; the client's
  timeout counts from when the request is sent, as Go's timer does, the dial
  having its own timeout. A Go context's deadline also tears an established
  stream down; here the timeout bounds a stream's establishment only, and the
  stream ends by its `cancel()` or by being dropped. A call whose time is up
  fails with `DeadlineExceeded "timeout error"`: Go's `ErrTimeoutError` (and
  `context.DeadlineExceeded` for a context's deadline) carries no code, but
  here a timeout does, so that one test of the code finds every timeout. (A
  dial that fails is a `TransportError` in Go's words, `dial tcp …: connect:
  connection refused`, uncoded as Go's is.) A timeout that is not a number,
  is infinite, or is zero or less is no limit, and one longer than Go's
  longest duration (about 292 years) counts as that, so that a Go server can
  turn the SLA into a deadline (it multiplies the milliseconds into
  nanoseconds).
- **S13. A connection taken out of use between being handed to a call and
  the call registering its request on it.** Found by
  `StressTests.testReconnectsInTheMiddleOfCalls` (8 callers, 40
  `reconnect()`s): a call handed the old connection registered its request
  after the reconnect had failed or set aside that connection's requests,
  sent it where no answer could come and waited out its timeout. The
  initiator now marks a connection retired, under its own lock, when it
  takes it out of use (`detach`, `failOn`); a request is registered only on
  a connection still in use and otherwise goes on the next one (at most
  three tries, then `.unavailable`), and a replay onto a connection retired
  in the meantime fails the call. `InitiatorRaceTests` makes each
  interleaving deterministic and fails without the fix.

## 7. Phases

Sizes: S under about 1,000 lines with tests, M 1,000 to 3,000, L above. Each
phase ends with `swift build` and `swift test` green and is usable on its own.

| # | Phase | Content | Done when | Size |
|---|---|---|---|---|
| 0 | Scaffolding and conformance tooling | `Package.swift` (tools 6.0, Swift 6 mode, value-swift 0.1.1), BUSL-1.1 `LICENSE` and headers; `conformance/` Go module from value-rpc-java (fixture writer, server, client driver) pinned to value-rpc v1.7.2, writing into `Tests/ValueRPCTests/Resources/golden`; CI for macOS and Linux | build green; fixtures committed; a test checks they are what the generator writes (when Go is present) | S |
| 1 | Protocol core | `MessageType`, `Dialect`, `Envelope` (builders, fast encoder, `MapValue` form, field readers), `VRPCError`/`Code`, `TypeDef`/verify, metadata, `HashChain` + SHA-256, `CreditGate`, `StreamBuffer`, `Lock`, `TimerQueue`, metrics, interceptors, frame codec (length prefix, limit, batching), MessagePack and JSON wire codecs (`WireJSON`) | every envelope byte-identical to Go on both paths; hash-chain, JSON, verify and code vectors pass; ports of `protocol_test`, `verify*_test`, `hashchain_test`, `wirecodec_test`, `rpc_test`, `batch_test`, `dialect_test`, `interceptor_test`, pump/credit tests; random bytes never escape the decoders as anything but their errors | M |
| 2 | Transports | `ByteStream`, `MessageConnection`, `Outbox` (coalescing, back-pressure, write deadline), `Listener`, `Dialer`, address parsing; `mem://`; streams of one's own; POSIX TCP and Unix with peer credentials; Network.framework TCP and Unix | ports of `transport_test`, `transport_conn_test`, `transport_mem_test`; framing over every byte stream; a message larger than the limit drops the connection | M |
| 3 | Engine and client | `Initiator`, `Responder`, `Dispatcher` (one engine, two roles); `VRPCClient`: lazy connect, handshake, unary with timeout/SLA/cancel, metadata, credential, interceptors, metrics, the three stream patterns with credit, half-close and cancel; reconnect (single-flight, backoff, fail-fast), unary replay, hash-chain resumption; the client as a peer (serving negative ids) | **Swift client ↔ Go conformance server over TCP**: every client scenario of the Java port, incl. 100,000-value streams, slow consumer not blocking others, kick → reconnect → resume, reverse.call/pull/push | L |
| 4 | Server | `VRPCServer`: accept loop with backoff, connection cap, connect-authorizer, handshake (A.4), authenticator and principal, session registry, resume/replace, reaping, dispatch, request/stream limits, handler failure isolation, close with flush; the server-side `Peer` (reverse calls and streams, fail-fast on loss, establish timeout) | **Go client driver → Swift server**, all scenarios; Swift ↔ Swift matrix over mem/TCP/Unix; ports of the behavioural tests of `valueserver` | L |
| 5 | TLS and WebSocket | `tls://` dial/listen with mTLS on Apple; WebSocket client and server over any byte stream, both codecs, origins, ping, limits; `wss://` on Apple | Swift client ↔ Go TLS and WS servers (both codecs); Go client → Swift TLS and WS; **the value-rpc-js suite, 19 scenarios × 2 codecs, against the Swift server** | M |
| 6 | Resilience | `ValueRPCResilience` with Go's defaults and failure texts | the Go module's 14 tests (12 tests, 2 examples), one for one, plus a few against the Go server | S |
| 7 | Hardening, performance, release | fuzzing of frame/JSON/envelope decoding; stress (10,000 concurrent unary, many streams, reconnect churn); leak checks after close (no task, connection or continuation left); benchmarks next to Go's; Java ↔ Swift pairing; README, CHANGELOG, examples | all of §3 holds; 0.1.0 tagged | M |

Phases 3 and 4 carry the risk. With the engine symmetric from phase 3, the
server reuses the initiator and responder and adds only what is its own.

## 8. Tests and conformance

Five layers; the first three, and the fifth but for its soak, run on every
`swift test`:

1. **Fixtures written by Go** (`conformance/golden`, the Java port's
   generator, unchanged but for its output path): every envelope builder with
   fixed inputs as MessagePack hex and JSON text, frames and batches, error
   codes and texts, hash-chain vectors, the `Verify` truth table, JSON-codec
   inputs and what they parse to. The Swift tests read the `.tsv` files from
   the test bundle.
2. **The Go tests, ported** (Appendix C). Most carry a bug id from
   `FINDINGS.md` or `REVERSE.md`; they are the behavioural spec.
3. **Live interop.** `conformance/server` (Go) and the Swift twin
   (`vrpc-conformance-server`) serve the same functions (`greet`, `add`,
   `echo`, `fail`, `slow`, `md.echo`, `kick`, `count`, `upload`,
   `upload.stats`, `chat.echo`, `reverse.call`, `reverse.pull`,
   `reverse.push`, `flaky`) and print `LISTENING …` lines; the Go client
   driver (`conformance/client`) runs the scenario list against any address.
   Swift tests build and start the Go programs and skip when Go is absent.

   | | tcp | unix | tls | mTLS | ws msgpack | ws json | wss (both codecs) | mem |
   |---|---|---|---|---|---|---|---|---|
   | Swift client → Go server | ✓ | — | ✓ | — | ✓ | ✓ | ✓ | |
   | Go client → Swift server | ✓ | — | ✓ | ✓ (`tlscn`) | ✓ | ✓ | — (S11) | |
   | JS client → Swift server | | | | | ✓ | ✓ | | |
   | Swift client → Swift server | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

   TLS columns on Apple platforms. The Go programs have no Unix listener or
   flag; the Go TLS listener asks for no client certificate (its QUIC one
   does). The Swift twin listens on `tls` and `wss` too when given a PKCS#12
   identity (`VRPC_TLS_P12`, `VRPC_TLS_PASSWORD`), and its `tls.cn` answers
   the name on the latest client's certificate, as the Go server's does.

   The JS row: `VRPC_CONFORMANCE_SERVER='swift run --package-path
   ../../../value-rpc-swift vrpc-conformance-server' npx vitest run
   test/conformance.test.ts` in `value-rpc-js/packages/vrpc`.
4. **Java ↔ Swift**, by hand before a release. The Swift client's interop
   suites run against the Java conformance server when `VRPC_GO_SERVER` names
   a script that starts it (`cd value-rpc-java && exec ./gradlew -q
   --console=plain :value-rpc:conformanceServer`): it prints the Go server's
   `LISTENING` and `READY` lines and ends with its standard input. Run on
   2026-12-04 against value-rpc-java at 57c2666 (0.3.0-SNAPSHOT, after
   0.2.1): 69 of 69 (the 13 scenarios over TCP, TCP on Network.framework,
   WebSocket in both codecs and WebSocket on Network.framework, and the 4
   resilience scenarios). The other way, the Java client against the Swift
   server, waits for a Java client driver: the Java port's tests drive its
   client against its own server only.
5. **Robustness.** Fuzzing (`FuzzTests`): Go's `FuzzReadMessage` and
   `FuzzUnpack` as seeded tests that also hold the fast envelope reader to
   the general one, the JSON codec, a live server over TCP and WebSocket and
   a live client under hostile bytes; `VRPC_FUZZ_SCALE=n` runs n times as
   many cases (run at 20 before the release, clean). Stress (`StressTests`):
   10,000 calls at once on one connection, 300 streams at once, 40
   reconnects under 8 callers, 100 clients coming and going; and a leak
   check, that a closed client and server, a stream and a sink are freed.
   The reconnect run found S13. A soak, before the release.

## 9. Risks

| Risk | Mitigation |
|---|---|
| Concurrency bugs (Go needed 16 numbered bugs and 8 reverse-path findings to get where it is) | Swift 6 complete checking; one engine instead of two; a written lock order; no lock held across a suspension or a callout; the Go regression tests ported with the code; stress in CI |
| A continuation resumed twice or never (crash or leak) | every continuation lives in exactly one state slot that is taken under the lock before resuming; tests assert no waiter survives `close()` |
| Run-to-completion handlers vs. Go's establish handshake | lazy `StreamReady` (§5.5), tested against the Go client's 1 s default timeout |
| WebSocket written in the library | the server and client sides are exercised against two independent implementations (Go's `coder/websocket`, the JS client / Node) and against each other |
| Network.framework behaviour differs from sockets (partial reads, close semantics, TLS errors) | the same framing and engine tests run over POSIX and NW byte streams |
| Implementations drift apart | shared Go fixtures, the Go/JS conformance suites, Go as the reference |
| Back-deployed concurrency on old OS releases | the floor is value-swift's; CI runs current OS releases; issues on old ones are fixed as found |

## 10. Decisions

Taken for this plan (defaults that can still be changed):

| # | Question | Decision |
|---|---|---|
| D1 | value-swift version | **0.1.1** (asked for on 2026-12-04), `.upToNextMinor` |
| D2 | Licence | BUSL-1.1, as the Go framework (value-swift is Apache-2.0, as `value`) |
| D3 | Names | package `value-rpc-swift`, modules `ValueRPC` / `ValueRPCResilience`; `VRPCClient`, `VRPCServer`, `VRPCError` (Swift capitalizes initialisms; Java and JS use `Vrpc`) |
| D4 | API style | `async`/`await`; streams as `AsyncSequence` + sink; options as structs; no Combine, no callbacks in the public API |
| D5 | Language mode | Swift 6 (tools 6.0) |
| D6 | Platforms | those of value-swift: macOS 10.15, iOS 13, tvOS 13, watchOS 6, Linux |
| D7 | Transports | POSIX TCP/Unix everywhere; Network.framework on Apple (default dialer there; TLS); WebSocket of our own; Linux TLS and QUIC deferred |
| D8 | Where Go differs from itself or leaves a hole (F5, F8, run-to-completion handlers) | as the Java port resolved it, so that the two ports agree |
| D9 | JSON extension payloads of a known type | opaque, as Go (the Java port differs) |

---

## Appendix A — wire contract (value-rpc v1.7.2)

### A.1 Framing

- **Stream transports** (TCP, Unix, TLS, custom streams):
  `[4-byte big-endian length N][N bytes]`, the payload one MessagePack map in
  value's canonical encoding. A receiver enforces a frame limit (16 MiB by
  default) and drops the connection beyond it; a payload that is not a map is
  an error. A writer coalesces up to 64 frames into one write.
- **WebSocket:** one envelope per message, no length prefix. MessagePack in a
  binary frame, JSON in a text frame; the other frame type is an error. The
  frame limit is the read limit.
- **In-memory:** the map itself, by reference.

### A.2 Envelope fields (default dialect)

| Field | Meaning | Type |
|---|---|---|
| `t` | message type | integer |
| `rid` | request id | integer |
| `m` | magic, `"vRPC"` | text |
| `v` | version, `1.0` | number (sent as a double) |
| `cid` | client id | integer (random, 63 bits) |
| `tok` | hash-chain link | text, 64 hex characters |
| `auth` | credential | any value |
| `fn` | function name | text |
| `args` | arguments | any value |
| `sla` | timeout in milliseconds | integer |
| `md` | metadata | map of text to text |
| `res` | unary result | any value |
| `val` | stream value | any value |
| `cr` | credit granted | integer |
| `code`, `err` | error code and message | integer, text |

A dialect may rename every field and the magic; both peers must share it.

### A.3 Message types

| # | Name | Fields besides `t`, `rid` | Sent by |
|---|---|---|---|
| 0 | HandshakeRequest | `m`, `v`, `cid`, `tok`?, `auth`?; `rid` = 0 | client |
| 1 | HandshakeResponse | `m`, `v`, `tok`?; `rid` = 0 | server |
| 2 | FunctionRequest | `fn`, `args`, `sla`?, `md`? | initiator |
| 3 | FunctionResponse | `res`? (absent or Null = no result) | responder |
| 4 / 5 / 6 | GetStreamRequest / PutStreamRequest / ChatRequest | `fn`, `args`, `sla`?, `md`? | initiator |
| 7 | ErrorResponse | `code`, `err` | either |
| 8 | StreamReady | | responder |
| 9 | StreamValue | `val` | the sending side of a stream |
| 10 | StreamEnd | `val`? | the sending side of a stream |
| 11 | CancelRequest | | either |
| 12, 13 | reserved | | |
| 14 | StreamCredit | `cr` | the receiving side of a stream |

### A.4 Handshake

1. The client sends HandshakeRequest. The server waits at most 10 s for it.
2. Not a map, no `t`, `t` ≠ 0, wrong magic, or a version above 1.0: the server
   closes **without a reply**, so a probe learns nothing.
3. From here a refusal is an ErrorResponse with `rid` 0, then the close:
   `Unauthenticated "authentication failed"` (the authenticator, called with
   `auth` or Null), `InvalidArgument "malformed handshake"` (no `cid`),
   `Unauthenticated "session resume rejected"`.
4. Otherwise the server sends HandshakeResponse. The client reads until it
   arrives, dispatching any other frame normally (a resumed session may send
   some first), and only then counts as connected. An ErrorResponse on rid 0
   fails the connect with `handshake: ` + the coded error.

### A.5 Request ids

0 is the handshake. A client numbers its requests 1, 2, 3, …; a server numbers
the ones it initiates −1, −2, −3, …. A server answers a new request whose id
is not positive with `InvalidArgument "client-initiated request id must be
positive"`; a client ignores, as a protocol error, a server request whose id
is not negative. Ids are not reused across a reconnect.

### A.6 The four patterns

`I` is the initiator, `R` the responder.

- **Unary.** `I` FunctionRequest → `R` FunctionResponse or ErrorResponse.
- **Get-stream** (`R` sends). `I` GetStreamRequest → `R` StreamReady → `I`
  StreamCredit(window) → `R` StreamValue… → `R` StreamEnd.
- **Put-stream** (`I` sends). `I` PutStreamRequest → `R` StreamCredit(window)
  → `R` StreamReady → `I` StreamValue… → `I` StreamEnd. The credit comes
  before the ready.
- **Chat.** Both at once. `I`'s StreamEnd only closes `R`'s input; the stream
  ends with `R`'s StreamEnd.
- **Refusal.** `R` answers the opening request with ErrorResponse in place of
  StreamReady. An ErrorResponse may also arrive later and ends the request.
- **Cancel.** CancelRequest from either side, never acknowledged. For a
  stream it tears the stream down; for a unary call it cancels the handler,
  whose late reply the initiator discards.

**Flow control.** A sender sends one StreamValue per credit and waits when it
has none. A receiver grants its whole window (4096 by default) when the stream
is established and grants again, in batches of half the window, as its
application *consumes* values. A receiver whose buffer overflows answers
`ResourceExhausted "… exceeded flow-control credit"` and tears the stream down.

**Timeouts.** `sla` is the lesser of the client's timeout (1000 ms by default)
and what remains of the call's deadline. A server turns it into the handler's
deadline for a unary call only. The client's own timer bounds a unary call,
and for a stream only its establishment; on expiry it sends CancelRequest.

### A.7 Session resumption

`h[0]` is 32 random bytes, `h[i] = SHA-256(h[i−1])`, the anchor is `h[N]`,
`N` = 10,000; a link travels as lower-case hex. The client sends the anchor
until a handshake is first acknowledged, then on **every** reconnect the next
link down (`h[N−1]`, `h[N−2]`, …), whether or not the previous attempt got
through; when the chain is used up the client must start a new session.

The server stores the first value it sees for a `cid`. On a later handshake
with that `cid` it resumes the session only if the principal is the same
**and** hashing the presented link forward, at most 1024 times, gives the
stored value (it then stores the presented one), **or** the link equals the
stored one (a retry; nothing advances). Comparisons are constant-time; a link
is exactly 64 hex characters of either case. A resumed session takes over the
connection: the old one is closed and its reverse requests fail with
`Unavailable`. A session without a connection is dropped after 2 minutes.

### A.8 Codes and error text

0 OK, 1 Unknown, 2 Canceled, 3 InvalidArgument, 4 DeadlineExceeded,
5 NotFound, 6 ResourceExhausted, 7 Unavailable, 8 Unauthenticated, 9 Internal;
any other number prints as Unknown.

An error prints as `vrpc <CodeName>: <message>`. A handler's failure becomes
its own code if it carries one, DeadlineExceeded or Canceled for a deadline or
a cancellation, Internal otherwise, with the message `<where>: <message>`,
where `<where>` is `function <name>`, `out stream <name>`, `in stream <name>`
or `chat <name>`.

Server texts: `function name field not found` (3), `function not found <name>`
(5), `function '<name>' invalid args` (3), `function wrong type <name>,
expected <n>, actual <n>` (3), `function '<name>' invalid results` (9),
`server busy: too many concurrent requests (max <n>)` (6), `server busy: too
many concurrent streams (max <n>)` (6), `inbound stream <id> truncated: client
exceeded flow-control credit` (6).

Client texts: `timeout error`, `connection lost during reconnect` (7),
`client closed` (7), `stream <id> truncated: server exceeded flow-control
credit` (6), `request <id> canceled by peer`, `request <id> canceled`.

### A.9 Where the two directions differ

| | client → server | server → client |
|---|---|---|
| `args` when there are none | sent as Null | left out |
| `sla` | sent when the timeout is positive | never sent |
| `md` | all four patterns, from the injector | unary only, from the calling context |
| unary bounded by | timeout timer and the caller | the caller only |
| stream establishment bounded by | timeout timer | 10 s |
| receive window | configured | 4096 in Go (configured here, F8) |
| interceptors | unary chain | none |
| in flight when the connection is replaced | fails `Unavailable "connection lost during reconnect"`, or is replayed | fails `Unavailable "connection replaced by reconnect; reverse request cannot complete"` |

| | server as responder | client as responder |
|---|---|---|
| wrong-sign id | ErrorResponse | ignored |
| concurrency limit | 4096 handlers (all patterns), streams unlimited | 1024 handlers (unary only) |
| registering a name twice | error `function already exist` | replaces |
| handler deadline | from `sla`, unary | none |
| handler context | metadata, principal, peer | metadata (unary), peer |
| checks | arguments, then pattern | pattern, then arguments |
| texts | A.8 | `function '<name>' is not unary`, `function '<name>' wrong stream type`, `stream '<name>' invalid args`, `function '<name>' invalid result`, `client busy: too many concurrent reverse calls (max <n>)` |

### A.10 WebSocket negotiation

Subprotocols `vrpc.msgpack` and `vrpc.json`. A client offers the token of its
codec and requires the server to echo it. A server that enables both (the
default) picks, in its own order of preference, the first one the client
offers and echoes it; a client that offers nothing gets MessagePack. Origin:
same-origin unless patterns are configured. Keepalive: pings every 15 s; a
failed ping closes the connection.

### A.11 JSON mapping

| Kind | JSON | Read back as |
|---|---|---|
| null, bool | `null`, `true`/`false` | the same |
| long | number | long; big integer if beyond 64 bits |
| double | number; NaN and infinities → `null` | double (fraction or exponent syntax) |
| big integer, decimal | text in hexadecimal (`0x…`) | **text** |
| timestamp | RFC 3339 text | **text** |
| text | string | text, unless it starts with one of the two prefixes below |
| binary | `"base64,<standard, unpadded>"` | binary |
| extension | `"data:application/x-msgpack-ext;base64,<type byte + data>"` | extension (opaque) |
| list, map | array, object with sorted keys | list, map (a repeated key: the last wins) |

---

## Appendix B — Go file → Swift type

| Go | Swift |
|---|---|
| `valuerpc/protocol.go`, the builders of `peer.go` | `MessageType`, `Dialect` (`WireDialect`), `OutboundEnvelope` (written), `Envelope` (read; `EnvelopeReader`) |
| `valuerpc/peer.go` | `Peer`, `Registrar`, handler typealiases |
| `valuerpc/rpc.go` | `FrameCodec`, `FramedConnection` |
| `valuerpc/wirecodec.go` | `WireCodec` (`.msgpack`, `.json`), `WireJSON` |
| `valuerpc/types.go`, `verify.go` | `TypeDef` |
| `valuerpc/codec.go`, `valueclient/typed.go`, `valueserver/typed.go` | `VRPCCodec`, `TypedStream`, `TypedSink`, `TypedChatStream`, the typed overloads (`Typed.swift`) |
| `valuerpc/error.go` | `VRPCError`, `VRPCError.Code` |
| `valuerpc/credit.go`, `pump.go` | `CreditGate`, `StreamBuffer` |
| `valuerpc/hashchain.go` | `HashChain`, `SHA256` |
| `valuerpc/metadata.go`, `principal.go`, `valueserver/peer.go` | `RequestContext`, `CallOptions` |
| `valuerpc/metrics.go`, `interceptor.go` | `VRPCMetrics`, `ClientInterceptor`, `Invoker` |
| `valuerpc/peercred*.go` | `PeerCredentials` |
| `valuerpc/transport.go`, `transport_conn.go` | `Listener`, `Dialer`, `Transports`, `TCPDialing`, `POSIXSocket` |
| `valuerpc/transport_mem.go` | `MemTransport` |
| `valuerpc/transport_tls.go` | `VRPCTLS`, `VRPCIdentity`, `NetworkTLS`, `NWTLSListener`, `NWChannel` (Apple) |
| `valuerpc/transport_ws.go` | `WebSocket` (client and server, over any byte stream) |
| `valueclient/api.go`, `options.go`, `error.go` | `VRPCClient`, `ClientOptions`, `ReconnectPolicy` |
| `valueclient/client.go`, `connection.go`, `sync_conn.go` | `VRPCClient` internals, `ClientConnection` |
| `valueclient/request.go`, `valueserver/serving_stream.go` | engine `Initiator` |
| `valueclient/serving.go`, `valueserver/serving_request.go` | engine `Responder` |
| `valueserver/api.go`, `options.go`, `debug.go`, `function.go` | `VRPCServer`, `ServerOptions`, `ConnectAuthorizer`, `Authenticator`, `HandlerRegistry` |
| `valueserver/server.go`, `serving_client.go` | `VRPCServer` internals, `Session` |
| `resilience/*.go` | `ValueRPCResilience`: `Resilience.retry`, `.circuitBreaker` (`Breaker`, `Breakers`), `.timeout`, `.fallback`, `.bulkhead` (`Slots`), `.rateLimit` (`TokenBucket`) |

## Appendix C — Go tests → phase

| Go tests | Phase |
|---|---|
| `valuerpc`: protocol, verify, hashchain, wirecodec, rpc, batch, pump, dialect, interceptor | 1 |
| `valuerpc`: fuzz (`FuzzReadMessage`, `FuzzUnpack`) | 7 (`FuzzTests`) |
| `valuerpc`: transport, transport_conn, transport_ws_internal | 2, 5 |
| `valueclient`: client, request_bug, regression_fixes, options, interceptor, typed, reverse_id | 3 |
| `valueserver`: integration, matrix, session, session_reap, close_flush, sender_flush, client_close, dialect, example | 4 |
| `valueserver`: reverse_call, reverse_stream, reverse_metadata, reverse_putwait, reverse_reconnect, hardening_reverse | 3, 4 |
| `valueserver`: transport, transport_conn, transport_mem, transport_tls, transport_ws, transport_ws_json | 2, 4, 5 |
| `resilience` | 6 |

## Appendix D — defaults to keep

| Setting | Value |
|---|---|
| frame limit | 16 MiB |
| write coalescing | 64 frames |
| stream window | 4096 |
| client call timeout | 1000 ms |
| client send queue | 1024 |
| client dial timeout | 30 s |
| client concurrent reverse calls | 1024 |
| reconnect | fail fast, no retry; when retries are on: 100 ms doubling to 30 s |
| hash chain length / server resync window | 10,000 / 1024 |
| write timeout | 10 s |
| keepalive / WebSocket ping | 15 s |
| server handshake timeout | 10 s |
| server connections | unlimited |
| server concurrent requests per client | 4096 |
| server concurrent streams per client | unlimited |
| server send queue per client | 4096 |
| server session retention | 2 min |
| server close flush | 2 s |
| reverse stream establish timeout | 10 s |
| accept retry backoff | 5 ms doubling to 1 s |
