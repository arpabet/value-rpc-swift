# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and the project aims to follow
[Semantic Versioning](https://semver.org/). The products are released together,
in one version.

## Unreleased

What is to be 0.1.0, the first release: vRPC for Swift, wire-compatible with
value-rpc v1.7.2 (Go), value-rpc-java and `@arpabet/vrpc`. It depends on
value-swift 0.1.1 (`ArpabetValue`) and nothing else.

### Added

- **The protocol**: envelopes, the codes, the hash chain of session
  resumption, the checks of arguments and results against a `TypeDef`,
  length-prefixed framing (16 MiB by default), MessagePack and JSON wire
  codecs and the configurable `Dialect`. Envelopes are byte-identical to the
  fixtures the Go implementation writes.
- **The client**, `VRPCClient`: unary calls, the three kinds of stream with
  credit-based flow control, timeouts and the SLA sent with each request,
  cancellation from the calling task, metadata, a credential for the
  server's authenticator, interceptors, metrics, logging, and reconnects that
  resume the session, replaying the unary calls named idempotent. A call's
  own `CallOptions.timeout` bounds waiting for the connection too.
- **The server**, `VRPCServer`: functions and streams, deadlines,
  cancellation, an authenticator, a connect-authorizer and a metadata
  extractor, sessions that a client resumes (kept 2 minutes after their
  connection drops), limits on connections, requests and streams, and a
  close that writes what is queued before it closes. Go's defaults and log
  levels.
- **Both directions**: a server handler calls the client that called it
  (`RequestContext.peer`), by every pattern; a client serves what it
  registers.
- **Typed calls**: `VRPCCodec` and overloads of every call and registration
  for `Codable` types or codecs of one's own (Go's `typed.go`).
- **Transports**: TCP, Unix sockets with the peer's credentials, in-process
  (`mem://`), a byte stream or connected socket of one's own
  (`VRPCDialer`, `VRPCListener`); WebSocket client and server in both codecs,
  with origins and ping; TLS, mutual TLS and `wss://` on Apple platforms
  (Network.framework). On iOS, tvOS, watchOS and visionOS a client's TCP
  runs on Network.framework, which brings up the cellular radio or a VPN on
  demand where a BSD socket would not.
- **`ValueRPCResilience`**: `retry`, `circuitBreaker`, `timeout`,
  `fallback`, `bulkhead` and `rateLimit` as client interceptors, with the
  defaults, codes and texts of Go's `resilience` package.
- **Conformance tooling**: the Go fixture writer, conformance server and
  client driver pinned to value-rpc v1.7.2 (`conformance/`), the Swift twin of
  the server (`vrpc-conformance-server`), the benchmarks (`vrpc-bench`,
  `conformance/bench.sh`) and the examples of the README (`vrpc-example`).

### Tested

- Go's fixtures byte for byte; Go's tests ported; every scenario of the Go
  client driver against the Swift server and of the Swift client against the
  Go server, over TCP, TLS, mutual TLS and WebSocket in both codecs; the
  conformance suite of `@arpabet/vrpc` against the Swift server (38 of 38);
  the Swift client's scenarios against the Java conformance server of
  value-rpc-java after 0.2.1 (69 of 69).
- Fuzzing of the frame, envelope and JSON decoders and of the client and
  the server under hostile bytes; stress (10,000 concurrent calls, hundreds of
  streams, reconnects in the middle of calls, clients coming and going); no
  client, server, stream or sink left alive after a close.
- Benchmarks next to Go's: every shape within 1.32× of Go on one machine.
- Builds for macOS, iOS, tvOS, watchOS and visionOS; the tests run on macOS.
  Linux is to be confirmed by the first run of the CI workflow.
