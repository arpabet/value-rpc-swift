# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and the project aims to follow
[Semantic Versioning](https://semver.org/). The products are released together,
in one version.

## Unreleased

Fixes for 0.1.0, which does not build on Linux and writes some peer addresses
otherwise than Go.

### Added

- **`VRPCTLS.verifyPeerCertificate`**, Go's `VerifyPeerCertificate`: a check
  of one's own of the peer's certificate during the TLS handshake. It is
  called with the chain the peer showed (DER, its own certificate first) once
  the system's verification has passed, or in its place with
  `insecureSkipVerify`, and the handshake fails when it returns false. This is
  how a client talks to a server it knows by its key alone, one whose
  certificate no authority signed and which names no host: before it the
  choice was the system's verification, which refuses such a certificate, or
  none at all. A server calls it for a client's certificate, when it requires
  one. A refusal reads `tls: failed to verify certificate: refused by
  verifyPeerCertificate` in the dial's error.

### Fixed

- **The Linux build.** The peer credentials of a Unix socket are read
  without `struct ucred`, which glibc declares only under `_GNU_SOURCE`. The
  accept loop's back-off no longer captures a Dispatch source, which is not
  `Sendable` on Linux. The constants of the socket calls take the types glibc
  and musl each give them. The conformance server and `vrpc-bench` no longer
  read glibc's `stdout` and `stderr`, mutable globals that the Swift 6
  language mode refuses.
- **A dial that `connect(2)` answers with EAGAIN fails, as in Go.** Linux
  gives that answer for a Unix socket whose listener's backlog is full. The
  dial used to wait instead, and then returned a socket that never connected.
- **Peer addresses are written as Go writes them.** A server listening on all
  interfaces showed an IPv4 peer as `[::ffff:127.0.0.1]:52592`, the address
  its dual-stack socket sees, to the connect authorizer, the handlers
  (`RequestContext.connection`) and the logs, where Go shows
  `127.0.0.1:52592`. A link-local IPv6 peer now has its zone
  (`[fe80::1%en0]:52592`), and no IPv6 address has the dotted tail that
  `inet_ntop(3)` gives `::a.b.c.d`. The dual-stack socket takes IPv4
  whatever the system's default, with `IPV6_V6ONLY` off as Go sets it.
- **A TLS dial could end the process on iOS.** In every version up to 0.2.0
  the client read the server's certificates from the connection's metadata
  once the connection was ready, for `ConnectionInfo.peerCertificates`.
  Network.framework rebuilds that metadata on a queue of its own, with no
  lock, each time a TLS 1.3 server sends a session ticket, and a Go server
  sends one with the first flight of its handshake: the dial walked the
  chain while it was freed. In an iOS simulator, against a Go server on the
  same machine, each of three runs crashed within its first two thousand
  dials (`EXC_BREAKPOINT` under
  `sec_protocol_metadata_access_peer_certificate_chain`; the crash that gave
  it away, in an app's test run, was an `EXC_BAD_ACCESS` at the same place),
  and about three dials in a hundred came out with no certificates. On macOS
  neither was seen, and a device was not tried. The client now keeps the
  chain during the handshake, in the verify block, which the handshake waits
  for, and does not read the connection's metadata afterwards.
  `ConnectionInfo.peerCertificates` holds what it held, the chain as the
  server showed it. A client also no longer resumes TLS sessions: every dial
  is a whole handshake, so the server shows its certificate and
  `verifyPeerCertificate` is asked every time, and the system keeps no
  ticket to rebuild the metadata for. A server's read of a client's
  certificate is as it was: a server is sent no ticket, and that read was
  not seen to fail.

### Changed

- The imports of Network and Security are `@preconcurrency`. This is a
  precaution for the SDKs of Xcode 16 before 16.4, which were not tried:
  their types may lack the `Sendable` annotations that the Swift 6 language
  mode checks. With Xcode 16.4 and Xcode 26 the build needs none of it.

### Tests

- The Go programs of the interop tests are built with `-buildvcs=false`.
  Go's VCS stamping fails the build in a checkout that git refuses to read,
  as a CI container's can be (it belongs to another user), and the interop
  suites then skip. The programs are deleted when the test run exits; they
  used to pile up in the temporary directory.
- `TLSTests` holds what a dial keeps of the server's certificates
  (`testADialKeepsTheChainTheServerShowed`) and that each of many dials at
  once has them, to this server and to Go's
  (`testEveryDialHasTheServersChain`). They run on macOS, where the fault
  above does not show: they keep the behaviour, and the crash itself was
  reproduced, and its fix checked, with the client's dial run in an iOS
  simulator.

## 0.1.0 - 2026-12-04

The first release: vRPC for Swift, wire-compatible with value-rpc v1.7.2
(Go), value-rpc-java and `@arpabet/vrpc`. It depends on value-swift 0.1.1
(`ArpabetValue`) and nothing else. It does not build on Linux: see the fixes
above.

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
  Linux was left to the first run of the CI workflow, which found that it
  does not build.
