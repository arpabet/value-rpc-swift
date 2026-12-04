//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import Foundation
import ValueRPC

/// Service-governance policies for vRPC clients as composable unary
/// interceptors (`ClientInterceptor`): retry, circuit breaking, timeouts, rate
/// limiting, bulkheading and fallback. Go's package
/// `go.arpabet.com/value-rpc/resilience` (value-rpc v1.7.2), with its
/// defaults and the texts and codes of the failures its policies produce.
///
/// It is a module of its own, so these policies — and anything they grow to
/// need — never burden a plain client: the core ships only the interceptor
/// seam, the policies live here. Install them with
/// `ClientOptions.interceptors` (Go's `valueclient.WithInterceptors`):
///
/// ```swift
/// var options = ClientOptions()
/// options.interceptors = [
///     Resilience.rateLimit(perSecond: 100, burst: 20),  // outermost
///     Resilience.circuitBreaker(),
///     Resilience.retry(maxAttempts: 3),
///     Resilience.timeout(2),                            // innermost (per attempt)
/// ]
/// let client = try VRPCClient(address: "localhost:9000", options: options)
/// ```
///
/// Order matters: the first interceptor is outermost. A typical chain is rate
/// limit → circuit breaker → retry → timeout → call, so the breaker observes
/// whole (post-retry) operations and the timeout bounds each attempt.
///
/// Policies classify outcomes with the wire-agnostic codes of the core
/// (`VRPCError.code(of:)`, Go's `CodeOf`): by default `retry` retries only
/// `.unavailable` and `.resourceExhausted` — codes that mean the server did
/// not process the request, so retrying is safe even for a call that is not
/// idempotent. Widening the retryable set (to codes after which the call may
/// have run) makes retry at-least-once: do so only for idempotent methods
/// (see the `retryable` parameter of `retry`).
///
/// Where Go's policies read the call's `context.Context`, these read the
/// call's `CallOptions` and its task, as the Java port's read its options
/// and thread:
///
/// - A positive, finite `CallOptions.timeout` that reaches a policy is the
///   context's deadline: it bounds the whole call through the policy,
///   attempts and the waits between them included; each attempt is made with
///   what is left of it, and a policy that waits stops waiting when it
///   passes. Without one each attempt has the client's own
///   (`ClientOptions.timeout`), as a Go call whose context has no deadline
///   has the client's.
/// - Cancelling the calling task is cancelling the context: a policy that
///   waits stops waiting.
/// - `timeout(_:)` gives the call a deadline: it sets `CallOptions.timeout`,
///   which the client sends to the server as the request's SLA and bounds
///   the attempt with. A call's timeout takes the place of the client's (see
///   `CallOptions.timeout`), where a Go context's deadline only shortens it.
/// - A call whose time is up fails as the client fails it, with
///   `.deadlineExceeded`, `timeout error`, where Go's fails with the
///   context's `DeadlineExceeded` (`context deadline exceeded`, which Go
///   does not code): by code, one test finds every timeout here. The default
///   `retry` does not try such a call again and the default `circuitBreaker`
///   counts it as a failure, as Go's do.
///
/// The policies wrap unary calls, as the interceptors do; streams do not go
/// through them.
public enum Resilience {}

extension Resilience {
    /// What a call whose time is up fails with: the client's failure when a
    /// call's timeout passes (Go's `ErrTimeoutError` text).
    static let timeoutError = VRPCError(.deadlineExceeded, "timeout error")

    /// Go's `context.DeadlineExceeded` text, which a bulkhead's failure names
    /// when the caller's deadline passed while it waited.
    static let deadlineText = "context deadline exceeded"

    /// Go's `context.Canceled` text, which a bulkhead's failure names when
    /// the caller gave up waiting.
    static let canceledText = "context canceled"
}
