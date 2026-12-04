//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import Foundation

/// A failure with a machine-readable code, as it travels in an
/// `ErrorResponse`. A handler throws one to choose the code its caller gets;
/// a failed call throws one. It prints as `vrpc <CodeName>: <message>`, as
/// Go's `*valuerpc.Error` does.
public struct VRPCError: Error, Sendable, Hashable, CustomStringConvertible, LocalizedError {

    /// The status code. The ten known ones have names; any other number from
    /// the wire is kept as it is and prints as `Unknown`, as in Go.
    public struct Code: RawRepresentable, Sendable, Hashable, CustomStringConvertible {
        public let rawValue: Int32

        public init(rawValue: Int32) {
            self.rawValue = rawValue
        }

        /// The code of a number read from the wire: its low 32 bits, as Go's
        /// conversion to `Code` (an `int32`) keeps them.
        public init(wire: Int64) {
            rawValue = Int32(truncatingIfNeeded: wire)
        }

        /// Not an error.
        public static let ok = Code(rawValue: 0)
        /// A failure of no other kind.
        public static let unknown = Code(rawValue: 1)
        /// The request was canceled.
        public static let canceled = Code(rawValue: 2)
        /// The request is malformed, or its arguments failed verification.
        public static let invalidArgument = Code(rawValue: 3)
        /// The deadline passed before the request completed.
        public static let deadlineExceeded = Code(rawValue: 4)
        /// No such function.
        public static let notFound = Code(rawValue: 5)
        /// A limit was hit: busy, too many streams, flow control overrun.
        public static let resourceExhausted = Code(rawValue: 6)
        /// The transport or the stream failed; safe to retry.
        public static let unavailable = Code(rawValue: 7)
        /// Authentication failed.
        public static let unauthenticated = Code(rawValue: 8)
        /// The handler or the server failed internally.
        public static let `internal` = Code(rawValue: 9)

        /// The name Go's `Code.String()` gives.
        public var name: String {
            switch rawValue {
            case 0: return "OK"
            case 2: return "Canceled"
            case 3: return "InvalidArgument"
            case 4: return "DeadlineExceeded"
            case 5: return "NotFound"
            case 6: return "ResourceExhausted"
            case 7: return "Unavailable"
            case 8: return "Unauthenticated"
            case 9: return "Internal"
            default: return "Unknown"
            }
        }

        public var description: String {
            name
        }
    }

    public let code: Code
    public let message: String

    public init(_ code: Code, _ message: String) {
        self.code = code
        self.message = message
    }

    public var description: String {
        "vrpc \(code.name): \(message)"
    }

    public var errorDescription: String? {
        description
    }

    /// The code an error carries: its own for a `VRPCError`, `ok` for no
    /// error, `unknown` for any other error. Go's `CodeOf`.
    public static func code(of error: Error?) -> Code {
        guard let error else {
            return .ok
        }
        if let e = error as? VRPCError {
            return e.code
        }
        return .unknown
    }
}

extension VRPCError {
    /// `client closed`: the client was closed, before or during the call.
    public static let clientClosed = VRPCError(.unavailable, "client closed")

    /// `connection lost during reconnect`: the connection a request was on
    /// was lost, and the request could not be replayed.
    public static let connectionLost = VRPCError(.unavailable, "connection lost during reconnect")
}
