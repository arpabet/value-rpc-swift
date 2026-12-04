//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

/// The type of an envelope, the number in its message-type field (`t`).
///
/// The numbers are the wire's; 12 and 13 are reserved (they were throttling
/// messages, since removed) and never sent.
public enum MessageType: Int64, Sendable, Hashable, CaseIterable, CustomStringConvertible {
    case handshakeRequest = 0
    case handshakeResponse = 1
    case functionRequest = 2
    case functionResponse = 3
    case getStreamRequest = 4
    case putStreamRequest = 5
    case chatRequest = 6
    case errorResponse = 7
    case streamReady = 8
    case streamValue = 9
    case streamEnd = 10
    case cancelRequest = 11
    /// Grants the sender of a stream permission to send that many more values.
    case streamCredit = 14

    public var description: String {
        switch self {
        case .handshakeRequest: return "HandshakeRequest"
        case .handshakeResponse: return "HandshakeResponse"
        case .functionRequest: return "FunctionRequest"
        case .functionResponse: return "FunctionResponse"
        case .getStreamRequest: return "GetStreamRequest"
        case .putStreamRequest: return "PutStreamRequest"
        case .chatRequest: return "ChatRequest"
        case .errorResponse: return "ErrorResponse"
        case .streamReady: return "StreamReady"
        case .streamValue: return "StreamValue"
        case .streamEnd: return "StreamEnd"
        case .cancelRequest: return "CancelRequest"
        case .streamCredit: return "StreamCredit"
        }
    }
}
