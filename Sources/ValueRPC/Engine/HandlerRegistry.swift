//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// The functions registered for the peer to call.
final class HandlerRegistry: @unchecked Sendable {
    enum Handler: Sendable {
        case unary(UnaryHandler)
        case outgoing(OutgoingStreamHandler)
        case incoming(IncomingStreamHandler)
        case chat(ChatHandler)
    }

    struct Entry: Sendable {
        let kind: MessageType
        let args: TypeDef
        let result: TypeDef
        let handler: Handler

        /// Go's function type number: 0 unary, 1 outgoing, 2 incoming, 3 chat.
        var pattern: Int {
            Responder.pattern(kind)
        }
    }

    private let lock = Lock()
    private var entries: [String: Entry] = [:]
    /// A server refuses a name registered twice; a client replaces it.
    private let replaces: Bool

    init(replaces: Bool) {
        self.replaces = replaces
    }

    func get(_ name: String) -> Entry? {
        lock.withLock { entries[name] }
    }

    func add(_ name: String, _ entry: Entry) throws {
        if replaces && name.isEmpty {
            throw VRPCError(.invalidArgument, "a function needs a name")
        }
        try lock.withLock {
            if !replaces && entries[name] != nil {
                throw VRPCError(.invalidArgument, "function already exist")
            }
            entries[name] = entry
        }
    }

    func addFunction(_ name: String, args: TypeDef, result: TypeDef, _ handler: @escaping UnaryHandler) throws {
        try add(name, Entry(kind: .functionRequest, args: args, result: result, handler: .unary(handler)))
    }

    func addOutgoingStream(_ name: String, args: TypeDef, _ handler: @escaping OutgoingStreamHandler) throws {
        try add(name, Entry(kind: .getStreamRequest, args: args, result: .void, handler: .outgoing(handler)))
    }

    func addIncomingStream(_ name: String, args: TypeDef, _ handler: @escaping IncomingStreamHandler) throws {
        try add(name, Entry(kind: .putStreamRequest, args: args, result: .void, handler: .incoming(handler)))
    }

    func addChat(_ name: String, args: TypeDef, _ handler: @escaping ChatHandler) throws {
        try add(name, Entry(kind: .chatRequest, args: args, result: .void, handler: .chat(handler)))
    }
}
