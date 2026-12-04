//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// The names of the envelope's fields and its handshake markers.
///
/// A dialect lets an application rename every field (and the magic and the
/// version) so that its protocol is incompatible with the standard one by
/// design. Both peers must use the same dialect. Renaming removes a cleartext
/// keyword fingerprint but does not hide the structure, size or timing of
/// messages: combine it with TLS. Go's `valuerpc.Dialect`.
public struct Dialect: Sendable, Hashable {
    public var magic: String = "vRPC"
    public var version: Double = 1.0
    /// The request id of the handshake exchange: 0, so that requests a client
    /// opens (1, 2, …) and requests a server opens (−1, −2, …) never meet.
    public var handshakeRequestId: Int64 = 0

    public var messageTypeField: String = "t"
    public var magicField: String = "m"
    public var versionField: String = "v"
    public var requestIdField: String = "rid"
    public var timeoutField: String = "sla"
    public var clientIdField: String = "cid"
    public var sessionTokenField: String = "tok"
    public var authField: String = "auth"
    public var functionNameField: String = "fn"
    public var argumentsField: String = "args"
    public var resultField: String = "res"
    public var errorField: String = "err"
    public var codeField: String = "code"
    public var creditField: String = "cr"
    public var metadataField: String = "md"
    public var valueField: String = "val"

    /// The standard vRPC dialect, the default wire format.
    public static let standard = Dialect()

    public init() {}

    /// The field names, in the order of `EnvelopeField`.
    var fieldNames: [String] {
        [messageTypeField, magicField, versionField, requestIdField, timeoutField, clientIdField,
         sessionTokenField, authField, functionNameField, argumentsField, resultField, errorField,
         codeField, creditField, metadataField, valueField]
    }

    /// Checks that the field names are distinct and not empty, so that an
    /// envelope never has two entries under one key.
    public func validate() throws {
        var seen = Set<[UInt8]>()
        for name in fieldNames {
            if name.isEmpty {
                throw VRPCError(.invalidArgument, "dialect: a field name is empty")
            }
            if !seen.insert(Array(name.utf8)).inserted {
                throw VRPCError(.invalidArgument, "dialect: the field name \"\(name)\" is used twice")
            }
        }
    }
}

/// The fields of an envelope, whatever a dialect names them.
enum EnvelopeField: Int, CaseIterable, Sendable {
    case messageType
    case magic
    case version
    case requestId
    case timeout
    case clientId
    case sessionToken
    case auth
    case functionName
    case arguments
    case result
    case error
    case code
    case credit
    case metadata
    case value
}

/// A dialect made ready for the wire: the field names, their MessagePack
/// keys, and the canonical order of the fields (by the bytes of their names),
/// computed once.
final class WireDialect: Sendable {
    let dialect: Dialect
    let names: [String]
    /// The canonical MessagePack encoding of each field name, by field.
    let packedKeys: [[UInt8]]
    /// Every field, in the order canonical encoding puts their keys.
    let order: [EnvelopeField]
    let magicValue: Value
    let versionValue: Value
    /// The UTF-8 of each field name, by field, which keys are matched with.
    let nameBytes: [[UInt8]]
    /// Whether envelopes of this dialect can be read without a map
    /// (`EnvelopeReader`): unless two fields share a name.
    let fastReadable: Bool

    init(_ dialect: Dialect) {
        self.dialect = dialect
        let names = dialect.fieldNames
        self.names = names
        nameBytes = names.map { Array($0.utf8) }
        fastReadable = Set(names).count == names.count
        packedKeys = names.map { Value.string(StringValue($0)).pack() }
        order = EnvelopeField.allCases.sorted { a, b in
            Array(names[a.rawValue].utf8).lexicographicallyPrecedes(Array(names[b.rawValue].utf8))
        }
        magicValue = .string(StringValue(dialect.magic))
        versionValue = .number(.double(dialect.version))
    }

    static let standard = WireDialect(.standard)

    @inline(__always)
    func name(_ field: EnvelopeField) -> String {
        names[field.rawValue]
    }
}
