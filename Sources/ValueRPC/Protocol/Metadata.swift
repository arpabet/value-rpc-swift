//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue

/// Request metadata: text keys and values that travel with a request, for
/// trace context (W3C `traceparent`, `tracestate`), baggage, or any other
/// cross-cutting header. Go's `valuerpc.Metadata`.
public typealias Metadata = [String: String]

/// The envelope form of metadata.
enum MetadataCodec {
    /// The envelope value of metadata, nil when there is none, so that no
    /// field is added. Go's `EncodeMetadata`.
    static func encode(_ md: Metadata?) -> Value? {
        guard let md, !md.isEmpty else {
            return nil
        }
        return .map(MapValue(entries: md.map { ($0.key, Value.string(StringValue($0.value))) }))
    }

    /// The metadata of a received request, nil when it has none: a map's
    /// string entries, each as its text. Go's `DecodeMetadata`.
    static func decode(_ v: Value?) -> Metadata? {
        guard case .map(let m)? = v, !m.isEmpty else {
            return nil
        }
        var md = Metadata(minimumCapacity: m.count)
        // Go reads the map through a hash map: of a key that repeats, the last.
        for entry in m.entries {
            if case .string(let s) = entry.value {
                md[entry.key] = s.description
            } else {
                md.removeValue(forKey: entry.key)
            }
        }
        return md
    }
}
