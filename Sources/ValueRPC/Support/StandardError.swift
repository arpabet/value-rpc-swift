//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

enum StandardError {
    static func write(_ text: String) {
        var bytes = Array(text.utf8)
        bytes.withUnsafeMutableBytes { raw in
            var offset = 0
            while offset < raw.count {
                #if canImport(Darwin)
                let n = Darwin.write(2, raw.baseAddress! + offset, raw.count - offset)
                #elseif canImport(Glibc)
                let n = Glibc.write(2, raw.baseAddress! + offset, raw.count - offset)
                #else
                let n = Musl.write(2, raw.baseAddress! + offset, raw.count - offset)
                #endif
                if n <= 0 {
                    return
                }
                offset += n
            }
        }
    }
}
