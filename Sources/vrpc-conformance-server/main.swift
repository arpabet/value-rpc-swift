//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

// The Swift twin of the Go conformance server (conformance/server): the same
// functions, for the Go client driver (conformance/client) and the
// value-rpc-js conformance suite to test the Swift server with. It prints
//
//	LISTENING tcp 127.0.0.1:53124
//	LISTENING ws 127.0.0.1:53125/rpc
//	READY
//
// and serves until its standard input ends. VRPC_TCP_ADDR and VRPC_WS_ADDR
// set the addresses. Given an identity, a PKCS #12 file in VRPC_TLS_P12 with
// its password in VRPC_TLS_PASSWORD (on Apple platforms; macOS 15 or later),
// it listens on TLS and on WebSocket over TLS too (VRPC_TLS_ADDR,
// VRPC_WSS_ADDR), as the Go server does, and says
//
//	LISTENING tls 127.0.0.1:53126
//	LISTENING wss 127.0.0.1:53127/rpc

import ArpabetValue
import ValueRPC
import VRPCConformance
#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

var options = ServerOptions()
if getenv("VRPC_CONFORMANCE_VERBOSE") != nil {
    options.logger = PrintLogger(level: .debug, label: "conformance")
}
let state = Shared()
// One server per listener, as the Go server has, over the same state.
let tcp = VRPCServer(options: options)
let ws = VRPCServer(options: options)
var servers = [tcp, ws]
do {
    try register(tcp, state)
    try register(ws, state)
    let tcpAddress = try tcp.listen(env("VRPC_TCP_ADDR", "127.0.0.1:0"))
    let wsAddress = try ws.listen("ws://" + env("VRPC_WS_ADDR", "127.0.0.1:0") + "/rpc")
    print("LISTENING tcp \(tcpAddress)")
    print("LISTENING ws \(wsAddress.dropFirst("ws://".count))")
    if let p12 = getenv("VRPC_TLS_P12").map({ String(cString: $0) }) {
        #if canImport(Security)
        guard let file = fopen(p12, "rb") else {
            throw VRPCError(.invalidArgument, "VRPC_TLS_P12: cannot open \(p12)")
        }
        var data: [UInt8] = []
        var chunk = [UInt8](repeating: 0, count: 65536)
        while true {
            let n = fread(&chunk, 1, chunk.count, file)
            if n <= 0 {
                break
            }
            data += chunk[0..<n]
        }
        fclose(file)
        var secure = options
        secure.tls = VRPCTLS(identity: try VRPCIdentity.pkcs12(data, password: env("VRPC_TLS_PASSWORD", "")))
        let tls = VRPCServer(options: secure)
        let wss = VRPCServer(options: secure)
        servers += [tls, wss]
        try register(tls, state)
        try register(wss, state)
        let tlsAddress = try tls.listen("tls://" + env("VRPC_TLS_ADDR", "127.0.0.1:0"))
        let wssAddress = try wss.listen("wss://" + env("VRPC_WSS_ADDR", "127.0.0.1:0") + "/rpc")
        print("LISTENING tls \(tlsAddress.dropFirst("tls://".count))")
        print("LISTENING wss \(wssAddress.dropFirst("wss://".count))")
        #else
        throw VRPCError(.unavailable, "VRPC_TLS_P12: TLS is not supported on this platform")
        #endif
    }
    print("READY")
    // nil flushes every stream, stdout among them: glibc's `stdout` is a
    // mutable global, which the Swift 6 language mode does not let code read.
    fflush(nil)
} catch {
    let message = Array("conformance server: \(error)\n".utf8)
    _ = message.withUnsafeBytes { write(2, $0.baseAddress, $0.count) }
    exit(1)
}

// The test that started this closes its standard input when it is done.
while readLine() != nil {}
for s in servers {
    await s.close()
}
