// swift-tools-version:6.0
//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import PackageDescription

let package = Package(
    name: "value-rpc-swift",
    platforms: [
        .macOS(.v10_15),
        .iOS(.v13),
        .tvOS(.v13),
        .watchOS(.v6),
    ],
    products: [
        .library(name: "ValueRPC", targets: ["ValueRPC"]),
        .library(name: "ValueRPCResilience", targets: ["ValueRPCResilience"]),
    ],
    dependencies: [
        .package(url: "https://github.com/arpabet/value-swift.git", .upToNextMinor(from: "0.1.1")),
    ],
    targets: [
        .target(
            name: "ValueRPC",
            dependencies: [.product(name: "ArpabetValue", package: "value-swift")],
            path: "Sources/ValueRPC"
        ),
        .target(
            name: "ValueRPCResilience",
            dependencies: ["ValueRPC", .product(name: "ArpabetValue", package: "value-swift")],
            path: "Sources/ValueRPCResilience"
        ),
        // The Swift twin of the Go conformance server (conformance/server), for
        // the Go client driver and the conformance suite of value-rpc-js.
        .target(
            name: "VRPCConformance",
            dependencies: ["ValueRPC", .product(name: "ArpabetValue", package: "value-swift")],
            path: "Sources/VRPCConformance"
        ),
        .executableTarget(
            name: "vrpc-conformance-server",
            dependencies: ["ValueRPC", "VRPCConformance", .product(name: "ArpabetValue", package: "value-swift")],
            path: "Sources/vrpc-conformance-server"
        ),
        // The Swift client in the shapes of Go's benchmarks, as the Go driver's
        // "bench" scenario: `swift run -c release vrpc-bench [address]`.
        .executableTarget(
            name: "vrpc-bench",
            dependencies: ["ValueRPC", "VRPCConformance", .product(name: "ArpabetValue", package: "value-swift")],
            path: "Sources/vrpc-bench"
        ),
        // The examples of the README as one program: `swift run vrpc-example`.
        .executableTarget(
            name: "vrpc-example",
            dependencies: ["ValueRPC", "ValueRPCResilience", .product(name: "ArpabetValue", package: "value-swift")],
            path: "Sources/vrpc-example"
        ),
        // The tests are compiled in the Swift 5 language mode: on Linux, XCTest's
        // generated test list fails at run time in the Swift 6 mode. The library
        // itself is compiled in the Swift 6 mode, with its data-race checks.
        .testTarget(
            name: "ValueRPCTests",
            dependencies: ["ValueRPC", "ValueRPCResilience", "VRPCConformance",
                           .product(name: "ArpabetValue", package: "value-swift")],
            path: "Tests/ValueRPCTests",
            resources: [.copy("Resources")],
            swiftSettings: [.swiftLanguageMode(.v5)]
        ),
        .testTarget(
            name: "ValueRPCResilienceTests",
            dependencies: ["ValueRPCResilience", "ValueRPC", .product(name: "ArpabetValue", package: "value-swift")],
            path: "Tests/ValueRPCResilienceTests",
            swiftSettings: [.swiftLanguageMode(.v5)]
        ),
    ],
    swiftLanguageModes: [.v6]
)
