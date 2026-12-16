// swift-tools-version: 6.0

import PackageDescription

let package = Package(
    name: "ChanceryMenuBar",
    platforms: [
        .macOS(.v14),
    ],
    products: [
        .library(
            name: "ChanceryControlCore",
            targets: ["ChanceryControlCore"]
        ),
        .executable(
            name: "ChanceryMenuBar",
            targets: ["ChanceryMenuBar"]
        ),
    ],
    targets: [
        .target(
            name: "ChanceryControlCore"
        ),
        .executableTarget(
            name: "ChanceryMenuBar",
            dependencies: ["ChanceryControlCore"],
            resources: [
                .copy("Resources/Icons"),
            ]
        ),
        .testTarget(
            name: "ChanceryControlCoreTests",
            dependencies: ["ChanceryControlCore", "ChanceryMenuBar"]
        ),
    ]
)
