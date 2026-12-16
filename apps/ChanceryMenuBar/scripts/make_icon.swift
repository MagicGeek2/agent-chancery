import CoreGraphics
import Foundation
import ImageIO
import UniformTypeIdentifiers

// Builds a high-DPI classic AppIcon.icns fallback for macOS 14–15 or non-Xcode builds.
// When given a 1024x1024 master artwork PNG (e.g. AppIcon.icon/Assets/ChanceryAstrolabe.png),
// applies the standard macOS 824/1024 squircle mask, soft ambient drop shadow, and subtle
// Liquid Glass top specular rim across all Apple ICNS slots (16px to 1024px).
guard CommandLine.arguments.count == 2 || CommandLine.arguments.count == 3 else {
    fputs("Usage: make_icon.swift <output-AppIcon.icns> [source-1024.png]\n", stderr)
    exit(2)
}

let outputURL = URL(fileURLWithPath: CommandLine.arguments[1])
let sourceImageURL: URL? = CommandLine.arguments.count == 3
    ? URL(fileURLWithPath: CommandLine.arguments[2])
    : nil

try FileManager.default.createDirectory(
    at: outputURL.deletingLastPathComponent(),
    withIntermediateDirectories: true
)

let masterImage: CGImage? = {
    guard let url = sourceImageURL,
          let src = CGImageSourceCreateWithURL(url as CFURL, nil),
          let cg = CGImageSourceCreateImageAtIndex(src, 0, nil) else {
        return nil
    }
    return cg
}()

func renderPNG(pixels: Int) -> Data {
    let size = CGFloat(pixels)
    let colorSpace = CGColorSpace(name: CGColorSpace.sRGB)!
    guard let ctx = CGContext(
        data: nil,
        width: pixels,
        height: pixels,
        bitsPerComponent: 8,
        bytesPerRow: 0,
        space: colorSpace,
        bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
    ) else {
        fatalError("Failed to create CGContext")
    }

    ctx.setAllowsAntialiasing(true)
    ctx.setShouldAntialias(true)
    ctx.interpolationQuality = .high

    // Apple macOS icon grid proportions: 824/1024 (~80.5%) centered body with standard drop shadow.
    let margin = size * 0.0975
    let rect = CGRect(x: margin, y: margin, width: size - 2 * margin, height: size - 2 * margin)
    let radius = rect.width * 0.2237
    let squircle = CGPath(roundedRect: rect, cornerWidth: radius, cornerHeight: radius, transform: nil)

    // 1. Soft macOS Dock/Finder ambient drop shadow beneath the squircle.
    if pixels >= 32 {
        ctx.saveGState()
        ctx.setShadow(
            offset: CGSize(width: 0, height: -size * 0.014),
            blur: size * 0.026,
            color: CGColor(colorSpace: colorSpace, components: [0.0, 0.0, 0.0, 0.34])!
        )
        ctx.addPath(squircle)
        ctx.setFillColor(CGColor(colorSpace: colorSpace, components: [0.05, 0.08, 0.16, 1.0])!)
        ctx.fillPath()
        ctx.restoreGState()
    }

    // 2. Clipped artwork or procedural midnight sapphire + gold emblem.
    ctx.saveGState()
    ctx.addPath(squircle)
    ctx.clip()

    if let masterImage {
        ctx.draw(masterImage, in: rect)
    } else {
        let bgColors = [
            CGColor(colorSpace: colorSpace, components: [0.09, 0.16, 0.30, 1.0])!,
            CGColor(colorSpace: colorSpace, components: [0.05, 0.09, 0.19, 1.0])!,
            CGColor(colorSpace: colorSpace, components: [0.07, 0.06, 0.16, 1.0])!,
        ] as CFArray
        if let grad = CGGradient(colorsSpace: colorSpace, colors: bgColors, locations: [0.0, 0.55, 1.0]) {
            ctx.drawLinearGradient(
                grad,
                start: CGPoint(x: rect.minX, y: rect.maxY),
                end: CGPoint(x: rect.maxX, y: rect.minY),
                options: []
            )
        }
        let gold = CGColor(colorSpace: colorSpace, components: [0.92, 0.80, 0.52, 1.0])!
        ctx.setStrokeColor(gold)
        ctx.setLineWidth(max(1.5, size * 0.028))
        let ring = rect.insetBy(dx: rect.width * 0.18, dy: rect.height * 0.18)
        ctx.strokeEllipse(in: ring)
    }

    // Subtle Liquid Glass top-edge specular sheen.
    let sheenColors = [
        CGColor(colorSpace: colorSpace, components: [1.0, 1.0, 1.0, 0.16])!,
        CGColor(colorSpace: colorSpace, components: [1.0, 1.0, 1.0, 0.0])!,
    ] as CFArray
    if let sheen = CGGradient(colorsSpace: colorSpace, colors: sheenColors, locations: [0.0, 1.0]) {
        ctx.drawLinearGradient(
            sheen,
            start: CGPoint(x: rect.midX, y: rect.maxY),
            end: CGPoint(x: rect.midX, y: rect.maxY - rect.height * 0.24),
            options: []
        )
    }
    ctx.restoreGState()

    // 3. Fine glass rim highlight matching macOS 26 edge refraction.
    ctx.saveGState()
    ctx.addPath(squircle)
    ctx.setStrokeColor(CGColor(colorSpace: colorSpace, components: [0.88, 0.93, 1.0, 0.26])!)
    ctx.setLineWidth(max(0.75, size * 0.0045))
    ctx.strokePath()
    ctx.restoreGState()

    let mutable = NSMutableData()
    guard let image = ctx.makeImage(),
          let dest = CGImageDestinationCreateWithData(mutable, UTType.png.identifier as CFString, 1, nil) else {
        fatalError("Failed to create PNG image destination")
    }
    CGImageDestinationAddImage(dest, image, nil)
    guard CGImageDestinationFinalize(dest) else {
        fatalError("Failed to finalize PNG bytes")
    }
    return mutable as Data
}

func appendUInt32BE(_ value: UInt32, to data: inout Data) {
    var big = value.bigEndian
    withUnsafeBytes(of: &big) { data.append(contentsOf: $0) }
}

// Apple ICNS PNG icon chunks (16px to 1024px including @2x Retina slots).
let chunks: [(String, Int)] = [
    ("icp4", 16),
    ("ic11", 32),
    ("icp5", 32),
    ("ic12", 64),
    ("ic07", 128),
    ("ic13", 256),
    ("ic08", 256),
    ("ic14", 512),
    ("ic09", 512),
    ("ic10", 1024),
]

var body = Data()
for (osType, px) in chunks {
    let png = renderPNG(pixels: px)
    let typeBytes = Array(osType.utf8)
    precondition(typeBytes.count == 4)
    body.append(contentsOf: typeBytes)
    appendUInt32BE(UInt32(8 + png.count), to: &body)
    body.append(png)
}

var icns = Data()
icns.append(contentsOf: Array("icns".utf8))
appendUInt32BE(UInt32(8 + body.count), to: &icns)
icns.append(body)

try icns.write(to: outputURL)
