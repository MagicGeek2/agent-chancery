import AppKit
import SwiftUI
import ChanceryControlCore

/// Official brand marks for Chancery itself, configured providers, and underlying model families.
enum BrandMark: String, CaseIterable, Hashable {
    case codex
    case agy
    case kimi
    case dsh
    case grok
    case claude
    case gemini
    case openai
    case chancery

    static func forProvider(_ raw: String) -> BrandMark? {
        switch raw.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() {
        case "codex": return .codex
        case "agy", "antigravity": return .agy
        case "kimi", "moonshot": return .kimi
        case "grok", "grokbuild", "grok-build", "xai": return .grok
        case "dsh", "deepseek": return .dsh
        case "claude", "claude-code", "anthropic": return .claude
        case "gemini", "google": return .gemini
        case "openai", "gpt": return .openai
        case "chancery": return .chancery
        default: return nil
        }
    }

    /// Resolves the best brand mark for a model ID, selector label (e.g. `codex/gpt-6.3-astra`), or quota group.
    static func forModelOrGroup(_ raw: String, fallbackProvider: String? = nil) -> BrandMark? {
        let lower = ModelDisplay.label(raw).lowercased()
        if lower.isEmpty || lower == "default" || lower == "shared" || lower == "all" {
            return fallbackProvider.flatMap(Self.forProvider)
        }
        if lower.hasPrefix("codex/") || lower == "codex" { return .codex }
        if lower.contains("grok") || lower.contains("xai") { return .grok }
        if lower.contains("gemini") { return .gemini }
        if lower.contains("claude") || lower.contains("anthropic") { return .claude }
        if lower.contains("deepseek") || lower.hasPrefix("dsh/") || lower == "dsh" { return .dsh }
        if lower.contains("kimi") || lower.contains("moonshot") || lower.hasPrefix("k3") || lower.hasPrefix("k2") { return .kimi }
        if lower.contains("gpt-") || lower.contains("openai") || lower.hasPrefix("o1") || lower.hasPrefix("o3") || lower.hasPrefix("o4") {
            return fallbackProvider?.lowercased() == "codex" ? .codex : .openai
        }
        if lower.hasPrefix("agy/") || lower.contains("antigravity") { return .agy }
        return fallbackProvider.flatMap(Self.forProvider)
    }

    func assetFilename(isDark: Bool) -> String {
        switch self {
        case .codex: return "brand-codex.png"
        case .agy: return "brand-agy.png"
        case .kimi: return isDark ? "brand-kimi-dark.png" : "brand-kimi-light.png"
        case .grok: return isDark ? "brand-grok-dark.png" : "brand-grok-light.png"
        case .dsh: return isDark ? "brand-dsh-dark.png" : "brand-dsh-light.png"
        case .claude: return "brand-claude.png"
        case .gemini: return "brand-gemini.png"
        case .openai: return isDark ? "brand-openai-dark.png" : "brand-openai-light.png"
        case .chancery: return "brand-chancery.png"
        }
    }
}

/// Safe, codesign-compliant asset loader that works identically inside `.app` bundles, `swift run`, and `swift test`.
@MainActor
enum BrandIconCatalog {
    private final class BundleAnchor {}
    private static var cache: [String: NSImage] = [:]

    /// Searches bundled `Contents/Resources/Icons`, SwiftPM resource bundles, and source-tree fallback.
    static var iconsDirectory: URL? {
        var candidates: [URL] = []
        if let resURL = Bundle.main.resourceURL {
            candidates.append(resURL.appendingPathComponent("Icons", isDirectory: true))
            candidates.append(resURL.appendingPathComponent("ChanceryMenuBar_ChanceryMenuBar.bundle/Icons", isDirectory: true))
        }
        candidates.append(Bundle.main.bundleURL.appendingPathComponent("ChanceryMenuBar_ChanceryMenuBar.bundle/Icons", isDirectory: true))
        if let anchorRes = Bundle(for: BundleAnchor.self).resourceURL {
            candidates.append(anchorRes.appendingPathComponent("Icons", isDirectory: true))
            candidates.append(anchorRes.appendingPathComponent("ChanceryMenuBar_ChanceryMenuBar.bundle/Icons", isDirectory: true))
        }
        for bundle in Bundle.allBundles {
            if bundle.bundleURL.lastPathComponent == "ChanceryMenuBar_ChanceryMenuBar.bundle",
               let url = bundle.resourceURL?.appendingPathComponent("Icons", isDirectory: true) {
                candidates.append(url)
            }
        }
        // Source-tree fallback for `swift test` / `swift run` without an assembled `.app`.
        let sourceDir = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .appendingPathComponent("Resources/Icons", isDirectory: true)
        candidates.append(sourceDir)

        let fm = FileManager.default
        return candidates.first { fm.fileExists(atPath: $0.appendingPathComponent("brand-codex.png").path) }
    }

    static func image(for mark: BrandMark, isDark: Bool) -> NSImage? {
        let name = mark.assetFilename(isDark: isDark)
        return loadPNG(named: name)
    }

    /// Loads the bespoke 18×18pt macOS template Astrolabe icon (with @1x + @2x representations).
    static func menuBarAstrolabeTemplate() -> NSImage? {
        let key = "__menubar_astrolabe_template__"
        if let cached = cache[key] {
            return cached
        }

        guard let dir = iconsDirectory else { return nil }
        let url1x = dir.appendingPathComponent("menubar-astrolabe.png")
        let url2x = dir.appendingPathComponent("menubar-astrolabe@2x.png")

        let img = NSImage(size: NSSize(width: 18, height: 18))
        var loadedAny = false
        for (url, expectedPx) in [(url1x, 18), (url2x, 36)] {
            if let data = try? Data(contentsOf: url),
               let rep = NSBitmapImageRep(data: data) {
                rep.size = NSSize(width: 18, height: 18)
                if rep.pixelsWide >= expectedPx {
                    img.addRepresentation(rep)
                    loadedAny = true
                }
            }
        }
        guard loadedAny else { return nil }
        img.isTemplate = true

        cache[key] = img
        return img
    }

    private static func loadPNG(named filename: String) -> NSImage? {
        if let cached = cache[filename] {
            return cached
        }

        guard let dir = iconsDirectory else { return nil }
        let url = dir.appendingPathComponent(filename)
        guard let image = NSImage(contentsOf: url) else { return nil }

        cache[filename] = image
        return image
    }
}

/// Crisp brand icon view with automatic Light/Dark variant switching and optional macOS badge tile framing.
struct BrandIconView: View {
    @Environment(\.colorScheme) private var colorScheme
    let mark: BrandMark
    let size: CGFloat
    let framed: Bool

    init(_ mark: BrandMark, size: CGFloat = 16, framed: Bool = false) {
        self.mark = mark
        self.size = size
        self.framed = framed
    }

    var body: some View {
        let isDark = colorScheme == .dark
        let imageContent = Group {
            if let nsImage = BrandIconCatalog.image(for: mark, isDark: isDark) {
                Image(nsImage: nsImage)
                    .resizable()
                    .interpolation(.high)
                    .aspectRatio(contentMode: .fit)
            } else {
                Image(systemName: "cpu")
                    .accessibilityHidden(true)
                    .font(.system(size: size * 0.65, weight: .semibold))
                    .foregroundStyle(.secondary)
            }
        }

        if framed {
            let box = size
            let inset = mark == .chancery ? 0 : max(2.2, box * 0.16)
            imageContent
                .frame(width: box - inset * 2, height: box - inset * 2)
                .frame(width: box, height: box)
                .background(
                    mark == .chancery
                        ? Color.clear
                        : (isDark ? Color.white.opacity(0.085) : Color.black.opacity(0.045))
                )
                .overlay(
                    RoundedRectangle(cornerRadius: max(4.5, box * 0.25), style: .continuous)
                        .strokeBorder(
                            mark == .chancery
                                ? Color.clear
                                : (isDark ? Color.white.opacity(0.11) : Color.black.opacity(0.08)),
                            lineWidth: 0.6
                        )
                )
                .clipShape(RoundedRectangle(cornerRadius: max(4.5, box * 0.25), style: .continuous))
        } else {
            imageContent
                .frame(width: size, height: size)
        }
    }
}

/// Renders the official brand mark for a quota group (including dual-mark badge for AGY's shared `claude_gpt` pool).
struct QuotaGroupMark: View {
    let provider: String
    let group: String
    let size: CGFloat

    init(provider: String, group: String, size: CGFloat = 14) {
        self.provider = provider
        self.group = group
        self.size = size
    }

    var body: some View {
        let normalized = group.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        if normalized.contains("claude") && normalized.contains("gpt") {
            HStack(spacing: -size * 0.22) {
                BrandIconView(.claude, size: size, framed: false)
                BrandIconView(.openai, size: size * 0.92, framed: false)
            }
            .frame(height: size)
        } else if let mark = BrandMark.forModelOrGroup(normalized, fallbackProvider: provider) {
            BrandIconView(mark, size: size, framed: false)
        } else if let provMark = BrandMark.forProvider(provider) {
            BrandIconView(provMark, size: size, framed: false)
        } else {
            Image(systemName: "cpu")
                .accessibilityHidden(true)
                .font(.system(size: size * 0.78, weight: .semibold))
                .foregroundStyle(ChanceryTheme.providerColor(provider))
                .frame(width: size, height: size)
        }
    }
}

/// Renders the official brand icon for a provider with automatic fallback to an SF Symbol for unknown custom providers.
struct ProviderIconView: View {
    let provider: String
    let size: CGFloat
    let framed: Bool

    init(_ provider: String, size: CGFloat = 18, framed: Bool = true) {
        self.provider = provider
        self.size = size
        self.framed = framed
    }

    var body: some View {
        if let mark = BrandMark.forProvider(provider) {
            BrandIconView(mark, size: size, framed: framed)
        } else {
            let color = ChanceryTheme.providerColor(provider)
            Image(systemName: "cpu")
                .accessibilityHidden(true)
                .font(.system(size: size * 0.55, weight: .semibold))
                .foregroundStyle(color)
                .frame(width: size, height: size)
                .background(framed ? color.opacity(0.14) : Color.clear)
                .clipShape(RoundedRectangle(cornerRadius: max(4, size * 0.25), style: .continuous))
        }
    }
}

/// Bespoke macOS menu bar icon keeping the Chancery Astrolabe recognizable across every state.
struct MenuBarBrandView: View {
    let store: DashboardStore

    var body: some View {
        HStack(spacing: 3.5) {
            if let template = BrandIconCatalog.menuBarAstrolabeTemplate() {
                Image(nsImage: template)
                    .renderingMode(.template)
            } else {
                Image(systemName: store.menuBarFallbackSymbol)
                    .accessibilityHidden(true)
            }
            if let statusSymbol = store.menuBarStatusOverlaySymbol {
                Image(systemName: statusSymbol)
                    .accessibilityHidden(true)
                    .font(.system(size: 10, weight: .semibold))
            }
            if let badge = store.menuBarBadgeText {
                Text(badge)
                    .font(.caption2.weight(.medium).monospacedDigit())
            }
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(store.menuBarLabel)
        .accessibilityIdentifier("chancery.menuBar")
    }
}
