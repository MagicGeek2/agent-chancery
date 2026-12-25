import AppKit
import SwiftUI
import ChanceryControlCore

/// Native macOS Sonoma/Sequoia visual tokens inspired by OrbStack, Little Snitch 6, CodexBar, and iStat Menus 7.
enum ChanceryTheme {
    static let canvasBackground = Color(nsColor: NSColor(name: nil) { appearance in
        switch appearance.bestMatch(from: [.aqua, .darkAqua, .vibrantLight, .vibrantDark]) {
        case .darkAqua, .vibrantDark:
            return .underPageBackgroundColor
        default:
            return NSColor(srgbRed: 0.955, green: 0.96, blue: 0.97, alpha: 1)
        }
    })
    static let cardBackground = Color(nsColor: .controlBackgroundColor)
    static let elevatedSurface = Color(nsColor: .windowBackgroundColor)
    static let cardBorder = Color.primary.opacity(0.085)
    static let subtleFill = Color.primary.opacity(0.045)
    static let hoverFill = Color.primary.opacity(0.075)
    static let cardRadius: CGFloat = 12
    static let innerRadius: CGFloat = 8

    static func providerColor(_ provider: String) -> Color {
        switch provider.lowercased() {
        case "codex": return Color(red: 0.42, green: 0.41, blue: 0.96) // Codex Indigo-Violet
        case "agy": return Color(red: 0.14, green: 0.64, blue: 0.49)   // Antigravity Emerald-Teal
        case "kimi": return Color(red: 0.09, green: 0.51, blue: 0.98)  // Kimi Electric Azure
        case "grok": return .primary
        case "dsh": return Color(red: 0.30, green: 0.42, blue: 0.99)   // DeepSeek Royal Cobalt
        case "claude", "claude-code": return Color(red: 0.85, green: 0.47, blue: 0.34) // Claude Terracotta
        default: return .accentColor
        }
    }

    static func providerSymbol(_ provider: String) -> String {
        switch provider.lowercased() {
        case "codex": return "terminal.fill"
        case "agy": return "sparkles"
        case "kimi": return "moon.stars.fill"
        case "grok": return "sparkle.magnifyingglass"
        case "dsh": return "bolt.fill"
        case "claude", "claude-code": return "sun.max.fill"
        default: return "cpu"
        }
    }

    static func providerDisplayName(_ provider: String) -> String {
        switch provider.lowercased() {
        case "codex": return "Codex"
        case "agy": return "AGY"
        case "kimi": return "Kimi"
        case "grok": return "Grok Build"
        case "dsh": return "DSH"
        case "claude", "claude-code": return "Claude"
        default: return provider.uppercased()
        }
    }

    static func spendTint(usedRatio: Double) -> Color {
        if usedRatio >= 0.85 { return .red }
        if usedRatio >= 0.60 { return .orange }
        return .accentColor
    }

    static func stateColor(_ state: String) -> Color {
        switch state.lowercased() {
        case "healthy", "ok", "active", "in_flight", "running": return Color(red: 0.16, green: 0.67, blue: 0.44)
        case "caution", "degraded", "low_remaining", "user_intervened", "waiting_for_approval", "waiting_for_input", "waiting_for_user", "ahead": return .orange
        case "critical", "exhausted", "blocked", "unreliable", "halted", "send_unconfirmed", "observation_unknown": return .red
        case "taken_over": return .purple
        case "closed": return .secondary
        default: return .secondary
        }
    }

    static func overrideKindTint(_ kind: String) -> Color {
        switch kind {
        case "deny": return .red
        case "posture": return .secondary
        case "concurrency_cap": return .indigo
        default: return .accentColor
        }
    }

    static func overrideKindLabel(_ kind: String) -> String {
        switch kind {
        case "deny": return "临时禁用"
        case "posture": return "姿态（已下线）"
        case "concurrency_cap": return "并发封顶"
        default: return kind.uppercased()
        }
    }

    static func originLabel(_ origin: String) -> String {
        switch origin {
        case "chancery_created": return "机枢院创建"
        case "user_attached": return "用户附着"
        case "user_owned": return "用户自有"
        default: return origin
        }
    }

    static func formatProgramVersion(_ raw: String) -> String {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.lowercased().hasPrefix("codex-cli ") {
            return String(trimmed.dropFirst("codex-cli ".count))
        }
        if let spaceIdx = trimmed.firstIndex(of: " ") {
            let first = String(trimmed[..<spaceIdx])
            if first.first?.isNumber == true {
                return first
            }
        }
        return trimmed
    }

    static func freshnessLabel(_ freshness: String) -> String {
        switch freshness {
        case "fresh": return "最新"
        case "stale": return "较旧"
        case "unknown": return "待更新"
        case "unobserved": return "未探测"
        default: return freshness
        }
    }

    static func quotaGroupStateLabel(_ state: String) -> String {
        switch state.lowercased() {
        case "unknown": return "待更新"
        case "ok", "healthy": return "充裕"
        case "caution", "low_remaining": return "偏紧"
        case "critical": return "告急"
        case "exhausted": return "耗尽"
        case "blocked", "ordinary_blocked": return "受限"
        case "no_windows": return "无窗口"
        default: return state
        }
    }

    static func taskAttentionLabel(_ state: String) -> String {
        switch state {
        case "in_flight", "running": return "执行中"
        case "starting": return "启动中"
        case "waiting_for_approval": return "待审批"
        case "waiting_for_input", "needs_interaction": return "待答复"
        case "waiting_for_user": return "等待用户回应"
        case "send_unconfirmed": return "发送未确认"
        case "observation_unknown": return "观测状态未知"
        case "completed": return "已完成"
        default: return state
        }
    }
}

/// Elevated macOS surface card with crisp hairline stroke; hover tracking areas are only attached
/// when `interactive == true` so static cards stay lightweight with zero shadow rasterization passes.
struct SurfaceCard<Content: View>: View {
    let accentBarColor: Color?
    let padding: CGFloat
    let interactive: Bool
    @ViewBuilder let content: () -> Content

    init(
        accentBarColor: Color? = nil,
        padding: CGFloat = 14,
        interactive: Bool = false,
        @ViewBuilder content: @escaping () -> Content
    ) {
        self.accentBarColor = accentBarColor
        self.padding = padding
        self.interactive = interactive
        self.content = content
    }

    var body: some View {
        if interactive {
            InteractiveSurfaceCard(accentBarColor: accentBarColor, padding: padding, content: content)
        } else {
            let shape = RoundedRectangle(cornerRadius: ChanceryTheme.cardRadius, style: .continuous)
            content()
                .padding(padding)
                .padding(.leading, accentBarColor == nil ? 0 : 3.5)
                .frame(maxWidth: .infinity, alignment: .leading)
                .background(ChanceryTheme.cardBackground, in: shape)
                .overlay(alignment: .leading) {
                    if let accentBarColor {
                        UnevenRoundedRectangle(
                            topLeadingRadius: ChanceryTheme.cardRadius,
                            bottomLeadingRadius: ChanceryTheme.cardRadius
                        )
                        .fill(accentBarColor)
                        .frame(width: 3.5)
                    }
                }
                .overlay(shape.strokeBorder(ChanceryTheme.cardBorder, lineWidth: 0.75))
        }
    }
}

private struct InteractiveSurfaceCard<Content: View>: View {
    let accentBarColor: Color?
    let padding: CGFloat
    @State private var isHovered = false
    @ViewBuilder let content: () -> Content

    var body: some View {
        let shape = RoundedRectangle(cornerRadius: ChanceryTheme.cardRadius, style: .continuous)
        content()
            .padding(padding)
            .padding(.leading, accentBarColor == nil ? 0 : 3.5)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background(ChanceryTheme.cardBackground, in: shape)
            .overlay(isHovered ? ChanceryTheme.hoverFill : Color.clear, in: shape)
            .overlay(alignment: .leading) {
                if let accentBarColor {
                    UnevenRoundedRectangle(
                        topLeadingRadius: ChanceryTheme.cardRadius,
                        bottomLeadingRadius: ChanceryTheme.cardRadius
                    )
                    .fill(accentBarColor)
                    .frame(width: 3.5)
                }
            }
            .overlay(
                shape.strokeBorder(
                    isHovered ? Color.accentColor.opacity(0.32) : ChanceryTheme.cardBorder,
                    lineWidth: isHovered ? 1.0 : 0.75
                )
            )
            .onHover { hovering in
                isHovered = hovering
            }
    }
}

/// Crisp section title bar with optional trailing controls.
struct SectionHeader<Trailing: View>: View {
    let title: String
    let subtitle: String?
    @ViewBuilder let trailing: () -> Trailing

    init(_ title: String, subtitle: String? = nil, @ViewBuilder trailing: @escaping () -> Trailing) {
        self.title = title
        self.subtitle = subtitle
        self.trailing = trailing
    }

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 8) {
            VStack(alignment: .leading, spacing: 2) {
                Text(title)
                    .font(.system(.headline, design: .default).weight(.semibold))
                    .foregroundStyle(.primary)
                if let subtitle, !subtitle.isEmpty {
                    Text(subtitle)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
            }
            Spacer()
            trailing()
        }
    }
}

extension SectionHeader where Trailing == EmptyView {
    init(_ title: String, subtitle: String? = nil) {
        self.init(title, subtitle: subtitle) { EmptyView() }
    }
}

/// Top-of-page KPI metric card with rounded tabular numbers (OrbStack / Apple HIG style).
struct MetricTile: View {
    let title: String
    let value: String
    let detail: String
    let systemImage: String
    let tint: Color

    var body: some View {
        SurfaceCard(padding: 13) {
            VStack(alignment: .leading, spacing: 8) {
                HStack(spacing: 6) {
                    Image(systemName: systemImage)
                        .accessibilityHidden(true)
                        .font(.system(size: 11, weight: .semibold))
                        .foregroundStyle(tint)
                        .frame(width: 22, height: 22)
                        .background(tint.opacity(0.13))
                        .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))
                    Text(title)
                        .font(.caption.weight(.medium))
                        .foregroundStyle(.secondary)
                        .lineLimit(1)
                    Spacer(minLength: 0)
                }
                Text(value)
                    .font(.system(size: 22, weight: .semibold, design: .rounded).monospacedDigit())
                    .foregroundStyle(.primary)
                    .lineLimit(1)
                    .minimumScaleFactor(0.75)
                Text(detail)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
            }
        }
    }
}

/// Compact semantic capsule badge with high readability in both Light and Dark mode.
/// Avoids `.colorMultiply` so SwiftUI renders text natively without offscreen CGDrawingView bitmaps.
struct StatusPill: View {
    @Environment(\.colorScheme) private var colorScheme
    let text: String
    let tint: Color
    let showDot: Bool

    init(_ text: String, tint: Color, showDot: Bool = false) {
        self.text = text
        self.tint = tint
        self.showDot = showDot
    }

    private var foregroundColor: Color {
        guard colorScheme == .light else { return tint }
        switch tint {
        case .red: return Color(red: 0.68, green: 0.11, blue: 0.11)
        case .orange: return Color(red: 0.58, green: 0.26, blue: 0.0)
        case .yellow: return Color(red: 0.50, green: 0.34, blue: 0.0)
        case .green: return Color(red: 0.07, green: 0.44, blue: 0.16)
        case .blue: return Color(red: 0.05, green: 0.33, blue: 0.72)
        case .indigo: return Color(red: 0.24, green: 0.22, blue: 0.68)
        case .purple: return Color(red: 0.45, green: 0.16, blue: 0.64)
        case .cyan: return Color(red: 0.04, green: 0.42, blue: 0.56)
        case .secondary: return .secondary
        default: return tint
        }
    }

    var body: some View {
        HStack(spacing: 4) {
            if showDot {
                Circle()
                    .fill(foregroundColor)
                    .frame(width: 6, height: 6)
            }
            Text(text)
                .font(.caption2.weight(.semibold))
                .lineLimit(1)
        }
        .foregroundStyle(foregroundColor)
        .padding(.horizontal, 7)
        .padding(.vertical, 2.5)
        .background(tint.opacity(colorScheme == .light ? 0.13 : 0.16), in: Capsule())
    }
}

/// Rounded provider emblem chip using official brand marks.
struct ProviderChip: View {
    let provider: String
    let compact: Bool

    init(_ provider: String, compact: Bool = false) {
        self.provider = provider
        self.compact = compact
    }

    var body: some View {
        HStack(spacing: compact ? 5 : 6) {
            ProviderIconView(provider, size: compact ? 17 : 21, framed: true)
            Text(ChanceryTheme.providerDisplayName(provider))
                .font(compact ? .caption.weight(.semibold) : .callout.weight(.semibold))
                .foregroundStyle(.primary)
                .lineLimit(1)
                .fixedSize(horizontal: true, vertical: false)
        }
    }
}

/// Single-pass Canvas rounded gauge bar (zero GeometryReader / spring animation churn).
struct SleekGaugeBar: View {
    let value: Double // 0...1
    let tint: Color
    let height: CGFloat

    init(value: Double, tint: Color, height: CGFloat = 6) {
        self.value = min(max(value, 0), 1)
        self.tint = tint
        self.height = height
    }

    var body: some View {
        Canvas { context, size in
            guard size.width > 0, size.height > 0 else { return }
            let radius = size.height / 2
            let track = Path(roundedRect: CGRect(origin: .zero, size: size), cornerRadius: radius)
            context.fill(track, with: .color(Color.primary.opacity(0.08)))
            guard value > 0 else { return }
            let fillWidth = min(size.width, max(size.height, size.width * value))
            let fillRect = CGRect(x: 0, y: 0, width: fillWidth, height: size.height)
            let fillPath = Path(roundedRect: fillRect, cornerRadius: radius)
            context.fill(
                fillPath,
                with: .linearGradient(
                    Gradient(colors: [tint.opacity(0.82), tint]),
                    startPoint: .zero,
                    endPoint: CGPoint(x: fillWidth, y: 0)
                )
            )
        }
        .frame(height: height)
    }
}

/// Single-pass Canvas 3-segment Decimal cash gauge bar:
///   solid `tint` = grounded actual spend
///   striped amber or yellow = estimated ungrounded + in-flight reserved
///   red = unresolved exposure
struct SegmentedCashGaugeBar: View {
    static func pendingTint(for tint: Color) -> Color {
        tint == .orange || tint == .red ? .yellow.opacity(0.92) : Color(red: 0.96, green: 0.66, blue: 0.16)
    }

    static let unresolvedTint = Color.red.opacity(0.85)

    let grounded: Double
    let pending: Double
    let unresolved: Double
    let tint: Color
    let height: CGFloat

    init(grounded: Double, pending: Double, unresolved: Double, tint: Color, height: CGFloat = 6) {
        self.grounded = grounded
        self.pending = pending
        self.unresolved = unresolved
        self.tint = tint
        self.height = height
    }

    var body: some View {
        Canvas { context, size in
            guard size.width > 0, size.height > 0 else { return }
            let radius = size.height / 2
            let capsule = Path(roundedRect: CGRect(origin: .zero, size: size), cornerRadius: radius)
            context.fill(capsule, with: .color(Color.primary.opacity(0.08)))

            let (gw, pw, uw) = CashBarLayout.segmentWidths(
                totalWidth: size.width, grounded: grounded, pending: pending, unresolved: unresolved
            )
            guard gw > 0 || pw > 0 || uw > 0 else { return }

            context.clip(to: capsule)
            var cursor: CGFloat = 0

            if gw > 0 {
                let rect = CGRect(x: cursor, y: 0, width: gw, height: size.height)
                context.fill(
                    Path(rect),
                    with: .linearGradient(
                        Gradient(colors: [tint.opacity(0.84), tint]),
                        startPoint: CGPoint(x: cursor, y: 0),
                        endPoint: CGPoint(x: cursor + gw, y: 0)
                    )
                )
                cursor += gw
            }
            if pw > 0 {
                let rect = CGRect(x: cursor, y: 0, width: pw, height: size.height)
                context.fill(Path(rect), with: .color(Self.pendingTint(for: tint)))
                strokeStripes(in: rect, color: .black.opacity(0.22), context: &context)
                cursor += pw
            }
            if uw > 0 {
                let rect = CGRect(x: cursor, y: 0, width: uw, height: size.height)
                context.fill(Path(rect), with: .color(Self.unresolvedTint))
                strokeStripes(in: rect, color: .white.opacity(0.9), context: &context)
                let divider = CGRect(x: cursor, y: 0, width: min(1, uw), height: size.height)
                context.fill(Path(divider), with: .color(.white))
            }
        }
        .frame(height: height)
    }

    private func strokeStripes(in rect: CGRect, color: Color, context: inout GraphicsContext) {
        var clipped = context
        clipped.clip(to: Path(rect))
        var path = Path()
        var x = rect.minX - rect.height
        while x < rect.maxX {
            path.move(to: CGPoint(x: x, y: rect.maxY))
            path.addLine(to: CGPoint(x: x + rect.height, y: rect.minY))
            x += 5
        }
        clipped.stroke(path, with: .color(color), lineWidth: 1)
    }
}

/// Tiny leaf view that refreshes relative sync timestamps without invalidating ancestor views.
struct RelativeUpdatedText: View {
    let date: Date?

    var body: some View {
        TimelineView(.periodic(from: .now, by: 5)) { context in
            Text(CountdownFormatter.formatRelativeUpdated(date, now: context.date))
                .font(.caption2.monospacedDigit())
                .foregroundStyle(.secondary)
        }
    }
}

/// Tiny leaf view for live 1-second active-override countdowns (zero cost when no active overrides exist).
struct OverrideCountdownLabel: View {
    let rule: TemporaryRule
    var prefix: String = ""
    var compact: Bool = true
    var font: Font = .caption2.monospacedDigit()

    var body: some View {
        TimelineView(.periodic(from: .now, by: 1)) { context in
            let rem = CountdownFormatter.remainingSeconds(for: rule, now: context.date)
            Text(prefix + (compact ? CountdownFormatter.formatCompact(seconds: rem) : CountdownFormatter.format(seconds: rem)))
                .font(font)
                .foregroundStyle(rem <= 600 ? Color.orange : Color.secondary)
        }
    }
}

/// Tiny leaf decay bar for active overrides.
struct OverrideDecayBar: View {
    let rule: TemporaryRule
    let tint: Color
    var height: CGFloat = 3.5

    var body: some View {
        TimelineView(.periodic(from: .now, by: 5)) { context in
            if let fraction = CountdownFormatter.remainingFraction(for: rule, now: context.date) {
                let rem = CountdownFormatter.remainingSeconds(for: rule, now: context.date)
                SleekGaugeBar(value: fraction, tint: rem <= 600 ? .orange : tint, height: height)
            }
        }
    }
}

/// Visual slot occupancy matrix: solid pills = occupied, hollow pills = available, dashed emerald = burst reserve.
struct SlotMatrixView: View {
    let active: Int
    let limit: Int?
    let burstAvailable: Int
    let tint: Color

    var body: some View {
        let cap = min(max(limit ?? max(active, 2), active), 8)
        let burst = min(max(burstAvailable, 0), 3)
        HStack(spacing: 4) {
            ForEach(0..<cap, id: \.self) { idx in
                RoundedRectangle(cornerRadius: 3, style: .continuous)
                    .fill(idx < active ? tint : Color.primary.opacity(0.09))
                    .frame(width: 14, height: 8)
            }
            if burst > 0 {
                ForEach(0..<burst, id: \.self) { _ in
                    RoundedRectangle(cornerRadius: 3, style: .continuous)
                        .strokeBorder(Color(red: 0.16, green: 0.67, blue: 0.44), style: StrokeStyle(lineWidth: 1, dash: [2, 1.5]))
                        .frame(width: 12, height: 8)
                }
            }
        }
    }
}

/// Clean empty state card with SF Symbol medallion and optional CTA.
struct EmptyStateCard<ActionView: View>: View {
    let icon: String
    let title: String
    let message: String
    @ViewBuilder let action: () -> ActionView

    init(
        icon: String,
        title: String,
        message: String,
        @ViewBuilder action: @escaping () -> ActionView
    ) {
        self.icon = icon
        self.title = title
        self.message = message
        self.action = action
    }

    var body: some View {
        SurfaceCard(padding: 20) {
            VStack(spacing: 10) {
                Image(systemName: icon)
                    .accessibilityHidden(true)
                    .font(.system(size: 24, weight: .medium))
                    .foregroundStyle(.secondary)
                    .frame(width: 44, height: 44)
                    .background(ChanceryTheme.subtleFill)
                    .clipShape(RoundedRectangle(cornerRadius: 12, style: .continuous))
                Text(title)
                    .font(.subheadline.weight(.semibold))
                    .foregroundStyle(.primary)
                Text(message)
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .multilineTextAlignment(.center)
                    .frame(maxWidth: 360)
                action()
            }
            .frame(maxWidth: .infinity)
        }
    }
}

extension EmptyStateCard where ActionView == EmptyView {
    init(icon: String, title: String, message: String) {
        self.init(icon: icon, title: title, message: message) { EmptyView() }
    }
}

/// Copies a string to the macOS pasteboard.
func copyToPasteboard(_ text: String) {
    NSPasteboard.general.clearContents()
    NSPasteboard.general.setString(text, forType: .string)
}

/// Renders the crisp bundled Chancery Astrolabe brand icon across both `.app` bundles and `swift run`.
struct AppBrandIcon: View {
    let size: CGFloat

    var body: some View {
        if let nsImage = BrandIconCatalog.image(for: .chancery, isDark: false) {
            Image(nsImage: nsImage)
                .resizable()
                .interpolation(.high)
                .aspectRatio(contentMode: .fit)
                .frame(width: size, height: size)
                .shadow(color: Color.black.opacity(0.18), radius: max(1.5, size * 0.06), x: 0, y: 1)
        } else if Bundle.main.bundlePath.hasSuffix(".app"), let nsImage = NSApp.applicationIconImage {
            Image(nsImage: nsImage)
                .resizable()
                .interpolation(.high)
                .aspectRatio(contentMode: .fit)
                .frame(width: size, height: size)
        } else {
            Image(systemName: "scope")
                .accessibilityHidden(true)
                .font(.system(size: size * 0.5, weight: .semibold))
                .foregroundStyle(Color(red: 0.94, green: 0.83, blue: 0.56))
                .frame(width: size, height: size)
                .background(
                    LinearGradient(
                        colors: [Color(red: 0.14, green: 0.24, blue: 0.46), Color(red: 0.06, green: 0.09, blue: 0.20)],
                        startPoint: .topLeading,
                        endPoint: .bottomTrailing
                    )
                )
                .clipShape(RoundedRectangle(cornerRadius: size * 0.24, style: .continuous))
        }
    }
}

/// Keep each badge at its ideal width, wrapping oversized text within a single row.
struct WrappingLayout: Layout {
    let spacing: CGFloat

    private func rows(width: CGFloat?, subviews: Subviews) -> (size: CGSize, frames: [CGRect]) {
        var frames = [CGRect]()
        var x: CGFloat = 0, y: CGFloat = 0, rowHeight: CGFloat = 0
        for view in subviews {
            var size = view.sizeThatFits(.unspecified)
            if let width, size.width > width {
                size = view.sizeThatFits(.init(width: width, height: nil))
            }
            if let width, x > 0, x + size.width > width {
                y += rowHeight + spacing
                x = 0
                rowHeight = 0
            }
            frames.append(CGRect(origin: CGPoint(x: x, y: y), size: size))
            rowHeight = max(rowHeight, size.height)
            x += size.width + spacing
        }
        let naturalWidth = max(0, x - spacing)
        return (CGSize(width: width.flatMap { $0.isFinite ? $0 : nil } ?? naturalWidth, height: y + rowHeight), frames)
    }

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        rows(width: proposal.width, subviews: subviews).size
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        for (view, frame) in zip(subviews, rows(width: bounds.width, subviews: subviews).frames) {
            view.place(at: CGPoint(x: bounds.minX + frame.minX, y: bounds.minY + frame.minY),
                       proposal: ProposedViewSize(frame.size))
        }
    }
}

/// Retain the text equivalent even when the toolbar uses icon-only labels.
struct SymbolLabel: View {
    let title: String
    let systemImage: String

    init(_ title: String, systemImage: String) {
        self.title = title
        self.systemImage = systemImage
    }

    var body: some View {
        Label {
            Text(title)
        } icon: {
            Image(systemName: systemImage)
                .accessibilityHidden(true)
        }
        .accessibilityLabel(title)
    }
}
