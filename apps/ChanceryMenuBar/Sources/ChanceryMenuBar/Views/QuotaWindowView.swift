import SwiftUI
import ChanceryControlCore

extension QuotaSeverity {
    var tint: Color {
        switch self {
        case .critical: .red
        case .warning: .orange
        case .normal: .secondary
        }
    }
}

struct QuotaGroupBadge: View {
    let group: QuotaGroup
    let now: Date

    var body: some View {
        let severity = group.severity(now: now)
        let label = ChanceryTheme.quotaGroupStateLabel(group.state)
        switch severity {
        case .critical:
            StatusPill(["blocked", "ordinary_blocked", "exhausted"].contains(group.state) ? label : "告急", tint: .red)
        case .warning:
            StatusPill("偏紧", tint: .orange)
        case .normal:
            StatusPill(label, tint: .secondary)
        }
    }
}

/// Shared by the popover, overview, inspector and detailed quota cards.
struct QuotaWindowView: View {
    let window: QuotaWindow
    let now: Date

    private var needsSecondPrecisionReset: Bool {
        guard let reset = window.resetsAt.flatMap(CountdownFormatter.parseISO8601) else {
            return false
        }
        let remaining = reset.timeIntervalSince(now)
        return remaining > 0 && remaining < 3_600
    }

    var body: some View {
        let reset = CountdownFormatter.resetDisplay(for: window, now: now)
        let severity = window.severity(now: now)
        VStack(alignment: .leading, spacing: 3) {
            HStack(spacing: 5) {
                balance(reset.showsUnknownBalance, severity: severity)
                    .lineLimit(1)
                    .minimumScaleFactor(0.88)
                Spacer(minLength: 4)
                if needsSecondPrecisionReset {
                    TimelineView(.periodic(from: .now, by: 1)) { context in
                        let liveReset = CountdownFormatter.resetDisplay(for: window, now: context.date)
                        timing(liveReset.text, severity: window.severity(now: context.date), referenceNow: context.date)
                    }
                    .lineLimit(1)
                    .minimumScaleFactor(0.88)
                } else {
                    timing(reset.text, severity: severity, referenceNow: now)
                        .lineLimit(1)
                        .minimumScaleFactor(0.88)
                }
            }
            if let pct = window.remainingPercent {
                SleekGaugeBar(value: pct / 100, tint: severity.tint, height: severity == .normal ? 3 : 5)
            }
        }
        .font(.caption2.monospacedDigit())
    }

    private func balance(_ showsUnknown: Bool, severity: QuotaSeverity) -> some View {
        HStack(spacing: 4) {
            Text(window.friendlySlotLabel + (window.isRollingWindow ? " 滚动" : ""))
            if let pct = window.remainingPercent {
                Text(String(format: "剩余 %.1f%%", pct))
                    .foregroundStyle(severity == .normal ? Color.primary : severity.tint)
            } else if showsUnknown {
                Text("余量未知")
            }
        }
        .fontWeight(.semibold)
    }

    private func timing(_ reset: String?, severity: QuotaSeverity, referenceNow: Date) -> some View {
        HStack(spacing: 5) {
            if window.remainingPercent != nil || severity != .normal {
                Text(window.paceLabel(now: referenceNow)).fontWeight(.medium).foregroundStyle(severity.tint)
            }
            if let reset { Text(reset).foregroundStyle(.secondary) }
        }
    }
}

struct QuotaGroupSummary: View {
    let provider: String
    let group: QuotaGroup
    let now: Date
    var stale = false

    var body: some View {
        VStack(alignment: .leading, spacing: 6) {
            WrappingLayout(spacing: 5) {
                HStack(spacing: 5) {
                    QuotaGroupMark(provider: provider, group: group.group, size: 14)
                    let name = ChanceryTheme.providerDisplayName(provider)
                    let shared = group.group == "default" || group.group.lowercased() == provider.lowercased()
                    Text(shared ? name : "\(name) · \(ModelDisplay.label(group.group))")
                        .font(.caption.weight(.medium))
                }
                if stale {
                    StatusPill("数据较旧 · 估算", tint: .orange)
                        .fixedSize(horizontal: true, vertical: false)
                }
                QuotaGroupBadge(group: group, now: now)
                    .fixedSize(horizontal: true, vertical: false)
            }
            ForEach(group.orderedWindows(now: now)) { window in
                QuotaWindowView(window: window, now: now)
            }
        }
    }
}
