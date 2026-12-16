import Foundation

public enum QuotaSeverity: Int, Comparable, Sendable {
    case normal, warning, critical

    public static func < (lhs: Self, rhs: Self) -> Bool { lhs.rawValue < rhs.rawValue }
}

public extension QuotaWindow {
    // Stale Mode B samples retain the last balance but can omit elapsed_percent and pace_state.
    // Rolling/unscheduled windows never have a fixed start and must not fabricate elapsed progress.
    func elapsed(now: Date) -> Double? {
        if resetState == "rolling" || resetState == "not_started" { return nil }
        if let elapsedPercent { return elapsedPercent }
        guard resetState == nil || resetState == "scheduled",
              let minutes = durationMinutes, minutes > 0,
              let reset = resetsAt.flatMap(CountdownFormatter.parseISO8601) else { return nil }
        let seconds = reset.timeIntervalSince(now)
        let duration = Double(minutes) * 60
        guard seconds > 0, seconds <= duration else { return nil }
        return 100 * (1 - seconds / duration)
    }

    private func ahead(now: Date) -> Bool {
        if paceState == "ahead" || paceState == "fast" { return true }
        guard let used = usedPercent ?? remainingPercent.map({ 100 - $0 }),
              let elapsed = elapsed(now: now) else { return false }
        // Same five percentage point tolerance as quota_signals.py.
        return used - elapsed > 5
    }

    func severity(now: Date) -> QuotaSeverity {
        if paceState == "critical" || exhaustsBeforeReset == true || (remainingPercent ?? 100) <= 15 {
            return .critical
        }
        return (remainingPercent ?? 100) <= 35 || ahead(now: now) ? .warning : .normal
    }

    func paceLabel(now: Date) -> String {
        if remainingPercent == 0 { return "已耗尽" }
        if severity(now: now) == .critical { return "临近耗尽" }
        if ahead(now: now) { return "消耗偏快" }
        if severity(now: now) == .warning { return "余量偏紧" }
        if resetState == "rolling" { return "滚动窗口" }
        if ["on_pace", "under_pace", "behind"].contains(paceState)
            || (remainingPercent != nil && elapsed(now: now) != nil) { return "正常节奏" }
        return "节奏待测"
    }

    func higherPressure(than other: Self, now: Date) -> Bool {
        let lhs = severity(now: now), rhs = other.severity(now: now)
        if lhs != rhs { return lhs > rhs }
        if remainingPercent != other.remainingPercent {
            return (remainingPercent ?? 101) < (other.remainingPercent ?? 101)
        }
        return (durationMinutes ?? (slot == "7d" ? 10080 : 0))
            > (other.durationMinutes ?? (other.slot == "7d" ? 10080 : 0))
    }
}

public extension QuotaGroup {
    func orderedWindows(now: Date) -> [QuotaWindow] {
        windows.sorted { $0.higherPressure(than: $1, now: now) }
    }

    func severity(now: Date) -> QuotaSeverity {
        if ["critical", "exhausted", "blocked", "ordinary_blocked"].contains(state)
            || advisory == "native_block" || advisory == "critical" { return .critical }
        let baseline: QuotaSeverity = state == "low_remaining" || state == "caution" || advisory == "ahead"
            ? .warning : .normal
        return windows.reduce(baseline) { max($0, $1.severity(now: now)) }
    }
}

public extension NativeQuotaProvider {
    func severity(now: Date) -> QuotaSeverity {
        if ordinaryUsageAllowed == false || spendControlReached == true || advice == "critical" || advice == "native_block" {
            return .critical
        }
        return groups.reduce(advice == "ahead" ? .warning : .normal) { max($0, $1.severity(now: now)) }
    }

    func orderedGroups(now: Date) -> [QuotaGroup] {
        groups.sorted { $0.severity(now: now) > $1.severity(now: now) }
    }
}
