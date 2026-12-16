import Foundation

public enum CountdownFormatter {
    public static func parseISO8601(_ text: String) -> Date? {
        let withFractional = ISO8601DateFormatter()
        withFractional.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let date = withFractional.date(from: text) {
            return date
        }
        let standard = ISO8601DateFormatter()
        standard.formatOptions = [.withInternetDateTime]
        return standard.date(from: text)
    }

    /// Computes live remaining seconds against `now`, falling back to server-provided count if parsing fails.
    public static func remainingSeconds(for rule: TemporaryRule, now: Date) -> Int {
        guard rule.status == "active" else { return 0 }
        guard let expiry = parseISO8601(rule.expiresAt) else {
            return max(0, rule.remainingSeconds)
        }
        return max(0, Int(ceil(expiry.timeIntervalSince(now))))
    }

    /// Fraction of remaining duration in `0...1` for visual rule decay bars.
    public static func remainingFraction(for rule: TemporaryRule, now: Date) -> Double? {
        guard rule.status == "active",
              let created = parseISO8601(rule.createdAt),
              let expiry = parseISO8601(rule.expiresAt) else {
            return nil
        }
        let total = expiry.timeIntervalSince(created)
        guard total > 0 else { return 0 }
        let rem = expiry.timeIntervalSince(now)
        return min(max(rem / total, 0), 1)
    }

    public static func format(seconds: Int) -> String {
        if seconds <= 0 { return "已到期" }
        let days = seconds / 86_400
        let hours = (seconds % 86_400) / 3_600
        let minutes = (seconds % 3_600) / 60
        let secs = seconds % 60
        if days > 0 {
            return "\(days)天 \(hours)小时"
        }
        if hours > 0 {
            return String(format: "%d小时 %02d分", hours, minutes)
        }
        if minutes > 0 {
            return String(format: "%d分 %02d秒", minutes, secs)
        }
        return "\(secs)秒"
    }

    public static func formatCompact(seconds: Int) -> String {
        if seconds <= 0 { return "已到期" }
        let days = seconds / 86_400
        let hours = (seconds % 86_400) / 3_600
        let minutes = (seconds % 3_600) / 60
        let secs = seconds % 60
        if days > 0 { return "\(days)d \(hours)h" }
        if hours > 0 { return String(format: "%dh %02dm", hours, minutes) }
        if minutes > 0 { return String(format: "%dm %02ds", minutes, secs) }
        return "\(secs)s"
    }

    public static func formatResetCountdown(for window: QuotaWindow, now: Date) -> String? {
        resetDisplay(for: window, now: now).text
    }

    public static func resetDisplay(for window: QuotaWindow, now: Date) -> (text: String?, showsUnknownBalance: Bool) {
        if window.remainingPercent != nil {
            return (formatResetCountdown(isoString: window.resetsAt, now: now), false)
        }
        if window.isRollingWindow { return ("滚动窗待探测", false) }
        guard let reset = window.resetsAt.flatMap(parseISO8601), reset > now else {
            return ("待探测", false)
        }
        return (countdown(until: reset, now: now), true)
    }

    public static func formatResetCountdown(isoString: String?, now: Date) -> String? {
        guard let isoString, let resetDate = parseISO8601(isoString) else { return nil }
        return countdown(until: resetDate, now: now)
    }

    private static func countdown(until resetDate: Date, now: Date) -> String {
        let diff = Int(ceil(resetDate.timeIntervalSince(now)))
        if diff <= 0 { return "即将重置" }
        if diff >= 86_400 { return "\(diff / 86_400)天\(diff % 86_400 / 3600)小时后重置" }
        return "\(formatCompact(seconds: diff))后重置"
    }

    public static func formatShortLocalTime(_ isoString: String, now: Date = Date(), calendar: Calendar = .current) -> String {
        guard let date = parseISO8601(isoString) else { return isoString }
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "zh_CN")
        formatter.calendar = calendar
        formatter.timeZone = calendar.timeZone
        if !calendar.isDate(date, equalTo: now, toGranularity: .year) {
            formatter.dateFormat = "yyyy-MM-dd HH:mm"
            return formatter.string(from: date)
        }
        if calendar.isDate(date, inSameDayAs: now) {
            formatter.dateFormat = "HH:mm"
            return "今天 \(formatter.string(from: date))"
        }
        if let tomorrow = calendar.date(byAdding: .day, value: 1, to: now),
           calendar.isDate(date, inSameDayAs: tomorrow) {
            formatter.dateFormat = "HH:mm"
            return "明天 \(formatter.string(from: date))"
        }
        formatter.dateFormat = "MM/dd HH:mm"
        return formatter.string(from: date)
    }

    public static func formatRelativeUpdated(_ date: Date?, now: Date) -> String {
        guard let date else { return "未同步" }
        let diff = max(0, Int(now.timeIntervalSince(date)))
        if diff < 5 { return "刚刚更新" }
        if diff < 60 { return "\(diff) 秒前" }
        let mins = diff / 60
        if mins < 60 { return "\(mins) 分钟前" }
        let hours = mins / 60
        return "\(hours) 小时前"
    }

    public static func formatElapsed(seconds: Int) -> String {
        if seconds < 60 { return "\(seconds)s" }
        let mins = seconds / 60
        let secs = seconds % 60
        if mins < 60 { return String(format: "%dm %02ds", mins, secs) }
        let hours = mins / 60
        let remMins = mins % 60
        return String(format: "%dh %02dm", hours, remMins)
    }

    public static func formatTokenCount(_ count: Int) -> String {
        if count >= 1_000_000 {
            return String(format: "%.2fM", Double(count) / 1_000_000.0)
        }
        if count >= 1_000 {
            return String(format: "%.1fK", Double(count) / 1_000.0)
        }
        return "\(count)"
    }
}
