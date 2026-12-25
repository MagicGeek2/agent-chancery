import Foundation
import os

public enum CountdownFormatter {
    private struct FallbackFormatters: @unchecked Sendable {
        let withFractional: ISO8601DateFormatter
        let standard: ISO8601DateFormatter

        init() {
            let f1 = ISO8601DateFormatter()
            f1.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
            self.withFractional = f1
            let f2 = ISO8601DateFormatter()
            f2.formatOptions = [.withInternetDateTime]
            self.standard = f2
        }
    }

    private static let fallbackLock = OSAllocatedUnfairLock(initialState: FallbackFormatters())

    /// Zero-allocation fast RFC3339 / ISO-8601 parser (`YYYY-MM-DDTHH:MM:SS[.frac](Z|±HH:MM)`),
    /// falling back to a single cached `ISO8601DateFormatter` for exotic variants.
    public static func parseISO8601(_ text: String) -> Date? {
        if let fast = fastParseRFC3339(text) {
            return fast
        }
        return fallbackLock.withLock { state in
            state.withFractional.date(from: text) ?? state.standard.date(from: text)
        }
    }

    /// Zero-allocation UTC ISO-8601 timestamp formatter (`YYYY-MM-DDTHH:MM:SSZ`).
    public static func formatISO8601(_ date: Date) -> String {
        let totalSeconds = Int64(floor(date.timeIntervalSince1970))
        let days = totalSeconds >= 0 ? totalSeconds / 86_400 : (totalSeconds - 86_399) / 86_400
        let secOfDay = Int(totalSeconds - days * 86_400)
        let hour = secOfDay / 3_600
        let minute = (secOfDay % 3_600) / 60
        let second = secOfDay % 60
        let (year, month, day) = civilFromDays(days)
        return String(
            format: "%04lld-%02d-%02dT%02d:%02d:%02dZ",
            year, month, day, hour, minute, second
        )
    }

    private static func fastParseRFC3339(_ text: String) -> Date? {
        if let result = text.utf8.withContiguousStorageIfAvailable({ parseRFC3339Buffer($0) }) {
            return result
        }
        var copy = text
        copy.makeContiguousUTF8()
        return copy.utf8.withContiguousStorageIfAvailable { parseRFC3339Buffer($0) } ?? nil
    }

    private static func parseRFC3339Buffer(_ bytes: UnsafeBufferPointer<UInt8>) -> Date? {
        let count = bytes.count
        // Minimum valid form: "YYYY-MM-DDTHH:MM:SSZ" (20 bytes).
        guard count >= 20,
              bytes[4] == 45, bytes[7] == 45, // '-'
              (bytes[10] == 84 || bytes[10] == 116 || bytes[10] == 32), // 'T', 't', ' '
              bytes[13] == 58, bytes[16] == 58 else { // ':'
            return nil
        }
        guard let year = parseDigits(bytes, start: 0, length: 4),
              let month = parseDigits(bytes, start: 5, length: 2),
              let day = parseDigits(bytes, start: 8, length: 2),
              let hour = parseDigits(bytes, start: 11, length: 2),
              let minute = parseDigits(bytes, start: 14, length: 2),
              let second = parseDigits(bytes, start: 17, length: 2),
              month >= 1, month <= 12,
              day >= 1, day <= daysInMonth(year: year, month: month),
              hour <= 23, minute <= 59, second <= 60 else {
            return nil
        }
        var idx = 19
        var fractional: Double = 0
        if idx < count && bytes[idx] == 46 { // '.'
            idx += 1
            let fracStart = idx
            var fracNumerator: Int64 = 0
            var fracDenominator: Double = 1.0
            var fracDigits = 0
            while idx < count, bytes[idx] >= 48, bytes[idx] <= 57 {
                if fracDigits < 9 {
                    fracNumerator = fracNumerator * 10 + Int64(bytes[idx] - 48)
                    fracDenominator *= 10.0
                    fracDigits += 1
                }
                idx += 1
            }
            if idx == fracStart { return nil }
            fractional = Double(fracNumerator) / fracDenominator
        }
        guard idx < count else { return nil }
        var tzOffsetSeconds = 0
        let tzByte = bytes[idx]
        if tzByte == 90 || tzByte == 122 { // 'Z' or 'z'
            idx += 1
        } else if tzByte == 43 || tzByte == 45 { // '+' or '-'
            let sign = tzByte == 43 ? 1 : -1
            idx += 1
            guard idx + 2 <= count, let tzHour = parseDigits(bytes, start: idx, length: 2), tzHour <= 23 else {
                return nil
            }
            idx += 2
            var tzMin = 0
            if idx < count {
                if bytes[idx] == 58 { idx += 1 }
                guard idx + 2 <= count, let m = parseDigits(bytes, start: idx, length: 2), m <= 59 else {
                    return nil
                }
                tzMin = m
                idx += 2
            }
            tzOffsetSeconds = sign * (tzHour * 3_600 + tzMin * 60)
        } else {
            return nil
        }
        guard idx == count else { return nil }
        let days = daysFromCivil(year: Int64(year), month: Int64(month), day: Int64(day))
        let wholeSeconds = days * 86_400 + Int64(hour * 3_600 + minute * 60 + second - tzOffsetSeconds)
        return Date(timeIntervalSince1970: Double(wholeSeconds) + fractional)
    }

    @inline(__always)
    private static func parseDigits(_ bytes: UnsafeBufferPointer<UInt8>, start: Int, length: Int) -> Int? {
        var result = 0
        for offset in 0..<length {
            let b = bytes[start + offset]
            guard b >= 48, b <= 57 else { return nil }
            result = result * 10 + Int(b - 48)
        }
        return result
    }

    private static func isLeapYear(_ year: Int) -> Bool {
        (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
    }

    private static func daysInMonth(year: Int, month: Int) -> Int {
        switch month {
        case 1, 3, 5, 7, 8, 10, 12: return 31
        case 4, 6, 9, 11: return 30
        case 2: return isLeapYear(year) ? 29 : 28
        default: return 0
        }
    }

    /// Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
    private static func daysFromCivil(year: Int64, month: Int64, day: Int64) -> Int64 {
        let y = year - (month <= 2 ? 1 : 0)
        let era = (y >= 0 ? y : y - 399) / 400
        let yoe = y - era * 400
        let doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
        return era * 146_097 + doe - 719_468
    }

    /// Howard Hinnant's days-to-civil algorithm (inverse of `daysFromCivil`).
    private static func civilFromDays(_ zInput: Int64) -> (Int64, Int, Int) {
        let z = zInput + 719_468
        let era = (z >= 0 ? z : z - 146_096) / 146_097
        let doe = z - era * 146_097
        let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365
        let y = yoe + era * 400
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100)
        let mp = (5 * doy + 2) / 153
        let d = doy - (153 * mp + 2) / 5 + 1
        let m = mp + (mp < 10 ? 3 : -9)
        return (y + (m <= 2 ? 1 : 0), Int(m), Int(d))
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
        let comps = calendar.dateComponents([.year, .month, .day, .hour, .minute], from: date)
        guard let year = comps.year, let month = comps.month, let day = comps.day,
              let hour = comps.hour, let minute = comps.minute else {
            return isoString
        }
        let nowYear = calendar.component(.year, from: now)
        if year != nowYear {
            return String(format: "%04d-%02d-%02d %02d:%02d", year, month, day, hour, minute)
        }
        if calendar.isDate(date, inSameDayAs: now) {
            return String(format: "今天 %02d:%02d", hour, minute)
        }
        if let tomorrow = calendar.date(byAdding: .day, value: 1, to: now),
           calendar.isDate(date, inSameDayAs: tomorrow) {
            return String(format: "明天 %02d:%02d", hour, minute)
        }
        return String(format: "%02d/%02d %02d:%02d", month, day, hour, minute)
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
