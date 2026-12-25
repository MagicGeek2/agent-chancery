import Foundation
import os

/// Display currency preference for local MenuBar presentation (default CNY, switchable locally without CLI I/O).
public enum DisplayCurrency: String, Codable, Sendable, Equatable, CaseIterable, Identifiable {
    case cny = "CNY"
    case usd = "USD"

    public var id: String { rawValue }

    public var symbol: String {
        switch self {
        case .cny: return "¥"
        case .usd: return "$"
        }
    }

    public var shortLabel: String {
        switch self {
        case .cny: return "人民币 ¥"
        case .usd: return "美元 $"
        }
    }

    public static func parse(_ raw: String?) -> DisplayCurrency? {
        guard let normalized = raw?.trimmingCharacters(in: .whitespacesAndNewlines).uppercased() else { return nil }
        return DisplayCurrency(rawValue: normalized)
    }
}

/// Exact additive monetary display value emitted or derived from control-plane/1 pricing fields.
public struct MoneyDisplay: Codable, Sendable, Equatable {
    public let currency: String
    public let amount: String?
    public let basis: String?
    public let fxRate: String?

    enum CodingKeys: String, CodingKey {
        case currency
        case amount
        case basis
        case fxRate = "fx_rate"
    }

    public init(currency: String, amount: String? = nil, basis: String? = nil, fxRate: String? = nil) {
        self.currency = currency
        self.amount = amount
        self.basis = basis
        self.fxRate = fxRate
    }
}

/// Exact Decimal-based local currency conversion and display formatting (zero CLI/provider I/O on currency toggle).
public enum MoneyFormatter {
    private static let posixLocale = Locale(identifier: "en_US_POSIX")
    private static let smallThreshold = Decimal(string: "0.01", locale: Locale(identifier: "en_US_POSIX"))!

    private struct CachedNumberFormatters: @unchecked Sendable {
        let twoPlaces: NumberFormatter
        let fourPlaces: NumberFormatter

        init() {
            let f2 = NumberFormatter()
            f2.locale = Locale(identifier: "en_US_POSIX")
            f2.numberStyle = .decimal
            f2.usesGroupingSeparator = false
            f2.minimumFractionDigits = 2
            f2.maximumFractionDigits = 2
            self.twoPlaces = f2

            let f4 = NumberFormatter()
            f4.locale = Locale(identifier: "en_US_POSIX")
            f4.numberStyle = .decimal
            f4.usesGroupingSeparator = false
            f4.minimumFractionDigits = 4
            f4.maximumFractionDigits = 4
            self.fourPlaces = f4
        }
    }

    private static let formatterLock = OSAllocatedUnfairLock(initialState: CachedNumberFormatters())

    public static func decimal(_ raw: String?) -> Decimal? {
        guard let text = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !text.isEmpty else { return nil }
        guard let value = Decimal(string: text, locale: posixLocale), !value.isNaN else {
            return nil
        }
        return value
    }

    public static func validFXRate(_ raw: String?) -> Decimal? {
        guard let rate = decimal(raw), rate > 0 else { return nil }
        return rate
    }

    public static func firstValidFXRate(_ candidates: String?...) -> String? {
        for candidate in candidates {
            if let candidate, validFXRate(candidate) != nil {
                return candidate
            }
        }
        return nil
    }

    public static func convertUSD(_ usdRaw: String?, to currency: DisplayCurrency, fxRate: String?) -> (currency: DisplayCurrency, value: Decimal)? {
        guard let usd = decimal(usdRaw) else { return nil }
        if currency == .usd {
            return (.usd, usd)
        }
        if let rate = validFXRate(fxRate) {
            return (.cny, usd * rate)
        }
        // Without a valid FX rate, degrade honestly to USD instead of inventing a rate.
        return (.usd, usd)
    }

    public static func format(
        usdRaw: String?,
        currency: DisplayCurrency,
        fxRate: String?,
        serverDisplay: String? = nil,
        serverCurrency: String? = nil
    ) -> String {
        if let serverDisplay, let serverCur = DisplayCurrency.parse(serverCurrency), serverCur == currency,
           let parsed = decimal(serverDisplay) {
            return "\(currency.symbol)\(formatNumber(parsed))"
        }
        guard let converted = convertUSD(usdRaw, to: currency, fxRate: fxRate) else {
            return "-"
        }
        return "\(converted.currency.symbol)\(formatNumber(converted.value))"
    }

    public static func formatAmount(
        amountRaw: String?,
        sourceCurrency: String?,
        targetCurrency: DisplayCurrency,
        fxRate: String?,
        serverDisplay: String? = nil,
        serverDisplayCurrency: String? = nil
    ) -> String {
        if let serverDisplay, let serverCur = DisplayCurrency.parse(serverDisplayCurrency), serverCur == targetCurrency,
           let parsed = decimal(serverDisplay) {
            return "\(targetCurrency.symbol)\(formatNumber(parsed))"
        }
        guard let amount = decimal(amountRaw) else { return "-" }
        let trimmedSource = sourceCurrency?.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        let src: DisplayCurrency
        if let trimmedSource, !trimmedSource.isEmpty {
            guard let parsed = DisplayCurrency.parse(trimmedSource) else {
                // Unknown currency code (e.g. EUR): never misinterpret as USD.
                return "\(trimmedSource) \(formatNumber(amount))"
            }
            src = parsed
        } else {
            src = .usd
        }
        if src == targetCurrency {
            return "\(targetCurrency.symbol)\(formatNumber(amount))"
        }
        guard let rate = validFXRate(fxRate) else {
            return "\(src.symbol)\(formatNumber(amount))"
        }
        let converted = src == .usd ? amount * rate : amount / rate
        return "\(targetCurrency.symbol)\(formatNumber(converted))"
    }

    public static func formatNumber(_ value: Decimal) -> String {
        let magnitude = value < 0 ? -value : value
        let places = (magnitude > 0 && magnitude < smallThreshold) ? 4 : 2
        var input = value
        var rounded = Decimal()
        NSDecimalRound(&rounded, &input, places, .plain)
        let finalRounded = rounded
        let number = NSDecimalNumber(decimal: finalRounded)
        return formatterLock.withLock { state in
            let formatter = places == 4 ? state.fourPlaces : state.twoPlaces
            return formatter.string(from: number) ?? "\(finalRounded)"
        }
    }

    public static func hasDistinctMultiplier(baseUsd: String?, adjustedUsd: String?) -> Bool {
        guard let base = decimal(baseUsd), let adjusted = decimal(adjustedUsd) else { return false }
        return base != adjusted
    }
}

public struct FXMetadata: Codable, Sendable, Equatable {
    public let usdToCny: String
    public let asOf: String?
    public let source: String?

    enum CodingKeys: String, CodingKey {
        case usdToCny = "usd_to_cny"
        case asOf = "as_of"
        case source
    }

    public init(usdToCny: String, asOf: String? = nil, source: String? = nil) {
        self.usdToCny = usdToCny
        self.asOf = asOf
        self.source = source
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        usdToCny = try c.decode(String.self, forKey: .usdToCny)
        asOf = try? c.decodeIfPresent(String.self, forKey: .asOf)
        source = try? c.decodeIfPresent(String.self, forKey: .source)
    }
}

public struct ModelMultiplierSummary: Codable, Sendable, Equatable {
    public let multiplier: String?

    public init(multiplier: String? = nil) {
        self.multiplier = multiplier
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        multiplier = try? c.decodeIfPresent(String.self, forKey: .multiplier)
    }
}

public struct ProviderPricingSummary: Codable, Sendable, Equatable {
    public let multiplier: String?
    public let multiplierSource: String?
    public let models: [String: ModelMultiplierSummary]

    enum CodingKeys: String, CodingKey {
        case multiplier
        case multiplierSource = "multiplier_source"
        case models
    }

    public init(
        multiplier: String? = nil,
        multiplierSource: String? = nil,
        models: [String: ModelMultiplierSummary] = [:]
    ) {
        self.multiplier = multiplier
        self.multiplierSource = multiplierSource
        self.models = models
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        multiplier = try? c.decodeIfPresent(String.self, forKey: .multiplier)
        multiplierSource = try? c.decodeIfPresent(String.self, forKey: .multiplierSource)
        models = (try? c.decodeIfPresent([String: ModelMultiplierSummary].self, forKey: .models)) ?? [:]
    }
}

public struct PricingSummary: Codable, Sendable, Equatable {
    public let displayCurrency: String
    public let multiplier: String?
    public let multiplierSource: String?
    public let fx: FXMetadata?
    public let providers: [String: ProviderPricingSummary]
    public let policyRevision: String?

    enum CodingKeys: String, CodingKey {
        case displayCurrency = "display_currency"
        case multiplier
        case multiplierSource = "multiplier_source"
        case fx
        case providers
        case policyRevision = "policy_revision"
    }

    public init(
        displayCurrency: String = "CNY",
        multiplier: String? = nil,
        multiplierSource: String? = nil,
        fx: FXMetadata? = nil,
        providers: [String: ProviderPricingSummary] = [:],
        policyRevision: String? = nil
    ) {
        self.displayCurrency = displayCurrency
        self.multiplier = multiplier
        self.multiplierSource = multiplierSource
        self.fx = fx
        self.providers = providers
        self.policyRevision = policyRevision
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        displayCurrency = (try? c.decodeIfPresent(String.self, forKey: .displayCurrency)) ?? "CNY"
        multiplier = try? c.decodeIfPresent(String.self, forKey: .multiplier)
        multiplierSource = try? c.decodeIfPresent(String.self, forKey: .multiplierSource)
        fx = try? c.decodeIfPresent(FXMetadata.self, forKey: .fx)
        providers = (try? c.decodeIfPresent([String: ProviderPricingSummary].self, forKey: .providers)) ?? [:]
        policyRevision = try? c.decodeIfPresent(String.self, forKey: .policyRevision)
    }

    public func effectiveMultiplier(for provider: String) -> String? {
        providers[provider]?.multiplier ?? multiplier
    }
}

/// Low-quota / pause alert emitted by Wave 3C (`quota_alerts` & `lead_quota_alert`).
public struct QuotaAlert: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let quotaGroup: String?
    public let level: String
    public let action: String?
    public let window: String?
    public let left: Double?
    public let reason: String?
    public let coverage: String?
    public let observedAt: String?
    public let routeId: String?
    public let accountScope: String?
    public let bindingGeneration: Int?
    public let installEpoch: Int?
    public let eventId: String?

    public var id: String {
        if window == "account" {
            return "\(provider):account:\(level)"
        }
        return "\(provider):\(quotaGroup ?? "default"):\(window ?? "none"):\(level)"
    }

    public var dedupKey: String {
        if window == "account" {
            return "\(provider):account"
        }
        return "\(provider):\(quotaGroup ?? "default"):\(window ?? "none")"
    }

    public var attentionID: String {
        if window == "account" {
            return "quota-alert-\(provider)-account"
        }
        return "quota-alert-\(provider)-\(quotaGroup ?? "default")-\(window ?? "none")"
    }

    public var nonDefaultQuotaGroup: String? {
        guard let group = quotaGroup, !group.isEmpty,
              group != "default",
              group.caseInsensitiveCompare(provider) != .orderedSame else { return nil }
        return group
    }

    public var isPause: Bool { level == "pause" }
    public var isWarn: Bool { level == "warn" }
    public var isActionable: Bool { isPause || isWarn }

    public var friendlyWindowLabel: String {
        switch window {
        case "5h": return "5 小时"
        case "7d": return "7 天"
        case "account": return "账号级"
        case let other?: return other
        case nil: return "窗口"
        }
    }

    public var friendlyLevelLabel: String {
        switch level {
        case "pause": return "触及暂停线"
        case "warn": return "低额度预警"
        case "ok": return "正常"
        case "unknown": return "待核实"
        default: return level
        }
    }

    public var friendlyActionLabel: String {
        switch action {
        case "save_checkpoint_and_pause": return "立即保存现场并暂停派发"
        case "prepare_checkpoint": return "准备保存检查点并收紧派发"
        case "refresh_quota": return "建议刷新实时额度"
        case "none": return "可继续正常运行"
        case let other?: return other
        case nil: return isPause ? "请保存现场并暂停" : "关注额度变化"
        }
    }

    public var friendlyReasonLabel: String? {
        switch reason {
        case "ordinary_usage_blocked": return "常规用量已被原生平台限制"
        case "spend_control_reached": return "已触发原生消费上限"
        case "quota_unobserved": return "尚未取得新鲜观测"
        case "missing_window": return "部分额度窗口缺失"
        case "disabled": return "已关闭额度预警"
        case "native_quota_unavailable": return "无原生订阅额度"
        case "unknown_scope": return "作用域未确认"
        case "ambiguous_binding": return "订阅绑定存在歧义"
        case "plan_conflict": return "订阅套餐声明与实测冲突"
        case "multiple_pool_owners": return "多个订阅声明指向同一额度池"
        case let other?: return other
        case nil: return nil
        }
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case quotaGroup = "quota_group"
        case level
        case action
        case window
        case triggerWindow = "trigger_window"
        case left
        case remainingPercent = "remaining_percent"
        case reason
        case coverage
        case observedAt = "observed_at"
        case routeId = "route_id"
        case accountScope = "account_scope"
        case bindingGeneration = "binding_generation"
        case installEpoch = "install_epoch"
        case eventId = "event_id"
    }

    public init(
        provider: String,
        quotaGroup: String? = nil,
        level: String,
        action: String? = nil,
        window: String? = nil,
        left: Double? = nil,
        reason: String? = nil,
        coverage: String? = nil,
        observedAt: String? = nil,
        routeId: String? = nil,
        accountScope: String? = nil,
        bindingGeneration: Int? = nil,
        installEpoch: Int? = nil,
        eventId: String? = nil
    ) {
        self.provider = provider
        self.quotaGroup = quotaGroup
        self.level = level
        self.action = action
        self.window = window
        self.left = left
        self.reason = reason
        self.coverage = coverage
        self.observedAt = observedAt
        self.routeId = routeId
        self.accountScope = accountScope
        self.bindingGeneration = bindingGeneration
        self.installEpoch = installEpoch
        self.eventId = eventId
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? "unknown"
        quotaGroup = try? c.decodeIfPresent(String.self, forKey: .quotaGroup)
        level = (try? c.decode(String.self, forKey: .level)) ?? "unknown"
        action = try? c.decodeIfPresent(String.self, forKey: .action)
        window = (try? c.decodeIfPresent(String.self, forKey: .window))
            ?? (try? c.decodeIfPresent(String.self, forKey: .triggerWindow))
        left = (try? c.decodeIfPresent(Double.self, forKey: .left))
            ?? (try? c.decodeIfPresent(Double.self, forKey: .remainingPercent))
        reason = try? c.decodeIfPresent(String.self, forKey: .reason)
        coverage = try? c.decodeIfPresent(String.self, forKey: .coverage)
        observedAt = try? c.decodeIfPresent(String.self, forKey: .observedAt)
        routeId = try? c.decodeIfPresent(String.self, forKey: .routeId)
        accountScope = try? c.decodeIfPresent(String.self, forKey: .accountScope)
        bindingGeneration = try? c.decodeIfPresent(Int.self, forKey: .bindingGeneration)
        installEpoch = try? c.decodeIfPresent(Int.self, forKey: .installEpoch)
        eventId = try? c.decodeIfPresent(String.self, forKey: .eventId)
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(provider, forKey: .provider)
        try c.encodeIfPresent(quotaGroup, forKey: .quotaGroup)
        try c.encode(level, forKey: .level)
        try c.encodeIfPresent(action, forKey: .action)
        try c.encodeIfPresent(window, forKey: .window)
        try c.encodeIfPresent(left, forKey: .left)
        try c.encodeIfPresent(reason, forKey: .reason)
        try c.encodeIfPresent(coverage, forKey: .coverage)
        try c.encodeIfPresent(observedAt, forKey: .observedAt)
        try c.encodeIfPresent(routeId, forKey: .routeId)
        try c.encodeIfPresent(accountScope, forKey: .accountScope)
        try c.encodeIfPresent(bindingGeneration, forKey: .bindingGeneration)
        try c.encodeIfPresent(installEpoch, forKey: .installEpoch)
        try c.encodeIfPresent(eventId, forKey: .eventId)
    }
}

public struct MonthlyFeeSummary: Codable, Sendable, Equatable {
    public let amount: String?
    public let currency: String?
    public let displayAmount: String?
    public let displayCurrency: String?
    public let displayBasis: String?
    public let fxRate: String?
    public let fx: FXMetadata?

    enum CodingKeys: String, CodingKey {
        case amount
        case currency
        case displayAmount = "display_amount"
        case displayCurrency = "display_currency"
        case displayBasis = "display_basis"
        case fxRate = "fx_rate"
        case fx
    }

    public init(
        amount: String? = nil,
        currency: String? = nil,
        displayAmount: String? = nil,
        displayCurrency: String? = nil,
        displayBasis: String? = nil,
        fxRate: String? = nil,
        fx: FXMetadata? = nil
    ) {
        self.amount = amount
        self.currency = currency
        self.displayAmount = displayAmount
        self.displayCurrency = displayCurrency
        self.displayBasis = displayBasis
        self.fxRate = fxRate
        self.fx = fx
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        amount = try? c.decodeIfPresent(String.self, forKey: .amount)
        currency = try? c.decodeIfPresent(String.self, forKey: .currency)
        displayAmount = try? c.decodeIfPresent(String.self, forKey: .displayAmount)
        displayCurrency = try? c.decodeIfPresent(String.self, forKey: .displayCurrency)
        displayBasis = try? c.decodeIfPresent(String.self, forKey: .displayBasis)
        fxRate = try? c.decodeIfPresent(String.self, forKey: .fxRate)
        fx = try? c.decodeIfPresent(FXMetadata.self, forKey: .fx)
    }

    public func formatted(currency targetCurrency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        MoneyFormatter.formatAmount(
            amountRaw: amount,
            sourceCurrency: currency,
            targetCurrency: targetCurrency,
            fxRate: MoneyFormatter.firstValidFXRate(fxRate, fx?.usdToCny, fallbackFXRate),
            serverDisplay: displayAmount,
            serverDisplayCurrency: displayCurrency
        )
    }
}

public struct PlanEvidenceSummary: Codable, Sendable, Equatable {
    public let configured: String?
    public let observed: String?
    public let consistency: String?
    public let lastObservedPlan: String?

    enum CodingKeys: String, CodingKey {
        case configured
        case observed
        case consistency
        case lastObservedPlan = "last_observed_plan"
    }

    public init(
        configured: String? = nil,
        observed: String? = nil,
        consistency: String? = nil,
        lastObservedPlan: String? = nil
    ) {
        self.configured = configured
        self.observed = observed
        self.consistency = consistency
        self.lastObservedPlan = lastObservedPlan
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        configured = try? c.decodeIfPresent(String.self, forKey: .configured)
        observed = try? c.decodeIfPresent(String.self, forKey: .observed)
        consistency = try? c.decodeIfPresent(String.self, forKey: .consistency)
        lastObservedPlan = try? c.decodeIfPresent(String.self, forKey: .lastObservedPlan)
    }

    public var friendlyConsistencyLabel: String {
        switch consistency {
        case "confirmed": return "套餐已核实"
        case "compatible_unconfirmed": return "兼容待核实"
        case "conflict": return "套餐冲突"
        case "unconfirmed", nil: return "未实测"
        case let other?: return other
        }
    }
}

/// Formats canonical subscription tier IDs (`pro_200`, `pro_100`, `ultra_5x`) and monthly fees.
/// Never alters user-provided `display_name` or tag hyphens.
public enum SubscriptionTierDisplay {
    private static let tierWords: [String: String] = [
        "pro": "Pro",
        "plus": "Plus",
        "ultra": "Ultra",
        "max": "Max",
        "team": "Team",
        "business": "Business",
        "enterprise": "Enterprise",
        "free": "Free",
        "allegretto": "Allegretto",
        "moderato": "Moderato",
        "vivace": "Vivace",
    ]

    public static func friendlyPlanLabel(_ raw: String?) -> String? {
        guard let trimmed = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !trimmed.isEmpty else {
            return nil
        }
        let lower = trimmed.lowercased()
        if let exact = tierWords[lower] {
            return exact
        }
        let parts = trimmed.split(separator: "_", omittingEmptySubsequences: true).map(String.init)
        if parts.count >= 2, let first = tierWords[parts[0].lowercased()] {
            return ([first] + parts.dropFirst()).joined(separator: " ")
        }
        return trimmed
    }

    public static func compactMonthlyFeeLabel(amount: String?, currency: String?) -> String? {
        guard let raw = amount?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty,
              let dec = Decimal(string: raw), dec > 0 else {
            return nil
        }
        let sym: String = {
            switch currency?.uppercased() {
            case "USD": return "$"
            case "CNY": return "¥"
            case let other?: return "\(other) "
            case nil: return ""
            }
        }()
        let dbl = NSDecimalNumber(decimal: dec).doubleValue
        let formatted: String
        if abs(dbl - dbl.rounded()) < 0.0001 {
            formatted = String(format: "%.0f", dbl.rounded())
        } else {
            formatted = String(format: "%.2f", dbl)
        }
        return "\(sym)\(formatted)/月"
    }

    /// Full tier + monthly fee summary for menus and cards (e.g. `Pro 200 · $200/月` or `Pro · $200/月`).
    public static func tierAndFeeSummary(plan: String?, monthlyFee: String?, currency: String?) -> String? {
        let planLabel = friendlyPlanLabel(plan)
        let feeLabel = compactMonthlyFeeLabel(amount: monthlyFee, currency: currency)
        switch (planLabel, feeLabel) {
        case let (p?, f?): return "\(p) · \(f)"
        case let (p?, nil): return p
        case let (nil, f?): return f
        case (nil, nil): return nil
        }
    }

    /// Compact header badge next to the active tag pill (distinguishes `Pro 100` vs `Pro 200` concisely).
    public static func compactHeaderBadge(plan: String?, monthlyFee: String?, currency: String?) -> String? {
        let planLabel = friendlyPlanLabel(plan)
        let feeLabel = compactMonthlyFeeLabel(amount: monthlyFee, currency: currency)
        if let planLabel {
            let hasQualifier = planLabel.contains(" ") || planLabel.rangeOfCharacter(from: .decimalDigits) != nil
            if hasQualifier {
                return planLabel
            }
            if let feeLabel {
                return "\(planLabel) · \(feeLabel)"
            }
            return planLabel
        }
        return feeLabel
    }
}

public struct SubscriptionInventoryItem: Codable, Sendable, Equatable, Identifiable {
    public let id: String
    public let provider: String
    public let displayName: String?
    public let billingModel: String?
    public let accountScope: String?
    public let routeId: String?
    public let quotaGroups: [String]
    public let bindingState: String?
    public let plan: PlanEvidenceSummary?
    public let monthlyFee: MonthlyFeeSummary?

    enum CodingKeys: String, CodingKey {
        case id
        case provider
        case displayName = "display_name"
        case billingModel = "billing_model"
        case accountScope = "account_scope"
        case routeId = "route_id"
        case quotaGroups = "quota_groups"
        case bindingState = "binding_state"
        case plan
        case monthlyFee = "monthly_fee"
    }

    public init(
        id: String,
        provider: String,
        displayName: String? = nil,
        billingModel: String? = nil,
        accountScope: String? = nil,
        routeId: String? = nil,
        quotaGroups: [String] = [],
        bindingState: String? = nil,
        plan: PlanEvidenceSummary? = nil,
        monthlyFee: MonthlyFeeSummary? = nil
    ) {
        self.id = id
        self.provider = provider
        self.displayName = displayName
        self.billingModel = billingModel
        self.accountScope = accountScope
        self.routeId = routeId
        self.quotaGroups = quotaGroups
        self.bindingState = bindingState
        self.plan = plan
        self.monthlyFee = monthlyFee
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = (try? c.decode(String.self, forKey: .id)) ?? UUID().uuidString
        provider = (try? c.decode(String.self, forKey: .provider)) ?? "unknown"
        displayName = try? c.decodeIfPresent(String.self, forKey: .displayName)
        billingModel = try? c.decodeIfPresent(String.self, forKey: .billingModel)
        accountScope = try? c.decodeIfPresent(String.self, forKey: .accountScope)
        routeId = try? c.decodeIfPresent(String.self, forKey: .routeId)
        quotaGroups = (try? c.decodeIfPresent([String].self, forKey: .quotaGroups)) ?? []
        bindingState = try? c.decodeIfPresent(String.self, forKey: .bindingState)
        plan = try? c.decodeIfPresent(PlanEvidenceSummary.self, forKey: .plan)
        monthlyFee = try? c.decodeIfPresent(MonthlyFeeSummary.self, forKey: .monthlyFee)
    }

    public var effectiveDisplayName: String {
        if let name = displayName?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty {
            return name
        }
        return id
    }

    public var friendlyBindingLabel: String {
        switch bindingState {
        case "matched": return "已绑定"
        case "conflict": return "绑定冲突"
        case "unbound", nil: return "未绑定"
        case let other?: return other
        }
    }

    public var friendlyBillingLabel: String {
        switch billingModel {
        case "subscription": return "订阅制"
        case "pay_as_you_go", "payg", "api": return "按量付费"
        case let other?: return other
        case nil: return "未知计费"
        }
    }
}

public struct QuotaPoolSummary: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let accountScope: String?
    public let poolAlias: String?
    public let quotaGroup: String
    public let bindingState: String?
    public let bindingGeneration: Int?
    public let observationCount: Int?
    public let observedAt: String?
    public let freshness: String?
    public let diagnostic: String?
    public let subscriptionIds: [String]

    public var id: String {
        "\(provider):\(accountScope ?? "-"):\(quotaGroup):\(bindingGeneration.map(String.init) ?? "-"):\(subscriptionIds.sorted().joined(separator: ","))"
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case accountScope = "account_scope"
        case poolAlias = "pool_alias"
        case quotaGroup = "quota_group"
        case bindingState = "binding_state"
        case bindingGeneration = "binding_generation"
        case observationCount = "observation_count"
        case observedAt = "observed_at"
        case freshness
        case diagnostic
        case subscriptionIds = "subscription_ids"
    }

    public init(
        provider: String,
        accountScope: String? = nil,
        poolAlias: String? = nil,
        quotaGroup: String = "default",
        bindingState: String? = nil,
        bindingGeneration: Int? = nil,
        observationCount: Int? = nil,
        observedAt: String? = nil,
        freshness: String? = nil,
        diagnostic: String? = nil,
        subscriptionIds: [String] = []
    ) {
        self.provider = provider
        self.accountScope = accountScope
        self.poolAlias = poolAlias
        self.quotaGroup = quotaGroup
        self.bindingState = bindingState
        self.bindingGeneration = bindingGeneration
        self.observationCount = observationCount
        self.observedAt = observedAt
        self.freshness = freshness
        self.diagnostic = diagnostic
        self.subscriptionIds = subscriptionIds
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? "unknown"
        accountScope = try? c.decodeIfPresent(String.self, forKey: .accountScope)
        poolAlias = try? c.decodeIfPresent(String.self, forKey: .poolAlias)
        quotaGroup = (try? c.decodeIfPresent(String.self, forKey: .quotaGroup)) ?? "default"
        bindingState = try? c.decodeIfPresent(String.self, forKey: .bindingState)
        bindingGeneration = try? c.decodeIfPresent(Int.self, forKey: .bindingGeneration)
        observationCount = try? c.decodeIfPresent(Int.self, forKey: .observationCount)
        observedAt = try? c.decodeIfPresent(String.self, forKey: .observedAt)
        freshness = try? c.decodeIfPresent(String.self, forKey: .freshness)
        diagnostic = try? c.decodeIfPresent(String.self, forKey: .diagnostic)
        subscriptionIds = (try? c.decodeIfPresent([String].self, forKey: .subscriptionIds)) ?? []
    }
}

public struct ResourceConflictSummary: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let routeId: String?
    public let quotaGroup: String?
    public let subscriptionIds: [String]
    public let reason: String

    public var id: String {
        "\(provider):\(routeId ?? "-"):\(quotaGroup ?? "default"):\(reason):\(subscriptionIds.sorted().joined(separator: ","))"
    }

    public var friendlyReasonLabel: String {
        switch reason {
        case "ambiguous_binding": return "多个订阅匹配同一额度池"
        case "plan_conflict": return "声明套餐与实测不一致"
        case "multiple_pool_owners": return "多个订阅指向同一账号范围"
        default: return reason
        }
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case routeId = "route_id"
        case quotaGroup = "quota_group"
        case subscriptionIds = "subscription_ids"
        case reason
    }

    public init(
        provider: String,
        routeId: String? = nil,
        quotaGroup: String? = nil,
        subscriptionIds: [String] = [],
        reason: String
    ) {
        self.provider = provider
        self.routeId = routeId
        self.quotaGroup = quotaGroup
        self.subscriptionIds = subscriptionIds
        self.reason = reason
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? "unknown"
        routeId = try? c.decodeIfPresent(String.self, forKey: .routeId)
        quotaGroup = try? c.decodeIfPresent(String.self, forKey: .quotaGroup)
        subscriptionIds = (try? c.decodeIfPresent([String].self, forKey: .subscriptionIds)) ?? []
        reason = (try? c.decode(String.self, forKey: .reason)) ?? "conflict"
    }
}

public struct ResourcesInventory: Codable, Sendable, Equatable {
    public let subscriptions: [SubscriptionInventoryItem]
    public let quotaPools: [QuotaPoolSummary]
    public let conflicts: [ResourceConflictSummary]

    enum CodingKeys: String, CodingKey {
        case subscriptions
        case quotaPools = "quota_pools"
        case bindingConflicts = "binding_conflicts"
        case conflicts
    }

    public init(
        subscriptions: [SubscriptionInventoryItem] = [],
        quotaPools: [QuotaPoolSummary] = [],
        conflicts: [ResourceConflictSummary] = []
    ) {
        self.subscriptions = subscriptions
        self.quotaPools = quotaPools
        self.conflicts = conflicts
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        subscriptions = (try? c.decodeIfPresent([SubscriptionInventoryItem].self, forKey: .subscriptions)) ?? []
        quotaPools = (try? c.decodeIfPresent([QuotaPoolSummary].self, forKey: .quotaPools)) ?? []
        conflicts = (try? c.decodeIfPresent([ResourceConflictSummary].self, forKey: .bindingConflicts))
            ?? (try? c.decodeIfPresent([ResourceConflictSummary].self, forKey: .conflicts))
            ?? []
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(subscriptions, forKey: .subscriptions)
        try c.encode(quotaPools, forKey: .quotaPools)
        try c.encode(conflicts, forKey: .bindingConflicts)
    }
}

public struct RemainingTasksEstimate: Codable, Sendable, Equatable {
    public let typicalRemainingTasks: Int?
    public let conservativeRemainingTasks: Int?

    enum CodingKeys: String, CodingKey {
        case typicalRemainingTasks = "typical_remaining_tasks"
        case conservativeRemainingTasks = "conservative_remaining_tasks"
    }

    public init(typicalRemainingTasks: Int? = nil, conservativeRemainingTasks: Int? = nil) {
        self.typicalRemainingTasks = typicalRemainingTasks
        self.conservativeRemainingTasks = conservativeRemainingTasks
    }
}

public struct CapacityCalibrationRow: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let routeId: String?
    public let quotaGroup: String?
    public let model: String
    public let effort: String?
    public let serviceTier: String?
    public let taskTier: String?
    public let bindingGeneration: Int?
    public let installEpoch: Int?
    public let basis: String
    public let observationDays: Int?
    public let localTaskCount: Int
    public let sampleCount: Int
    public let uncertainty: String?
    public let estimatedRemainingTasks: RemainingTasksEstimate?

    public var id: String {
        [
            provider,
            routeId ?? "-",
            quotaGroup ?? "default",
            model,
            effort ?? "-",
            serviceTier ?? "-",
            taskTier ?? "-",
            bindingGeneration.map(String.init) ?? "-",
            installEpoch.map(String.init) ?? "-",
        ].joined(separator: ":")
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case routeId = "route_id"
        case quotaGroup = "quota_group"
        case model
        case effort
        case serviceTier = "service_tier"
        case taskTier = "task_tier"
        case bindingGeneration = "binding_generation"
        case installEpoch = "install_epoch"
        case basis
        case observationDays = "observation_days"
        case localTaskCount = "local_task_count"
        case sampleCount = "sample_count"
        case uncertainty
        case estimatedRemainingTasks = "estimated_remaining_tasks"
    }

    public init(
        provider: String,
        routeId: String? = nil,
        quotaGroup: String? = nil,
        model: String,
        effort: String? = nil,
        serviceTier: String? = nil,
        taskTier: String? = nil,
        bindingGeneration: Int? = nil,
        installEpoch: Int? = nil,
        basis: String = "shared_unattributed",
        observationDays: Int? = nil,
        localTaskCount: Int = 0,
        sampleCount: Int = 0,
        uncertainty: String? = nil,
        estimatedRemainingTasks: RemainingTasksEstimate? = nil
    ) {
        self.provider = provider
        self.routeId = routeId
        self.quotaGroup = quotaGroup
        self.model = model
        self.effort = effort
        self.serviceTier = serviceTier
        self.taskTier = taskTier
        self.bindingGeneration = bindingGeneration
        self.installEpoch = installEpoch
        self.basis = basis
        self.observationDays = observationDays
        self.localTaskCount = localTaskCount
        self.sampleCount = sampleCount
        self.uncertainty = uncertainty
        self.estimatedRemainingTasks = estimatedRemainingTasks
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? "unknown"
        routeId = try? c.decodeIfPresent(String.self, forKey: .routeId)
        quotaGroup = try? c.decodeIfPresent(String.self, forKey: .quotaGroup)
        model = (try? c.decode(String.self, forKey: .model)) ?? "unknown"
        effort = try? c.decodeIfPresent(String.self, forKey: .effort)
        serviceTier = try? c.decodeIfPresent(String.self, forKey: .serviceTier)
        taskTier = try? c.decodeIfPresent(String.self, forKey: .taskTier)
        bindingGeneration = try? c.decodeIfPresent(Int.self, forKey: .bindingGeneration)
        installEpoch = try? c.decodeIfPresent(Int.self, forKey: .installEpoch)
        basis = (try? c.decode(String.self, forKey: .basis)) ?? "shared_unattributed"
        observationDays = try? c.decodeIfPresent(Int.self, forKey: .observationDays)
        localTaskCount = (try? c.decodeIfPresent(Int.self, forKey: .localTaskCount)) ?? 0
        sampleCount = (try? c.decodeIfPresent(Int.self, forKey: .sampleCount)) ?? 0
        uncertainty = try? c.decodeIfPresent(String.self, forKey: .uncertainty)
        estimatedRemainingTasks = try? c.decodeIfPresent(RemainingTasksEstimate.self, forKey: .estimatedRemainingTasks)
    }

    public var friendlyStatusLabel: String {
        if let est = estimatedRemainingTasks, let cons = est.conservativeRemainingTasks {
            if let typ = est.typicalRemainingTasks, typ != cons {
                return "约可再跑 \(cons)–\(typ) 轮"
            }
            return "保守约 \(cons) 轮"
        }
        switch uncertainty ?? basis {
        case "attribution_unavailable", "shared_unattributed": return "共享订阅池（仅计次）"
        case "insufficient_samples": return "样本积累中（<3）"
        case "small_sample_exploratory": return "小样本参考"
        case "resolution_limited": return "刻度精度受限"
        case "empirical": return "已校准"
        case let other: return other
        }
    }
}

public struct AllocationEvidence: Codable, Sendable, Equatable {
    public let freshness: String?
    public let model: String?
    public let effort: String?
    public let window: String?
    public let remainingPercent: Double?
    public let pace: String?
    public let exhaustsBeforeReset: Bool?

    enum CodingKeys: String, CodingKey {
        case freshness
        case model
        case effort
        case window
        case remainingPercent = "remaining_percent"
        case pace
        case exhaustsBeforeReset = "exhausts_before_reset"
    }

    public init(
        freshness: String? = nil,
        model: String? = nil,
        effort: String? = nil,
        window: String? = nil,
        remainingPercent: Double? = nil,
        pace: String? = nil,
        exhaustsBeforeReset: Bool? = nil
    ) {
        self.freshness = freshness
        self.model = model
        self.effort = effort
        self.window = window
        self.remainingPercent = remainingPercent
        self.pace = pace
        self.exhaustsBeforeReset = exhaustsBeforeReset
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        freshness = try? c.decodeIfPresent(String.self, forKey: .freshness)
        model = try? c.decodeIfPresent(String.self, forKey: .model)
        effort = try? c.decodeIfPresent(String.self, forKey: .effort)
        window = try? c.decodeIfPresent(String.self, forKey: .window)
        remainingPercent = try? c.decodeIfPresent(Double.self, forKey: .remainingPercent)
        pace = try? c.decodeIfPresent(String.self, forKey: .pace)
        exhaustsBeforeReset = try? c.decodeIfPresent(Bool.self, forKey: .exhaustsBeforeReset)
    }
}

public struct AllocationRecommendation: Codable, Sendable, Equatable, Identifiable {
    public let action: String
    public let provider: String
    public let quotaGroup: String
    public let reason: String
    public let requiresLiveAdmission: Bool?
    public let calibrationBasis: String?
    public let evidence: AllocationEvidence?

    public var id: String { "\(provider):\(quotaGroup):\(action)" }

    enum CodingKeys: String, CodingKey {
        case action
        case provider
        case quotaGroup = "quota_group"
        case reason
        case requiresLiveAdmission = "requires_live_admission"
        case calibrationBasis = "calibration_basis"
        case evidence
    }

    public init(
        action: String,
        provider: String,
        quotaGroup: String = "default",
        reason: String,
        requiresLiveAdmission: Bool? = nil,
        calibrationBasis: String? = nil,
        evidence: AllocationEvidence? = nil
    ) {
        self.action = action
        self.provider = provider
        self.quotaGroup = quotaGroup
        self.reason = reason
        self.requiresLiveAdmission = requiresLiveAdmission
        self.calibrationBasis = calibrationBasis
        self.evidence = evidence
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        action = (try? c.decode(String.self, forKey: .action)) ?? "verify"
        provider = (try? c.decode(String.self, forKey: .provider)) ?? "unknown"
        quotaGroup = (try? c.decodeIfPresent(String.self, forKey: .quotaGroup)) ?? "default"
        reason = (try? c.decode(String.self, forKey: .reason)) ?? "insufficient_evidence"
        requiresLiveAdmission = try? c.decodeIfPresent(Bool.self, forKey: .requiresLiveAdmission)
        calibrationBasis = try? c.decodeIfPresent(String.self, forKey: .calibrationBasis)
        evidence = try? c.decodeIfPresent(AllocationEvidence.self, forKey: .evidence)
    }

    public var friendlyActionLabel: String {
        switch action {
        case "prefer_for_eligible_work": return "优先分流"
        case "conserve": return "节省使用"
        case "avoid": return "暂避"
        case "verify": return "先核实"
        default: return action
        }
    }

    public var friendlyReasonLabel: String {
        switch reason {
        case "behind_pace_before_reset": return "临近重置且有富余"
        case "exhaustion_risk": return "有提前耗尽风险"
        case "exhausted", "quota_exhausted": return "余量已耗尽"
        case "ordinary_blocked": return "原生平台已限流"
        case "binding_unconfirmed": return "订阅绑定未确认"
        case "model_group_unconfirmed": return "模型分组未匹配"
        case "eligibility_or_quota_unconfirmed": return "资格或新鲜额度未确认"
        case "capacity_reached": return "并发槽位已满"
        case "insufficient_evidence": return "观测数据不足"
        default: return reason
        }
    }
}

// MARK: - Wave 3E-3H: Multi-Subscription Tags, Cumulative Economics & 7d Pacing

public struct SubscriptionTagItem: Codable, Sendable, Equatable, Identifiable {
    public let tag: String
    public let displayName: String?
    public let plan: String?
    public let billingModel: String?
    public let monthlyFee: String?
    public let currency: String?
    public let active: Bool
    public let declared: Bool
    public let fingerprintBound: Bool
    public let sampleCount: Int
    public let pageCount: Int
    public let latestObservedUs: Int64?

    public var id: String { tag }

    public var effectiveDisplayName: String {
        if let name = displayName?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty {
            return name
        }
        return tag
    }

    public var tierAndFeeSummary: String? {
        SubscriptionTierDisplay.tierAndFeeSummary(plan: plan, monthlyFee: monthlyFee, currency: currency)
    }

    public var compactHeaderBadge: String? {
        SubscriptionTierDisplay.compactHeaderBadge(plan: plan, monthlyFee: monthlyFee, currency: currency)
    }

    enum CodingKeys: String, CodingKey {
        case tag
        case displayName = "display_name"
        case plan
        case billingModel = "billing_model"
        case monthlyFee = "monthly_fee"
        case currency
        case active
        case declared
        case fingerprintBound = "fingerprint_bound"
        case sampleCount = "sample_count"
        case pageCount = "page_count"
        case latestObservedUs = "latest_observed_us"
    }

    public init(
        tag: String,
        displayName: String? = nil,
        plan: String? = nil,
        billingModel: String? = nil,
        monthlyFee: String? = nil,
        currency: String? = nil,
        active: Bool = false,
        declared: Bool = true,
        fingerprintBound: Bool = false,
        sampleCount: Int = 0,
        pageCount: Int = 0,
        latestObservedUs: Int64? = nil
    ) {
        self.tag = tag
        self.displayName = displayName
        self.plan = plan
        self.billingModel = billingModel
        self.monthlyFee = monthlyFee
        self.currency = currency
        self.active = active
        self.declared = declared
        self.fingerprintBound = fingerprintBound
        self.sampleCount = sampleCount
        self.pageCount = pageCount
        self.latestObservedUs = latestObservedUs
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        tag = (try? c.decode(String.self, forKey: .tag)) ?? ""
        displayName = try? c.decodeIfPresent(String.self, forKey: .displayName)
        plan = try? c.decodeIfPresent(String.self, forKey: .plan)
        billingModel = try? c.decodeIfPresent(String.self, forKey: .billingModel)
        monthlyFee = try? c.decodeIfPresent(String.self, forKey: .monthlyFee)
        currency = try? c.decodeIfPresent(String.self, forKey: .currency)
        active = (try? c.decodeIfPresent(Bool.self, forKey: .active)) ?? false
        declared = (try? c.decodeIfPresent(Bool.self, forKey: .declared)) ?? true
        fingerprintBound = (try? c.decodeIfPresent(Bool.self, forKey: .fingerprintBound)) ?? false
        sampleCount = (try? c.decodeIfPresent(Int.self, forKey: .sampleCount)) ?? 0
        pageCount = (try? c.decodeIfPresent(Int.self, forKey: .pageCount)) ?? 0
        latestObservedUs = try? c.decodeIfPresent(Int64.self, forKey: .latestObservedUs)
    }
}

public struct UntaggedBucketItem: Codable, Sendable, Equatable, Identifiable {
    public let bucket: String
    public let observedPlan: String?
    public let hasFingerprint: Bool
    public let sampleCount: Int
    public let active: Bool
    public let lastUs: Int64?

    public var id: String { bucket }

    enum CodingKeys: String, CodingKey {
        case bucket
        case tag
        case observedPlan = "observed_plan"
        case hasFingerprint = "has_fingerprint"
        case sampleCount = "sample_count"
        case active
        case lastUs = "last_us"
    }

    public init(
        bucket: String,
        observedPlan: String? = nil,
        hasFingerprint: Bool = false,
        sampleCount: Int = 0,
        active: Bool = false,
        lastUs: Int64? = nil
    ) {
        self.bucket = bucket
        self.observedPlan = observedPlan
        self.hasFingerprint = hasFingerprint
        self.sampleCount = sampleCount
        self.active = active
        self.lastUs = lastUs
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        bucket = (try? c.decodeIfPresent(String.self, forKey: .bucket))
            ?? (try? c.decodeIfPresent(String.self, forKey: .tag))
            ?? ""
        observedPlan = try? c.decodeIfPresent(String.self, forKey: .observedPlan)
        hasFingerprint = (try? c.decodeIfPresent(Bool.self, forKey: .hasFingerprint)) ?? false
        sampleCount = (try? c.decodeIfPresent(Int.self, forKey: .sampleCount)) ?? 0
        active = (try? c.decodeIfPresent(Bool.self, forKey: .active)) ?? false
        lastUs = try? c.decodeIfPresent(Int64.self, forKey: .lastUs)
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(bucket, forKey: .bucket)
        try c.encodeIfPresent(observedPlan, forKey: .observedPlan)
        try c.encode(hasFingerprint, forKey: .hasFingerprint)
        try c.encode(sampleCount, forKey: .sampleCount)
        try c.encode(active, forKey: .active)
        try c.encodeIfPresent(lastUs, forKey: .lastUs)
    }
}

public struct ProviderSubscriptionTags: Codable, Sendable, Equatable {
    public let activeTag: String?
    public let activeDisplayName: String?
    public let quarantined: Bool
    public let generation: Int?
    public let tags: [SubscriptionTagItem]
    public let untaggedBuckets: [UntaggedBucketItem]

    enum CodingKeys: String, CodingKey {
        case activeTag = "active_tag"
        case activeDisplayName = "active_display_name"
        case quarantined
        case generation
        case tags
        case untaggedBuckets = "untagged_buckets"
    }

    public init(
        activeTag: String? = nil,
        activeDisplayName: String? = nil,
        quarantined: Bool = false,
        generation: Int? = nil,
        tags: [SubscriptionTagItem] = [],
        untaggedBuckets: [UntaggedBucketItem] = []
    ) {
        self.activeTag = activeTag
        self.activeDisplayName = activeDisplayName
        self.quarantined = quarantined
        self.generation = generation
        self.tags = tags
        self.untaggedBuckets = untaggedBuckets
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        activeTag = try? c.decodeIfPresent(String.self, forKey: .activeTag)
        activeDisplayName = try? c.decodeIfPresent(String.self, forKey: .activeDisplayName)
        quarantined = (try? c.decodeIfPresent(Bool.self, forKey: .quarantined)) ?? false
        generation = try? c.decodeIfPresent(Int.self, forKey: .generation)
        tags = (try? c.decodeIfPresent([SubscriptionTagItem].self, forKey: .tags)) ?? []
        untaggedBuckets = (try? c.decodeIfPresent([UntaggedBucketItem].self, forKey: .untaggedBuckets)) ?? []
    }

    public func displayName(for tag: String) -> String {
        if let item = tags.first(where: { $0.tag == tag }) {
            return item.effectiveDisplayName
        }
        if tag == activeTag, let name = activeDisplayName?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty {
            return name
        }
        return tag
    }

    public var activeItem: SubscriptionTagItem? {
        guard let activeTag else { return nil }
        return tags.first(where: { $0.tag == activeTag })
    }
}

public struct WarmupProgressView: Codable, Sendable, Equatable {
    public let daysObserved: Double
    public let daysRequiredAdvisory: Double
    public let daysRequiredActive: Double
    public let deltaPpObserved: Double
    public let deltaPpRequired: Double
    public let tasksObserved: Int
    public let tasksRequired: Int

    enum CodingKeys: String, CodingKey {
        case daysObserved = "days_observed"
        case daysRequiredAdvisory = "days_required_advisory"
        case daysRequiredActive = "days_required_active"
        case deltaPpObserved = "delta_pp_observed"
        case deltaPpRequired = "delta_pp_required"
        case tasksObserved = "tasks_observed"
        case tasksRequired = "tasks_required"
    }

    public init(
        daysObserved: Double,
        daysRequiredAdvisory: Double = 3,
        daysRequiredActive: Double = 7,
        deltaPpObserved: Double,
        deltaPpRequired: Double = 10,
        tasksObserved: Int,
        tasksRequired: Int = 10
    ) {
        self.daysObserved = daysObserved
        self.daysRequiredAdvisory = daysRequiredAdvisory
        self.daysRequiredActive = daysRequiredActive
        self.deltaPpObserved = deltaPpObserved
        self.deltaPpRequired = deltaPpRequired
        self.tasksObserved = tasksObserved
        self.tasksRequired = tasksRequired
    }

    public var advisoryCompletionRatio: Double {
        let dayFrac = daysRequiredAdvisory > 0 ? min(1, daysObserved / daysRequiredAdvisory) : 1
        let ppFrac = deltaPpRequired > 0 ? min(1, deltaPpObserved / deltaPpRequired) : 1
        let taskFrac = tasksRequired > 0 ? min(1, Double(tasksObserved) / Double(tasksRequired)) : 1
        return max(0, min(1, (dayFrac + ppFrac + taskFrac) / 3.0))
    }
}

public struct EconomicsConversionView: Codable, Sendable, Equatable {
    public let usdPer1pp: String?
    public let displayPer1pp: String?
    public let conservativeUsdPer1pp: String?
    public let conservativeDisplayPer1pp: String?
    public let upperUsdPer1pp: String?
    public let upperDisplayPer1pp: String?

    enum CodingKeys: String, CodingKey {
        case usdPer1pp = "usd_per_1pp"
        case displayPer1pp = "display_per_1pp"
        case conservativeUsdPer1pp = "conservative_usd_per_1pp"
        case conservativeDisplayPer1pp = "conservative_display_per_1pp"
        case upperUsdPer1pp = "upper_usd_per_1pp"
        case upperDisplayPer1pp = "upper_display_per_1pp"
    }

    public init(
        usdPer1pp: String? = nil,
        displayPer1pp: String? = nil,
        conservativeUsdPer1pp: String? = nil,
        conservativeDisplayPer1pp: String? = nil,
        upperUsdPer1pp: String? = nil,
        upperDisplayPer1pp: String? = nil
    ) {
        self.usdPer1pp = usdPer1pp
        self.displayPer1pp = displayPer1pp
        self.conservativeUsdPer1pp = conservativeUsdPer1pp
        self.conservativeDisplayPer1pp = conservativeDisplayPer1pp
        self.upperUsdPer1pp = upperUsdPer1pp
        self.upperDisplayPer1pp = upperDisplayPer1pp
    }

    public func formattedPer1pp(currency: DisplayCurrency, fxRate: String?, serverCurrency: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: usdPer1pp,
            currency: currency,
            fxRate: fxRate,
            serverDisplay: displayPer1pp,
            serverCurrency: serverCurrency
        )
    }

    public func formattedConservativePer1pp(currency: DisplayCurrency, fxRate: String?, serverCurrency: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: conservativeUsdPer1pp,
            currency: currency,
            fxRate: fxRate,
            serverDisplay: conservativeDisplayPer1pp,
            serverCurrency: serverCurrency
        )
    }
}

public struct EconomicsCapacityView: Codable, Sendable, Equatable {
    public let latestRemainingPp: String?
    public let window100ppApiUsd: String?
    public let window100ppDisplay: String?
    public let remainingApiUsd: String?
    public let remainingDisplay: String?
    public let observed30dPaceUsd: String?
    public let observed30dPaceDisplay: String?
    public let projected30dCapacityUsd: String?
    public let projected30dCapacityDisplay: String?

    enum CodingKeys: String, CodingKey {
        case latestRemainingPp = "latest_remaining_pp"
        case window100ppApiUsd = "window_100pp_api_usd"
        case window100ppDisplay = "window_100pp_display"
        case remainingApiUsd = "remaining_api_usd"
        case remainingDisplay = "remaining_display"
        case observed30dPaceUsd = "observed_30d_pace_usd"
        case observed30dPaceDisplay = "observed_30d_pace_display"
        case projected30dCapacityUsd = "projected_30d_capacity_usd"
        case projected30dCapacityDisplay = "projected_30d_capacity_display"
    }

    public init(
        latestRemainingPp: String? = nil,
        window100ppApiUsd: String? = nil,
        window100ppDisplay: String? = nil,
        remainingApiUsd: String? = nil,
        remainingDisplay: String? = nil,
        observed30dPaceUsd: String? = nil,
        observed30dPaceDisplay: String? = nil,
        projected30dCapacityUsd: String? = nil,
        projected30dCapacityDisplay: String? = nil
    ) {
        self.latestRemainingPp = latestRemainingPp
        self.window100ppApiUsd = window100ppApiUsd
        self.window100ppDisplay = window100ppDisplay
        self.remainingApiUsd = remainingApiUsd
        self.remainingDisplay = remainingDisplay
        self.observed30dPaceUsd = observed30dPaceUsd
        self.observed30dPaceDisplay = observed30dPaceDisplay
        self.projected30dCapacityUsd = projected30dCapacityUsd
        self.projected30dCapacityDisplay = projected30dCapacityDisplay
    }

    public func formattedWindow100pp(currency: DisplayCurrency, fxRate: String?, serverCurrency: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: window100ppApiUsd,
            currency: currency,
            fxRate: fxRate,
            serverDisplay: window100ppDisplay,
            serverCurrency: serverCurrency
        )
    }

    public func formattedRemaining(currency: DisplayCurrency, fxRate: String?, serverCurrency: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: remainingApiUsd,
            currency: currency,
            fxRate: fxRate,
            serverDisplay: remainingDisplay,
            serverCurrency: serverCurrency
        )
    }

    public func formattedProjected30d(currency: DisplayCurrency, fxRate: String?, serverCurrency: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: projected30dCapacityUsd,
            currency: currency,
            fxRate: fxRate,
            serverDisplay: projected30dCapacityDisplay,
            serverCurrency: serverCurrency
        )
    }
}

public struct EconomicsMonthlyValueView: Codable, Sendable, Equatable {
    public let monthlyFeeUsd: String?
    public let monthlyFeeDisplay: String?
    public let delivered30dValueMultiplier: String?
    public let capacity30dValueMultiplier: String?

    enum CodingKeys: String, CodingKey {
        case monthlyFeeUsd = "monthly_fee_usd"
        case monthlyFeeDisplay = "monthly_fee_display"
        case delivered30dValueMultiplier = "delivered_30d_value_multiplier"
        case capacity30dValueMultiplier = "capacity_30d_value_multiplier"
    }

    public init(
        monthlyFeeUsd: String? = nil,
        monthlyFeeDisplay: String? = nil,
        delivered30dValueMultiplier: String? = nil,
        capacity30dValueMultiplier: String? = nil
    ) {
        self.monthlyFeeUsd = monthlyFeeUsd
        self.monthlyFeeDisplay = monthlyFeeDisplay
        self.delivered30dValueMultiplier = delivered30dValueMultiplier
        self.capacity30dValueMultiplier = capacity30dValueMultiplier
    }
}

public struct SlotEconomicsView: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let subscriptionTag: String
    public let quotaGroup: String
    public let slot: String
    public let durationMinutes: Int?
    public let maturity: String
    public let warmupProgress: WarmupProgressView?
    public let displayCurrency: String?
    public let fxRate: String?
    public let externalUsageSuspected: Bool
    public let conversion: EconomicsConversionView?
    public let capacity: EconomicsCapacityView?
    public let monthlyValue: EconomicsMonthlyValueView?

    public var id: String { "\(provider):\(subscriptionTag):\(quotaGroup):\(slot)" }

    enum CodingKeys: String, CodingKey {
        case provider
        case subscriptionTag = "subscription_tag"
        case quotaGroup = "quota_group"
        case slot
        case durationMinutes = "duration_minutes"
        case maturity
        case warmupProgress = "warmup_progress"
        case displayCurrency = "display_currency"
        case fxRate = "fx_rate"
        case externalUsageSuspected = "external_usage_suspected"
        case conversion
        case capacity
        case monthlyValue = "monthly_value"
    }

    public init(
        provider: String,
        subscriptionTag: String,
        quotaGroup: String = "default",
        slot: String,
        durationMinutes: Int? = nil,
        maturity: String = "warming_up",
        warmupProgress: WarmupProgressView? = nil,
        displayCurrency: String? = "CNY",
        fxRate: String? = nil,
        externalUsageSuspected: Bool = false,
        conversion: EconomicsConversionView? = nil,
        capacity: EconomicsCapacityView? = nil,
        monthlyValue: EconomicsMonthlyValueView? = nil
    ) {
        self.provider = provider
        self.subscriptionTag = subscriptionTag
        self.quotaGroup = quotaGroup
        self.slot = slot
        self.durationMinutes = durationMinutes
        self.maturity = maturity
        self.warmupProgress = warmupProgress
        self.displayCurrency = displayCurrency
        self.fxRate = fxRate
        self.externalUsageSuspected = externalUsageSuspected
        self.conversion = conversion
        self.capacity = capacity
        self.monthlyValue = monthlyValue
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? ""
        subscriptionTag = (try? c.decode(String.self, forKey: .subscriptionTag)) ?? ""
        quotaGroup = (try? c.decodeIfPresent(String.self, forKey: .quotaGroup)) ?? "default"
        slot = (try? c.decode(String.self, forKey: .slot)) ?? ""
        durationMinutes = try? c.decodeIfPresent(Int.self, forKey: .durationMinutes)
        maturity = (try? c.decodeIfPresent(String.self, forKey: .maturity)) ?? "warming_up"
        warmupProgress = try? c.decodeIfPresent(WarmupProgressView.self, forKey: .warmupProgress)
        displayCurrency = try? c.decodeIfPresent(String.self, forKey: .displayCurrency)
        fxRate = try? c.decodeIfPresent(String.self, forKey: .fxRate)
        externalUsageSuspected = (try? c.decodeIfPresent(Bool.self, forKey: .externalUsageSuspected)) ?? false
        conversion = try? c.decodeIfPresent(EconomicsConversionView.self, forKey: .conversion)
        capacity = try? c.decodeIfPresent(EconomicsCapacityView.self, forKey: .capacity)
        monthlyValue = try? c.decodeIfPresent(EconomicsMonthlyValueView.self, forKey: .monthlyValue)
    }

    public var friendlyMaturityLabel: String {
        switch maturity {
        case "calibrated_active": return "自动节奏已启用"
        case "calibrated_advisory": return "参考估值可用"
        default: return "数据积累中"
        }
    }

    public var friendlySlotLabel: String {
        if let monthly = QuotaWindow.monthlySlotLabel(slot) { return monthly }
        if slot == "5h" || durationMinutes == 300 { return "5 小时窗" }
        if slot == "7d" || durationMinutes == 10080 { return "7 天窗" }
        return QuotaWindow(slot: slot, durationMinutes: durationMinutes).friendlySlotLabel
    }
}

public struct SubscriptionEconomicsEntry: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let subscriptionTag: String
    public let displayName: String?
    public let active: Bool
    public let plan: String?
    public let billingModel: String?
    public let monthlyFee: String?
    public let currency: String?
    public let historySamples: Int
    public let slots: [SlotEconomicsView]

    public var id: String { "\(provider):\(subscriptionTag)" }

    public var effectiveDisplayName: String {
        if let name = displayName?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty {
            return name
        }
        return subscriptionTag
    }

    public var tierSummaryText: String? {
        SubscriptionTierDisplay.tierAndFeeSummary(plan: plan, monthlyFee: monthlyFee, currency: currency)
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case subscriptionTag = "subscription_tag"
        case displayName = "display_name"
        case active
        case plan
        case billingModel = "billing_model"
        case monthlyFee = "monthly_fee"
        case currency
        case historySamples = "history_samples"
        case slots
    }

    public init(
        provider: String,
        subscriptionTag: String,
        displayName: String? = nil,
        active: Bool = false,
        plan: String? = nil,
        billingModel: String? = "subscription",
        monthlyFee: String? = nil,
        currency: String? = nil,
        historySamples: Int = 0,
        slots: [SlotEconomicsView] = []
    ) {
        self.provider = provider
        self.subscriptionTag = subscriptionTag
        self.displayName = displayName
        self.active = active
        self.plan = plan
        self.billingModel = billingModel
        self.monthlyFee = monthlyFee
        self.currency = currency
        self.historySamples = historySamples
        self.slots = slots
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? ""
        subscriptionTag = (try? c.decode(String.self, forKey: .subscriptionTag)) ?? ""
        displayName = try? c.decodeIfPresent(String.self, forKey: .displayName)
        active = (try? c.decodeIfPresent(Bool.self, forKey: .active)) ?? false
        plan = try? c.decodeIfPresent(String.self, forKey: .plan)
        billingModel = try? c.decodeIfPresent(String.self, forKey: .billingModel)
        monthlyFee = try? c.decodeIfPresent(String.self, forKey: .monthlyFee)
        currency = try? c.decodeIfPresent(String.self, forKey: .currency)
        historySamples = (try? c.decodeIfPresent(Int.self, forKey: .historySamples)) ?? 0
        slots = (try? c.decodeIfPresent([SlotEconomicsView].self, forKey: .slots)) ?? []
    }
}

public struct SubscriptionEconomicsSnapshot: Codable, Sendable, Equatable {
    public let schema: String?
    public let asOf: String?
    public let displayCurrency: String?
    public let subscriptions: [SubscriptionEconomicsEntry]

    enum CodingKeys: String, CodingKey {
        case schema
        case asOf = "as_of"
        case displayCurrency = "display_currency"
        case subscriptions
    }

    public init(
        schema: String? = nil,
        asOf: String? = nil,
        displayCurrency: String? = "CNY",
        subscriptions: [SubscriptionEconomicsEntry] = []
    ) {
        self.schema = schema
        self.asOf = asOf
        self.displayCurrency = displayCurrency
        self.subscriptions = subscriptions
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        schema = try? c.decodeIfPresent(String.self, forKey: .schema)
        asOf = try? c.decodeIfPresent(String.self, forKey: .asOf)
        displayCurrency = try? c.decodeIfPresent(String.self, forKey: .displayCurrency)
        subscriptions = (try? c.decodeIfPresent([SubscriptionEconomicsEntry].self, forKey: .subscriptions)) ?? []
    }
}

public struct PacingDailyCutView: Codable, Sendable, Equatable {
    public let localDate: String
    public let safeBudgetPp: Double
    public let anchorRemaining7dPp: Double

    enum CodingKeys: String, CodingKey {
        case localDate = "d"
        case safeBudgetPp = "b"
        case anchorRemaining7dPp = "a"
    }

    public init(localDate: String, safeBudgetPp: Double, anchorRemaining7dPp: Double) {
        self.localDate = localDate
        self.safeBudgetPp = safeBudgetPp
        self.anchorRemaining7dPp = anchorRemaining7dPp
    }
}

public struct PacingExposureView: Codable, Sendable, Equatable {
    public let liveHoldCount: Int
    public let unresolvedCount: Int
    public let totalUsd: String?
    public let total5hPp: String?
    public let total7dPp: String?

    enum CodingKeys: String, CodingKey {
        case liveHoldCount = "live_hold_count"
        case unresolvedCount = "unresolved_count"
        case totalUsd = "total_usd"
        case total5hPp = "total_5h_pp"
        case total7dPp = "total_7d_pp"
    }

    public init(
        liveHoldCount: Int = 0,
        unresolvedCount: Int = 0,
        totalUsd: String? = "0",
        total5hPp: String? = "0",
        total7dPp: String? = "0"
    ) {
        self.liveHoldCount = liveHoldCount
        self.unresolvedCount = unresolvedCount
        self.totalUsd = totalUsd
        self.total5hPp = total5hPp
        self.total7dPp = total7dPp
    }
}

public struct TagPacingView: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let subscriptionTag: String
    public let quotaGroup: String
    public let maturity: String
    public let pacingState: String
    public let rawDeviationPp: Double?
    public let effectiveRemaining5hPp: Double?
    public let effectiveRemaining7dPp: Double?
    public let reserveExhausted: Bool
    public let burst5hGuard: Bool
    public let dailyCut: PacingDailyCutView?
    public let dailyCutExceeded: Bool
    public let overflowLocked: Bool
    public let accelerationAllowed: Bool
    public let exposure: PacingExposureView?

    public var id: String { "\(provider):\(subscriptionTag):\(quotaGroup)" }

    enum CodingKeys: String, CodingKey {
        case provider
        case subscriptionTag = "subscription_tag"
        case quotaGroup = "quota_group"
        case maturity
        case pacingState = "pacing_state"
        case rawDeviationPp = "raw_deviation_pp"
        case effectiveRemaining5hPp = "effective_remaining_5h_pp"
        case effectiveRemaining7dPp = "effective_remaining_7d_pp"
        case reserveExhausted = "reserve_exhausted"
        case burst5hGuard = "burst_5h_guard"
        case dailyCut = "daily_cut"
        case dailyCutExceeded = "daily_cut_exceeded"
        case overflowLocked = "overflow_locked"
        case accelerationAllowed = "acceleration_allowed"
        case exposure
    }

    public init(
        provider: String,
        subscriptionTag: String,
        quotaGroup: String = "default",
        maturity: String = "warming_up",
        pacingState: String = "on_pace",
        rawDeviationPp: Double? = nil,
        effectiveRemaining5hPp: Double? = nil,
        effectiveRemaining7dPp: Double? = nil,
        reserveExhausted: Bool = false,
        burst5hGuard: Bool = false,
        dailyCut: PacingDailyCutView? = nil,
        dailyCutExceeded: Bool = false,
        overflowLocked: Bool = false,
        accelerationAllowed: Bool = false,
        exposure: PacingExposureView? = nil
    ) {
        self.provider = provider
        self.subscriptionTag = subscriptionTag
        self.quotaGroup = quotaGroup
        self.maturity = maturity
        self.pacingState = pacingState
        self.rawDeviationPp = rawDeviationPp
        self.effectiveRemaining5hPp = effectiveRemaining5hPp
        self.effectiveRemaining7dPp = effectiveRemaining7dPp
        self.reserveExhausted = reserveExhausted
        self.burst5hGuard = burst5hGuard
        self.dailyCut = dailyCut
        self.dailyCutExceeded = dailyCutExceeded
        self.overflowLocked = overflowLocked
        self.accelerationAllowed = accelerationAllowed
        self.exposure = exposure
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? ""
        subscriptionTag = (try? c.decode(String.self, forKey: .subscriptionTag)) ?? ""
        quotaGroup = (try? c.decodeIfPresent(String.self, forKey: .quotaGroup)) ?? "default"
        maturity = (try? c.decodeIfPresent(String.self, forKey: .maturity)) ?? "warming_up"
        pacingState = (try? c.decodeIfPresent(String.self, forKey: .pacingState)) ?? "unknown"
        rawDeviationPp = try? c.decodeIfPresent(Double.self, forKey: .rawDeviationPp)
        effectiveRemaining5hPp = try? c.decodeIfPresent(Double.self, forKey: .effectiveRemaining5hPp)
        effectiveRemaining7dPp = try? c.decodeIfPresent(Double.self, forKey: .effectiveRemaining7dPp)
        reserveExhausted = (try? c.decodeIfPresent(Bool.self, forKey: .reserveExhausted)) ?? false
        burst5hGuard = (try? c.decodeIfPresent(Bool.self, forKey: .burst5hGuard)) ?? false
        dailyCut = try? c.decodeIfPresent(PacingDailyCutView.self, forKey: .dailyCut)
        dailyCutExceeded = (try? c.decodeIfPresent(Bool.self, forKey: .dailyCutExceeded)) ?? false
        overflowLocked = (try? c.decodeIfPresent(Bool.self, forKey: .overflowLocked)) ?? false
        accelerationAllowed = (try? c.decodeIfPresent(Bool.self, forKey: .accelerationAllowed)) ?? false
        exposure = try? c.decodeIfPresent(PacingExposureView.self, forKey: .exposure)
    }

    public var friendlyPacingLabel: String {
        if reserveExhausted { return "安全垫触线" }
        if overflowLocked { return "预留队列已满" }
        switch pacingState {
        case "behind": return burst5hGuard ? "有富余 · 5h护栏" : "有富余 · 可优先分流"
        case "on_pace": return "节奏平稳"
        case "ahead": return "消耗偏快"
        default: return "待观测"
        }
    }
}

public struct SubscriptionTagMutationResult: Codable, Sendable, Equatable {
    public let provider: String
    public let activeTag: String?
    public let previousTag: String?
    public let generation: Int?
    public let claimedBucket: String?
    public let targetTag: String?
    public let mergedSamples: Int?
    public let fingerprintBound: Bool?

    enum CodingKeys: String, CodingKey {
        case provider
        case activeTag = "active_tag"
        case previousTag = "previous_tag"
        case generation
        case claimedBucket = "claimed_bucket"
        case targetTag = "target_tag"
        case mergedSamples = "merged_samples"
        case fingerprintBound = "fingerprint_bound"
    }
}
