import Foundation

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
    public static func decimal(_ raw: String?) -> Decimal? {
        guard let text = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !text.isEmpty else { return nil }
        guard let value = Decimal(string: text, locale: Locale(identifier: "en_US_POSIX")), !value.isNaN else {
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
        let places = (magnitude > 0 && magnitude < Decimal(string: "0.01", locale: Locale(identifier: "en_US_POSIX"))!) ? 4 : 2
        var input = value
        var rounded = Decimal()
        NSDecimalRound(&rounded, &input, places, .plain)
        let formatter = NumberFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.numberStyle = .decimal
        formatter.usesGroupingSeparator = false
        formatter.minimumFractionDigits = places
        formatter.maximumFractionDigits = places
        return formatter.string(from: NSDecimalNumber(decimal: rounded)) ?? "\(rounded)"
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

public struct SubscriptionInventoryItem: Codable, Sendable, Equatable, Identifiable {
    public let id: String
    public let provider: String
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
        billingModel = try? c.decodeIfPresent(String.self, forKey: .billingModel)
        accountScope = try? c.decodeIfPresent(String.self, forKey: .accountScope)
        routeId = try? c.decodeIfPresent(String.self, forKey: .routeId)
        quotaGroups = (try? c.decodeIfPresent([String].self, forKey: .quotaGroups)) ?? []
        bindingState = try? c.decodeIfPresent(String.self, forKey: .bindingState)
        plan = try? c.decodeIfPresent(PlanEvidenceSummary.self, forKey: .plan)
        monthlyFee = try? c.decodeIfPresent(MonthlyFeeSummary.self, forKey: .monthlyFee)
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
