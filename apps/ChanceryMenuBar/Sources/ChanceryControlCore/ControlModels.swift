import Foundation

/// Execution targets, independent of the caller hosts used for route discovery.
public enum ExecutionProviders {
    public static let ordered = ["codex", "agy", "kimi", "dsh", "grok"]
    public static let quotaProbes = ["codex", "kimi", "agy"]

    public static func sorted(_ names: Set<String>) -> [String] {
        ordered.filter(names.contains) + names.subtracting(ordered).sorted()
    }
}

/// Top-level feature flags declared by newer Chancery control-plane/1 servers.
public struct ControlCapabilities: Codable, Sendable, Equatable {
    public let cnyNativeBudget: Bool
    public let apiChannels: Bool
    public let ccSwitchChannelTracking: Bool
    public let channelClaims: Bool
    public let ungroundedGapEstimation: Bool
    public let dynamicProviderBindings: Bool
    public let privateLocalLabels: Bool

    enum CodingKeys: String, CodingKey {
        case cnyNativeBudget = "cny_native_budget"
        case apiChannels = "api_channels"
        case ccSwitchChannelTracking = "cc_switch_channel_tracking"
        case channelClaims = "channel_claims"
        case ungroundedGapEstimation = "ungrounded_gap_estimation"
        case dynamicProviderBindings = "dynamic_provider_bindings"
        case privateLocalLabels = "private_local_labels"
    }

    public init(
        cnyNativeBudget: Bool = true,
        apiChannels: Bool = true,
        ccSwitchChannelTracking: Bool = true,
        channelClaims: Bool = true,
        ungroundedGapEstimation: Bool = true,
        dynamicProviderBindings: Bool = true,
        privateLocalLabels: Bool = true
    ) {
        self.cnyNativeBudget = cnyNativeBudget
        self.apiChannels = apiChannels
        self.ccSwitchChannelTracking = ccSwitchChannelTracking
        self.channelClaims = channelClaims
        self.ungroundedGapEstimation = ungroundedGapEstimation
        self.dynamicProviderBindings = dynamicProviderBindings
        self.privateLocalLabels = privateLocalLabels
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        cnyNativeBudget = (try? c.decodeIfPresent(Bool.self, forKey: .cnyNativeBudget)) ?? false
        apiChannels = (try? c.decodeIfPresent(Bool.self, forKey: .apiChannels)) ?? false
        ccSwitchChannelTracking = (try? c.decodeIfPresent(Bool.self, forKey: .ccSwitchChannelTracking)) ?? false
        channelClaims = (try? c.decodeIfPresent(Bool.self, forKey: .channelClaims)) ?? false
        ungroundedGapEstimation = (try? c.decodeIfPresent(Bool.self, forKey: .ungroundedGapEstimation)) ?? false
        dynamicProviderBindings = (try? c.decodeIfPresent(Bool.self, forKey: .dynamicProviderBindings)) ?? false
        privateLocalLabels = (try? c.decodeIfPresent(Bool.self, forKey: .privateLocalLabels)) ?? false
    }
}

public struct ProviderBindingSummary: Codable, Sendable, Equatable {
    public let provider: String
    public let ccStatus: String?
    public let ccCardShortId: String?
    public let ccCategory: String?
    public let ccModeHint: String?
    public let ccCostMultiplierHint: String?
    public let billingModel: String?
    public let billingSource: String?
    public let bindingGeneration: Int?
    public let subscriptionTag: String?
    public let apiChannelTag: String?
    public let plan: String?
    public let monthlyFee: String?
    public let currency: String?
    public let bindingChanged: Bool
    public let invalidationReason: String?
    public let conflictReason: String?
    public let multiplierConfirmed: Bool
    public let cashBudgetConfigured: Bool
    public let budgetReminder: Bool
    public let needsIdentityReconciliation: Bool
    public let displayName: String?
    public let displaySource: String?

    enum CodingKeys: String, CodingKey {
        case provider
        case ccStatus = "cc_status"
        case ccCardShortId = "cc_card_short_id"
        case ccCategory = "cc_category"
        case ccModeHint = "cc_mode_hint"
        case ccCostMultiplierHint = "cc_cost_multiplier_hint"
        case billingModel = "billing_model"
        case billingSource = "billing_source"
        case bindingGeneration = "binding_generation"
        case subscriptionTag = "subscription_tag"
        case apiChannelTag = "api_channel_tag"
        case plan
        case monthlyFee = "monthly_fee"
        case currency
        case bindingChanged = "binding_changed"
        case invalidationReason = "invalidation_reason"
        case conflictReason = "conflict_reason"
        case multiplierConfirmed = "multiplier_confirmed"
        case cashBudgetConfigured = "cash_budget_configured"
        case budgetReminder = "budget_reminder"
        case needsIdentityReconciliation = "needs_identity_reconciliation"
        case displayName = "display_name"
        case displaySource = "display_source"
    }

    public init(
        provider: String,
        ccStatus: String? = nil,
        ccCardShortId: String? = nil,
        ccCategory: String? = nil,
        ccModeHint: String? = nil,
        ccCostMultiplierHint: String? = nil,
        billingModel: String? = nil,
        billingSource: String? = nil,
        bindingGeneration: Int? = nil,
        subscriptionTag: String? = nil,
        apiChannelTag: String? = nil,
        plan: String? = nil,
        monthlyFee: String? = nil,
        currency: String? = nil,
        bindingChanged: Bool = false,
        invalidationReason: String? = nil,
        conflictReason: String? = nil,
        multiplierConfirmed: Bool = true,
        cashBudgetConfigured: Bool = false,
        budgetReminder: Bool = false,
        needsIdentityReconciliation: Bool = false,
        displayName: String? = nil,
        displaySource: String? = nil
    ) {
        self.provider = provider
        self.ccStatus = ccStatus
        self.ccCardShortId = ccCardShortId
        self.ccCategory = ccCategory
        self.ccModeHint = ccModeHint
        self.ccCostMultiplierHint = ccCostMultiplierHint
        self.billingModel = billingModel
        self.billingSource = billingSource
        self.bindingGeneration = bindingGeneration
        self.subscriptionTag = subscriptionTag
        self.apiChannelTag = apiChannelTag
        self.plan = plan
        self.monthlyFee = monthlyFee
        self.currency = currency
        self.bindingChanged = bindingChanged
        self.invalidationReason = invalidationReason
        self.conflictReason = conflictReason
        self.multiplierConfirmed = multiplierConfirmed
        self.cashBudgetConfigured = cashBudgetConfigured
        self.budgetReminder = budgetReminder
        self.needsIdentityReconciliation = needsIdentityReconciliation
        self.displayName = displayName
        self.displaySource = displaySource
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        provider = (try? c.decode(String.self, forKey: .provider)) ?? ""
        ccStatus = try? c.decodeIfPresent(String.self, forKey: .ccStatus)
        ccCardShortId = try? c.decodeIfPresent(String.self, forKey: .ccCardShortId)
        ccCategory = try? c.decodeIfPresent(String.self, forKey: .ccCategory)
        ccModeHint = try? c.decodeIfPresent(String.self, forKey: .ccModeHint)
        ccCostMultiplierHint = try? c.decodeIfPresent(String.self, forKey: .ccCostMultiplierHint)
        billingModel = try? c.decodeIfPresent(String.self, forKey: .billingModel)
        billingSource = try? c.decodeIfPresent(String.self, forKey: .billingSource)
        bindingGeneration = try? c.decodeIfPresent(Int.self, forKey: .bindingGeneration)
        subscriptionTag = try? c.decodeIfPresent(String.self, forKey: .subscriptionTag)
        apiChannelTag = try? c.decodeIfPresent(String.self, forKey: .apiChannelTag)
        plan = try? c.decodeIfPresent(String.self, forKey: .plan)
        monthlyFee = try? c.decodeIfPresent(String.self, forKey: .monthlyFee)
        currency = try? c.decodeIfPresent(String.self, forKey: .currency)
        bindingChanged = (try? c.decodeIfPresent(Bool.self, forKey: .bindingChanged)) ?? false
        invalidationReason = try? c.decodeIfPresent(String.self, forKey: .invalidationReason)
        conflictReason = try? c.decodeIfPresent(String.self, forKey: .conflictReason)
        multiplierConfirmed = (try? c.decodeIfPresent(Bool.self, forKey: .multiplierConfirmed)) ?? true
        cashBudgetConfigured = (try? c.decodeIfPresent(Bool.self, forKey: .cashBudgetConfigured)) ?? false
        budgetReminder = (try? c.decodeIfPresent(Bool.self, forKey: .budgetReminder)) ?? false
        needsIdentityReconciliation = (try? c.decodeIfPresent(Bool.self, forKey: .needsIdentityReconciliation)) ?? false
        displayName = try? c.decodeIfPresent(String.self, forKey: .displayName)
        displaySource = try? c.decodeIfPresent(String.self, forKey: .displaySource)
    }

    public var effectiveDisplayName: String? {
        if let name = displayName?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty {
            return name
        }
        return subscriptionTag ?? apiChannelTag
    }

    public var compactTierBadge: String? {
        SubscriptionTierDisplay.compactHeaderBadge(plan: plan, monthlyFee: monthlyFee, currency: currency)
    }

    public var hasBindingConflict: Bool {
        let reason = conflictReason?.trimmingCharacters(in: .whitespacesAndNewlines)
        return reason?.isEmpty == false || billingModel == "unknown" || ccStatus == "conflict"
            || needsIdentityReconciliation
    }

    public var needsMultiplierConfirmation: Bool {
        billingModel == "payg" && !multiplierConfirmed
    }

    public var friendlyConflictLabel: String? {
        guard hasBindingConflict else { return nil }
        if let conflictReason {
            return Self.conflictMessage(conflictReason) ?? "渠道或账号绑定存在冲突，请核对 CC Switch 与策略配置。"
        }
        if needsIdentityReconciliation {
            return "CC Switch 订阅卡片尚未完成账号核对，已暂停沿用旧卡订阅额度，请重新核对当前账号。"
        }
        return ccStatus == "conflict"
            ? "CC Switch 中存在多张活跃卡片，请先在 CC Switch 中仅保留一张当前卡片。"
            : "当前计费模式存在冲突，已暂停自动派发。"
    }

    fileprivate static func conflictMessage(_ reason: String) -> String? {
        switch reason {
        case "native_mode_mismatch":
            return "CC Switch 卡片与本机原生登录态或自定义端点冲突，已暂停自动派发，请检查登录方式与环境变量。"
        case "native_account_mismatch":
            return "检测到本机实际登录账号与 CC Switch 当前卡片不一致，统计已隔离，请核对当前登录账号。"
        case "cc_switch_conflict":
            return "CC Switch 中存在多张活跃卡片，请先在 CC Switch 中仅保留一张当前卡片。"
        case "channel_conflict":
            return "API 渠道映射存在冲突，请打开「渠道」核对并重新绑定当前卡片。"
        case "subscription_identity_reconciliation_required":
            return "CC Switch 当前订阅卡片尚未完成账号核对，请点击「待认领」或刷新额度完成关联。"
        case "binding_transition_pending":
            return "CC Switch 卡片正在切换中，请稍候刷新；若持续出现，请先重启旧版宿主，再点击「探测额度」尝试恢复。"
        case "cc_switch_unclassified_card":
            return "CC Switch 当前卡片未标注官方或第三方类型，已暂停自动派发，请核对卡片配置。"
        case "cc_switch_card_classification_conflict":
            return "CC Switch 卡片类型元数据存在冲突，请检查卡片配置。"
        case "incompatible_channel_pricing_mode":
            return "第三方 API 卡片必须配置明确倍率，不能使用官方直连价表。"
        default: return nil
        }
    }
}

public struct ApiChannelProfileSummary: Codable, Sendable, Equatable, Identifiable {
    public let tag: String
    public let kind: String
    public let displayName: String?
    public let pricingMode: String
    public let multiplier: String?
    public let bound: Bool
    public let isDefault: Bool

    public var id: String { tag }

    enum CodingKeys: String, CodingKey {
        case tag, kind, multiplier, bound
        case displayName = "display_name"
        case pricingMode = "pricing_mode"
        case isDefault = "is_default"
    }

    public init(
        tag: String,
        kind: String,
        displayName: String? = nil,
        pricingMode: String,
        multiplier: String? = nil,
        bound: Bool = false,
        isDefault: Bool = false
    ) {
        self.tag = tag
        self.kind = kind
        self.displayName = displayName
        self.pricingMode = pricingMode
        self.multiplier = multiplier
        self.bound = bound
        self.isDefault = isDefault
    }

    public var pricingDescription: String {
        switch pricingMode {
        case "official_cny_table":
            return "官方人民币价表"
        case "official_usd":
            return "官方美元直连"
        case "cny_per_official_usd":
            if let m = multiplier { return "\(m) 倍率" }
            return "倍率计价"
        default:
            return pricingMode
        }
    }
}

public struct ApiChannelQuarantineSummary: Codable, Sendable, Equatable, Identifiable {
    public let bucket: String
    public let count: Int
    public let source: String?
    public let status: String
    public let reason: String?

    public var id: String { bucket }

    public init(bucket: String, count: Int, source: String? = nil, status: String = "quarantined", reason: String? = nil) {
        self.bucket = bucket
        self.count = count
        self.source = source
        self.status = status
        self.reason = reason
    }
}

public struct ApiChannelSummary: Codable, Sendable, Equatable {
    public let generation: Int
    public let activeTag: String
    public let activeKind: String?
    public let activeDisplayName: String?
    public let activePricingMode: String?
    public let activeMultiplier: String?
    public let bindingState: String
    public let bindingSource: String?
    public let conflictReason: String?
    public let profiles: [ApiChannelProfileSummary]
    public let quarantined: [ApiChannelQuarantineSummary]

    enum CodingKeys: String, CodingKey {
        case generation, profiles, quarantined
        case activeTag = "active_tag"
        case activeKind = "active_kind"
        case activeDisplayName = "active_display_name"
        case activePricingMode = "active_pricing_mode"
        case activeMultiplier = "active_multiplier"
        case bindingState = "binding_state"
        case bindingSource = "binding_source"
        case conflictReason = "conflict_reason"
    }

    public init(
        generation: Int = 0,
        activeTag: String,
        activeKind: String? = nil,
        activeDisplayName: String? = nil,
        activePricingMode: String? = nil,
        activeMultiplier: String? = nil,
        bindingState: String = "matched",
        bindingSource: String? = nil,
        conflictReason: String? = nil,
        profiles: [ApiChannelProfileSummary] = [],
        quarantined: [ApiChannelQuarantineSummary] = []
    ) {
        self.generation = generation
        self.activeTag = activeTag
        self.activeKind = activeKind
        self.activeDisplayName = activeDisplayName
        self.activePricingMode = activePricingMode
        self.activeMultiplier = activeMultiplier
        self.bindingState = bindingState
        self.bindingSource = bindingSource
        self.conflictReason = conflictReason
        self.profiles = profiles
        self.quarantined = quarantined
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        generation = try c.decodeIfPresent(Int.self, forKey: .generation) ?? 0
        activeTag = try c.decode(String.self, forKey: .activeTag)
        activeKind = try c.decodeIfPresent(String.self, forKey: .activeKind)
        activeDisplayName = try c.decodeIfPresent(String.self, forKey: .activeDisplayName)
        activePricingMode = try c.decodeIfPresent(String.self, forKey: .activePricingMode)
        activeMultiplier = try c.decodeIfPresent(String.self, forKey: .activeMultiplier)
        bindingState = try c.decodeIfPresent(String.self, forKey: .bindingState) ?? "matched"
        bindingSource = try c.decodeIfPresent(String.self, forKey: .bindingSource)
        conflictReason = try c.decodeIfPresent(String.self, forKey: .conflictReason)
        profiles = try c.decodeIfPresent([ApiChannelProfileSummary].self, forKey: .profiles) ?? []
        quarantined = try c.decodeIfPresent([ApiChannelQuarantineSummary].self, forKey: .quarantined) ?? []
    }

    public var isAlertState: Bool {
        bindingState == "conflict" || bindingState == "quarantined" || bindingState == "unconfigured"
    }

    public var friendlyLabel: String {
        let name = activeDisplayName ?? activeTag
        let pricingPart: String
        switch activePricingMode {
        case "official_cny_table":
            pricingPart = "官方人民币价表"
        case "official_usd":
            pricingPart = "官方美元直连"
        case "cny_per_official_usd":
            pricingPart = activeMultiplier.map { "\($0) 倍率" } ?? "倍率计价"
        default:
            pricingPart = bindingState == "quarantined" ? "未绑定新卡"
                : (bindingState == "conflict" ? "渠道冲突"
                    : (bindingState == "unconfigured" ? "待确认倍率" : "未配置"))
        }
        let sourceSuffix = bindingSource == "cc_switch" ? "（随 CC Switch）" : ""
        return "\(name) · \(pricingPart)\(sourceSuffix)"
    }
}

public struct ChannelBreakdownEntry: Codable, Sendable, Equatable, Identifiable {
    public let tag: String
    public let kind: String?
    public let displayName: String?
    public let pricingMode: String?
    public let multiplier: String?
    public let records: Int
    public let officialUsd: String
    public let cashCny: String
    public let cashUsd: String

    public var id: String { "\(tag)|\(pricingMode ?? "")|\(multiplier ?? "")" }

    enum CodingKeys: String, CodingKey {
        case tag, kind, multiplier
        case displayName = "display_name"
        case pricingMode = "pricing_mode"
        case pricedRecords = "priced_records"
        case records
        case baseUsd = "base_usd"
        case officialUsd = "official_usd"
        case cashCny = "cash_cny"
        case cashUsd = "cash_usd"
    }

    public init(
        tag: String,
        kind: String? = nil,
        displayName: String? = nil,
        pricingMode: String? = nil,
        multiplier: String? = nil,
        records: Int = 0,
        officialUsd: String = "0",
        cashCny: String = "0",
        cashUsd: String = "0"
    ) {
        self.tag = tag
        self.kind = kind
        self.displayName = displayName
        self.pricingMode = pricingMode
        self.multiplier = multiplier
        self.records = records
        self.officialUsd = officialUsd
        self.cashCny = cashCny
        self.cashUsd = cashUsd
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        tag = try c.decode(String.self, forKey: .tag)
        kind = try c.decodeIfPresent(String.self, forKey: .kind)
        displayName = try c.decodeIfPresent(String.self, forKey: .displayName)
        pricingMode = try c.decodeIfPresent(String.self, forKey: .pricingMode)
        multiplier = try c.decodeIfPresent(String.self, forKey: .multiplier)
        records = try c.decodeIfPresent(Int.self, forKey: .pricedRecords)
            ?? c.decodeIfPresent(Int.self, forKey: .records)
            ?? 0
        officialUsd = try c.decodeIfPresent(String.self, forKey: .baseUsd)
            ?? c.decodeIfPresent(String.self, forKey: .officialUsd)
            ?? "0"
        cashCny = try c.decodeIfPresent(String.self, forKey: .cashCny) ?? "0"
        cashUsd = try c.decodeIfPresent(String.self, forKey: .cashUsd) ?? "0"
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(tag, forKey: .tag)
        try c.encodeIfPresent(kind, forKey: .kind)
        try c.encodeIfPresent(displayName, forKey: .displayName)
        try c.encodeIfPresent(pricingMode, forKey: .pricingMode)
        try c.encodeIfPresent(multiplier, forKey: .multiplier)
        try c.encode(records, forKey: .pricedRecords)
        try c.encode(officialUsd, forKey: .baseUsd)
        try c.encode(cashCny, forKey: .cashCny)
        try c.encode(cashUsd, forKey: .cashUsd)
    }

    public var label: String {
        let title = displayName ?? (kind == "official" ? "官方 API" : tag)
        if pricingMode == "cny_per_official_usd", let m = multiplier {
            return "\(title)（\(m) 倍率）"
        }
        if pricingMode == "official_cny_table" {
            return "\(title)（官方价表）"
        }
        return title
    }
}

public struct ChannelBindResult: Codable, Sendable, Equatable {
    public let provider: String
    public let tag: String
    public let source: String?
    public let shortId: String?
    public let generation: Int
    public let status: String

    public init(
        provider: String,
        tag: String,
        source: String? = nil,
        shortId: String? = nil,
        generation: Int = 0,
        status: String = "bound"
    ) {
        self.provider = provider
        self.tag = tag
        self.source = source
        self.shortId = shortId
        self.generation = generation
        self.status = status
    }

    enum CodingKeys: String, CodingKey {
        case provider, tag, source, generation, status
        case shortId = "short_id"
    }
}

public struct ChannelClaimResult: Codable, Sendable, Equatable {
    public let provider: String
    public let bucket: String
    public let targetTag: String
    public let targetKind: String?
    public let targetPricingMode: String?
    public let effectiveMultiplier: String?
    public let generation: Int
    public let matchedUnits: Int
    public let currentBookedCny: String
    public let projectedCny: String
    public let deltaCny: String
    public let changesActiveChannel: Bool
    public let applied: Bool
    public let claimDigest: String?

    public init(
        provider: String,
        bucket: String,
        targetTag: String,
        targetKind: String? = nil,
        targetPricingMode: String? = nil,
        effectiveMultiplier: String? = nil,
        generation: Int = 0,
        matchedUnits: Int = 0,
        currentBookedCny: String = "0",
        projectedCny: String = "0",
        deltaCny: String = "0",
        changesActiveChannel: Bool = false,
        applied: Bool = false,
        claimDigest: String? = nil
    ) {
        self.provider = provider
        self.bucket = bucket
        self.targetTag = targetTag
        self.targetKind = targetKind
        self.targetPricingMode = targetPricingMode
        self.effectiveMultiplier = effectiveMultiplier
        self.generation = generation
        self.matchedUnits = matchedUnits
        self.currentBookedCny = currentBookedCny
        self.projectedCny = projectedCny
        self.deltaCny = deltaCny
        self.changesActiveChannel = changesActiveChannel
        self.applied = applied
        self.claimDigest = claimDigest
    }

    enum CodingKeys: String, CodingKey {
        case provider, bucket, generation, applied
        case targetTag = "target_tag"
        case targetKind = "target_kind"
        case targetPricingMode = "target_pricing_mode"
        case effectiveMultiplier = "effective_multiplier"
        case matchedUnits = "matched_units"
        case currentBookedCny = "current_booked_cny"
        case projectedCny = "projected_cny"
        case deltaCny = "delta_cny"
        case changesActiveChannel = "changes_active_channel"
        case claimDigest = "claim_digest"
    }
}

public struct DelegationCountsSummary: Codable, Sendable, Equatable {
    public let running: Int
    public let awaitingClose: Int
    public let hostManaged: Int
    public let historical: Int
    public let takenOver: Int
    public let closed: Int
    public let intervened: Int
    public let halted: Int
    public let unknown: Int
    public let attention: Int
    public let open: Int
    public let total: Int

    enum CodingKeys: String, CodingKey {
        case running
        case awaitingClose = "awaiting_close"
        case hostManaged = "host_managed"
        case historical
        case takenOver = "taken_over"
        case closed
        case intervened
        case halted
        case unknown
        case attention
        case open
        case total
    }

    public init(
        running: Int = 0,
        awaitingClose: Int = 0,
        hostManaged: Int = 0,
        historical: Int = 0,
        takenOver: Int = 0,
        closed: Int = 0,
        intervened: Int = 0,
        halted: Int = 0,
        unknown: Int = 0,
        attention: Int = 0,
        open: Int = 0,
        total: Int = 0
    ) {
        self.running = running
        self.awaitingClose = awaitingClose
        self.hostManaged = hostManaged
        self.historical = historical
        self.takenOver = takenOver
        self.closed = closed
        self.intervened = intervened
        self.halted = halted
        self.unknown = unknown
        self.attention = attention
        self.open = open
        self.total = total
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        running = (try? c.decodeIfPresent(Int.self, forKey: .running)) ?? 0
        awaitingClose = (try? c.decodeIfPresent(Int.self, forKey: .awaitingClose)) ?? 0
        hostManaged = (try? c.decodeIfPresent(Int.self, forKey: .hostManaged)) ?? 0
        historical = (try? c.decodeIfPresent(Int.self, forKey: .historical)) ?? 0
        takenOver = (try? c.decodeIfPresent(Int.self, forKey: .takenOver)) ?? 0
        closed = (try? c.decodeIfPresent(Int.self, forKey: .closed)) ?? 0
        intervened = (try? c.decodeIfPresent(Int.self, forKey: .intervened)) ?? 0
        halted = (try? c.decodeIfPresent(Int.self, forKey: .halted)) ?? 0
        unknown = (try? c.decodeIfPresent(Int.self, forKey: .unknown)) ?? 0
        attention = (try? c.decodeIfPresent(Int.self, forKey: .attention)) ?? 0
        open = (try? c.decodeIfPresent(Int.self, forKey: .open)) ?? 0
        total = (try? c.decodeIfPresent(Int.self, forKey: .total)) ?? 0
    }

    public func count(for lifecycle: DelegationLifecycle) -> Int {
        switch lifecycle {
        case .running: return running
        case .awaitingClose: return awaitingClose
        case .hostManaged: return hostManaged
        case .historical: return historical
        case .takenOver: return takenOver
        case .closed: return closed
        case .intervened: return intervened
        case .halted: return halted
        case .unknown: return unknown
        }
    }
}

/// Top-level snapshot returned by `chancery control --state-dir <ROOT> --json`.
/// The current CLI reads control-plane/1 snapshots from mode-b/2 state roots.
public struct ControlSnapshot: Codable, Sendable, Equatable {
    public let contractVersion: String?
    public let controlCapabilities: ControlCapabilities?
    public let stateRootId: String
    public let asOf: String
    public let routeId: String?
    public let health: ControlHealth?
    public var policy: PolicySummary
    public let slots: SlotsSummary
    public let tasks: [TaskSummary]
    public let waitingForApproval: Int
    public var recentUsage: [String: ProviderRecentUsage]
    public var apiChannels: [String: ApiChannelSummary]?
    public let taskUsage: [TaskUsageEntry]
    public let programs: [String: ProgramStatus]
    public var nativeQuota: [String: NativeQuotaProvider]
    public var quotaScope: String?
    public let refreshErrors: [String: ControlErrorBody]?
    public var observationsPending: ObservationsPending?
    public let sessions: [NativeSessionSummary]?
    public var delegations: [DelegationNode]?
    public let sessionsCount: Int?
    public let delegationsTotal: Int?
    public let delegationsTruncated: Bool?
    public let delegationCounts: DelegationCountsSummary?
    public let haltSnapshot: HaltSnapshot?
    public let pricing: PricingSummary?
    public let quotaAlerts: [QuotaAlert]?
    public let leadQuotaAlert: QuotaAlert?
    public let resources: ResourcesInventory?
    public let capacityCalibration: [CapacityCalibrationRow]?
    public let allocationRecommendations: [AllocationRecommendation]?
    public var subscriptionTags: [String: ProviderSubscriptionTags]?
    public let subscriptionEconomics: SubscriptionEconomicsSnapshot?
    public let pacing: [TagPacingView]?
    public let spilloverActive: Bool?
    public var providerBindings: [String: ProviderBindingSummary]?

    public init(
        contractVersion: String? = nil,
        controlCapabilities: ControlCapabilities? = nil,
        stateRootId: String,
        asOf: String,
        routeId: String? = nil,
        health: ControlHealth? = nil,
        policy: PolicySummary,
        slots: SlotsSummary,
        tasks: [TaskSummary] = [],
        waitingForApproval: Int = 0,
        recentUsage: [String: ProviderRecentUsage] = [:],
        apiChannels: [String: ApiChannelSummary]? = nil,
        taskUsage: [TaskUsageEntry] = [],
        programs: [String: ProgramStatus] = [:],
        nativeQuota: [String: NativeQuotaProvider] = [:],
        quotaScope: String? = nil,
        refreshErrors: [String: ControlErrorBody]? = nil,
        observationsPending: ObservationsPending? = nil,
        sessions: [NativeSessionSummary]? = nil,
        delegations: [DelegationNode]? = nil,
        sessionsCount: Int? = nil,
        delegationsTotal: Int? = nil,
        delegationsTruncated: Bool? = nil,
        delegationCounts: DelegationCountsSummary? = nil,
        haltSnapshot: HaltSnapshot? = nil,
        pricing: PricingSummary? = nil,
        quotaAlerts: [QuotaAlert]? = nil,
        leadQuotaAlert: QuotaAlert? = nil,
        resources: ResourcesInventory? = nil,
        capacityCalibration: [CapacityCalibrationRow]? = nil,
        allocationRecommendations: [AllocationRecommendation]? = nil,
        subscriptionTags: [String: ProviderSubscriptionTags]? = nil,
        subscriptionEconomics: SubscriptionEconomicsSnapshot? = nil,
        pacing: [TagPacingView]? = nil,
        spilloverActive: Bool? = nil,
        providerBindings: [String: ProviderBindingSummary]? = nil
    ) {
        self.contractVersion = contractVersion
        self.controlCapabilities = controlCapabilities
        self.stateRootId = stateRootId
        self.asOf = asOf
        self.routeId = routeId
        self.health = health
        self.policy = policy
        self.slots = slots
        self.tasks = tasks
        self.waitingForApproval = waitingForApproval
        self.recentUsage = recentUsage
        self.apiChannels = apiChannels
        self.taskUsage = taskUsage
        self.programs = programs
        self.nativeQuota = nativeQuota
        self.quotaScope = quotaScope
        self.refreshErrors = refreshErrors
        self.observationsPending = observationsPending
        self.sessions = sessions
        self.delegations = delegations
        self.sessionsCount = sessionsCount
        self.delegationsTotal = delegationsTotal
        self.delegationsTruncated = delegationsTruncated
        self.delegationCounts = delegationCounts
        self.haltSnapshot = haltSnapshot
        self.pricing = pricing
        self.quotaAlerts = quotaAlerts
        self.leadQuotaAlert = leadQuotaAlert
        self.resources = resources
        self.capacityCalibration = capacityCalibration
        self.allocationRecommendations = allocationRecommendations
        self.subscriptionTags = subscriptionTags
        self.subscriptionEconomics = subscriptionEconomics
        self.pacing = pacing
        self.spilloverActive = spilloverActive
        self.providerBindings = providerBindings
    }

    enum CodingKeys: String, CodingKey {
        case contractVersion = "contract_version"
        case controlCapabilities = "control_capabilities"
        case stateRootId = "state_root_id"
        case asOf = "as_of"
        case routeId = "route_id"
        case health
        case policy
        case slots
        case tasks
        case waitingForApproval = "waiting_for_approval"
        case recentUsage = "recent_usage"
        case apiChannels = "api_channels"
        case taskUsage = "task_usage"
        case programs
        case nativeQuota = "native_quota"
        case quotaScope = "quota_scope"
        case refreshErrors = "refresh_errors"
        case observationsPending = "observations_pending"
        case sessions
        case delegations
        case sessionsCount = "sessions_count"
        case delegationsTotal = "delegations_total"
        case delegationsTruncated = "delegations_truncated"
        case delegationCounts = "delegation_counts"
        case haltSnapshot = "halt_snapshot"
        case pricing
        case quotaAlerts = "quota_alerts"
        case leadQuotaAlert = "lead_quota_alert"
        case resources
        case capacityCalibration = "capacity_calibration"
        case allocationRecommendations = "allocation_recommendations"
        case subscriptionTags = "subscription_tags"
        case subscriptionEconomics = "subscription_economics"
        case pacing
        case spilloverActive = "spillover_active"
        case providerBindings = "provider_bindings"
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        contractVersion = try c.decodeIfPresent(String.self, forKey: .contractVersion)
        controlCapabilities = try? c.decodeIfPresent(ControlCapabilities.self, forKey: .controlCapabilities)
        stateRootId = try c.decode(String.self, forKey: .stateRootId)
        asOf = try c.decode(String.self, forKey: .asOf)
        routeId = try c.decodeIfPresent(String.self, forKey: .routeId)
        health = try c.decodeIfPresent(ControlHealth.self, forKey: .health)
        policy = try c.decode(PolicySummary.self, forKey: .policy)
        slots = try c.decode(SlotsSummary.self, forKey: .slots)
        tasks = try c.decodeIfPresent([TaskSummary].self, forKey: .tasks) ?? []
        waitingForApproval = try c.decodeIfPresent(Int.self, forKey: .waitingForApproval) ?? 0
        recentUsage = try c.decodeIfPresent([String: ProviderRecentUsage].self, forKey: .recentUsage) ?? [:]
        apiChannels = try? c.decodeIfPresent([String: ApiChannelSummary].self, forKey: .apiChannels)
        taskUsage = try c.decodeIfPresent([TaskUsageEntry].self, forKey: .taskUsage) ?? []
        programs = try c.decodeIfPresent([String: ProgramStatus].self, forKey: .programs) ?? [:]
        nativeQuota = try c.decodeIfPresent([String: NativeQuotaProvider].self, forKey: .nativeQuota) ?? [:]
        quotaScope = try c.decodeIfPresent(String.self, forKey: .quotaScope)
        refreshErrors = try c.decodeIfPresent([String: ControlErrorBody].self, forKey: .refreshErrors)
        observationsPending = try c.decodeIfPresent(ObservationsPending.self, forKey: .observationsPending)
        sessions = try c.decodeIfPresent([NativeSessionSummary].self, forKey: .sessions)
        delegations = try c.decodeIfPresent([DelegationNode].self, forKey: .delegations)
        sessionsCount = try? c.decodeIfPresent(Int.self, forKey: .sessionsCount)
        delegationsTotal = try? c.decodeIfPresent(Int.self, forKey: .delegationsTotal)
        delegationsTruncated = try? c.decodeIfPresent(Bool.self, forKey: .delegationsTruncated)
        delegationCounts = try? c.decodeIfPresent(DelegationCountsSummary.self, forKey: .delegationCounts)
        haltSnapshot = try c.decodeIfPresent(HaltSnapshot.self, forKey: .haltSnapshot)
        // Additive Wave 3A-3H enrichments degrade to nil on malformed data without failing snapshot decode.
        pricing = try? c.decodeIfPresent(PricingSummary.self, forKey: .pricing)
        quotaAlerts = try? c.decodeIfPresent([QuotaAlert].self, forKey: .quotaAlerts)
        leadQuotaAlert = try? c.decodeIfPresent(QuotaAlert.self, forKey: .leadQuotaAlert)
        resources = try? c.decodeIfPresent(ResourcesInventory.self, forKey: .resources)
        capacityCalibration = try? c.decodeIfPresent([CapacityCalibrationRow].self, forKey: .capacityCalibration)
        allocationRecommendations = try? c.decodeIfPresent([AllocationRecommendation].self, forKey: .allocationRecommendations)
        subscriptionTags = try? c.decodeIfPresent([String: ProviderSubscriptionTags].self, forKey: .subscriptionTags)
        subscriptionEconomics = try? c.decodeIfPresent(SubscriptionEconomicsSnapshot.self, forKey: .subscriptionEconomics)
        pacing = try? c.decodeIfPresent([TagPacingView].self, forKey: .pacing)
        spilloverActive = try? c.decodeIfPresent(Bool.self, forKey: .spilloverActive)
        providerBindings = try? c.decodeIfPresent([String: ProviderBindingSummary].self, forKey: .providerBindings)
    }

    public var effectiveHealthStatus: String {
        health?.status ?? "ok"
    }

    public var activeOverrides: [TemporaryRule] {
        policy.activeOverrides ?? []
    }

    public var pendingObservationsCount: Int {
        observationsPending?.count ?? 0
    }

    public var attentionDelegations: [DelegationNode] {
        (delegations ?? []).filter { $0.requiresAttention }
    }

    public func count(_ lifecycle: DelegationLifecycle) -> Int {
        if let delegationCounts {
            return delegationCounts.count(for: lifecycle)
        }
        return (delegations ?? []).lazy.filter { $0.lifecycle == lifecycle }.count
    }

    public var runningCount: Int {
        if let delegationCounts { return delegationCounts.running }
        guard delegations?.contains(where: { $0.inFlight != nil }) == true else { return tasks.count }
        return count(.running)
    }

    public var awaitingCloseCount: Int { count(.awaitingClose) }

    public var openDelegationsCount: Int {
        if let delegationCounts { return delegationCounts.open }
        return (delegations ?? []).filter { $0.state == "active" }.count
    }

    public var closedDelegationsCount: Int {
        if let delegationCounts { return delegationCounts.closed }
        return (delegations ?? []).filter { $0.state == "closed" }.count
    }

    public var effectiveSessionsCount: Int {
        sessionsCount ?? sessions?.count ?? 0
    }

    public var effectiveDelegationsTotal: Int {
        delegationsTotal ?? delegations?.count ?? 0
    }

    public var isDelegationsTruncated: Bool {
        delegationsTruncated == true
    }
}

public struct ControlHealth: Codable, Sendable, Equatable {
    public let status: String
    public let reason: String?

    public init(status: String, reason: String? = nil) {
        self.status = status
        self.reason = reason
    }
}

public struct PolicySummary: Codable, Sendable, Equatable {
    public let revision: String
    public let source: String
    public var activeOverrides: [TemporaryRule]?
    public let capabilities: CapabilityPolicySummary?
    public let delegation: PolicyDelegationSummary?
    public var budgets: [String: BudgetConfig]?

    enum CodingKeys: String, CodingKey {
        case revision
        case source
        case activeOverrides = "active_overrides"
        case capabilities
        case delegation
        case budgets
    }

    public init(
        revision: String,
        source: String,
        activeOverrides: [TemporaryRule]? = nil,
        capabilities: CapabilityPolicySummary? = nil,
        delegation: PolicyDelegationSummary? = nil,
        budgets: [String: BudgetConfig]? = nil
    ) {
        self.revision = revision
        self.source = source
        self.activeOverrides = activeOverrides
        self.capabilities = capabilities
        self.delegation = delegation
        self.budgets = budgets
    }

    public var effectiveBudgets: [String: BudgetConfig] {
        budgets ?? delegation?.budget ?? [:]
    }
}

public struct PolicyDelegationSummary: Codable, Sendable, Equatable {
    public let budget: [String: BudgetConfig]?

    public init(budget: [String: BudgetConfig]? = nil) {
        self.budget = budget
    }
}

public struct BudgetConfig: Codable, Sendable, Equatable {
    public let maxTokens5h: Int?
    public let maxTokens24h: Int?
    public let maxRuns5h: Int?
    public let maxRuns24h: Int?
    public let maxCostUsd24h: String?
    public let maxCostUsd7d: String?
    public let maxCostUsdMonth: String?
    public let maxCostCny24h: String?
    public let maxCostCny7d: String?
    public let maxCostCnyMonth: String?
    public let costBasis: String?
    public let timezone: String?
    public let note: String?

    public init(merging update: BudgetUpdateRequest, into old: BudgetConfig? = nil) {
        maxTokens5h = update.maxTokens5h ?? old?.maxTokens5h
        maxTokens24h = update.maxTokens24h ?? old?.maxTokens24h
        maxRuns5h = update.maxRuns5h ?? old?.maxRuns5h
        maxRuns24h = update.maxRuns24h ?? old?.maxRuns24h
        // Atomic same-period USD <-> CNY replacement and single-period clear.
        maxCostUsd24h = update.clearCost24h || update.maxCostCny24h != nil ? nil : (update.maxCostUsd24h ?? old?.maxCostUsd24h)
        maxCostUsd7d = update.clearCost7d || update.maxCostCny7d != nil ? nil : (update.maxCostUsd7d ?? old?.maxCostUsd7d)
        maxCostUsdMonth = update.clearCostMonth || update.maxCostCnyMonth != nil ? nil : (update.maxCostUsdMonth ?? old?.maxCostUsdMonth)
        maxCostCny24h = update.clearCost24h || update.maxCostUsd24h != nil ? nil : (update.maxCostCny24h ?? old?.maxCostCny24h)
        maxCostCny7d = update.clearCost7d || update.maxCostUsd7d != nil ? nil : (update.maxCostCny7d ?? old?.maxCostCny7d)
        maxCostCnyMonth = update.clearCostMonth || update.maxCostUsdMonth != nil ? nil : (update.maxCostCnyMonth ?? old?.maxCostCnyMonth)
        let hasCny = (maxCostCny24h ?? maxCostCny7d ?? maxCostCnyMonth) != nil
        costBasis = hasCny ? "adjusted" : old?.costBasis
        timezone = update.timezone ?? old?.timezone
        note = update.note ?? old?.note
    }

    public var hasCnyCostLimit: Bool {
        maxCostCny24h != nil || maxCostCny7d != nil || maxCostCnyMonth != nil
    }

    public var hasUsdCostLimit: Bool {
        maxCostUsd24h != nil || maxCostUsd7d != nil || maxCostUsdMonth != nil
    }

    public var hasCostLimit: Bool {
        hasCnyCostLimit || hasUsdCostLimit
    }

    public var preferredBudgetCurrency: DisplayCurrency {
        if hasCnyCostLimit { return .cny }
        if hasUsdCostLimit { return .usd }
        return .cny
    }

    public var hasAnyLimit: Bool {
        hasCostLimit || maxRuns5h != nil || maxRuns24h != nil || maxTokens5h != nil || maxTokens24h != nil
    }

    enum CodingKeys: String, CodingKey {
        case maxTokens5h = "max_tokens_5h"
        case maxTokens24h = "max_tokens_24h"
        case maxRuns5h = "max_runs_5h"
        case maxRuns24h = "max_runs_24h"
        case maxCostUsd24h = "max_cost_usd_24h"
        case maxCostUsd7d = "max_cost_usd_7d"
        case maxCostUsdMonth = "max_cost_usd_month"
        case maxCostCny24h = "max_cost_cny_24h"
        case maxCostCny7d = "max_cost_cny_7d"
        case maxCostCnyMonth = "max_cost_cny_month"
        case costBasis = "cost_basis"
        case timezone
        case note
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        maxTokens5h = try c.decodeIfPresent(Int.self, forKey: .maxTokens5h)
        maxTokens24h = try c.decodeIfPresent(Int.self, forKey: .maxTokens24h)
        maxRuns5h = try c.decodeIfPresent(Int.self, forKey: .maxRuns5h)
        maxRuns24h = try c.decodeIfPresent(Int.self, forKey: .maxRuns24h)
        maxCostUsd24h = Self.decodeDecimalString(c, .maxCostUsd24h)
        maxCostUsd7d = Self.decodeDecimalString(c, .maxCostUsd7d)
        maxCostUsdMonth = Self.decodeDecimalString(c, .maxCostUsdMonth)
        maxCostCny24h = Self.decodeDecimalString(c, .maxCostCny24h)
        maxCostCny7d = Self.decodeDecimalString(c, .maxCostCny7d)
        maxCostCnyMonth = Self.decodeDecimalString(c, .maxCostCnyMonth)
        costBasis = try? c.decodeIfPresent(String.self, forKey: .costBasis)
        timezone = try c.decodeIfPresent(String.self, forKey: .timezone)
        note = try c.decodeIfPresent(String.self, forKey: .note)
    }

    private static func decodeDecimalString(_ c: KeyedDecodingContainer<CodingKeys>, _ key: CodingKeys) -> String? {
        if let str = try? c.decodeIfPresent(String.self, forKey: key) {
            return str
        }
        if let num = try? c.decodeIfPresent(Double.self, forKey: key) {
            return String(format: "%.2f", num)
        }
        return nil
    }
}

public struct TemporaryRule: Codable, Sendable, Equatable, Identifiable {
    public let id: String
    public let status: String
    public let kind: String
    public let provider: String
    public let model: String?
    public let effort: String?
    public let tier: String?
    public let maxActive: Int?
    public let modelOrigin: String?
    public let note: String?
    public let createdAt: String
    public let expiresAt: String
    public let remainingSeconds: Int
    public let revokedAt: String?

    enum CodingKeys: String, CodingKey {
        case id
        case status
        case kind
        case provider
        case model
        case effort
        case tier
        case maxActive = "max_active"
        case modelOrigin = "model_origin"
        case note
        case createdAt = "created_at"
        case expiresAt = "expires_at"
        case remainingSeconds = "remaining_seconds"
        case revokedAt = "revoked_at"
    }

    public init(
        id: String,
        status: String,
        kind: String,
        provider: String,
        model: String? = nil,
        effort: String? = nil,
        tier: String? = nil,
        maxActive: Int? = nil,
        modelOrigin: String? = nil,
        note: String? = nil,
        createdAt: String,
        expiresAt: String,
        remainingSeconds: Int,
        revokedAt: String? = nil
    ) {
        self.id = id
        self.status = status
        self.kind = kind
        self.provider = provider
        self.model = model
        self.effort = effort
        self.tier = tier
        self.maxActive = maxActive
        self.modelOrigin = modelOrigin
        self.note = note
        self.createdAt = createdAt
        self.expiresAt = expiresAt
        self.remainingSeconds = remainingSeconds
        self.revokedAt = revokedAt
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decodeIfPresent(String.self, forKey: .id) ?? "preview"
        status = try c.decode(String.self, forKey: .status)
        kind = try c.decode(String.self, forKey: .kind)
        provider = try c.decodeIfPresent(String.self, forKey: .provider) ?? "*"
        model = try c.decodeIfPresent(String.self, forKey: .model)
        effort = try c.decodeIfPresent(String.self, forKey: .effort)
        tier = try c.decodeIfPresent(String.self, forKey: .tier)
        maxActive = try c.decodeIfPresent(Int.self, forKey: .maxActive)
        modelOrigin = try c.decodeIfPresent(String.self, forKey: .modelOrigin)
        note = try c.decodeIfPresent(String.self, forKey: .note)
        createdAt = try c.decode(String.self, forKey: .createdAt)
        expiresAt = try c.decode(String.self, forKey: .expiresAt)
        remainingSeconds = try c.decodeIfPresent(Int.self, forKey: .remainingSeconds) ?? 0
        revokedAt = try c.decodeIfPresent(String.self, forKey: .revokedAt)
    }

    public var scopeSummary: String {
        var parts: [String] = []
        if provider == "*" {
            parts.append("全部宿主")
        } else {
            parts.append(provider == "grok" ? "Grok Build" : provider)
        }
        if let modelOrigin { parts.append("origin=\(modelOrigin)") }
        if let model { parts.append(ModelDisplay.label(model)) }
        if let effort { parts.append("effort=\(effort)") }
        if let tier { parts.append("tier=\(tier)") }
        if let maxActive { parts.append("max=\(maxActive)") }
        return parts.joined(separator: " / ")
    }
}

public struct CapabilityPolicySummary: Codable, Sendable, Equatable {
    public let tiers: [CapabilityTierSummary]
    public let hardBans: [HardBanSummary]
    public let caveats: [CaveatSummary]

    enum CodingKeys: String, CodingKey {
        case tiers
        case hardBans = "hard_bans"
        case caveats
    }

    public init(
        tiers: [CapabilityTierSummary] = [],
        hardBans: [HardBanSummary] = [],
        caveats: [CaveatSummary] = []
    ) {
        self.tiers = tiers
        self.hardBans = hardBans
        self.caveats = caveats
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        tiers = try c.decodeIfPresent([CapabilityTierSummary].self, forKey: .tiers) ?? []
        hardBans = try c.decodeIfPresent([HardBanSummary].self, forKey: .hardBans) ?? []
        caveats = try c.decodeIfPresent([CaveatSummary].self, forKey: .caveats) ?? []
    }
}

public struct CapabilityTierSummary: Codable, Sendable, Equatable, Identifiable {
    public let id: String
    public let qualified: [ModelSpecSummary]
    public let note: String?

    enum CodingKeys: String, CodingKey {
        case id, qualified, note
    }

    public init(id: String, qualified: [ModelSpecSummary], note: String? = nil) {
        self.id = id
        self.qualified = qualified
        self.note = note
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        qualified = try c.decodeIfPresent([ModelSpecSummary].self, forKey: .qualified) ?? []
        note = try c.decodeIfPresent(String.self, forKey: .note)
    }
}

/// Display only. Preserve wire identifiers in commands, matching and stored snapshots.
public enum ModelDisplay {
    public static func label(_ raw: String) -> String {
        var text = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if let start = text.range(of: #"\[\s*""#, options: .regularExpression)?.lowerBound {
            guard let end = text[start...].firstIndex(of: "]"),
                  let parts = try? JSONDecoder().decode([String].self, from: Data(text[start...end].utf8)),
                  let model = parts.last, !model.isEmpty else { return "未知模型" }
            text = model + text[text.index(after: end)...]
        }
        if text.hasPrefix("kimi-code/") { text.removeFirst("kimi-code/".count) }
        return text
    }
}

public struct ModelSpecSummary: Codable, Sendable, Equatable {
    public let model: String
    public let effort: String?

    public init(model: String, effort: String? = nil) {
        self.model = model
        self.effort = effort
    }

    public var label: String {
        ModelDisplay.label(model) + (effort.map { " [\($0)]" } ?? "")
    }
}

public struct SelectorSummary: Codable, Sendable, Equatable {
    public let provider: String?
    public let model: String?
    public let effort: String?
    public let modelOrigin: String?

    public init(provider: String? = nil, model: String? = nil, effort: String? = nil, modelOrigin: String? = nil) {
        self.provider = provider
        self.model = model
        self.effort = effort
        self.modelOrigin = modelOrigin
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case model
        case effort
        case modelOrigin = "model_origin"
    }

    public var label: String {
        var parts: [String] = []
        if let provider { parts.append(provider == "grok" ? "Grok Build" : provider) }
        if let modelOrigin { parts.append("origin:\(modelOrigin)") }
        if let model { parts.append(ModelDisplay.label(model)) }
        if let effort { parts.append("[\(effort)]") }
        return parts.joined(separator: " ")
    }
}

public struct HardBanSummary: Codable, Sendable, Equatable, Identifiable {
    public let selector: SelectorSummary
    public let disallowedTiers: [String]?
    public let maxContextTokens: Int?
    public let reason: String

    public var id: String { "\(selector.label)|\(reason)" }

    public init(
        selector: SelectorSummary,
        disallowedTiers: [String]? = nil,
        maxContextTokens: Int? = nil,
        reason: String
    ) {
        self.selector = selector
        self.disallowedTiers = disallowedTiers
        self.maxContextTokens = maxContextTokens
        self.reason = reason
    }

    enum CodingKeys: String, CodingKey {
        case selector
        case disallowedTiers = "disallowed_tiers"
        case maxContextTokens = "max_context_tokens"
        case reason
    }
}

public struct CaveatSummary: Codable, Sendable, Equatable, Identifiable {
    public let selector: SelectorSummary
    public let conditions: [String]?
    public let code: String
    public let note: String

    public var id: String { "\(selector.label)|\(code)" }

    public init(selector: SelectorSummary, conditions: [String]? = nil, code: String, note: String) {
        self.selector = selector
        self.conditions = conditions
        self.code = code
        self.note = note
    }
}

public struct SlotsSummary: Codable, Sendable, Equatable {
    public let active: Int
    public let limit: Int?
    public let uncertain: Int
    public let open: Int?
    public let maxOpen: Int?
    public let waiting: Int?
    public let providers: [String: ProviderSlotSummary]

    enum CodingKeys: String, CodingKey {
        case active
        case limit
        case uncertain
        case open
        case maxOpen = "max_open"
        case waiting
        case providers
    }

    public init(
        active: Int,
        limit: Int? = nil,
        uncertain: Int = 0,
        open: Int? = nil,
        maxOpen: Int? = nil,
        waiting: Int? = nil,
        providers: [String: ProviderSlotSummary] = [:]
    ) {
        self.active = active
        self.limit = limit
        self.uncertain = uncertain
        self.open = open
        self.maxOpen = maxOpen
        self.waiting = waiting
        self.providers = providers
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        active = try c.decodeIfPresent(Int.self, forKey: .active) ?? 0
        limit = try c.decodeIfPresent(Int.self, forKey: .limit)
        uncertain = try c.decodeIfPresent(Int.self, forKey: .uncertain) ?? 0
        open = try c.decodeIfPresent(Int.self, forKey: .open)
        maxOpen = try c.decodeIfPresent(Int.self, forKey: .maxOpen)
        waiting = try c.decodeIfPresent(Int.self, forKey: .waiting)
        providers = try c.decodeIfPresent([String: ProviderSlotSummary].self, forKey: .providers) ?? [:]
    }
}

public struct ProviderSlotSummary: Codable, Sendable, Equatable {
    public let active: Int
    public let limit: Int?
    public let waiting: Int
    public let burst: Int
    public let burstAvailable: Int
    public let blockedBy: [String]

    enum CodingKeys: String, CodingKey {
        case active
        case limit
        case waiting
        case burst
        case burstAvailable = "burst_available"
        case blockedBy = "blocked_by"
    }

    public init(
        active: Int,
        limit: Int? = nil,
        waiting: Int = 0,
        burst: Int = 0,
        burstAvailable: Int = 0,
        blockedBy: [String] = []
    ) {
        self.active = active
        self.limit = limit
        self.waiting = waiting
        self.burst = burst
        self.burstAvailable = burstAvailable
        self.blockedBy = blockedBy
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        active = try c.decodeIfPresent(Int.self, forKey: .active) ?? 0
        limit = try c.decodeIfPresent(Int.self, forKey: .limit)
        waiting = try c.decodeIfPresent(Int.self, forKey: .waiting) ?? 0
        burst = try c.decodeIfPresent(Int.self, forKey: .burst) ?? 0
        burstAvailable = try c.decodeIfPresent(Int.self, forKey: .burstAvailable) ?? 0
        blockedBy = try c.decodeIfPresent([String].self, forKey: .blockedBy) ?? []
    }
}

public struct TaskSummary: Codable, Sendable, Equatable, Identifiable {
    public let taskId: String
    public let operationId: String
    public let provider: String
    public let state: String
    public let attention: String?
    public let elapsedSeconds: Int
    public let slotState: String?
    public let delegation: TaskDelegationMetadata?
    public let model: String?
    public let reasoningEffort: String?
    public let workspace: String?
    public let label: String?

    public var id: String { "\(taskId):\(operationId)" }

    public init(
        taskId: String,
        operationId: String,
        provider: String,
        state: String,
        attention: String? = nil,
        elapsedSeconds: Int = 0,
        slotState: String? = nil,
        delegation: TaskDelegationMetadata? = nil,
        model: String? = nil,
        reasoningEffort: String? = nil,
        workspace: String? = nil,
        label: String? = nil
    ) {
        self.taskId = taskId
        self.operationId = operationId
        self.provider = provider
        self.state = state
        self.attention = attention
        self.elapsedSeconds = elapsedSeconds
        self.slotState = slotState
        self.delegation = delegation
        self.model = model
        self.reasoningEffort = reasoningEffort
        self.workspace = workspace
        self.label = label
    }

    enum CodingKeys: String, CodingKey {
        case taskId = "task_id"
        case operationId = "operation_id"
        case provider
        case state
        case attention
        case elapsedSeconds = "elapsed_seconds"
        case slotState = "slot_state"
        case delegation
        case model
        case reasoningEffort = "reasoning_effort"
        case workspace
        case label
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        taskId = try c.decode(String.self, forKey: .taskId)
        operationId = try c.decodeIfPresent(String.self, forKey: .operationId) ?? ""
        provider = try c.decode(String.self, forKey: .provider)
        state = try c.decodeIfPresent(String.self, forKey: .state) ?? "unknown"
        attention = try c.decodeIfPresent(String.self, forKey: .attention)
        elapsedSeconds = try c.decodeIfPresent(Int.self, forKey: .elapsedSeconds) ?? 0
        slotState = try c.decodeIfPresent(String.self, forKey: .slotState)
        delegation = try c.decodeIfPresent(TaskDelegationMetadata.self, forKey: .delegation)
        model = try c.decodeIfPresent(String.self, forKey: .model)
        reasoningEffort = try c.decodeIfPresent(String.self, forKey: .reasoningEffort)
        workspace = try c.decodeIfPresent(String.self, forKey: .workspace)
        label = try c.decodeIfPresent(String.self, forKey: .label)
    }
}

public struct TaskDelegationMetadata: Codable, Sendable, Equatable {
    public let depth: Int?
    public let parentTaskId: String?
    public let nestedDelegation: String?
    public let sameFamily: Bool?
    public let origin: String?
    public let state: String?
    public let deliverTo: String?

    enum CodingKeys: String, CodingKey {
        case depth
        case delegationDepth = "delegation_depth"
        case parentTaskId = "parent_task_id"
        case nestedDelegation = "nested_delegation"
        case sameFamily = "same_family"
        case origin
        case state
        case deliverTo = "deliver_to"
    }

    public init(
        depth: Int? = nil,
        parentTaskId: String? = nil,
        nestedDelegation: String? = nil,
        sameFamily: Bool? = nil,
        origin: String? = nil,
        state: String? = nil,
        deliverTo: String? = nil
    ) {
        self.depth = depth
        self.parentTaskId = parentTaskId
        self.nestedDelegation = nestedDelegation
        self.sameFamily = sameFamily
        self.origin = origin
        self.state = state
        self.deliverTo = deliverTo
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        depth = try c.decodeIfPresent(Int.self, forKey: .delegationDepth)
            ?? (try c.decodeIfPresent(Int.self, forKey: .depth))
        parentTaskId = try c.decodeIfPresent(String.self, forKey: .parentTaskId)
        nestedDelegation = try c.decodeIfPresent(String.self, forKey: .nestedDelegation)
        sameFamily = try c.decodeIfPresent(Bool.self, forKey: .sameFamily)
        origin = try c.decodeIfPresent(String.self, forKey: .origin)
        state = try c.decodeIfPresent(String.self, forKey: .state)
        deliverTo = try c.decodeIfPresent(String.self, forKey: .deliverTo)
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encodeIfPresent(depth, forKey: .delegationDepth)
        try c.encodeIfPresent(parentTaskId, forKey: .parentTaskId)
        try c.encodeIfPresent(nestedDelegation, forKey: .nestedDelegation)
        try c.encodeIfPresent(sameFamily, forKey: .sameFamily)
        try c.encodeIfPresent(origin, forKey: .origin)
        try c.encodeIfPresent(state, forKey: .state)
        try c.encodeIfPresent(deliverTo, forKey: .deliverTo)
    }
}

public struct TaskUsageEntry: Codable, Sendable, Equatable, Identifiable {
    public let provider: String
    public let model: String
    public let effort: String?
    public let sampleTasks: Int
    public let sharedSubscription: Bool?
    public let meanTokens: Double?
    public let p90Tokens: Double?
    public let meanOperationSecondsPerTask: Double?

    public var id: String { "\(provider):\(model):\(effort ?? "-")" }

    public init(
        provider: String,
        model: String,
        effort: String? = nil,
        sampleTasks: Int,
        sharedSubscription: Bool? = nil,
        meanTokens: Double? = nil,
        p90Tokens: Double? = nil,
        meanOperationSecondsPerTask: Double? = nil
    ) {
        self.provider = provider
        self.model = model
        self.effort = effort
        self.sampleTasks = sampleTasks
        self.sharedSubscription = sharedSubscription
        self.meanTokens = meanTokens
        self.p90Tokens = p90Tokens
        self.meanOperationSecondsPerTask = meanOperationSecondsPerTask
    }

    enum CodingKeys: String, CodingKey {
        case provider
        case model
        case effort
        case sampleTasks = "sample_tasks"
        case sharedSubscription = "shared_subscription"
        case meanTokens = "mean_tokens"
        case p90Tokens = "p90_tokens"
        case meanOperationSecondsPerTask = "mean_operation_seconds_per_task"
    }
}

public struct ProviderRecentUsage: Codable, Sendable, Equatable {
    public let runs5h: Int?
    public let tokens5h: Int?
    public let runs24h: Int?
    public let tokens24h: Int?
    public var costBudget: CostBudgetStatus?
    public var usageCost: CostBudgetStatus?

    public init(
        runs5h: Int? = nil,
        tokens5h: Int? = nil,
        runs24h: Int? = nil,
        tokens24h: Int? = nil,
        costBudget: CostBudgetStatus? = nil,
        usageCost: CostBudgetStatus? = nil
    ) {
        self.runs5h = runs5h
        self.tokens5h = tokens5h
        self.runs24h = runs24h
        self.tokens24h = tokens24h
        self.costBudget = costBudget
        self.usageCost = usageCost
    }

    enum CodingKeys: String, CodingKey {
        case runs5h = "runs_5h"
        case tokens5h = "tokens_5h"
        case runs24h = "runs_24h"
        case tokens24h = "tokens_24h"
        case costBudget = "cost_budget"
        case usageCost = "usage_cost"
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        runs5h = try c.decodeIfPresent(Int.self, forKey: .runs5h)
        tokens5h = try c.decodeIfPresent(Int.self, forKey: .tokens5h)
        runs24h = try c.decodeIfPresent(Int.self, forKey: .runs24h)
        tokens24h = try c.decodeIfPresent(Int.self, forKey: .tokens24h)
        costBudget = try c.decodeIfPresent(CostBudgetStatus.self, forKey: .costBudget)
        usageCost = try? c.decodeIfPresent(CostBudgetStatus.self, forKey: .usageCost)
    }
}

public struct CostBudgetStatus: Codable, Sendable, Equatable {
    public let timezone: String?
    public let windows: [CostBudgetWindow]?

    public init(timezone: String? = nil, windows: [CostBudgetWindow]? = nil) {
        self.timezone = timezone
        self.windows = windows
    }

    enum CodingKeys: String, CodingKey {
        case timezone
        case windows
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        timezone = try c.decodeIfPresent(String.self, forKey: .timezone)
        if let list = try? c.decodeIfPresent([CostBudgetWindow].self, forKey: .windows) {
            windows = list
        } else if let dict = try? c.decodeIfPresent([String: CostBudgetWindowBody].self, forKey: .windows) {
            let order = ["24h", "7d", "month"]
            let sortedKeys = dict.keys.sorted { lhs, rhs in
                let li = order.firstIndex(of: lhs) ?? Int.max
                let ri = order.firstIndex(of: rhs) ?? Int.max
                return li == ri ? lhs < rhs : li < ri
            }
            windows = sortedKeys.compactMap { period in
                guard let body = dict[period] else { return nil }
                return CostBudgetWindow(period: period, body: body)
            }
        } else {
            windows = nil
        }
    }
}

private struct CostBudgetWindowBody: Decodable {
    let limitUsd: String?
    let spentUsd: String?
    let accountedUsd: String?
    let remainingUsd: String?
    let remainingUpperBoundUsd: String?
    let pricedRecords: Int?
    let unpricedOrUnsettled: Int?
    let status: String?
    let state: String?
    let coverage: String?
    let budgetCurrency: String?
    let limitAmount: String?
    let accountedAmount: String?
    let groundedAmount: String?
    let estimatedUngroundedAmount: String?
    let ungroundedOpCount: Int?
    let ungroundedWarning: Bool?
    let reservedAmount: String?
    let unresolvedAmount: String?
    let availableAmount: String?
    let remainingUpperBoundAmount: String?
    let usageFraction: String?
    let bookedCashCny: String?
    let bookedCashUsd: String?
    let channelBreakdown: [ChannelBreakdownEntry]?
    let baseAccountedUsd: String?
    let adjustedAccountedUsd: String?
    let costBasis: String?
    let displayCurrency: String?
    let displayBasis: String?
    let fxRate: String?
    let fxPair: String?
    let fxAsOf: String?
    let fxSource: String?
    let displayLimit: String?
    let displayAccounted: String?
    let displayRemainingUpperBound: String?
    let costUsd: String?
    let reportedCostUsd: String?
    let adjustedCostUsd: String?
    let reportedAdjustedCostUsd: String?
    let displayCost: String?
    let reportedDisplayCost: String?

    enum CodingKeys: String, CodingKey {
        case limitUsd = "limit_usd"
        case spentUsd = "spent_usd"
        case accountedUsd = "accounted_usd"
        case remainingUsd = "remaining_usd"
        case remainingUpperBoundUsd = "remaining_upper_bound_usd"
        case pricedRecords = "priced_records"
        case unpricedOrUnsettled = "unpriced_or_unsettled"
        case status
        case state
        case coverage
        case budgetCurrency = "budget_currency"
        case limitAmount = "limit_amount"
        case accountedAmount = "accounted_amount"
        case groundedAmount = "grounded_amount"
        case estimatedUngroundedAmount = "estimated_ungrounded_amount"
        case ungroundedOpCount = "ungrounded_op_count"
        case ungroundedWarning = "ungrounded_warning"
        case reservedAmount = "reserved_amount"
        case unresolvedAmount = "unresolved_amount"
        case availableAmount = "available_amount"
        case remainingUpperBoundAmount = "remaining_upper_bound_amount"
        case usageFraction = "usage_fraction"
        case bookedCashCny = "booked_cash_cny"
        case bookedCashUsd = "booked_cash_usd"
        case channelBreakdown = "channel_breakdown"
        case baseAccountedUsd = "base_accounted_usd"
        case adjustedAccountedUsd = "adjusted_accounted_usd"
        case costBasis = "cost_basis"
        case displayCurrency = "display_currency"
        case displayBasis = "display_basis"
        case fxRate = "fx_rate"
        case fxPair = "fx_pair"
        case fxAsOf = "fx_as_of"
        case fxSource = "fx_source"
        case displayLimit = "display_limit"
        case displayAccounted = "display_accounted"
        case displayRemainingUpperBound = "display_remaining_upper_bound"
        case costUsd = "cost_usd"
        case reportedCostUsd = "reported_cost_usd"
        case adjustedCostUsd = "adjusted_cost_usd"
        case reportedAdjustedCostUsd = "reported_adjusted_cost_usd"
        case displayCost = "display_cost"
        case reportedDisplayCost = "reported_display_cost"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        limitUsd = try c.decodeIfPresent(String.self, forKey: .limitUsd)
        spentUsd = try c.decodeIfPresent(String.self, forKey: .spentUsd)
        accountedUsd = try c.decodeIfPresent(String.self, forKey: .accountedUsd)
        remainingUsd = try c.decodeIfPresent(String.self, forKey: .remainingUsd)
        remainingUpperBoundUsd = try c.decodeIfPresent(String.self, forKey: .remainingUpperBoundUsd)
        pricedRecords = try c.decodeIfPresent(Int.self, forKey: .pricedRecords)
        unpricedOrUnsettled = try c.decodeIfPresent(Int.self, forKey: .unpricedOrUnsettled)
        status = try c.decodeIfPresent(String.self, forKey: .status)
        state = try c.decodeIfPresent(String.self, forKey: .state)
        coverage = try? c.decodeIfPresent(String.self, forKey: .coverage)
        budgetCurrency = try? c.decodeIfPresent(String.self, forKey: .budgetCurrency)
        limitAmount = try? c.decodeIfPresent(String.self, forKey: .limitAmount)
        accountedAmount = try? c.decodeIfPresent(String.self, forKey: .accountedAmount)
        groundedAmount = try? c.decodeIfPresent(String.self, forKey: .groundedAmount)
        estimatedUngroundedAmount = try? c.decodeIfPresent(String.self, forKey: .estimatedUngroundedAmount)
        ungroundedOpCount = try? c.decodeIfPresent(Int.self, forKey: .ungroundedOpCount)
        ungroundedWarning = try? c.decodeIfPresent(Bool.self, forKey: .ungroundedWarning)
        reservedAmount = try? c.decodeIfPresent(String.self, forKey: .reservedAmount)
        unresolvedAmount = try? c.decodeIfPresent(String.self, forKey: .unresolvedAmount)
        availableAmount = try? c.decodeIfPresent(String.self, forKey: .availableAmount)
        remainingUpperBoundAmount = try? c.decodeIfPresent(String.self, forKey: .remainingUpperBoundAmount)
        usageFraction = try? c.decodeIfPresent(String.self, forKey: .usageFraction)
        bookedCashCny = try? c.decodeIfPresent(String.self, forKey: .bookedCashCny)
        bookedCashUsd = try? c.decodeIfPresent(String.self, forKey: .bookedCashUsd)
        channelBreakdown = try? c.decodeIfPresent([ChannelBreakdownEntry].self, forKey: .channelBreakdown)
        // Optional pricing/FX enrichments never invalidate a usable budget window.
        baseAccountedUsd = try? c.decodeIfPresent(String.self, forKey: .baseAccountedUsd)
        adjustedAccountedUsd = try? c.decodeIfPresent(String.self, forKey: .adjustedAccountedUsd)
        costBasis = try? c.decodeIfPresent(String.self, forKey: .costBasis)
        displayCurrency = try? c.decodeIfPresent(String.self, forKey: .displayCurrency)
        displayBasis = try? c.decodeIfPresent(String.self, forKey: .displayBasis)
        fxRate = try? c.decodeIfPresent(String.self, forKey: .fxRate)
        fxPair = try? c.decodeIfPresent(String.self, forKey: .fxPair)
        fxAsOf = try? c.decodeIfPresent(String.self, forKey: .fxAsOf)
        fxSource = try? c.decodeIfPresent(String.self, forKey: .fxSource)
        displayLimit = try? c.decodeIfPresent(String.self, forKey: .displayLimit)
        displayAccounted = try? c.decodeIfPresent(String.self, forKey: .displayAccounted)
        displayRemainingUpperBound = try? c.decodeIfPresent(String.self, forKey: .displayRemainingUpperBound)
        costUsd = try? c.decodeIfPresent(String.self, forKey: .costUsd)
        reportedCostUsd = try? c.decodeIfPresent(String.self, forKey: .reportedCostUsd)
        adjustedCostUsd = try? c.decodeIfPresent(String.self, forKey: .adjustedCostUsd)
        reportedAdjustedCostUsd = try? c.decodeIfPresent(String.self, forKey: .reportedAdjustedCostUsd)
        displayCost = try? c.decodeIfPresent(String.self, forKey: .displayCost)
        reportedDisplayCost = try? c.decodeIfPresent(String.self, forKey: .reportedDisplayCost)
    }
}

public enum CashBarLayout {
    /// Use the same visibility floor for each nonzero segment. Only shrink the excess above it.
    public static func segmentWidths(
        totalWidth: Double, grounded: Double, pending: Double, unresolved: Double, minSegmentWidth: Double = 3
    ) -> (grounded: Double, pending: Double, unresolved: Double) {
        guard totalWidth.isFinite, totalWidth > 0 else { return (0, 0, 0) }
        let fractions = [grounded, pending, unresolved].map { $0.isFinite ? min(1, max(0, $0)) : 0 }
        let count = Double(fractions.filter { $0 > 0 }.count)
        guard count > 0 else { return (0, 0, 0) }
        let floor = minSegmentWidth.isFinite ? min(max(0, minSegmentWidth) / totalWidth, 1 / count) : 0
        let excess = fractions.map { max(0, $0 - floor) }
        let sum = excess.reduce(0, +)
        let scale = sum > 0 ? min(1, max(0, 1 - count * floor) / sum) : 0
        func width(_ index: Int, after used: Double) -> Double {
            guard fractions[index] > 0 else { return 0 }
            let requested = totalWidth * (floor + scale * excess[index])
            let value = min(requested, max(0, totalWidth - used))
            return used + value > totalWidth ? value.nextDown : value
        }
        let g = width(0, after: 0)
        let p = width(1, after: g)
        return (g, p, width(2, after: g + p))
    }
}

public struct CostBudgetWindow: Codable, Sendable, Equatable, Identifiable {
    public let period: String
    public let limitUsd: String?
    public let spentUsd: String?
    public let remainingUsd: String?
    public let status: String?

    public let state: String?
    public let coverage: String?
    public let budgetCurrency: String?
    public let limitAmount: String?
    public let accountedAmount: String?
    public let groundedAmount: String?
    public let estimatedUngroundedAmount: String?
    public let ungroundedOpCount: Int?
    public let ungroundedWarning: Bool?
    public let reservedAmount: String?
    public let unresolvedAmount: String?
    public let availableAmount: String?
    public let remainingUpperBoundAmount: String?
    public let usageFraction: String?
    public let bookedCashCny: String?
    public let bookedCashUsd: String?
    public let channelBreakdown: [ChannelBreakdownEntry]?
    public let accountedUsd: String?
    public let remainingUpperBoundUsd: String?
    public let pricedRecords: Int?
    public let unpricedOrUnsettled: Int?
    public let baseAccountedUsd: String?
    public let adjustedAccountedUsd: String?
    public let costBasis: String?
    public let displayCurrency: String?
    public let displayBasis: String?
    public let fxRate: String?
    public let fxPair: String?
    public let fxAsOf: String?
    public let fxSource: String?
    public let displayLimit: String?
    public let displayAccounted: String?
    public let displayRemainingUpperBound: String?
    public let costUsd: String?
    public let reportedCostUsd: String?
    public let adjustedCostUsd: String?
    public let reportedAdjustedCostUsd: String?
    public let displayCost: String?
    public let reportedDisplayCost: String?

    public var isNativeCNY: Bool {
        budgetCurrency?.uppercased() == "CNY"
    }

    public var effectiveBudgetCurrency: DisplayCurrency {
        DisplayCurrency.parse(budgetCurrency) ?? .usd
    }

    public var hasLimit: Bool {
        limitAmount != nil || limitUsd != nil
    }

    public var hasUngroundedEstimate: Bool {
        (ungroundedOpCount ?? 0) > 0 || ungroundedWarning == true
    }

    public var isEstimate: Bool {
        state == "unknown" || status == "unknown" || (!hasUngroundedEstimate && (unpricedOrUnsettled ?? 0) > 0)
    }

    public var hasUncertainSpendSegment: Bool {
        hasUngroundedEstimate || hasReserved || hasUnresolved || pendingTotal > 0
    }

    private var exhausted: Bool { state == "exhausted" || status == "exhausted" }

    public var isHardBudgetWarning: Bool {
        if exhausted { return true }
        if coverage == "conflict" || coverage == "uncovered_active" { return true }
        if hasLimit { return state == "unknown" || status == "unknown" }
        return state == "unknown" && !hasUncertainSpendSegment
    }

    public var showsKnownCostPrefix: Bool {
        isHardBudgetWarning || (!hasLimit && (isEstimate || hasUngroundedEstimate))
    }

    public var pricingWarning: String? {
        if coverage == "conflict" { return "预算账目存在冲突，请核对支出记录。" }
        if coverage == "uncovered_active" { return "在途支出缺少预算预留，请核对未结算记录。" }
        if exhausted { return "当前预算已耗尽，请核对支出与预留金额。" }
        if hasUngroundedEstimate {
            if let cnt = ungroundedOpCount, cnt > 0 {
                if let estDec = MoneyFormatter.decimal(estimatedUngroundedAmount), estDec > 0, budgetCurrency != nil {
                    let estAmt = formattedEstimatedUngrounded(currency: effectiveBudgetCurrency)
                    return "含 \(cnt) 次缺日志估算约 \(estAmt)（未完全落账）"
                }
                return "含 \(cnt) 次缺日志未核实操作，未计入当前金额"
            }
            if ungroundedWarning == true {
                return "存在未关联操作的缺日志记录，请执行对账核实"
            }
        }
        guard isEstimate else { return nil }
        let detail = unpricedOrUnsettled.map { "含 \($0) 条未计价或未结算记录" } ?? "未计价记录数未知"
        if hasLimit {
            return "\(detail)，剩余金额仅作上界参考"
        }
        return "\(detail)，当前仅统计已知成本"
    }

    public var effectiveSpentUsd: String? {
        accountedUsd ?? spentUsd ?? adjustedCostUsd ?? reportedAdjustedCostUsd ?? costUsd ?? reportedCostUsd
    }

    public var effectiveBaseUsd: String? {
        baseAccountedUsd ?? costUsd ?? reportedCostUsd
    }

    public var effectiveAdjustedUsd: String? {
        adjustedAccountedUsd ?? adjustedCostUsd ?? reportedAdjustedCostUsd
    }

    public var hasDistinctMultiplier: Bool {
        MoneyFormatter.hasDistinctMultiplier(baseUsd: effectiveBaseUsd, adjustedUsd: effectiveAdjustedUsd)
    }

    public var isAdjustedBasis: Bool {
        costBasis == "adjusted" || !hasLimit
    }

    private var pendingTotal: Decimal {
        (MoneyFormatter.decimal(estimatedUngroundedAmount) ?? 0) + (MoneyFormatter.decimal(reservedAmount) ?? 0)
    }

    private var confirmedTotal: Decimal? {
        if let grounded = MoneyFormatter.decimal(groundedAmount) { return grounded }
        guard let accounted = MoneyFormatter.decimal(accountedAmount) ?? MoneyFormatter.decimal(effectiveSpentUsd) else {
            return nil
        }
        return max(0, accounted - (MoneyFormatter.decimal(estimatedUngroundedAmount) ?? 0))
    }

    private func formattedSegment(_ amount: Decimal?, currency: DisplayCurrency, fallbackFXRate: String?) -> String? {
        guard let amount else { return nil }
        return MoneyFormatter.formatAmount(
            amountRaw: NSDecimalNumber(decimal: amount).stringValue,
            sourceCurrency: budgetCurrency ?? "USD",
            targetCurrency: currency,
            fxRate: MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        )
    }

    public func formattedGrounded(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String? {
        formattedSegment(confirmedTotal, currency: currency, fallbackFXRate: fallbackFXRate)
    }

    public func formattedPendingTotal(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String? {
        guard pendingTotal > 0 else { return nil }
        return formattedSegment(pendingTotal, currency: currency, fallbackFXRate: fallbackFXRate)
    }

    public func cashBarTooltip(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String? {
        var parts: [String] = []
        if let amount = formattedGrounded(currency: currency, fallbackFXRate: fallbackFXRate) {
            parts.append("已确认 \(amount)")
        }
        let hasEstimate = (MoneyFormatter.decimal(estimatedUngroundedAmount) ?? 0) > 0
        if hasEstimate {
            let estimate = formattedEstimatedUngrounded(currency: currency, fallbackFXRate: fallbackFXRate)
            parts.append("缺日志估算约 \(estimate)")
        }
        if hasReserved {
            parts.append("待结算预留 \(formattedReserved(currency: currency, fallbackFXRate: fallbackFXRate))")
        }
        if hasUnresolved {
            parts.append("未决敞口 \(formattedUnresolved(currency: currency, fallbackFXRate: fallbackFXRate))")
        }
        if !hasEstimate, let warning = pricingWarning { parts.append(warning) }
        return parts.isEmpty ? nil : parts.joined(separator: " · ")
    }

    /// Exact Decimal-based 3-segment cash bar ratios: (grounded, estimated+reserved, unresolved).
    public var cashBarSegments: (grounded: Double, pending: Double, unresolved: Double, total: Double) {
        let limitDec = MoneyFormatter.decimal(limitAmount) ?? MoneyFormatter.decimal(limitUsd)
        guard let limit = limitDec, limit > 0 else { return (0, 0, 0, 0) }
        let groundedDec = confirmedTotal ?? 0
        let unresDec = MoneyFormatter.decimal(unresolvedAmount) ?? 0

        func ratio(_ num: Decimal) -> Double {
            guard num > 0 else { return 0 }
            return NSDecimalNumber(decimal: num / limit).doubleValue
        }
        let g = ratio(groundedDec)
        let p = ratio(pendingTotal)
        let u = ratio(unresDec)
        return (min(1, g), min(1, p), min(1, u), min(1, g + p + u))
    }

    public var hasReserved: Bool {
        (MoneyFormatter.decimal(reservedAmount) ?? 0) > 0
    }

    public var hasUnresolved: Bool {
        (MoneyFormatter.decimal(unresolvedAmount) ?? 0) > 0
    }

    public var hasReservedOrUnresolved: Bool {
        hasReserved || hasUnresolved
    }

    public func formattedBase(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: effectiveBaseUsd,
            currency: currency,
            fxRate: MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        )
    }

    public func formattedAdjusted(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        MoneyFormatter.format(
            usdRaw: effectiveAdjustedUsd,
            currency: currency,
            fxRate: MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        )
    }

    public func formattedSpent(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        if let accountedAmount, let budgetCurrency {
            return MoneyFormatter.formatAmount(
                amountRaw: accountedAmount,
                sourceCurrency: budgetCurrency,
                targetCurrency: currency,
                fxRate: rate
            )
        }
        let serverShown = displayAccounted ?? displayCost ?? reportedDisplayCost
        return MoneyFormatter.format(
            usdRaw: effectiveSpentUsd,
            currency: currency,
            fxRate: rate,
            serverDisplay: serverShown,
            serverCurrency: displayCurrency
        )
    }

    public func formattedLimit(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        if let limitAmount, let budgetCurrency {
            return MoneyFormatter.formatAmount(
                amountRaw: limitAmount,
                sourceCurrency: budgetCurrency,
                targetCurrency: currency,
                fxRate: rate
            )
        }
        return MoneyFormatter.format(
            usdRaw: limitUsd,
            currency: currency,
            fxRate: rate,
            serverDisplay: displayLimit,
            serverCurrency: displayCurrency
        )
    }

    public func formattedZero(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        if let budgetCurrency, let src = DisplayCurrency.parse(budgetCurrency), src != currency, rate == nil {
            return "\(src.symbol)0"
        }
        if budgetCurrency == nil, currency == .cny, rate == nil {
            if DisplayCurrency.parse(displayCurrency) == .cny, displayLimit != nil {
                return "¥0"
            }
            return "$0"
        }
        return "\(currency.symbol)0"
    }

    public func formattedAvailable(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String? {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        if let avail = availableAmount, let budgetCurrency {
            return MoneyFormatter.formatAmount(
                amountRaw: avail,
                sourceCurrency: budgetCurrency,
                targetCurrency: currency,
                fxRate: rate
            )
        }
        return formattedRemaining(currency: currency, fallbackFXRate: fallbackFXRate)
    }

    public func formattedReserved(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        return MoneyFormatter.formatAmount(
            amountRaw: reservedAmount ?? "0",
            sourceCurrency: budgetCurrency ?? "USD",
            targetCurrency: currency,
            fxRate: rate
        )
    }

    public func formattedUnresolved(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        return MoneyFormatter.formatAmount(
            amountRaw: unresolvedAmount ?? "0",
            sourceCurrency: budgetCurrency ?? "USD",
            targetCurrency: currency,
            fxRate: rate
        )
    }

    public func formattedEstimatedUngrounded(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        return MoneyFormatter.formatAmount(
            amountRaw: estimatedUngroundedAmount ?? "0",
            sourceCurrency: budgetCurrency ?? "USD",
            targetCurrency: currency,
            fxRate: rate
        )
    }

    public func formattedRemaining(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String? {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        if let avail = availableAmount, let budgetCurrency {
            return MoneyFormatter.formatAmount(
                amountRaw: avail,
                sourceCurrency: budgetCurrency,
                targetCurrency: currency,
                fxRate: rate
            )
        }
        guard let rem = remainingUsd else { return nil }
        return MoneyFormatter.format(
            usdRaw: rem,
            currency: currency,
            fxRate: rate,
            serverDisplay: isEstimate ? nil : displayRemainingUpperBound,
            serverCurrency: displayCurrency
        )
    }

    public func formattedRemainingUpperBound(currency: DisplayCurrency, fallbackFXRate: String? = nil) -> String {
        let rate = MoneyFormatter.firstValidFXRate(fxRate, fallbackFXRate)
        if let bound = remainingUpperBoundAmount, let budgetCurrency {
            return MoneyFormatter.formatAmount(
                amountRaw: bound,
                sourceCurrency: budgetCurrency,
                targetCurrency: currency,
                fxRate: rate
            )
        }
        guard let bound = remainingUpperBoundUsd else { return "未知" }
        return MoneyFormatter.format(
            usdRaw: bound,
            currency: currency,
            fxRate: rate,
            serverDisplay: displayRemainingUpperBound,
            serverCurrency: displayCurrency
        )
    }

    public var id: String { period }

    public init(
        period: String,
        limitUsd: String? = nil,
        spentUsd: String? = nil,
        remainingUsd: String? = nil,
        status: String? = nil,
        state: String? = nil,
        coverage: String? = nil,
        budgetCurrency: String? = nil,
        limitAmount: String? = nil,
        accountedAmount: String? = nil,
        groundedAmount: String? = nil,
        estimatedUngroundedAmount: String? = nil,
        ungroundedOpCount: Int? = nil,
        ungroundedWarning: Bool? = nil,
        reservedAmount: String? = nil,
        unresolvedAmount: String? = nil,
        availableAmount: String? = nil,
        remainingUpperBoundAmount: String? = nil,
        usageFraction: String? = nil,
        bookedCashCny: String? = nil,
        bookedCashUsd: String? = nil,
        channelBreakdown: [ChannelBreakdownEntry]? = nil,
        accountedUsd: String? = nil,
        remainingUpperBoundUsd: String? = nil,
        pricedRecords: Int? = nil,
        unpricedOrUnsettled: Int? = nil,
        baseAccountedUsd: String? = nil,
        adjustedAccountedUsd: String? = nil,
        costBasis: String? = nil,
        displayCurrency: String? = nil,
        displayBasis: String? = nil,
        fxRate: String? = nil,
        fxPair: String? = nil,
        fxAsOf: String? = nil,
        fxSource: String? = nil,
        displayLimit: String? = nil,
        displayAccounted: String? = nil,
        displayRemainingUpperBound: String? = nil,
        costUsd: String? = nil,
        reportedCostUsd: String? = nil,
        adjustedCostUsd: String? = nil,
        reportedAdjustedCostUsd: String? = nil,
        displayCost: String? = nil,
        reportedDisplayCost: String? = nil
    ) {
        self.period = period
        self.limitUsd = limitUsd
        self.state = state
        self.coverage = coverage
        self.budgetCurrency = budgetCurrency
        self.limitAmount = limitAmount
        self.accountedAmount = accountedAmount
        self.groundedAmount = groundedAmount
        self.estimatedUngroundedAmount = estimatedUngroundedAmount
        self.ungroundedOpCount = ungroundedOpCount
        self.ungroundedWarning = ungroundedWarning
        self.reservedAmount = reservedAmount
        self.unresolvedAmount = unresolvedAmount
        self.availableAmount = availableAmount
        self.remainingUpperBoundAmount = remainingUpperBoundAmount
        self.usageFraction = usageFraction
        self.bookedCashCny = bookedCashCny
        self.bookedCashUsd = bookedCashUsd
        self.channelBreakdown = channelBreakdown
        self.accountedUsd = accountedUsd
        self.remainingUpperBoundUsd = remainingUpperBoundUsd
        self.pricedRecords = pricedRecords
        self.unpricedOrUnsettled = unpricedOrUnsettled
        self.spentUsd = accountedUsd ?? spentUsd
        self.status = status ?? state
        let uncertain = state == "unknown" || status == "unknown"
            || ((ungroundedOpCount ?? 0) == 0 && (unpricedOrUnsettled ?? 0) > 0)
        self.remainingUsd = uncertain ? nil : remainingUsd ?? remainingUpperBoundUsd
        self.baseAccountedUsd = baseAccountedUsd
        self.adjustedAccountedUsd = adjustedAccountedUsd
        self.costBasis = costBasis
        self.displayCurrency = displayCurrency
        self.displayBasis = displayBasis
        self.fxRate = fxRate
        self.fxPair = fxPair
        self.fxAsOf = fxAsOf
        self.fxSource = fxSource
        self.displayLimit = displayLimit
        self.displayAccounted = displayAccounted
        self.displayRemainingUpperBound = displayRemainingUpperBound
        self.costUsd = costUsd
        self.reportedCostUsd = reportedCostUsd
        self.adjustedCostUsd = adjustedCostUsd
        self.reportedAdjustedCostUsd = reportedAdjustedCostUsd
        self.displayCost = displayCost
        self.reportedDisplayCost = reportedDisplayCost
    }

    fileprivate init(period: String, body: CostBudgetWindowBody) {
        self.init(
            period: period,
            limitUsd: body.limitUsd,
            spentUsd: body.spentUsd,
            remainingUsd: body.remainingUsd,
            status: body.status,
            state: body.state,
            coverage: body.coverage,
            budgetCurrency: body.budgetCurrency,
            limitAmount: body.limitAmount,
            accountedAmount: body.accountedAmount,
            groundedAmount: body.groundedAmount,
            estimatedUngroundedAmount: body.estimatedUngroundedAmount,
            ungroundedOpCount: body.ungroundedOpCount,
            ungroundedWarning: body.ungroundedWarning,
            reservedAmount: body.reservedAmount,
            unresolvedAmount: body.unresolvedAmount,
            availableAmount: body.availableAmount,
            remainingUpperBoundAmount: body.remainingUpperBoundAmount,
            usageFraction: body.usageFraction,
            bookedCashCny: body.bookedCashCny,
            bookedCashUsd: body.bookedCashUsd,
            channelBreakdown: body.channelBreakdown,
            accountedUsd: body.accountedUsd,
            remainingUpperBoundUsd: body.remainingUpperBoundUsd,
            pricedRecords: body.pricedRecords,
            unpricedOrUnsettled: body.unpricedOrUnsettled,
            baseAccountedUsd: body.baseAccountedUsd,
            adjustedAccountedUsd: body.adjustedAccountedUsd,
            costBasis: body.costBasis,
            displayCurrency: body.displayCurrency,
            displayBasis: body.displayBasis,
            fxRate: body.fxRate,
            fxPair: body.fxPair,
            fxAsOf: body.fxAsOf,
            fxSource: body.fxSource,
            displayLimit: body.displayLimit,
            displayAccounted: body.displayAccounted,
            displayRemainingUpperBound: body.displayRemainingUpperBound,
            costUsd: body.costUsd,
            reportedCostUsd: body.reportedCostUsd,
            adjustedCostUsd: body.adjustedCostUsd,
            reportedAdjustedCostUsd: body.reportedAdjustedCostUsd,
            displayCost: body.displayCost,
            reportedDisplayCost: body.reportedDisplayCost
        )
    }

    enum CodingKeys: String, CodingKey {
        case period
        case limitUsd = "limit_usd"
        case spentUsd = "spent_usd"
        case accountedUsd = "accounted_usd"
        case remainingUsd = "remaining_usd"
        case remainingUpperBoundUsd = "remaining_upper_bound_usd"
        case pricedRecords = "priced_records"
        case unpricedOrUnsettled = "unpriced_or_unsettled"
        case status
        case state
        case coverage
        case budgetCurrency = "budget_currency"
        case limitAmount = "limit_amount"
        case accountedAmount = "accounted_amount"
        case groundedAmount = "grounded_amount"
        case estimatedUngroundedAmount = "estimated_ungrounded_amount"
        case ungroundedOpCount = "ungrounded_op_count"
        case ungroundedWarning = "ungrounded_warning"
        case reservedAmount = "reserved_amount"
        case unresolvedAmount = "unresolved_amount"
        case availableAmount = "available_amount"
        case remainingUpperBoundAmount = "remaining_upper_bound_amount"
        case usageFraction = "usage_fraction"
        case bookedCashCny = "booked_cash_cny"
        case bookedCashUsd = "booked_cash_usd"
        case channelBreakdown = "channel_breakdown"
        case baseAccountedUsd = "base_accounted_usd"
        case adjustedAccountedUsd = "adjusted_accounted_usd"
        case costBasis = "cost_basis"
        case displayCurrency = "display_currency"
        case displayBasis = "display_basis"
        case fxRate = "fx_rate"
        case fxPair = "fx_pair"
        case fxAsOf = "fx_as_of"
        case fxSource = "fx_source"
        case displayLimit = "display_limit"
        case displayAccounted = "display_accounted"
        case displayRemainingUpperBound = "display_remaining_upper_bound"
        case costUsd = "cost_usd"
        case reportedCostUsd = "reported_cost_usd"
        case adjustedCostUsd = "adjusted_cost_usd"
        case reportedAdjustedCostUsd = "reported_adjusted_cost_usd"
        case displayCost = "display_cost"
        case reportedDisplayCost = "reported_display_cost"
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        try self.init(period: c.decode(String.self, forKey: .period), body: CostBudgetWindowBody(from: decoder))
    }
}

public struct ProgramStatus: Codable, Sendable, Equatable {
    public let status: String
    public let version: String?
    public let observedAt: String?
    public let source: String?
    public let reason: String?

    public init(
        status: String,
        version: String? = nil,
        observedAt: String? = nil,
        source: String? = nil,
        reason: String? = nil
    ) {
        self.status = status
        self.version = version
        self.observedAt = observedAt
        self.source = source
        self.reason = reason
    }

    enum CodingKeys: String, CodingKey {
        case status
        case version
        case observedAt = "observed_at"
        case source
        case reason
    }
}

public struct QuotaAttemptSummary: Codable, Sendable, Equatable {
    public let at: String?
    public let outcome: String?
    public let reason: String?

    public init(at: String? = nil, outcome: String? = nil, reason: String? = nil) {
        self.at = at
        self.outcome = outcome
        self.reason = reason
    }
}

public struct NativeQuotaProvider: Codable, Sendable, Equatable {
    public let freshness: String
    public let reason: String?
    public let observedAt: String?
    public let quotaScope: String?
    public let advice: String?
    public let ageSeconds: Int?
    public let ordinaryUsageAllowed: Bool?
    public let spendControlReached: Bool?
    public let lastAttempt: QuotaAttemptSummary?
    public let groups: [QuotaGroup]

    public func emptyQuotaMessage(isPayg: Bool = false, cardChanged: Bool = false, refreshing: Bool = false) -> String {
        if reason == "policy_restricted" { return "当前策略未开放额度查询，请在「连接设置」核对路由。" }
        if isPayg || reason == "cc_switch_payg_mode" {
            return "当前在 CC Switch 中已切换为 API 按量卡片，订阅制额度窗口暂不适用。"
        }
        if cardChanged || reason == "cc_switch_card_changed" {
            return refreshing
                ? "检测到 CC Switch 切换了卡片，旧账号缓存已作废，正在刷新新账号实时额度…"
                : "检测到 CC Switch 切换了卡片，旧账号缓存已作废，请点击右上角刷新重试。"
        }
        switch reason {
        case "binding_generation_changed": return "账号绑定已更新，请刷新额度。"
        case "cc_switch_binding_missing": return "尚无当前 CC Switch 卡片的额度记录，请刷新额度。"
        case "subscription_tag_changed", "tag_switched": return "订阅标签已切换，请刷新当前订阅额度。"
        case "auth_required": return "需要先登录当前账号，再刷新额度。"
        case "route_not_configured", "route_mismatch": return "当前路由未配置或已变更，请核对连接设置。"
        case "policy_busy": return "策略正在更新，请稍候刷新。"
        case "binding_conflict": return "账号绑定存在冲突，请核对当前卡片。"
        case "timeout", "rpc_timeout": return "额度查询超时，请重试。"
        case "no_windows": return "当前账号未返回额度窗口，请稍候刷新。"
        case "response_too_large": return "额度查询返回的数据过大，无法显示。"
        case "cleanup_failed": return "额度查询程序未正常退出，请检查进程后重试。"
        case "transport_error": return "额度查询连接失败，请检查网络后重试。"
        case "invalid_response": return "无法解析返回的额度数据，请稍候重试。"
        case "program_unavailable": return "未找到可用的额度查询程序，请检查安装与连接设置。"
        case "unsupported", "method_unsupported": return "当前服务暂不支持查询额度。"
        default:
            return reason.flatMap(ProviderBindingSummary.conflictMessage) ?? "当前无可用额度窗口数据。"
        }
    }

    enum CodingKeys: String, CodingKey {
        case freshness
        case reason
        case observedAt = "observed_at"
        case quotaScope = "quota_scope"
        case advice
        case ageSeconds = "age_seconds"
        case ordinaryUsageAllowed = "ordinary_usage_allowed"
        case spendControlReached = "spend_control_reached"
        case lastAttempt = "last_attempt"
        case groups
    }

    public init(
        freshness: String,
        reason: String? = nil,
        observedAt: String? = nil,
        quotaScope: String? = nil,
        advice: String? = nil,
        ageSeconds: Int? = nil,
        ordinaryUsageAllowed: Bool? = nil,
        spendControlReached: Bool? = nil,
        lastAttempt: QuotaAttemptSummary? = nil,
        groups: [QuotaGroup] = []
    ) {
        self.freshness = freshness
        self.reason = reason
        self.observedAt = observedAt
        self.quotaScope = quotaScope
        self.advice = advice
        self.ageSeconds = ageSeconds
        self.ordinaryUsageAllowed = ordinaryUsageAllowed
        self.spendControlReached = spendControlReached
        self.lastAttempt = lastAttempt
        self.groups = groups
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        freshness = try c.decode(String.self, forKey: .freshness)
        reason = try c.decodeIfPresent(String.self, forKey: .reason)
        observedAt = try c.decodeIfPresent(String.self, forKey: .observedAt)
        quotaScope = try c.decodeIfPresent(String.self, forKey: .quotaScope)
        advice = try c.decodeIfPresent(String.self, forKey: .advice)
        ageSeconds = try c.decodeIfPresent(Int.self, forKey: .ageSeconds)
        ordinaryUsageAllowed = try c.decodeIfPresent(Bool.self, forKey: .ordinaryUsageAllowed)
        spendControlReached = try c.decodeIfPresent(Bool.self, forKey: .spendControlReached)
        lastAttempt = try c.decodeIfPresent(QuotaAttemptSummary.self, forKey: .lastAttempt)
        groups = try c.decodeIfPresent([QuotaGroup].self, forKey: .groups) ?? []
    }
}

public struct QuotaGroup: Codable, Sendable, Equatable, Identifiable {
    public let group: String
    public let state: String
    public let advisory: String?
    public let complete: Bool?
    public let windows: [QuotaWindow]

    public var id: String { group }

    enum CodingKeys: String, CodingKey {
        case group
        case state
        case advisory
        case advice
        case complete
        case windows
    }

    public init(
        group: String,
        state: String,
        advisory: String? = nil,
        complete: Bool? = nil,
        windows: [QuotaWindow] = []
    ) {
        self.group = group
        self.state = state
        self.advisory = advisory
        self.complete = complete
        self.windows = windows
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        group = try c.decode(String.self, forKey: .group)
        state = try c.decode(String.self, forKey: .state)
        advisory = try c.decodeIfPresent(String.self, forKey: .advice)
            ?? (try c.decodeIfPresent(String.self, forKey: .advisory))
        complete = try c.decodeIfPresent(Bool.self, forKey: .complete)
        windows = try c.decodeIfPresent([QuotaWindow].self, forKey: .windows) ?? []
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(group, forKey: .group)
        try c.encode(state, forKey: .state)
        try c.encodeIfPresent(advisory, forKey: .advice)
        try c.encodeIfPresent(complete, forKey: .complete)
        try c.encode(windows, forKey: .windows)
    }

    public var constrainingWindow: QuotaWindow? {
        orderedWindows(now: Date()).first
    }
}

public struct QuotaWindow: Codable, Sendable, Equatable, Identifiable {
    public let slot: String
    public let remainingPercent: Double?
    public let resetsAt: String?
    public let rolling: Bool?
    public let resetState: String?
    public let durationMinutes: Int?
    public let usedPercent: Double?
    public let elapsedPercent: Double?
    public let secondsUntilReset: Int?
    public let pacingRatio: Double?
    public let paceState: String?
    public let rateStatus: String?
    public let burnPpPerHour: Double?
    public let exhaustsBeforeReset: Bool?
    public let projectedExhaustAt: String?

    public var id: String { slot }

    public var isRollingWindow: Bool {
        rolling == true || resetState == "rolling"
    }

    static func monthlySlotLabel(_ slot: String) -> String? {
        switch slot {
        case "month_total": "月总额度"
        case "month_code": "月编程额度"
        default: nil
        }
    }

    public var friendlySlotLabel: String {
        if let monthly = Self.monthlySlotLabel(slot) { return monthly }
        guard slot == "primary" || slot == "secondary" else { return slot }
        let name = slot == "primary" ? "主窗" : "次窗"
        guard let mins = durationMinutes, mins > 0 else { return name }
        if mins.isMultiple(of: 1440) { return "\(mins / 1440)d \(name)" }
        if mins.isMultiple(of: 60) { return "\(mins / 60)h \(name)" }
        return "\(mins)m \(name)"
    }

    public init(
        slot: String,
        remainingPercent: Double? = nil,
        resetsAt: String? = nil,
        rolling: Bool? = nil,
        resetState: String? = nil,
        durationMinutes: Int? = nil,
        usedPercent: Double? = nil,
        elapsedPercent: Double? = nil,
        secondsUntilReset: Int? = nil,
        pacingRatio: Double? = nil,
        paceState: String? = nil,
        rateStatus: String? = nil,
        burnPpPerHour: Double? = nil,
        exhaustsBeforeReset: Bool? = nil,
        projectedExhaustAt: String? = nil
    ) {
        self.slot = slot
        self.remainingPercent = remainingPercent
        self.resetsAt = resetsAt
        self.rolling = rolling
        self.resetState = resetState
        self.durationMinutes = durationMinutes
        self.usedPercent = usedPercent
        self.elapsedPercent = elapsedPercent
        self.secondsUntilReset = secondsUntilReset
        self.pacingRatio = pacingRatio
        self.paceState = paceState
        self.rateStatus = rateStatus
        self.burnPpPerHour = burnPpPerHour
        self.exhaustsBeforeReset = exhaustsBeforeReset
        self.projectedExhaustAt = projectedExhaustAt
    }

    enum CodingKeys: String, CodingKey {
        case slot
        case remainingPercent = "remaining_percent"
        case resetsAt = "resets_at"
        case rolling
        case resetState = "reset_state"
        case durationMinutes = "duration_minutes"
        case usedPercent = "used_percent"
        case elapsedPercent = "elapsed_percent"
        case secondsUntilReset = "seconds_until_reset"
        case pacingRatio = "pacing_ratio"
        case paceRatio = "pace_ratio"
        case paceState = "pace_state"
        case rateStatus = "rate_status"
        case burnPpPerHour = "burn_pp_per_hour"
        case exhaustsBeforeReset = "exhausts_before_reset"
        case willExhaustBeforeReset = "will_exhaust_before_reset"
        case projectedExhaustAt = "projected_exhaust_at"
        case estimatedExhaustionAt = "estimated_exhaustion_at"
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        slot = try c.decode(String.self, forKey: .slot)
        remainingPercent = try c.decodeIfPresent(Double.self, forKey: .remainingPercent)
        resetsAt = Self.decodeTimestamp(c, key: .resetsAt)
        resetState = try c.decodeIfPresent(String.self, forKey: .resetState)
        rolling = try c.decodeIfPresent(Bool.self, forKey: .rolling)
            ?? (resetState == "rolling" ? true : nil)
        durationMinutes = try c.decodeIfPresent(Int.self, forKey: .durationMinutes)
        usedPercent = try c.decodeIfPresent(Double.self, forKey: .usedPercent)
        elapsedPercent = try c.decodeIfPresent(Double.self, forKey: .elapsedPercent)
        secondsUntilReset = try c.decodeIfPresent(Int.self, forKey: .secondsUntilReset)
        pacingRatio = try c.decodeIfPresent(Double.self, forKey: .paceRatio)
            ?? (try c.decodeIfPresent(Double.self, forKey: .pacingRatio))
        paceState = try c.decodeIfPresent(String.self, forKey: .paceState)
        rateStatus = try c.decodeIfPresent(String.self, forKey: .rateStatus)
        burnPpPerHour = try c.decodeIfPresent(Double.self, forKey: .burnPpPerHour)
        exhaustsBeforeReset = try c.decodeIfPresent(Bool.self, forKey: .willExhaustBeforeReset)
            ?? (try c.decodeIfPresent(Bool.self, forKey: .exhaustsBeforeReset))
        projectedExhaustAt = Self.decodeTimestamp(c, key: .estimatedExhaustionAt)
            ?? Self.decodeTimestamp(c, key: .projectedExhaustAt)
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(slot, forKey: .slot)
        try c.encodeIfPresent(remainingPercent, forKey: .remainingPercent)
        try c.encodeIfPresent(resetsAt, forKey: .resetsAt)
        try c.encodeIfPresent(rolling, forKey: .rolling)
        try c.encodeIfPresent(resetState, forKey: .resetState)
        try c.encodeIfPresent(durationMinutes, forKey: .durationMinutes)
        try c.encodeIfPresent(usedPercent, forKey: .usedPercent)
        try c.encodeIfPresent(elapsedPercent, forKey: .elapsedPercent)
        try c.encodeIfPresent(secondsUntilReset, forKey: .secondsUntilReset)
        try c.encodeIfPresent(pacingRatio, forKey: .paceRatio)
        try c.encodeIfPresent(paceState, forKey: .paceState)
        try c.encodeIfPresent(rateStatus, forKey: .rateStatus)
        try c.encodeIfPresent(burnPpPerHour, forKey: .burnPpPerHour)
        try c.encodeIfPresent(exhaustsBeforeReset, forKey: .willExhaustBeforeReset)
        try c.encodeIfPresent(projectedExhaustAt, forKey: .estimatedExhaustionAt)
    }

    private static func decodeTimestamp(_ c: KeyedDecodingContainer<CodingKeys>, key: CodingKeys) -> String? {
        if let str = try? c.decodeIfPresent(String.self, forKey: key) {
            return str
        }
        if let epoch = try? c.decodeIfPresent(Double.self, forKey: key) {
            return CountdownFormatter.formatISO8601(Date(timeIntervalSince1970: epoch))
        }
        if let epochInt = try? c.decodeIfPresent(Int.self, forKey: key) {
            return CountdownFormatter.formatISO8601(Date(timeIntervalSince1970: Double(epochInt)))
        }
        return nil
    }
}

public struct ControlErrorBody: Codable, Sendable, Equatable {
    public let code: String
    public let message: String
    public let reason: String?
}

public struct ObservationsPending: Codable, Sendable, Equatable {
    public let count: Int
    public let items: [ObservationItem]

    enum CodingKeys: String, CodingKey {
        case count, items
    }

    public init(count: Int, items: [ObservationItem]) {
        self.count = count
        self.items = items
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        count = try c.decodeIfPresent(Int.self, forKey: .count) ?? 0
        items = try c.decodeIfPresent([ObservationItem].self, forKey: .items) ?? []
    }
}

public struct ObservationItem: Codable, Sendable, Equatable, Identifiable {
    public let id: String
    public let date: String
    public let scenario: String
    public let modelSpec: String
    public let summary: String
    public let evidenceRef: String?

    public init(
        id: String,
        date: String,
        scenario: String,
        modelSpec: String,
        summary: String,
        evidenceRef: String? = nil
    ) {
        self.id = id
        self.date = date
        self.scenario = scenario
        self.modelSpec = modelSpec
        self.summary = summary
        self.evidenceRef = evidenceRef
    }

    enum CodingKeys: String, CodingKey {
        case id
        case date
        case scenario
        case modelSpec = "model_spec"
        case summary
        case evidenceRef = "evidence_ref"
    }
}

public struct NativeSessionSummary: Codable, Sendable, Equatable, Identifiable {
    public let sessionId: String
    public let provider: String
    public let origin: String

    public var id: String { "\(provider):\(sessionId)" }

    public init(sessionId: String, provider: String, origin: String) {
        self.sessionId = sessionId
        self.provider = provider
        self.origin = origin
    }

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case provider
        case origin
    }
}

public enum DelegationLifecycle: String, CaseIterable, Sendable {
    case running = "执行中"
    case awaitingClose = "已结束·待关闭"
    case hostManaged = "已结束·原宿主管理"
    case historical = "历史已停"
    case takenOver = "已接管"
    case closed = "已关闭"
    case intervened = "用户已介入"
    case halted = "停机冻结"
    case unknown = "状态待确认"
}

public struct DelegationNode: Codable, Sendable, Equatable, Identifiable {
    public let delegationId: String
    public let parentDelegationId: String?
    public let sessionId: String?
    public let provider: String
    public let model: String?
    public let effort: String?
    public let depth: Int
    public let deliverTo: String
    public var state: String
    public let origin: String?

    public let taskId: String?
    public let inFlight: Bool?
    public let taskState: String?
    public let businessOutcome: String?
    public let workspace: String?
    public let acceptedAt: String?

    public var id: String { delegationId }

    public var lifecycle: DelegationLifecycle {
        if inFlight == true { return .running }
        switch state {
        case "active" where inFlight == false:
            if canCloseLocally { return .awaitingClose }
            return origin == "user_owned" || origin == "user_attached" ? .hostManaged : .unknown
        case "historical": return .historical
        case "taken_over": return .takenOver
        case "closed": return .closed
        case "user_intervened": return .intervened
        case "halted": return .halted
        default: return .unknown
        }
    }

    public var endedAtHost: Bool {
        lifecycle == .hostManaged || (lifecycle == .takenOver && inFlight == false)
    }

    public var statusLabel: String {
        if endedAtHost { return DelegationLifecycle.hostManaged.rawValue }
        return lifecycle.rawValue
    }

    public var canCloseLocally: Bool {
        inFlight == false && origin == "chancery_created" && state != "closed" && state != "taken_over"
            && taskId?.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty == false
    }

    public var workspaceBasename: String? {
        guard let workspace, !workspace.isEmpty else { return nil }
        return URL(fileURLWithPath: workspace).lastPathComponent
    }

    public var requiresAttention: Bool {
        state == "user_intervened" || state == "taken_over" || state == "halted"
    }

    public init(
        delegationId: String,
        parentDelegationId: String? = nil,
        sessionId: String? = nil,
        provider: String,
        model: String? = nil,
        effort: String? = nil,
        depth: Int,
        deliverTo: String,
        state: String,
        origin: String? = nil,
        taskId: String? = nil,
        inFlight: Bool? = nil,
        taskState: String? = nil,
        businessOutcome: String? = nil,
        workspace: String? = nil,
        acceptedAt: String? = nil
    ) {
        self.delegationId = delegationId
        self.parentDelegationId = parentDelegationId
        self.sessionId = sessionId
        self.provider = provider
        self.model = model
        self.effort = effort
        self.depth = depth
        self.deliverTo = deliverTo
        self.state = state
        self.origin = origin
        self.taskId = taskId
        self.inFlight = inFlight
        self.taskState = taskState
        self.businessOutcome = businessOutcome
        self.workspace = workspace
        self.acceptedAt = acceptedAt
    }

    enum CodingKeys: String, CodingKey {
        case taskId = "task_id"
        case inFlight = "in_flight"
        case taskState = "task_state"
        case businessOutcome = "business_outcome"
        case workspace = "workspace"
        case acceptedAt = "accepted_at"
        case delegationId = "delegation_id"
        case parentDelegationId = "parent_delegation_id"
        case sessionId = "session_id"
        case provider
        case model
        case effort
        case depth
        case deliverTo = "deliver_to"
        case state
        case origin
    }
}

public struct HaltSnapshot: Codable, Sendable, Equatable {
    public let confirmedNotSent: [HaltTaskEntry]
    public let sendUnknownFrozen: [HaltTaskEntry]
    public let confirmedInFlight: [HaltTaskEntry]

    enum CodingKeys: String, CodingKey {
        case confirmedNotSent = "confirmed_not_sent"
        case sendUnknownFrozen = "send_unknown_frozen"
        case confirmedInFlight = "confirmed_in_flight"
    }

    public init(
        confirmedNotSent: [HaltTaskEntry] = [],
        sendUnknownFrozen: [HaltTaskEntry] = [],
        confirmedInFlight: [HaltTaskEntry] = []
    ) {
        self.confirmedNotSent = confirmedNotSent
        self.sendUnknownFrozen = sendUnknownFrozen
        self.confirmedInFlight = confirmedInFlight
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        confirmedNotSent = try c.decodeIfPresent([HaltTaskEntry].self, forKey: .confirmedNotSent) ?? []
        sendUnknownFrozen = try c.decodeIfPresent([HaltTaskEntry].self, forKey: .sendUnknownFrozen) ?? []
        confirmedInFlight = try c.decodeIfPresent([HaltTaskEntry].self, forKey: .confirmedInFlight) ?? []
    }
}

public struct HaltTaskEntry: Codable, Sendable, Equatable, Identifiable {
    public let taskId: String
    public let operationId: String?
    public let provider: String
    public let requestKey: String?
    public let note: String?

    public var id: String { "\(taskId):\(operationId ?? requestKey ?? provider)" }

    enum CodingKeys: String, CodingKey {
        case taskId = "task_id"
        case operationId = "operation_id"
        case provider
        case requestKey = "request_key"
        case note
    }
}

public struct OverrideMutationResult: Codable, Sendable, Equatable {
    public let revision: String
    public let operation: String
    public let applied: Bool
    public let overrideRule: TemporaryRule

    public init(revision: String, operation: String, applied: Bool, overrideRule: TemporaryRule) {
        self.revision = revision
        self.operation = operation
        self.applied = applied
        self.overrideRule = overrideRule
    }

    enum CodingKeys: String, CodingKey {
        case revision
        case operation
        case applied
        case overrideRule = "override"
    }
}

public struct OverrideListResult: Codable, Sendable, Equatable {
    public let revision: String
    public let operation: String
    public let overrides: [TemporaryRule]

    enum CodingKeys: String, CodingKey {
        case revision, operation, overrides
    }

    public init(revision: String, operation: String, overrides: [TemporaryRule] = []) {
        self.revision = revision
        self.operation = operation
        self.overrides = overrides
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        revision = try c.decode(String.self, forKey: .revision)
        operation = try c.decode(String.self, forKey: .operation)
        overrides = try c.decodeIfPresent([TemporaryRule].self, forKey: .overrides) ?? []
    }
}

public struct PolicyPreviewResult: Codable, Sendable, Equatable {
    public let schema: String?
    public let operation: String
    public let applied: Bool
    public let baseRevision: String?
    public let changed: Bool?

    public init(
        schema: String? = nil,
        operation: String,
        applied: Bool,
        baseRevision: String? = nil,
        changed: Bool? = nil
    ) {
        self.schema = schema
        self.operation = operation
        self.applied = applied
        self.baseRevision = baseRevision
        self.changed = changed
    }

    enum CodingKeys: String, CodingKey {
        case schema
        case operation
        case applied
        case baseRevision = "base_revision"
        case changed
    }
}

public struct PolicyAppliedResult: Codable, Sendable, Equatable {
    public let stateRoot: String?
    public let revision: String
    public let source: String?

    enum CodingKeys: String, CodingKey {
        case stateRoot = "state_root"
        case revision
        case source
    }
}

public struct ObservationDecisionResult: Codable, Sendable, Equatable {
    public let id: String?
    public let applied: Bool
    public let status: String?
}

public enum LiveControlMode: Sendable, Equatable {
    case full
    case legacyReadOnly(cliVersion: String?)

    public var isLegacy: Bool {
        if case .legacyReadOnly = self { return true }
        return false
    }

    public var shortLabel: String {
        switch self {
        case .full: return "完整控制面"
        case .legacyReadOnly: return "只读"
        }
    }
}

public struct SnapshotFetchResult: Sendable, Equatable {
    public let snapshot: ControlSnapshot
    public let mode: LiveControlMode
    public let cliVersion: String?

    public init(snapshot: ControlSnapshot, mode: LiveControlMode, cliVersion: String? = nil) {
        self.snapshot = snapshot
        self.mode = mode
        self.cliVersion = cliVersion
    }
}

public enum BinaryCapabilityLevel: String, Sendable, Equatable {
    case fullControlPlane
    case legacyReadOnly
    case notFound
    case invalid

    public var displayName: String {
        switch self {
        case .fullControlPlane: return "支持完整控制面"
        case .legacyReadOnly: return "只读（缺少 control 命令）"
        case .notFound: return "文件不存在或不可执行"
        case .invalid: return "无效的 chancery CLI"
        }
    }
}

public struct BinaryCandidate: Sendable, Equatable, Identifiable {
    public let path: String
    public let sourceLabel: String
    public let version: String?
    public let capability: BinaryCapabilityLevel

    public var id: String { path }

    public init(
        path: String,
        sourceLabel: String,
        version: String?,
        capability: BinaryCapabilityLevel
    ) {
        self.path = path
        self.sourceLabel = sourceLabel
        self.version = version
        self.capability = capability
    }
}

public struct ConnectionDiagnostic: Sendable, Equatable {
    public enum Kind: Sendable, Equatable {
        case binaryNotFound
        case stateRootNotInitialized
        case legacyUnsupportedWrite
        case commandFailed
        case decodeFailed
    }

    public let kind: Kind
    public let title: String
    public let guidance: String
    public let rawDetail: String?

    public init(kind: Kind, title: String, guidance: String, rawDetail: String? = nil) {
        self.kind = kind
        self.title = title
        self.guidance = guidance
        self.rawDetail = rawDetail
    }
}

/// Auto-discovered MCP registration route flags for `chancery control` so the GUI reads
/// the shared Mode B quota cache and live program versions without touching SQLite directly.
public struct ControlRouteProfile: Sendable, Equatable {
    public let routeId: String
    public let sourceClient: String
    public let sourceLocation: String
    public let controlArgs: [String]
    public let extraPath: String?

    public init(
        routeId: String,
        sourceClient: String,
        sourceLocation: String,
        controlArgs: [String],
        extraPath: String? = nil
    ) {
        self.routeId = routeId
        self.sourceClient = sourceClient
        self.sourceLocation = sourceLocation
        self.controlArgs = controlArgs
        self.extraPath = extraPath
    }
}
