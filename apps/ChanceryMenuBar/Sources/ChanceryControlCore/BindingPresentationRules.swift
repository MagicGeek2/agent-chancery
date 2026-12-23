import Foundation

public struct ChannelCreateDraft: Equatable, Sendable {
    public let tag: String
    public let displayName: String
    public let readOnlyLocalName: String?

    public init(tag: String, displayName: String, readOnlyLocalName: String?) {
        self.tag = tag
        self.displayName = displayName
        self.readOnlyLocalName = readOnlyLocalName
    }
}

public enum ChannelBindDecision: Equatable, Sendable {
    case bindReviewedCard
    case saveProfileOnly

    public var buttonTitle: String {
        switch self {
        case .bindReviewedCard: return "创建并绑定当前卡"
        case .saveProfileOnly: return "保存渠道配置"
        }
    }
}

public enum ChannelFormRules {
    public static let multiplierPricingMode = "cny_per_official_usd"

    public static func createSubmitAction(capturedCardShortId: String?) -> ChannelBindDecision {
        hasReviewedCard(capturedCardShortId) ? .bindReviewedCard : .saveProfileOnly
    }

    public static func hasReviewedCard(_ capturedCardShortId: String?) -> Bool {
        guard let shortId = capturedCardShortId?.trimmingCharacters(in: .whitespacesAndNewlines) else {
            return false
        }
        return !shortId.isEmpty
    }

    public static func isThirdPartyCard(
        provider: String,
        ccCategory: String?,
        billingModel _: String?
    ) -> Bool {
        let category = ccCategory?.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        if category == "custom" || category == "third_party" { return true }
        guard ["codex", "agy", "kimi"].contains(provider.lowercased()) else { return false }
        return category != "official"
    }

    public static func pricingMode(requested: String, isThirdPartyCard: Bool) -> String {
        isThirdPartyCard ? multiplierPricingMode : requested
    }

    public static func createDraft(displayName: String?, displaySource: String?) -> ChannelCreateDraft {
        let cleanName = trimmed(displayName)
        let policyName = displaySource == "policy" ? cleanName : nil
        return ChannelCreateDraft(
            tag: policyName.flatMap(slug) ?? "third-party",
            displayName: policyName ?? "",
            readOnlyLocalName: displaySource == "cc_switch" ? cleanName : nil
        )
    }

    public static func subscriptionDisplayNameDraft(
        declaredDisplayName: String?,
        bindingDisplayName: String?,
        bindingDisplaySource: String?
    ) -> String {
        if let declared = trimmed(declaredDisplayName) { return declared }
        guard bindingDisplaySource == "policy" else { return "" }
        return trimmed(bindingDisplayName) ?? ""
    }

    private static func slug(_ raw: String) -> String? {
        let lower = raw.lowercased()
        var slug = ""
        var previousDash = false
        for scalar in lower.unicodeScalars {
            if CharacterSet.alphanumerics.contains(scalar) && scalar.isASCII {
                slug.unicodeScalars.append(scalar)
                previousDash = false
            } else if !slug.isEmpty && !previousDash {
                slug.append("-")
                previousDash = true
            }
        }
        let clean = slug.trimmingCharacters(in: CharacterSet(charactersIn: "-"))
        return clean.isEmpty ? nil : String(clean.prefix(32))
    }

    private static func trimmed(_ raw: String?) -> String? {
        guard let value = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !value.isEmpty else {
            return nil
        }
        return value
    }
}

public enum PopoverBindingAlert: Equatable, Sendable {
    case conflict(String)
    case pendingMultiplier

    public var title: String {
        switch self {
        case .conflict: return "绑定冲突"
        case .pendingMultiplier: return "API 按量 · 待确认倍率"
        }
    }

    public var detail: String? {
        switch self {
        case .conflict(let detail): return detail
        case .pendingMultiplier: return nil
        }
    }
}

public struct LocalProviderPresentation: Equatable, Sendable {
    public let alert: PopoverBindingAlert?
    public let showsFallbackRow: Bool

    public init(alert: PopoverBindingAlert?, showsFallbackRow: Bool) {
        self.alert = alert
        self.showsFallbackRow = showsFallbackRow
    }
}

public enum PopoverBindingRules {
    public static func allowsNativeSubscriptionRow(binding: ProviderBindingSummary?) -> Bool {
        guard let binding else { return true }
        if binding.billingModel == "payg" || binding.billingModel == "unknown" { return false }
        if binding.hasBindingConflict || binding.needsIdentityReconciliation { return false }
        return !binding.needsMultiplierConfirmation
    }

    public static func includesLocalProvider(
        provider: String,
        binding: ProviderBindingSummary?,
        hasRecentUsage: Bool,
        hasConfiguredBudget: Bool
    ) -> Bool {
        if binding?.billingModel == "payg" || binding?.needsMultiplierConfirmation == true
            || binding?.hasBindingConflict == true || binding?.needsIdentityReconciliation == true {
            return true
        }
        return !ExecutionProviders.quotaProbes.contains(provider) && (hasRecentUsage || hasConfiguredBudget)
    }

    public static func localPresentation(
        binding: ProviderBindingSummary?,
        hasBudgetWindows: Bool
    ) -> LocalProviderPresentation {
        let alert: PopoverBindingAlert?
        if let conflict = binding?.friendlyConflictLabel {
            alert = .conflict(conflict)
        } else if binding?.needsMultiplierConfirmation == true {
            alert = .pendingMultiplier
        } else {
            alert = nil
        }
        return LocalProviderPresentation(alert: alert, showsFallbackRow: !hasBudgetWindows)
    }
}

public enum BindingAutoRefreshRules {
    private static let reconciliationConflict = "subscription_identity_reconciliation_required"
    private static let refreshReasons: Set<String> = [
        "cc_switch_card_changed",
        "subscription_tag_changed",
        "cc_switch_binding_missing",
        "binding_generation_changed",
    ]

    public static func shouldAutoRefreshQuota(
        binding: ProviderBindingSummary?,
        quotaReason: String?
    ) -> Bool {
        if binding?.billingModel == "payg" || binding?.billingModel == "unknown" { return false }
        if binding?.ccStatus == "conflict" { return false }

        let conflict = binding?.conflictReason?.trimmingCharacters(in: .whitespacesAndNewlines)
        let hasConflict = conflict?.isEmpty == false
        let recoverableReconciliation = binding?.needsIdentityReconciliation == true
            && (!hasConflict || conflict == reconciliationConflict)
        if hasConflict && !recoverableReconciliation { return false }

        if recoverableReconciliation { return true }
        guard let reason = quotaReason?.trimmingCharacters(in: .whitespacesAndNewlines) else { return false }
        return refreshReasons.contains(reason)
    }

    public static func retainedAutoRefreshToken(
        _ existing: String?,
        binding: ProviderBindingSummary?,
        quotaFreshness: String?
    ) -> String? {
        guard let existing else { return nil }
        if binding?.billingModel == "payg" || binding?.billingModel == "unknown" { return nil }
        if binding?.needsIdentityReconciliation == true { return existing }
        if quotaFreshness == "fresh" { return nil }
        let currentCard = binding?.ccCardShortId ?? "-"
        return existing.hasPrefix("\(currentCard)|") ? existing : nil
    }

    public static func autoRefreshTokenIfNeeded(
        binding: ProviderBindingSummary?,
        quotaReason: String?,
        quotaFreshness: String?,
        previousToken: String?
    ) -> String? {
        if quotaFreshness == "fresh" && binding?.needsIdentityReconciliation != true { return nil }
        guard shouldAutoRefreshQuota(binding: binding, quotaReason: quotaReason) else { return nil }
        let candidate = dedupToken(binding: binding, quotaReason: quotaReason)
        return candidate == previousToken ? nil : candidate
    }

    public static func completedRefreshToken(
        binding: ProviderBindingSummary?,
        quotaReason: String?
    ) -> String? {
        guard binding?.needsIdentityReconciliation == true else { return nil }
        return dedupToken(binding: binding, quotaReason: quotaReason)
    }

    public static func dedupToken(binding: ProviderBindingSummary?, quotaReason: String?) -> String {
        let reconciling = binding?.needsIdentityReconciliation == true
        return [
            binding?.ccCardShortId ?? "-",
            binding?.subscriptionTag ?? "-",
            reconciling ? "reconcile" : (quotaReason ?? "-"),
            binding?.bindingGeneration.map(String.init) ?? "-",
            reconciling ? "reconcile" : "resolved",
            binding?.billingModel ?? "-",
        ].joined(separator: "|")
    }
}
