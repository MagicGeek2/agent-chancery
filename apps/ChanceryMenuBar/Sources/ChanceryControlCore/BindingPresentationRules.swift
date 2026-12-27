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

public enum StaleQuotaAutoRefreshRules {
    public static let defaultStaleAgeSeconds: TimeInterval = 300
    public static let defaultCooldownSeconds: TimeInterval = 180

    public static func dueProviders(
        snapshot: ControlSnapshot,
        isUIVisible: Bool,
        now: Date,
        lastAttemptDates: [String: Date],
        staleAgeSeconds: TimeInterval = defaultStaleAgeSeconds,
        cooldownSeconds: TimeInterval = defaultCooldownSeconds,
        excluding: Set<String> = []
    ) -> [String] {
        guard isUIVisible else { return [] }
        return ExecutionProviders.quotaProbes.filter { provider in
            isDue(
                provider: provider,
                snapshot: snapshot,
                now: now,
                lastAttemptDates: lastAttemptDates,
                staleAgeSeconds: staleAgeSeconds,
                cooldownSeconds: cooldownSeconds,
                excluding: excluding
            )
        }
    }

    public static func isDue(
        provider: String,
        snapshot: ControlSnapshot,
        now: Date,
        lastAttemptDates: [String: Date],
        staleAgeSeconds: TimeInterval = defaultStaleAgeSeconds,
        cooldownSeconds: TimeInterval = defaultCooldownSeconds,
        excluding: Set<String> = []
    ) -> Bool {
        if excluding.contains(provider) { return false }
        guard ExecutionProviders.quotaProbes.contains(provider) else { return false }
        guard let quota = snapshot.nativeQuota[provider] else { return false }
        let binding = snapshot.providerBindings?[provider]
        if shouldSkip(binding: binding, quota: quota) { return false }
        guard isStaleOrExpired(quota: quota, now: now, staleAgeSeconds: staleAgeSeconds) else {
            return false
        }
        if let lastAttempt = lastAttemptDates[provider],
           now.timeIntervalSince(lastAttempt) < cooldownSeconds {
            return false
        }
        return true
    }

    private static let nonRetryableQuotaReasons: Set<String> = [
        "policy_restricted",
        "cc_switch_payg_mode",
        "binding_transition_pending",
        "cc_switch_conflict",
        "cc_switch_card_classification_conflict",
        "cc_switch_unclassified_card",
        "native_account_mismatch",
        "program_unavailable",
        "auth_required",
        "method_unsupported",
        "unsupported",
        "route_not_configured",
        "route_mismatch",
    ]

    private static let nonRetryableAttemptReasons: Set<String> = [
        "program_unavailable",
        "auth_required",
        "method_unsupported",
        "unsupported",
        "route_not_configured",
        "route_mismatch",
        "policy_restricted",
    ]

    public static func shouldSkip(binding: ProviderBindingSummary?, quota: NativeQuotaProvider) -> Bool {
        if binding?.billingModel == "payg" || binding?.billingModel == "unknown" { return true }
        if binding?.ccStatus == "conflict" || binding?.hasBindingConflict == true { return true }
        if binding?.invalidationReason == "cc_switch_payg_mode" { return true }
        if let reason = quota.reason, nonRetryableQuotaReasons.contains(reason) { return true }
        if let attempt = quota.lastAttempt,
           attempt.outcome != "ok",
           let reason = attempt.reason,
           nonRetryableAttemptReasons.contains(reason) {
            return true
        }
        return false
    }

    public static func isStaleOrExpired(
        quota: NativeQuotaProvider,
        now: Date,
        staleAgeSeconds: TimeInterval = defaultStaleAgeSeconds
    ) -> Bool {
        if quota.freshness == "stale" || quota.freshness == "unobserved" { return true }
        guard quota.freshness == "fresh" else { return false }
        if let observedAt = quota.observedAt.flatMap(CountdownFormatter.parseISO8601),
           now.timeIntervalSince(observedAt) >= staleAgeSeconds {
            return true
        }
        return hasExpiredWindow(quota: quota, now: now)
    }

    public static func hasExpiredWindow(quota: NativeQuotaProvider, now: Date) -> Bool {
        for group in quota.groups {
            for window in group.windows {
                if let state = window.resetState,
                   state != "scheduled" && state != "rolling" {
                    continue
                }
                guard let raw = window.resetsAt,
                      let reset = CountdownFormatter.parseISO8601(raw) else { continue }
                if reset <= now { return true }
            }
        }
        return false
    }
}
