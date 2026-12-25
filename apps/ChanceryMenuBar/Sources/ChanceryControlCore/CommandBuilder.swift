import Foundation

public enum OverrideKind: String, CaseIterable, Sendable, Identifiable {
    case deny
    case concurrencyCap = "concurrency_cap"

    public var id: String { rawValue }

    public var displayName: String {
        switch self {
        case .deny: return "临时禁用"
        case .concurrencyCap: return "并发封顶"
        }
    }
}

public struct OverrideAddRequest: Sendable, Equatable {
    public let kind: OverrideKind
    public let provider: String
    public let model: String?
    public let effort: String?
    public let maxActive: Int?
    public let modelOrigin: String?
    public let note: String?
    public let duration: String

    public init(
        kind: OverrideKind,
        provider: String,
        model: String? = nil,
        effort: String? = nil,
        maxActive: Int? = nil,
        modelOrigin: String? = nil,
        note: String? = nil,
        duration: String
    ) {
        self.kind = kind
        self.provider = provider
        self.model = model
        self.effort = effort
        self.maxActive = maxActive
        self.modelOrigin = modelOrigin
        self.note = note
        self.duration = duration
    }
}

public struct BudgetUpdateRequest: Sendable, Equatable {
    public let provider: String
    public let maxRuns5h: Int?
    public let maxRuns24h: Int?
    public let maxTokens5h: Int?
    public let maxTokens24h: Int?
    public let maxCostUsd24h: String?
    public let maxCostUsd7d: String?
    public let maxCostUsdMonth: String?
    public let maxCostCny24h: String?
    public let maxCostCny7d: String?
    public let maxCostCnyMonth: String?
    public let clearCost24h: Bool
    public let clearCost7d: Bool
    public let clearCostMonth: Bool
    public let timezone: String?
    public let note: String?
    public let clear: Bool
    public var expectedRevision: String?

    public init(
        provider: String,
        maxRuns5h: Int? = nil,
        maxRuns24h: Int? = nil,
        maxTokens5h: Int? = nil,
        maxTokens24h: Int? = nil,
        maxCostUsd24h: String? = nil,
        maxCostUsd7d: String? = nil,
        maxCostUsdMonth: String? = nil,
        maxCostCny24h: String? = nil,
        maxCostCny7d: String? = nil,
        maxCostCnyMonth: String? = nil,
        clearCost24h: Bool = false,
        clearCost7d: Bool = false,
        clearCostMonth: Bool = false,
        timezone: String? = nil,
        note: String? = nil,
        clear: Bool = false,
        expectedRevision: String? = nil
    ) {
        self.provider = provider
        self.maxRuns5h = maxRuns5h
        self.maxRuns24h = maxRuns24h
        self.maxTokens5h = maxTokens5h
        self.maxTokens24h = maxTokens24h
        self.maxCostUsd24h = maxCostUsd24h
        self.maxCostUsd7d = maxCostUsd7d
        self.maxCostUsdMonth = maxCostUsdMonth
        self.maxCostCny24h = maxCostCny24h
        self.maxCostCny7d = maxCostCny7d
        self.maxCostCnyMonth = maxCostCnyMonth
        self.clearCost24h = clearCost24h
        self.clearCost7d = clearCost7d
        self.clearCostMonth = clearCostMonth
        self.timezone = timezone
        self.note = note
        self.clear = clear
        self.expectedRevision = expectedRevision
    }
}

public struct SubscriptionPolicyUpdateRequest: Sendable, Equatable {
    public let provider: String
    public let tag: String
    public let plan: String?
    public let displayName: String?
    public let clearDisplayName: Bool
    public let monthlyFee: String?
    public let currency: String?
    public let clearMonthlyFee: Bool
    public var expectedRevision: String?

    public init(
        provider: String,
        tag: String,
        plan: String? = nil,
        displayName: String? = nil,
        clearDisplayName: Bool = false,
        monthlyFee: String? = nil,
        currency: String? = nil,
        clearMonthlyFee: Bool = false,
        expectedRevision: String? = nil
    ) {
        self.provider = provider
        self.tag = tag
        self.plan = plan
        self.displayName = displayName
        self.clearDisplayName = clearDisplayName
        self.monthlyFee = monthlyFee
        self.currency = currency
        self.clearMonthlyFee = clearMonthlyFee
        self.expectedRevision = expectedRevision
    }
}

/// Builds deterministic argument vectors for the managed `chancery` CLI.
/// The GUI never touches SQLite directly; every read and write crosses this CLI seam.
public enum CommandBuilder {
    public static func validateDuration(_ raw: String) throws -> String {
        let duration = raw.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        if duration.isEmpty { throw ControlClientError.invalidRequest("请填写有效时长，例如 30m") }
        if duration.hasPrefix("-") { throw ControlClientError.invalidRequest("有效时长不能为负数") }
        if duration.wholeMatch(of: /0+[smhd]?/) != nil {
            throw ControlClientError.invalidRequest("有效时长必须大于 0")
        }
        guard let match = duration.wholeMatch(of: /([1-9][0-9]*)([smhd])/) else {
            throw ControlClientError.invalidRequest("有效时长格式不正确，请输入正整数加单位，例如 30m、2h、1d")
        }
        let secondsPerUnit = ["s": 1, "m": 60, "h": 3600, "d": 86400]
        guard let count = Int(match.1), let unit = secondsPerUnit[String(match.2)], count <= 2_592_000 / unit else {
            throw ControlClientError.invalidRequest("临时规则最长支持 30 天（30d），长期策略请直接修改 policy.toml")
        }
        return duration
    }

    /// Return the validated CLI duration so every preview and write uses the same spelling.
    @discardableResult
    public static func validateScope(_ request: OverrideAddRequest) throws -> String {
        let provider = trimmed(request.provider)
        if request.kind == .deny, provider == nil || provider == "*", trimmed(request.modelOrigin) == nil {
            throw ControlClientError.invalidRequest("必须选择宿主或模型厂商")
        }
        return try validateDuration(request.duration)
    }

    public static func version() -> [String] {
        ["--version"]
    }

    public static func controlHelp() -> [String] {
        ["control", "--help"]
    }

    public static func legacyPolicyShow(stateDir: String) -> [String] {
        ["policy", "show", "--state-dir", stateDir]
    }

    public static func legacyPs(stateDir: String) -> [String] {
        ["ps", "--state-dir", stateDir, "--json"]
    }

    public static func legacyQuota(stateDir: String, providers: [String]) -> [String] {
        var args = ["quota", "--state-dir", stateDir, "--json"]
        for provider in providers {
            args.append(contentsOf: ["--provider", provider])
        }
        return args
    }

    public static func closeTask(stateDir: String, taskId: String, localOnly: Bool = true) throws -> [String] {
        guard trimmed(taskId) != nil, !taskId.contains("\0") else {
            throw ControlClientError.invalidRequest("请提供有效的任务 ID")
        }
        var args = ["close", "--state-dir", stateDir, taskId]
        if localOnly { args.append("--local-only") }
        return args + ["--json"]
    }

    public static func controlSnapshot(
        stateDir: String,
        refreshProviders: [String] = [],
        routeArgs: [String] = [],
        localLabels: Bool = false,
        compact: Bool = false,
        delegationLimit: Int? = nil
    ) -> [String] {
        var args = ["control", "--state-dir", stateDir, "--json"]
        if compact {
            args.append("--compact")
        }
        if let delegationLimit, delegationLimit > 0 {
            args.append(contentsOf: ["--delegation-limit", "\(delegationLimit)"])
        }
        if localLabels {
            args.append("--local-labels")
        }
        if !routeArgs.isEmpty {
            args.append(contentsOf: routeArgs)
        }
        for provider in refreshProviders where provider == "all" || ExecutionProviders.quotaProbes.contains(provider) {
            args.append(contentsOf: ["--refresh-quota", provider])
        }
        return args
    }

    public static func overrideAdd(
        stateDir: String,
        request: OverrideAddRequest,
        apply: Bool
    ) throws -> [String] {
        let duration = try validateScope(request)
        var args = [
            "policy", "override", "add",
            request.kind.rawValue,
        ]
        let normalizedProvider = request.provider.trimmingCharacters(in: .whitespacesAndNewlines)
        if !(request.kind == .deny && (normalizedProvider.isEmpty || normalizedProvider == "*")) {
            args.append(normalizedProvider)
        }
        args.append(contentsOf: [
            "--state-dir", stateDir,
            "--duration", duration,
            "--json",
        ])
        if let origin = trimmed(request.modelOrigin) {
            args.append(contentsOf: ["--model-origin", origin])
        }
        if let model = trimmed(request.model) {
            args.append(contentsOf: ["--model", model])
        }
        if let effort = trimmed(request.effort) {
            args.append(contentsOf: ["--effort", effort])
        }
        if let maxActive = request.maxActive {
            args.append(contentsOf: ["--max-active", String(maxActive)])
        }
        if let note = trimmed(request.note) {
            args.append(contentsOf: ["--note", note])
        }
        if apply {
            args.append("--apply")
        }
        return args
    }

    public static func overrideRevoke(
        stateDir: String,
        ruleId: String,
        apply: Bool
    ) -> [String] {
        var args = [
            "policy", "override", "revoke",
            ruleId,
            "--state-dir", stateDir,
            "--json",
        ]
        if apply {
            args.append("--apply")
        }
        return args
    }

    public static func overrideList(
        stateDir: String,
        includeHistory: Bool
    ) -> [String] {
        var args = [
            "policy", "override", "list",
            "--state-dir", stateDir,
            "--json",
        ]
        if includeHistory {
            args.append("--all")
        }
        return args
    }

    public static func budgetUpdate(
        stateDir: String,
        request: BudgetUpdateRequest,
        apply: Bool
    ) -> [String] {
        var args = [
            "policy", "budget",
            request.provider,
            "--state-dir", stateDir,
            "--json",
        ]
        if request.clear {
            args.append("--clear")
        } else {
            if let v = request.maxRuns5h { args.append(contentsOf: ["--max-runs-5h", String(v)]) }
            if let v = request.maxRuns24h { args.append(contentsOf: ["--max-runs-24h", String(v)]) }
            if let v = request.maxTokens5h { args.append(contentsOf: ["--max-tokens-5h", String(v)]) }
            if let v = request.maxTokens24h { args.append(contentsOf: ["--max-tokens-24h", String(v)]) }
            if let v = trimmed(request.maxCostUsd24h) { args.append(contentsOf: ["--max-cost-usd-24h", v]) }
            if let v = trimmed(request.maxCostUsd7d) { args.append(contentsOf: ["--max-cost-usd-7d", v]) }
            if let v = trimmed(request.maxCostUsdMonth) { args.append(contentsOf: ["--max-cost-usd-month", v]) }
            if let v = trimmed(request.maxCostCny24h) { args.append(contentsOf: ["--max-cost-cny-24h", v]) }
            if let v = trimmed(request.maxCostCny7d) { args.append(contentsOf: ["--max-cost-cny-7d", v]) }
            if let v = trimmed(request.maxCostCnyMonth) { args.append(contentsOf: ["--max-cost-cny-month", v]) }
            if request.clearCost24h { args.append("--clear-cost-24h") }
            if request.clearCost7d { args.append("--clear-cost-7d") }
            if request.clearCostMonth { args.append("--clear-cost-month") }
            if let v = trimmed(request.timezone) { args.append(contentsOf: ["--timezone", v]) }
            if let v = trimmed(request.note) { args.append(contentsOf: ["--note", v]) }
        }
        if apply {
            if let revision = trimmed(request.expectedRevision) {
                args.append(contentsOf: ["--expected-revision", revision])
            }
            args.append("--apply")
        }
        return args
    }

    private static func trimmed(_ value: String?) -> String? {
        guard let v = value?.trimmingCharacters(in: .whitespacesAndNewlines), !v.isEmpty else {
            return nil
        }
        return v
    }

    public static func observationDecision(
        stateDir: String,
        observationId: String,
        confirm: Bool,
        apply: Bool
    ) -> [String] {
        var args = [
            "observations",
            confirm ? "confirm" : "dismiss",
            observationId,
            "--state-dir", stateDir,
            "--json",
        ]
        if apply {
            args.append("--apply")
        }
        return args
    }

    public static func subscriptionUse(
        stateDir: String,
        provider: String,
        tag: String,
        routeId: String? = nil
    ) throws -> [String] {
        guard let p = trimmed(provider), !p.contains("\0"),
              let t = trimmed(tag), !t.contains("\0") else {
            throw ControlClientError.invalidRequest("请选择有效的宿主与订阅标签")
        }
        var args = ["subscription", "use", p, t, "--state-dir", stateDir, "--json"]
        if let route = trimmed(routeId), !route.contains("\0") {
            args.append(contentsOf: ["--route-id", route])
        }
        return args
    }

    public static func subscriptionClaim(
        stateDir: String,
        provider: String,
        untaggedTag: String,
        targetTag: String
    ) throws -> [String] {
        guard let p = trimmed(provider), !p.contains("\0"),
              let src = trimmed(untaggedTag), !src.contains("\0"),
              let dst = trimmed(targetTag), !dst.contains("\0") else {
            throw ControlClientError.invalidRequest("请选择有效的待认领桶与目标订阅标签")
        }
        return ["subscription", "claim", p, src, dst, "--state-dir", stateDir, "--json"]
    }

    public static func channelBind(
        stateDir: String,
        provider: String,
        tag: String,
        expectedGeneration: Int? = nil,
        expectedCardShortId: String? = nil,
        expectedBindingGeneration: Int? = nil
    ) throws -> [String] {
        guard let p = trimmed(provider), !p.contains("\0"),
              let t = trimmed(tag), !t.contains("\0") else {
            throw ControlClientError.invalidRequest("请选择有效的宿主与 API 渠道")
        }
        var args = ["channel", "bind", p, t, "--state-dir", stateDir, "--json"]
        if let gen = expectedGeneration {
            args.append(contentsOf: ["--expected-generation", String(gen)])
        }
        if let shortId = trimmed(expectedCardShortId) {
            guard !shortId.contains("\0") else {
                throw ControlClientError.invalidRequest("CC Switch 卡片标识包含非法字符")
            }
            args.append(contentsOf: ["--expected-card-short-id", shortId])
        }
        if let generation = expectedBindingGeneration {
            args.append(contentsOf: ["--expected-binding-generation", String(generation)])
        }
        return args
    }

    public static func channelClaim(
        stateDir: String,
        provider: String,
        bucket: String,
        targetTag: String,
        multiplier: String? = nil,
        expectedGeneration: Int? = nil,
        apply: Bool
    ) throws -> [String] {
        guard let p = trimmed(provider), !p.contains("\0"),
              let src = trimmed(bucket), !src.contains("\0"),
              let dst = trimmed(targetTag), !dst.contains("\0") else {
            throw ControlClientError.invalidRequest("请选择有效的待认领桶与目标渠道")
        }
        var args = ["channel", "claim", p, src, dst, "--state-dir", stateDir, "--json"]
        if let mult = trimmed(multiplier), !mult.contains("\0") {
            args.append(contentsOf: ["--multiplier", mult])
        }
        if let gen = expectedGeneration {
            args.append(contentsOf: ["--expected-generation", String(gen)])
        }
        if apply {
            args.append("--apply")
        }
        return args
    }

    public static func policyChannelSet(
        stateDir: String,
        provider: String,
        tag: String,
        kind: String,
        pricingMode: String,
        multiplier: String?,
        displayName: String? = nil,
        setDefault: Bool = false,
        expectedRevision: String? = nil,
        apply: Bool
    ) throws -> [String] {
        guard let p = trimmed(provider), !p.contains("\0"),
              let t = trimmed(tag), !t.contains("\0") else {
            throw ControlClientError.invalidRequest("请填写有效的宿主和渠道标识")
        }
        var args = [
            "policy", "channel", "set", p, t,
            "--kind", kind,
            "--pricing-mode", pricingMode,
            "--state-dir", stateDir,
            "--json",
        ]
        if let mult = trimmed(multiplier) {
            args.append(contentsOf: ["--multiplier", mult])
        }
        if let name = trimmed(displayName) {
            args.append(contentsOf: ["--display-name", name])
        }
        if setDefault {
            args.append("--default")
        }
        if apply {
            if let rev = trimmed(expectedRevision) {
                args.append(contentsOf: ["--expected-revision", rev])
            }
            args.append("--apply")
        }
        return args
    }

    public static func policySubscriptionSet(
        stateDir: String,
        request: SubscriptionPolicyUpdateRequest,
        apply: Bool
    ) throws -> [String] {
        guard let p = trimmed(request.provider), !p.contains("\0"),
              let t = trimmed(request.tag), !t.contains("\0") else {
            throw ControlClientError.invalidRequest("请填写有效的宿主与订阅标识")
        }
        if request.clearDisplayName && trimmed(request.displayName) != nil {
            throw ControlClientError.invalidRequest("不能同时设置并清除显示名")
        }
        if request.clearMonthlyFee && trimmed(request.monthlyFee) != nil {
            throw ControlClientError.invalidRequest("不能同时设置并清除月费")
        }
        var args = [
            "policy", "subscription", "set", p, t,
            "--state-dir", stateDir,
            "--json",
        ]
        if let plan = trimmed(request.plan) {
            guard !plan.contains("\0") else {
                throw ControlClientError.invalidRequest("套餐名称包含非法字符")
            }
            args.append(contentsOf: ["--plan", plan])
        }
        if request.clearDisplayName {
            args.append("--clear-display-name")
        } else if let name = trimmed(request.displayName) {
            guard !name.contains("\0") else {
                throw ControlClientError.invalidRequest("显示名包含非法字符")
            }
            args.append(contentsOf: ["--display-name", name])
        }
        if request.clearMonthlyFee {
            args.append("--clear-monthly-fee")
        } else {
            if let fee = trimmed(request.monthlyFee) {
                guard let match = fee.wholeMatch(of: /([0-9]+)(?:\.([0-9]+))?/) else {
                    throw ControlClientError.invalidRequest("月费必须是正十进制数，例如 200 或 100")
                }
                let intDigits = match.1.drop(while: { $0 == "0" })
                let fracDigits = (match.2 ?? "").reversed().drop(while: { $0 == "0" })
                guard !(intDigits.isEmpty && fracDigits.isEmpty) else {
                    throw ControlClientError.invalidRequest("月费必须大于 0")
                }
                guard intDigits.count <= 18, fracDigits.count <= 12 else {
                    throw ControlClientError.invalidRequest("月费最多支持 18 位整数和 12 位小数")
                }
                args.append(contentsOf: ["--monthly-fee", fee])
            }
            if let cur = trimmed(request.currency)?.uppercased() {
                guard cur == "USD" || cur == "CNY" else {
                    throw ControlClientError.invalidRequest("月费币种仅支持 USD 或 CNY")
                }
                args.append(contentsOf: ["--currency", cur])
            }
        }
        if apply {
            if let rev = trimmed(request.expectedRevision) {
                args.append(contentsOf: ["--expected-revision", rev])
            }
            args.append("--apply")
        }
        return args
    }

    /// Formats a copyable shell command for display in the Inspector drawer.
    public static func displayCommand(binary: String, arguments: [String]) -> String {
        ([binary] + arguments).map { token in
            let safe = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_./:@%+=,-"
            if token.isEmpty || !token.utf8.allSatisfy({ safe.utf8.contains($0) }) {
                return "'\(token.replacingOccurrences(of: "'", with: "'\\''", options: .literal))'"
            }
            return token
        }.joined(separator: " ")
    }
}
