import AppKit
import Foundation
import Observation
import ServiceManagement
import ChanceryControlCore

@MainActor
@Observable
final class DashboardStore {
    enum Tab: String, CaseIterable, Identifiable {
        case overview = "总览"
        case overrides = "临时规则"
        case quota = "额度与预算"
        case tasks = "任务与委托"
        case capabilities = "能力与偏差"

        var id: String { rawValue }

        var accessibilityID: String { "chancery.sidebar.\(String(describing: self))" }

        var systemImage: String {
            switch self {
            case .overview: return "square.grid.2x2"
            case .overrides: return "timer"
            case .quota: return "gauge.with.dots.needle.67percent"
            case .tasks: return "point.3.connected.trianglepath.dotted"
            case .capabilities: return "checkmark.shield"
            }
        }

        var subtitle: String {
            switch self {
            case .overview: return "多宿主实时态势、额度与规则一屏掌握"
            case .overrides: return "临时禁用与并发封顶（带自动过期倒计时）"
            case .quota: return "多模型池订阅余量、耗尽预警与非订阅手工预算"
            case .tasks: return "查看执行进度、关闭已结束的会话并检索历史委托"
            case .capabilities: return "机器可读能力档位、硬禁令与体感偏差审核"
            }
        }
    }

    enum ConnectionState: Equatable {
        case demo
        case connecting
        case liveFull(cliVersion: String?)
        case liveLegacy(cliVersion: String?)
        case error(ConnectionDiagnostic)

        var isLiveConnected: Bool {
            switch self {
            case .liveFull, .liveLegacy: return true
            default: return false
            }
        }

        var isLegacyMode: Bool {
            if case .liveLegacy = self { return true }
            return false
        }

        var isError: Bool {
            if case .error = self { return true }
            return false
        }

        var cliVersion: String? {
            switch self {
            case .liveFull(let v), .liveLegacy(let v): return v
            default: return nil
            }
        }
    }

    enum AttentionSeverity: Int, Comparable {
        case critical = 0
        case warning = 1
        case info = 2

        static func < (lhs: AttentionSeverity, rhs: AttentionSeverity) -> Bool {
            lhs.rawValue < rhs.rawValue
        }
    }

    enum AttentionAction {
        case switchTab(Tab)
        case inspect(InspectorSelection)
        case refreshQuota(providers: [String])
        case openSettings
    }

    struct AttentionItem: Identifiable {
        let id: String
        let severity: AttentionSeverity
        let title: String
        let detail: String
        let badge: String
        let systemImage: String
        let actionTitle: String
        let action: AttentionAction
        var quotaLabel: String?

        var actionLabel: String { quotaLabel ?? "\(actionTitle) \(title) \(shortID(id))" }

        static func quotaAction(provider: String, group: String, window: QuotaWindow) -> String {
            let host = ChanceryTheme.providerDisplayName(provider)
            let suffix = group == "default" || group.lowercased() == provider.lowercased() ? "" : " \(group)"
            let period = window.friendlySlotLabel
                .replacing(/([0-9]+)d/, with: { "\($0.output.1) 天" })
                .replacing(/([0-9]+)h/, with: { "\($0.output.1) 小时" })
            return "查看 \(host)\(suffix) \(period)配额"
        }
    }

    enum InspectorSelection: Equatable {
        case task(String, isDemo: Bool)
        case delegation(String, isDemo: Bool)
        case rule(String, isDemo: Bool)
        case quota(String, isDemo: Bool)
        case capabilityTier(String, isDemo: Bool)
        case hardBan(String, isDemo: Bool)

        var tab: Tab {
            switch self {
            case .task, .delegation: .tasks
            case .rule: .overrides
            case .quota: .quota
            case .capabilityTier, .hardBan: .capabilities
            }
        }
    }

    enum ActiveSheet: Identifiable, Equatable {
        case settings
        case newOverride(OverrideAddRequest?)
        case budget(String)
        case channelAction(String)
        case subscriptionOverlay(provider: String, tag: String)
        case commandPalette
        case confirmation(Confirmation)

        var id: String {
            switch self {
            case .settings: "settings"
            case .newOverride: "newOverride"
            case .budget: "budget"
            case .channelAction: "channelAction"
            case .subscriptionOverlay(let provider, let tag): "subscriptionOverlay-\(provider)-\(tag)"
            case .commandPalette: "commandPalette"
            case .confirmation(let action): "confirmation-\(action.id)"
            }
        }
    }

    enum Confirmation: Identifiable, Equatable {
        case revoke(String, TemporaryRule, UInt64)
        case observation(String, Bool, String, UInt64)

        var id: String {
            switch self {
            case .revoke(let id, _, _), .observation(let id, _, _, _): id
            }
        }
    }

    struct ConnectionSettings: Equatable {
        var binaryPath: String
        var stateDir: String
        var manualRouteId: String
        var demoMode: Bool

        // One preference value prevents a reader from seeing a new binary with the old root.
        var preferences: [String: Any] {
            [DefaultsKey.binaryPath: binaryPath, DefaultsKey.stateDir: stateDir,
             DefaultsKey.manualRouteId: manualRouteId, DefaultsKey.demoMode: demoMode]
        }
    }

    private enum DefaultsKey {
        static let connection = "chancery.menubar.connection"
        static let binaryPath = "chancery.menubar.binaryPath"
        static let stateDir = "chancery.menubar.stateDir"
        static let demoMode = "chancery.menubar.demoMode"
        static let manualRouteId = "chancery.menubar.manualRouteId"
        static let displayCurrency = "chancery.menubar.displayCurrency"
    }

    private var userDisplayCurrencyOverride: DisplayCurrency?

    /// Local display currency preference (CNY default; toggles locally without CLI/provider I/O).
    var displayCurrency: DisplayCurrency {
        get {
            userDisplayCurrencyOverride
                ?? DisplayCurrency.parse(snapshot?.pricing?.displayCurrency)
                ?? .cny
        }
        set {
            setDisplayCurrency(newValue)
        }
    }

    func setDisplayCurrency(_ currency: DisplayCurrency) {
        userDisplayCurrencyOverride = currency
        defaults?.set(currency.rawValue, forKey: DefaultsKey.displayCurrency)
    }

    var activeFXRate: String? {
        if let rate = snapshot?.pricing?.fx?.usdToCny, MoneyFormatter.validFXRate(rate) != nil {
            return rate
        }
        guard let recent = snapshot?.recentUsage else { return nil }
        for provider in ExecutionProviders.sorted(Set(recent.keys)) {
            if let usage = recent[provider] {
                for status in [usage.costBudget, usage.usageCost].compactMap({ $0 }) {
                    for win in status.windows ?? [] {
                        if let rate = win.fxRate, MoneyFormatter.validFXRate(rate) != nil {
                            return rate
                        }
                    }
                }
            }
        }
        return nil
    }

    var hasNativeCnyBudget: Bool {
        guard let snap = snapshot else { return false }
        if snap.policy.effectiveBudgets.values.contains(where: { $0.hasCnyCostLimit }) {
            return true
        }
        return snap.recentUsage.values.contains { usage in
            usage.costBudget?.windows?.contains(where: { $0.isNativeCNY }) == true
        }
    }

    var effectiveDisplayCurrency: DisplayCurrency {
        if activeFXRate == nil {
            if displayCurrency == .cny && !hasNativeCnyBudget {
                return .usd
            }
            if displayCurrency == .usd && hasNativeCnyBudget {
                return .cny
            }
        }
        return displayCurrency
    }

    var supportsNativeCnyBudget: Bool {
        if demoMode { return true }
        return snapshot?.controlCapabilities?.cnyNativeBudget == true
    }

    var pendingChannelClaimPreview: ChannelClaimResult?
    var channelActionError: String?

    var pendingSubscriptionPreview: PolicyPreviewResult?
    var pendingSubscriptionRequest: SubscriptionPolicyUpdateRequest?
    var subscriptionOverlayError: String?

    var currencyDegradedToUSD: Bool {
        displayCurrency == .cny && effectiveDisplayCurrency == .usd
    }

    var fxProvenanceText: String? {
        if currencyDegradedToUSD {
            return "旧版服务端未提供汇率，暂按美元显示"
        }
        guard let pricing = snapshot?.pricing else { return nil }
        var parts: [String] = []
        if let fx = pricing.fx, MoneyFormatter.validFXRate(fx.usdToCny) != nil {
            let dateSuffix = fx.asOf.map { "（\($0)）" } ?? ""
            parts.append("汇率 1 USD = \(fx.usdToCny) CNY\(dateSuffix)")
        }
        if let mult = pricing.multiplier, let val = MoneyFormatter.decimal(mult), val != 1 {
            parts.append("默认倍率 \(mult)×")
        }
        return parts.isEmpty ? nil : parts.joined(separator: " · ")
    }

    struct MenuBarDisplayState: Equatable, Sendable {
        let fallbackSymbol: String
        let overlaySymbol: String?
        let badgeText: String?
        let accessibilityLabel: String
    }

    static let defaultDelegationLimit = 50

    @ObservationIgnored
    var onMenuBarStateChanged: ((MenuBarDisplayState) -> Void)?

    private var _actionableQuotaAlerts: [QuotaAlert] = []
    private(set) var pauseAlerts: [QuotaAlert] = []
    private(set) var warnAlerts: [QuotaAlert] = []
    private(set) var quarantinedBuckets: [QuarantinedBucketEntry] = []
    private(set) var attentionItems: [AttentionItem] = []
    private(set) var nonPauseAttentionItems: [AttentionItem] = []
    private var _tabBadges: [Tab: Int] = [:]
    private(set) var menuBarDisplayState = MenuBarDisplayState(
        fallbackSymbol: "scope",
        overlaySymbol: nil,
        badgeText: nil,
        accessibilityLabel: "\(DashboardWindowView.windowTitle)，正在连接"
    )

    var hasSubscriptionConflicts: Bool {
        !(snapshot?.resources?.conflicts.isEmpty ?? true)
    }

    struct QuarantinedBucketEntry: Identifiable {
        let provider: String
        let bucket: UntaggedBucketItem
        let candidateTags: [String]
        let candidateLabels: [String: String]
        var id: String { "\(provider):\(bucket.bucket)" }

        func label(for tag: String) -> String {
            candidateLabels[tag] ?? tag
        }
    }

    var selectedTab: Tab = .overview {
        didSet {
            if selectedTab != oldValue, let selection = inspectorSelection, selection.tab != selectedTab {
                closeInspector()
            }
        }
    }
    private(set) var connectionSettings: ConnectionSettings
    var binaryPath: String { connectionSettings.binaryPath }
    var stateDir: String { connectionSettings.stateDir }
    var manualRouteId: String { connectionSettings.manualRouteId }
    var demoMode: Bool { connectionSettings.demoMode }

    var detectedRouteProfile: ControlRouteProfile?
    var connectionState: ConnectionState = .connecting {
        didSet {
            if connectionState != oldValue {
                rebuildDerivedState()
            }
        }
    }
    var snapshot: ControlSnapshot? {
        didSet {
            rebuildDerivedState()
            scheduleNextOverrideWakeup()
        }
    }
    var snapshotIsDemo: Bool = false
    var overrideHistory: [TemporaryRule] = []
    var showOverrideHistory: Bool = false
    var now: Date = Date() {
        didSet {
            rebuildDerivedState()
        }
    }
    var lastUpdatedAt: Date?
    var fullDelegationsLoaded: Bool = false
    var isLoadingAllDelegations: Bool = false
    private(set) var isPopoverVisible: Bool = false
    private(set) var isDashboardVisible: Bool = false
    var isUIVisible: Bool { isPopoverVisible || isDashboardVisible }
    private let defaults: UserDefaults?
    private let runner: (any CLIProcessRunner)?
    private let automaticDiscovery: Bool
    private(set) var contextEpoch: UInt64 = 0
    private var fetchSeq: UInt64 = 0
    private var lastAppliedSeq: UInt64 = 0
    private var historySeq: UInt64 = 0
    private var overrideSeq: UInt64 = 0
    private var budgetSeq: UInt64 = 0
    private var subscriptionOverlaySeq: UInt64 = 0
    private var pollCount = 0
    private var probeCount = 0
    var isLoading: Bool { pollCount > 0 }
    var isRefreshingQuota: Bool { probeCount > 0 }
    private(set) var isWriting = false
    private(set) var closingTaskIDs: Set<String> = []
    var closeError: String?
    var confirmation: Confirmation? {
        guard case .confirmation(let action) = activeSheet else { return nil }
        return action
    }
    var paletteRevokeID: String?
    var legacyProbeDates: [String: Date] = [:]
    var previewError: String?
    var refreshingProvider: String?
    var activeDiagnostic: ConnectionDiagnostic?
    private var noticeRuleID: String?
    var statusNotice: String? {
        didSet { noticeRuleID = nil }
    }

    var inspectorSelection: InspectorSelection?
    var isInspectorPresented: Bool = false
    var activeSheet: ActiveSheet?
    private(set) var pendingSheetAfterDismiss: ActiveSheet?

    var pendingOverridePreview: OverrideMutationResult?
    var pendingOverrideRequest: OverrideAddRequest?

    var pendingBudgetPreview: PolicyPreviewResult?
    var pendingBudgetRequest: BudgetUpdateRequest?

    var launchAtLoginEnabled: Bool = false
    var launchAtLoginSupported: Bool {
        Bundle.main.bundlePath.hasSuffix(".app")
    }

    private var uiClockTask: Task<Void, Never>?
    private var overrideWakeupTask: Task<Void, Never>?
    private var pollTask: Task<Void, Never>?
    private var stateRootWatcher: StateRootWatcher?
    private var ccSwitchWatcher: CCSwitchWatcher?
    private var lastFetchedStamp: StateRootWatcher.StateStamp?
    private var terminateObserver: NSObjectProtocol?
    private var pendingExternalRefresh = false
    private var autoQuotaRefreshTokens: [String: String] = [:]
    private var autoStaleQuotaAttemptDates: [String: Date] = [:]
    private var lastAutoStaleQuotaCardIDs: [String: String] = [:]

    init(
        configuration: ControlClientConfiguration? = nil,
        explicitBinary: String? = nil,
        explicitStateDir: String? = nil,
        explicitDemoMode: Bool? = nil,
        defaults: UserDefaults? = .standard,
        runner: (any CLIProcessRunner)? = nil,
        startAutomatically: Bool = true
    ) {
        self.defaults = defaults
        self.runner = runner
        automaticDiscovery = startAutomatically
        if let savedCurrency = defaults?.string(forKey: DefaultsKey.displayCurrency) {
            userDisplayCurrencyOverride = DisplayCurrency.parse(savedCurrency)
        }
        let fallback = configuration ?? ControlClientConfiguration.defaultLocal()
        // Older versions persisted these fields separately. Read them until the first explicit apply.
        let saved = defaults?.object(forKey: DefaultsKey.connection) as? [String: Any]
        func preference<T>(_ key: String) -> T? {
            (saved?[key] ?? defaults?.object(forKey: key)) as? T
        }
        func path(_ raw: String?, fallback: String) -> String {
            let normalized = ControlClientConfiguration.normalizeUserPath(raw ?? "")
            return normalized.isEmpty ? fallback : normalized
        }
        connectionSettings = ConnectionSettings(
            binaryPath: path(explicitBinary ?? preference(DefaultsKey.binaryPath), fallback: fallback.binaryPath),
            stateDir: path(explicitStateDir ?? preference(DefaultsKey.stateDir), fallback: fallback.stateDir),
            manualRouteId: preference(DefaultsKey.manualRouteId) ?? "",
            demoMode: explicitDemoMode ?? preference(DefaultsKey.demoMode) ?? false
        )

        if startAutomatically { detectedRouteProfile = RouteDiscovery.discoverRouteProfile(stateDir: stateDir) }

        if self.demoMode {
            self.snapshot = SampleSnapshot.make(now: Date())
            self.snapshotIsDemo = true
            self.overrideHistory = SampleSnapshot.makeHistory(now: now)
            self.connectionState = .demo
            self.lastUpdatedAt = Date()
        } else {
            self.connectionState = .connecting
        }
        rebuildDerivedState()
        if startAutomatically {
            syncLaunchAtLoginStatus()
            startTimers()
        }
    }

    var effectiveRouteArgs: [String] {
        if let route = effectiveRouteId, route != detectedRouteProfile?.routeId {
            return ["--route-id", route]
        }
        return detectedRouteProfile?.controlArgs ?? []
    }

    var effectiveRouteId: String? {
        let custom = manualRouteId.trimmingCharacters(in: .whitespacesAndNewlines)
        if !custom.isEmpty { return custom }
        return detectedRouteProfile?.routeId
    }

    var client: ChanceryControlClient {
        ChanceryControlClient(
            config: ControlClientConfiguration(
                binaryPath: binaryPath,
                stateDir: stateDir,
                routeArgs: effectiveRouteArgs,
                extraPath: effectiveRouteId == detectedRouteProfile?.routeId ? detectedRouteProfile?.extraPath : nil
            ),
            runner: runner
        )
    }

    func inspect(_ selection: InspectorSelection) {
        inspectorSelection = selection
        isInspectorPresented = true
    }

    func closeInspector() {
        isInspectorPresented = false
        inspectorSelection = nil
    }

    private func computeActionableQuotaAlerts(for snap: ControlSnapshot) -> [QuotaAlert] {
        var combined: [QuotaAlert] = []
        if let lead = snap.leadQuotaAlert, lead.isActionable {
            combined.append(lead)
        }
        if let poolAlerts = snap.quotaAlerts {
            combined.append(contentsOf: poolAlerts.filter(\.isActionable))
        }
        var bestByKey: [String: QuotaAlert] = [:]
        var orderedKeys: [String] = []
        for alert in combined {
            let key = alert.dedupKey
            if let existing = bestByKey[key] {
                if alert.isPause && !existing.isPause {
                    bestByKey[key] = alert
                }
            } else {
                bestByKey[key] = alert
                orderedKeys.append(key)
            }
        }
        return orderedKeys.compactMap { bestByKey[$0] }
    }

    private func computeQuarantinedBuckets(for snap: ControlSnapshot) -> [QuarantinedBucketEntry] {
        guard let map = snap.subscriptionTags else { return [] }
        var items: [QuarantinedBucketEntry] = []
        for provider in ExecutionProviders.sorted(Set(map.keys)) {
            guard let info = map[provider], !info.untaggedBuckets.isEmpty else { continue }
            let declared = info.tags.filter(\.declared)
            let source = declared.isEmpty ? info.tags : declared
            let candidates = source.map(\.tag)
            let labels = Dictionary(uniqueKeysWithValues: source.map { ($0.tag, $0.effectiveDisplayName) })
            for bucket in info.untaggedBuckets {
                items.append(QuarantinedBucketEntry(
                    provider: provider,
                    bucket: bucket,
                    candidateTags: candidates,
                    candidateLabels: labels
                ))
            }
        }
        return items
    }

    /// Recomputes cached attention items, alerts, tab badges, and menu-bar status once per snapshot
    /// or coarse clock tick instead of recomputing across every SwiftUI body read.
    private func rebuildDerivedState() {
        guard let snap = snapshot else {
            _actionableQuotaAlerts = []
            pauseAlerts = []
            warnAlerts = []
            quarantinedBuckets = []
            attentionItems = []
            nonPauseAttentionItems = []
            _tabBadges = [:]
            updateMenuBarDisplayState(snapshot: nil, pause: [], attention: [])
            return
        }

        let actionable = computeActionableQuotaAlerts(for: snap)
        let pauses = actionable.filter(\.isPause)
        let warns = actionable.filter(\.isWarn)
        let quarantined = computeQuarantinedBuckets(for: snap)
        let attention = computeAttentionItems(for: snap, actionableQuotaAlerts: actionable, quarantined: quarantined)
        let pauseIDs = Set(pauses.map(\.attentionID))
        let nonPause = attention.filter { !pauseIDs.contains($0.id) }

        _actionableQuotaAlerts = actionable
        pauseAlerts = pauses
        warnAlerts = warns
        quarantinedBuckets = quarantined
        attentionItems = attention
        nonPauseAttentionItems = nonPause

        let bindingIssues = (snap.providerBindings ?? [:]).values.filter {
            $0.hasBindingConflict || $0.needsMultiplierConfirmation
        }.count
        _tabBadges = [
            .overview: attention.count,
            .overrides: snap.activeOverrides.count,
            .quota: (snap.refreshErrors?.count ?? 0) + pauses.count + quarantined.count + bindingIssues,
            .tasks: snap.runningCount + snap.attentionDelegations.count,
            .capabilities: snap.pendingObservationsCount,
        ]
        updateMenuBarDisplayState(snapshot: snap, pause: pauses, attention: attention)
    }

    private func updateMenuBarDisplayState(
        snapshot snap: ControlSnapshot?,
        pause pauses: [QuotaAlert],
        attention: [AttentionItem]
    ) {
        let fallbackSymbol: String
        if connectionState.isError {
            fallbackSymbol = "exclamationmark.triangle"
        } else if let snap {
            if snap.effectiveHealthStatus == "unreliable" {
                fallbackSymbol = "exclamationmark.octagon.fill"
            } else if snap.waitingForApproval > 0 {
                fallbackSymbol = "hand.raised.fill"
            } else if !snap.activeOverrides.isEmpty {
                fallbackSymbol = "shield.lefthalf.filled"
            } else {
                fallbackSymbol = "scope"
            }
        } else {
            fallbackSymbol = "scope"
        }

        let overlaySymbol: String?
        if connectionState.isError {
            overlaySymbol = "exclamationmark.triangle.fill"
        } else if let snap {
            if snap.effectiveHealthStatus == "unreliable" {
                overlaySymbol = "exclamationmark.octagon.fill"
            } else if snap.waitingForApproval > 0 {
                overlaySymbol = "hand.raised.fill"
            } else if !pauses.isEmpty {
                overlaySymbol = "pause.circle.fill"
            } else {
                overlaySymbol = nil
            }
        } else {
            overlaySymbol = nil
        }

        let badgeText: String?
        if connectionState.isError {
            badgeText = "!"
        } else if let snap {
            if snap.effectiveHealthStatus == "unreliable" {
                badgeText = "停"
            } else if snap.waitingForApproval > 0 {
                badgeText = "批\(snap.waitingForApproval)"
            } else if !pauses.isEmpty {
                badgeText = "限"
            } else if snap.runningCount > 0 {
                badgeText = "\(snap.runningCount)"
            } else if !snap.activeOverrides.isEmpty {
                badgeText = "规\(snap.activeOverrides.count)"
            } else {
                badgeText = nil
            }
        } else {
            badgeText = nil
        }

        let name = DashboardWindowView.windowTitle
        let accessibilityLabel: String
        if connectionState.isError {
            accessibilityLabel = "\(name)，连接异常"
        } else if let snap {
            var labels = [name]
            if !attention.isEmpty { labels.append("\(attention.count) 项待关注") }
            if snap.waitingForApproval > 0 { labels.append("\(snap.waitingForApproval) 项待审批") }
            if snap.runningCount > 0 { labels.append("\(snap.runningCount) 项执行中") }
            if !snap.activeOverrides.isEmpty { labels.append("\(snap.activeOverrides.count) 条临时规则") }
            if labels.count == 1 { labels.append("运行正常") }
            accessibilityLabel = labels.joined(separator: "，")
        } else {
            accessibilityLabel = "\(name)，正在连接"
        }

        let next = MenuBarDisplayState(
            fallbackSymbol: fallbackSymbol,
            overlaySymbol: overlaySymbol,
            badgeText: badgeText,
            accessibilityLabel: accessibilityLabel
        )
        if next != menuBarDisplayState {
            menuBarDisplayState = next
            onMenuBarStateChanged?(next)
        }
    }

    /// Unified Attention Inbox (Conductor / Linear pattern): ranks urgent items across
    /// halt protection, pending approvals, user-intervened delegations, quota warnings,
    /// pending model observations, and soon-expiring overrides.
    private func computeAttentionItems(
        for snap: ControlSnapshot,
        actionableQuotaAlerts: [QuotaAlert],
        quarantined: [QuarantinedBucketEntry]
    ) -> [AttentionItem] {
        var items: [AttentionItem] = []

        if snap.effectiveHealthStatus == "unreliable" || snap.haltSnapshot != nil {
            let frozen = snap.haltSnapshot?.sendUnknownFrozen.count ?? 0
            let inflight = snap.haltSnapshot?.confirmedInFlight.count ?? 0
            items.append(AttentionItem(
                id: "halt-gate",
                severity: .critical,
                title: "控制面已进入停机保护（ADR-0007）",
                detail: "未知冻结 \(frozen) 条 · 在途保护 \(inflight) 条，排障前禁止新派发。",
                badge: "停机保护",
                systemImage: "exclamationmark.octagon.fill",
                actionTitle: "查看断点",
                action: .switchTab(.tasks)
            ))
        }

        if snap.waitingForApproval > 0 {
            let waitingTasks = snap.tasks.filter { $0.attention == "waiting_for_approval" }
            let action: AttentionAction = waitingTasks.first.map { .inspect(.task($0.taskId, isDemo: snapshotIsDemo)) } ?? .switchTab(.tasks)
            items.append(AttentionItem(
                id: "waiting-approval",
                severity: .critical,
                title: "有 \(snap.waitingForApproval) 个任务等待审批确认",
                detail: waitingTasks.first.map { "\(ChanceryTheme.providerDisplayName($0.provider)) · \($0.label ?? shortID($0.taskId))" } ?? "请前往任务与委托查看并答复。",
                badge: "待审批",
                systemImage: "hand.raised.fill",
                actionTitle: "立即查看",
                action: action
            ))
        }

        for del in snap.attentionDelegations.prefix(3) {
            items.append(AttentionItem(
                id: "del-\(del.delegationId)",
                severity: del.state == "halted" ? .critical : .warning,
                title: "\(ChanceryTheme.providerDisplayName(del.provider)) 委托\(del.statusLabel)",
                detail: "\(del.model.map(ModelDisplay.label) ?? ChanceryTheme.providerDisplayName(del.provider)) · 交付给 \(del.deliverTo)",
                badge: del.statusLabel,
                systemImage: del.state == "halted" ? "pause.circle.fill" : "person.fill.badge.plus",
                actionTitle: "查看详情",
                action: .inspect(.delegation(del.delegationId, isDemo: snapshotIsDemo))
            ))
        }

        var coveredQuotaAlertKeys: Set<String> = []
        var coveredQuotaProviders: Set<String> = []
        for alert in actionableQuotaAlerts {
            let group = alert.quotaGroup ?? "default"
            let win = alert.window ?? "none"
            coveredQuotaAlertKeys.insert("\(alert.provider):\(group):\(win)")
            if win == "account" {
                coveredQuotaProviders.insert(alert.provider)
            }
            let host = ChanceryTheme.providerDisplayName(alert.provider)
            let groupSuffix = alert.window == "account" ? ""
                : (alert.nonDefaultQuotaGroup.map { " · \(ModelDisplay.label($0))" } ?? "")
            let leftText = alert.left.map { String(format: "剩余 %.1f%%", $0) } ?? (alert.friendlyReasonLabel ?? "余量受限")
            items.append(AttentionItem(
                id: alert.attentionID,
                severity: alert.isPause ? .critical : .warning,
                title: "\(host)\(groupSuffix)（\(alert.friendlyWindowLabel)）\(alert.friendlyLevelLabel)",
                detail: "\(leftText) · \(alert.friendlyActionLabel)",
                badge: alert.isPause ? "需暂停" : "低额度",
                systemImage: alert.isPause ? "pause.circle.fill" : "exclamationmark.triangle.fill",
                actionTitle: "看配额",
                action: .inspect(.quota(alert.provider, isDemo: snapshotIsDemo)),
                quotaLabel: "查看 \(host)\(groupSuffix) 额度告警"
            ))
        }

        if let bindings = snap.providerBindings {
            for provider in ExecutionProviders.sorted(Set(bindings.keys)) {
                guard let binding = bindings[provider] else { continue }
                let host = ChanceryTheme.providerDisplayName(provider)
                if binding.hasBindingConflict {
                    items.append(AttentionItem(
                        id: "binding-conflict-\(provider)",
                        severity: .critical,
                        title: "\(host) 账号或渠道绑定冲突",
                        detail: binding.friendlyConflictLabel ?? "当前绑定状态存在冲突，已暂停自动派发。",
                        badge: "绑定冲突",
                        systemImage: "exclamationmark.octagon.fill",
                        actionTitle: "去核对",
                        action: .switchTab(.quota)
                    ))
                } else if binding.needsMultiplierConfirmation {
                    let cardName = binding.effectiveDisplayName.map { "（\($0)）" } ?? ""
                    items.append(AttentionItem(
                        id: "multiplier-gate-\(provider)",
                        severity: .warning,
                        title: "\(host)\(cardName) 已切至 API 按量，待确认倍率",
                        detail: "确认实付倍率前已拦截自动派发，请前往「额度与预算」一键确认。",
                        badge: "待确认倍率",
                        systemImage: "percent",
                        actionTitle: "确认倍率",
                        action: .switchTab(.quota)
                    ))
                }
            }
        }

        if let conflicts = snap.resources?.conflicts, !conflicts.isEmpty {
            for conflict in conflicts.prefix(2) {
                let host = ChanceryTheme.providerDisplayName(conflict.provider)
                items.append(AttentionItem(
                    id: "sub-conflict-\(conflict.id)",
                    severity: .warning,
                    title: "\(host) 订阅绑定冲突",
                    detail: "涉及 \(conflict.subscriptionIds.joined(separator: "、"))（\(conflict.friendlyReasonLabel)），请核对 policy.toml。",
                    badge: "订阅冲突",
                    systemImage: "exclamationmark.triangle.fill",
                    actionTitle: "去核对",
                    action: .switchTab(.quota)
                ))
            }
        }

        if !quarantined.isEmpty {
            let first = quarantined[0]
            let host = ChanceryTheme.providerDisplayName(first.provider)
            items.append(AttentionItem(
                id: "sub-quarantine-\(first.id)",
                severity: .warning,
                title: "\(host) 有 \(quarantined.count) 组未归属订阅观测待认领",
                detail: "已自动隔离，防止与现有订阅数据混淆；前往「额度与预算」一键归属。",
                badge: "待认领",
                systemImage: "tray.and.arrow.down.fill",
                actionTitle: "去认领",
                action: .switchTab(.quota)
            ))
        }

        for provider in snap.nativeQuota.keys.sorted() {
            guard let quota = snap.nativeQuota[provider] else { continue }
            var addedWindowAlert = false
            for group in quota.orderedGroups(now: now) {
                let groupSuffix = group.group == "default" ? "" : " · \(ModelDisplay.label(group.group))"
                for win in group.orderedWindows(now: now) where win.severity(now: now) != .normal {
                    let normWin: String = {
                        if provider == "codex", let mins = win.durationMinutes {
                            if mins == 300 { return "5h" }
                            if mins == 10080 { return "7d" }
                        }
                        return win.slot
                    }()
                    if coveredQuotaProviders.contains(provider)
                        || coveredQuotaAlertKeys.contains("\(provider):\(group.group):\(normWin)") {
                        addedWindowAlert = true
                        continue
                    }
                    addedWindowAlert = true
                    let stale = quota.freshness == "stale" ? "数据较旧 · " : ""
                    let balance = win.remainingPercent.map { String(format: "剩余 %.1f%%", $0) } ?? "余量未知"
                    let reset = CountdownFormatter.formatResetCountdown(for: win, now: now) ?? "重置时间未知"
                    items.append(AttentionItem(
                        id: "quota-\(provider)-\(group.group)-\(win.slot)",
                        severity: win.severity(now: now) == .critical ? .critical : .warning,
                        title: "\(ChanceryTheme.providerDisplayName(provider))\(groupSuffix)（\(win.friendlySlotLabel)）\(win.paceLabel(now: now))",
                        detail: "\(stale)\(balance) · \(reset)",
                        badge: win.paceLabel(now: now),
                        systemImage: "flame.fill",
                        actionTitle: "看配额",
                        action: .inspect(.quota(provider, isDemo: snapshotIsDemo)),
                        quotaLabel: AttentionItem.quotaAction(provider: provider, group: group.group, window: win)
                    ))
                }
            }
            if !addedWindowAlert && !coveredQuotaProviders.contains(provider)
                && (quota.ordinaryUsageAllowed == false || quota.spendControlReached == true) {
                items.append(AttentionItem(
                    id: "quota-block-\(provider)",
                    severity: .critical,
                    title: "\(ChanceryTheme.providerDisplayName(provider)) 额度受限",
                    detail: quota.spendControlReached == true ? "已触发原生消费上限" : "常规用量已被原生平台限制",
                    badge: "受限",
                    systemImage: "hand.raised.fill",
                    actionTitle: "看配额",
                    action: .inspect(.quota(provider, isDemo: snapshotIsDemo)),
                    quotaLabel: "查看 \(ChanceryTheme.providerDisplayName(provider)) 受限配额"
                ))
            }
        }

        if snap.pendingObservationsCount > 0 {
            items.append(AttentionItem(
                id: "pending-observations",
                severity: .info,
                title: "有 \(snap.pendingObservationsCount) 条模型体感偏差待审核",
                detail: snap.observationsPending?.items.first.map { ModelDisplay.label($0.modelSpec) } ?? "来自 chancery-review 复盘收集",
                badge: "待审核",
                systemImage: "text.badge.checkmark",
                actionTitle: "去审核",
                action: .switchTab(.capabilities)
            ))
        }

        for rule in snap.activeOverrides {
            let rem = CountdownFormatter.remainingSeconds(for: rule, now: now)
            if rem > 0 && rem <= 900 {
                items.append(AttentionItem(
                    id: "rule-expiring-\(rule.id)",
                    severity: .info,
                    title: "临时规则即将过期：\(rule.scopeSummary)",
                    detail: "剩余 \(CountdownFormatter.formatCompact(seconds: rem))，到期后自动恢复默认策略。",
                    badge: "即将到期",
                    systemImage: "timer",
                    actionTitle: "查看规则",
                    action: .inspect(.rule(rule.id, isDemo: snapshotIsDemo))
                ))
            }
        }

        return items.sorted { $0.severity < $1.severity }
    }

    func performAttentionAction(_ action: AttentionAction) {
        switch action {
        case .switchTab(let tab):
            selectedTab = tab
        case .inspect(let sel):
            inspect(sel)
        case .refreshQuota(let providers):
            Task { await refreshQuota(providers: providers) }
        case .openSettings:
            presentSettings()
        }
    }

    var menuBarFallbackSymbol: String { menuBarDisplayState.fallbackSymbol }

    var menuBarSymbol: String { menuBarDisplayState.fallbackSymbol }

    /// Compact secondary glyph beside the permanent Astrolabe template icon for urgent states.
    var menuBarStatusOverlaySymbol: String? { menuBarDisplayState.overlaySymbol }

    var menuBarLabel: String { menuBarDisplayState.accessibilityLabel }

    var menuBarBadgeText: String? { menuBarDisplayState.badgeText }

    func badgeCount(for tab: Tab) -> Int {
        _tabBadges[tab] ?? 0
    }

    private func advanceEpoch() {
        contextEpoch += 1
        closingTaskIDs.removeAll()
        closeError = nil
        pollCount = 0
        probeCount = 0
        refreshingProvider = nil
        paletteRevokeID = nil
        clearPendingOverride()
        clearPendingBudget()
        clearPendingSubscriptionOverlay()
        activeDiagnostic = nil
        statusNotice = nil
        pendingExternalRefresh = false
        autoQuotaRefreshTokens.removeAll()
        fullDelegationsLoaded = false
        isLoadingAllDelegations = false
        lastFetchedStamp = nil
    }

    private func resetContext() {
        advanceEpoch()
        autoStaleQuotaAttemptDates.removeAll()
        lastAutoStaleQuotaCardIDs.removeAll()
        closeInspector()
        if activeSheet != .settings { activeSheet = nil }
        pendingSheetAfterDismiss = nil
        legacyProbeDates.removeAll()
        if !demoMode {
            snapshot = nil
            snapshotIsDemo = false
            overrideHistory.removeAll()
            connectionState = .connecting
            lastUpdatedAt = nil
        }
    }

    // Apply all fields on the main actor before the first suspension. Invalidate old work only once.
    func applyConnectionSettings(binaryPath: String, stateDir: String, manualRouteId: String, demoMode: Bool) async {
        let binary = ControlClientConfiguration.normalizeUserPath(binaryPath)
        let root = ControlClientConfiguration.normalizeUserPath(stateDir)
        guard demoMode || (!binary.isEmpty && !root.isEmpty) else { return }
        // Keep the previous paths available for switching back from demo mode.
        let binaryPath = binary.isEmpty ? self.binaryPath : binary
        let stateDir = root.isEmpty ? self.stateDir : root
        let profile = automaticDiscovery ? RouteDiscovery.discoverRouteProfile(stateDir: stateDir)
            : (stateDir == self.stateDir ? detectedRouteProfile : nil)
        let settings = ConnectionSettings(binaryPath: binaryPath, stateDir: stateDir,
                                          manualRouteId: manualRouteId, demoMode: demoMode)
        if connectionSettings != settings || profile != detectedRouteProfile {
            connectionSettings = settings
            detectedRouteProfile = profile
            stateRootWatcher?.updateStateDir(settings.stateDir)
            resetContext()
        }
        defaults?.set(settings.preferences, forKey: DefaultsKey.connection)
        await refreshSnapshot(manual: true)
        if activeSheet == .settings { activeSheet = nil }
    }

    private func setDemoMode(_ enabled: Bool) {
        connectionSettings.demoMode = enabled
        // A mode shortcut must not persist command-line path overrides.
        var saved = defaults?.object(forKey: DefaultsKey.connection) as? [String: Any] ?? [:]
        saved[DefaultsKey.demoMode] = enabled
        defaults?.set(saved, forKey: DefaultsKey.connection)
        resetContext()
    }

    func switchToLiveMode() {
        guard activeSheet == nil || activeSheet == .commandPalette || confirmation != nil else { return }
        setDemoMode(false)
        Task { await refreshSnapshot() }
    }

    func switchToDemoMode() {
        guard activeSheet == nil || activeSheet == .commandPalette || confirmation != nil else { return }
        setDemoMode(true)
        snapshot = SampleSnapshot.make(now: Date())
        snapshotIsDemo = true
        overrideHistory = SampleSnapshot.makeHistory(now: Date())
        connectionState = .demo
        lastUpdatedAt = Date()
    }

    private func present(_ sheet: ActiveSheet) {
        guard activeSheet == nil, pendingSheetAfterDismiss == nil, paletteRevokeID == nil else { return }
        switch sheet {
        case .newOverride:
            guard !connectionState.isLegacyMode else { return }
            clearPendingOverride()
        case .budget:
            guard !connectionState.isLegacyMode else { statusNotice = "请升级 CLI 后编辑预算"; return }
            clearPendingBudget()
        case .channelAction:
            guard !connectionState.isLegacyMode else { statusNotice = "请升级 CLI 后管理 API 渠道"; return }
            pendingChannelClaimPreview = nil
            channelActionError = nil
        case .subscriptionOverlay:
            guard !connectionState.isLegacyMode else { statusNotice = "请升级 CLI 后编辑订阅套餐"; return }
            clearPendingSubscriptionOverlay()
        case .settings, .commandPalette, .confirmation:
            break
        }
        activeSheet = sheet
    }

    func presentSettings() { present(.settings) }
    func presentCommandPalette() { present(.commandPalette) }
    func openNewOverrideSheet(seed: OverrideAddRequest? = nil) { present(.newOverride(seed)) }
    func openBudgetSheet(provider: String = "dsh") { present(.budget(provider)) }
    func openChannelSheet(provider: String) { present(.channelAction(provider)) }
    func openSubscriptionOverlaySheet(provider: String, tag: String) {
        present(.subscriptionOverlay(provider: provider, tag: tag))
    }

    func transitionFromPalette(to sheet: ActiveSheet) {
        guard activeSheet == .commandPalette, sheet != .commandPalette else { return }
        pendingSheetAfterDismiss = sheet
        activeSheet = nil
    }

    func sheetDidDismiss() {
        if let next = pendingSheetAfterDismiss {
            pendingSheetAfterDismiss = nil
            present(next)
        } else if let id = paletteRevokeID {
            paletteRevokeID = nil
            requestRevoke(id: id)
        }
    }

    func syncLaunchAtLoginStatus() {
        guard launchAtLoginSupported else {
            launchAtLoginEnabled = false
            return
        }
        launchAtLoginEnabled = SMAppService.mainApp.status == .enabled
    }

    func setLaunchAtLogin(_ enabled: Bool) {
        guard launchAtLoginSupported else {
            statusNotice = "仅从 ChanceryMenuBar.app 启动时支持登录自启"
            return
        }
        do {
            if enabled {
                try SMAppService.mainApp.register()
            } else {
                try SMAppService.mainApp.unregister()
            }
            syncLaunchAtLoginStatus()
            statusNotice = enabled ? "已开启登录自动启动" : "已关闭登录自动启动"
            activeDiagnostic = nil
        } catch {
            syncLaunchAtLoginStatus()
            activeDiagnostic = ConnectionDiagnostic(
                kind: .commandFailed,
                title: "设置登录自启失败",
                guidance: "请在 macOS「系统设置 › 通用 › 登录项」中检查权限。",
                rawDetail: error.localizedDescription
            )
        }
    }

    func setPopoverVisible(_ visible: Bool) {
        guard isPopoverVisible != visible else { return }
        isPopoverVisible = visible
        handleVisibilityTransition(becameVisible: visible)
    }

    func setDashboardVisible(_ visible: Bool) {
        guard isDashboardVisible != visible else { return }
        isDashboardVisible = visible
        if !visible {
            fullDelegationsLoaded = false
            isLoadingAllDelegations = false
        }
        handleVisibilityTransition(becameVisible: visible)
    }

    private var uiClockGeneration: UInt64 = 0
    private var overrideWakeupGeneration: UInt64 = 0

    var hasActiveUIClockForTests: Bool { uiClockTask != nil }

    private func handleVisibilityTransition(becameVisible: Bool) {
        if becameVisible {
            now = Date()
            startUIClockIfNeeded()
            scheduleVisibleIdleRefresh()
        } else if !isUIVisible {
            stopUIClock()
        }
    }

    private func scheduleVisibleIdleRefresh() {
        switch currentVisibleIdleRefreshAction() {
        case .none:
            return
        case .passiveSnapshot:
            Task { await refreshSnapshot() }
        case .staleQuota:
            Task { await triggerDirectStaleQuotaRefreshIfNeeded() }
        }
    }

    private func currentVisibleIdleRefreshAction(at reference: Date = Date()) -> VisibleIdleRefreshAction {
        Self.visibleIdleRefreshAction(
            demoMode: demoMode,
            isLoading: isLoading,
            isRefreshingQuota: isRefreshingQuota,
            isLegacyMode: connectionState.isLegacyMode,
            diskChangedOrNeedsRetry: hasStateChangedOnDiskOrNeedsRetry(),
            snapshotAvailable: snapshot != nil,
            staleProvidersDue: !dueStaleQuotaProviders(at: reference).isEmpty
        )
    }

    private func dueStaleQuotaProviders(at reference: Date) -> [String] {
        guard isUIVisible, !connectionState.isLegacyMode, let snapshot else { return [] }
        return StaleQuotaAutoRefreshRules.dueProviders(
            snapshot: snapshot,
            isUIVisible: true,
            now: reference,
            lastAttemptDates: autoStaleQuotaAttemptDates
        )
    }

    private func triggerDirectStaleQuotaRefreshIfNeeded() async {
        guard !demoMode,
              !isLoading,
              !isRefreshingQuota,
              isUIVisible,
              !connectionState.isLegacyMode,
              let snapshot else { return }
        let referenceNow = Date()
        let followUp = Self.coalescedAutoQuotaFollowUp(
            snapshot: snapshot,
            isUIVisible: true,
            now: referenceNow,
            lastAttemptDates: autoStaleQuotaAttemptDates,
            alreadyAttempted: &autoQuotaRefreshTokens
        )
        guard !followUp.bindingPlans.isEmpty || !followUp.staleProviders.isEmpty else { return }
        now = referenceNow
        await runPlannedAutoQuotaRefresh(
            plans: followUp.bindingPlans,
            staleProviders: followUp.staleProviders,
            expectedEpoch: contextEpoch
        )
    }

    private func stopUIClock() {
        uiClockGeneration &+= 1
        uiClockTask?.cancel()
        uiClockTask = nil
    }

    private func startUIClockIfNeeded() {
        guard isUIVisible, uiClockTask == nil else { return }
        uiClockGeneration &+= 1
        let generation = uiClockGeneration
        uiClockTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(30))
                guard !Task.isCancelled, let self, self.isUIVisible, self.uiClockGeneration == generation else {
                    break
                }
                self.now = Date()
            }
            if let self, self.uiClockGeneration == generation {
                self.uiClockTask = nil
            }
        }
    }

    /// Schedules a single one-shot wakeup ONLY when an active override is approaching its 15-minute
    /// warning threshold or expiry, avoiding any 1-second background ticker when idle.
    private func scheduleNextOverrideWakeup() {
        overrideWakeupGeneration &+= 1
        overrideWakeupTask?.cancel()
        overrideWakeupTask = nil
        guard let rules = snapshot?.activeOverrides, !rules.isEmpty else { return }
        let current = Date()
        var earliestDelay: TimeInterval?
        for rule in rules where rule.status == "active" {
            guard let expiry = CountdownFormatter.parseISO8601(rule.expiresAt) else { continue }
            let remaining = expiry.timeIntervalSince(current)
            let candidate: TimeInterval
            if remaining > 900 {
                candidate = remaining - 900
            } else if remaining > 0 {
                candidate = remaining + 1
            } else {
                continue
            }
            if let existing = earliestDelay {
                earliestDelay = min(existing, candidate)
            } else {
                earliestDelay = candidate
            }
        }
        guard let delay = earliestDelay else { return }
        let clamped = max(1, min(delay, 86_400))
        let generation = overrideWakeupGeneration
        overrideWakeupTask = Task { [weak self] in
            try? await Task.sleep(for: .seconds(clamped))
            guard !Task.isCancelled, let self, self.overrideWakeupGeneration == generation else { return }
            self.overrideWakeupTask = nil
            self.now = Date()
            if !self.demoMode && self.hasExpiredOverride(at: self.now) {
                await self.refreshSnapshot()
            } else {
                self.scheduleNextOverrideWakeup()
            }
        }
    }

    private func hasExpiredOverride(at reference: Date) -> Bool {
        guard let rules = snapshot?.activeOverrides, !rules.isEmpty else { return false }
        return rules.contains { rule in
            rule.status == "active" && CountdownFormatter.remainingSeconds(for: rule, now: reference) <= 0
        }
    }

    private func hasStateChangedOnDiskOrNeedsRetry() -> Bool {
        if snapshot == nil || connectionState.isError { return true }
        let current = Date()
        if hasExpiredOverride(at: current) { return true }
        let maxAge: TimeInterval = isUIVisible ? 900 : 1800
        if let lastUpdatedAt, current.timeIntervalSince(lastUpdatedAt) >= maxAge { return true }
        guard let watcher = stateRootWatcher else { return true }
        let stamp = watcher.currentStamp()
        return lastFetchedStamp == nil || stamp != lastFetchedStamp
    }

    func loadAllDelegationsIfNeeded() async {
        guard !demoMode, !fullDelegationsLoaded, !isLoadingAllDelegations,
              snapshot?.isDelegationsTruncated == true else { return }
        fullDelegationsLoaded = true
        isLoadingAllDelegations = true
        defer { isLoadingAllDelegations = false }
        await performSnapshotFetch(
            refreshProviders: [],
            singleProviderLabel: nil,
            manual: false,
            triggeredByExternalSwitch: true
        )
        if snapshot?.isDelegationsTruncated == true && !pendingExternalRefresh {
            fullDelegationsLoaded = false
        }
    }

    func startTimers() {
        if isUIVisible {
            startUIClockIfNeeded()
        }

        if stateRootWatcher == nil {
            stateRootWatcher = StateRootWatcher(stateDir: stateDir) { [weak self] in
                guard let self, !self.demoMode else { return }
                Task { await self.handleStateRootChange() }
            }
        } else {
            stateRootWatcher?.updateStateDir(stateDir)
        }
        stateRootWatcher?.start()

        pollTask?.cancel()
        pollTask = Task { [weak self] in
            await self?.refreshSnapshot()
            while !Task.isCancelled {
                let interval: Int = (self?.isUIVisible == true || self?.connectionState.isError == true) ? 30 : 60
                try? await Task.sleep(for: .seconds(interval))
                guard !Task.isCancelled, let self, !self.demoMode else { continue }
                switch self.currentVisibleIdleRefreshAction() {
                case .none:
                    continue
                case .passiveSnapshot:
                    await self.refreshSnapshot()
                case .staleQuota:
                    await self.triggerDirectStaleQuotaRefreshIfNeeded()
                }
            }
        }

        if ccSwitchWatcher == nil {
            ccSwitchWatcher = CCSwitchWatcher { [weak self] in
                guard let self, !self.demoMode else { return }
                Task { await self.handleExternalCCSwitchChange() }
            }
        }
        ccSwitchWatcher?.start()
        if terminateObserver == nil {
            terminateObserver = NotificationCenter.default.addObserver(
                forName: NSApplication.willTerminateNotification,
                object: nil,
                queue: .main
            ) { [weak self] _ in
                Task { @MainActor [weak self] in
                    self?.stopTimers()
                }
            }
        }
    }

    func stopTimers() {
        stopUIClock()
        overrideWakeupGeneration &+= 1
        overrideWakeupTask?.cancel()
        overrideWakeupTask = nil
        pollTask?.cancel()
        pollTask = nil
        stateRootWatcher?.stop()
        ccSwitchWatcher?.stop()
        if let terminateObserver {
            NotificationCenter.default.removeObserver(terminateObserver)
            self.terminateObserver = nil
        }
    }

    func handleStateRootChange() async {
        guard !demoMode else { return }
        if isLoading || isRefreshingQuota {
            pendingExternalRefresh = true
            return
        }
        await performSnapshotFetch(refreshProviders: [], singleProviderLabel: nil, triggeredByExternalSwitch: true)
    }

    func handleExternalCCSwitchChange() async {
        guard !demoMode else { return }
        if isLoading || isRefreshingQuota {
            pendingExternalRefresh = true
            return
        }
        await performSnapshotFetch(refreshProviders: [], singleProviderLabel: nil, triggeredByExternalSwitch: true)
    }

    func closeTask(_ node: DelegationNode, epoch: UInt64) async {
        guard epoch == contextEpoch, !isWriting, demoMode == snapshotIsDemo,
              let taskId = node.taskId, node.canCloseLocally,
              let index = snapshot?.delegations?.firstIndex(of: node),
              demoMode || (connectionState.isLiveConnected && !connectionState.isLegacyMode),
              closingTaskIDs.insert(taskId).inserted else { return }
        defer {
            if epoch == contextEpoch { closingTaskIDs.remove(taskId) }
        }
        closeError = nil
        statusNotice = nil
        if demoMode {
            snapshot?.delegations?[index].state = "closed"
            statusNotice = "演示模式下已模拟关闭会话 · \(node.receiptLabel)"
            return
        }
        do {
            try await client.closeTask(taskId: taskId)
            guard epoch == contextEpoch else { return }
            // A poll or quota probe started before this receipt cannot confirm the new state.
            lastAppliedSeq = fetchSeq
            statusNotice = "已在本地关闭 \(node.receiptLabel)，原生会话保留"
            await performSnapshotFetch(refreshProviders: [], singleProviderLabel: nil, afterClose: true)
        } catch {
            guard epoch == contextEpoch else { return }
            closeError = "未确认关闭 \(taskId) · \(error.localizedDescription)"
        }
    }

    func refreshSnapshot(refreshQuota: Bool = false, manual: Bool = false) async {
        let providers: [String]
        if refreshQuota {
            providers = effectiveRouteId != nil ? ["all"] : ExecutionProviders.quotaProbes
        } else {
            providers = []
        }
        await performSnapshotFetch(refreshProviders: providers, singleProviderLabel: nil, manual: manual)
    }

    func refreshQuota(providers: [String]) async {
        let label = providers.count == 1 ? providers[0] : nil
        await performSnapshotFetch(refreshProviders: providers, singleProviderLabel: label)
    }

    private func runPlannedAutoQuotaRefresh(
        plans: [(provider: String, token: String)],
        staleProviders: [String] = [],
        expectedEpoch: UInt64
    ) async {
        await performSnapshotFetch(
            refreshProviders: [],
            singleProviderLabel: nil,
            plannedAutoRefreshTokens: plans,
            staleAutoRefreshProviders: staleProviders,
            expectedAutoRefreshEpoch: expectedEpoch
        )
    }

    private func performSnapshotFetch(
        refreshProviders: [String],
        singleProviderLabel: String?,
        manual: Bool = false,
        afterClose: Bool = false,
        triggeredByExternalSwitch: Bool = false,
        plannedAutoRefreshTokens: [(provider: String, token: String)] = [],
        staleAutoRefreshProviders: [String] = [],
        expectedAutoRefreshEpoch: UInt64? = nil
    ) async {
        var effectiveRefreshProviders = refreshProviders
        let isAutoOnlyQuotaRefresh = effectiveRefreshProviders.isEmpty
            && (!plannedAutoRefreshTokens.isEmpty || !staleAutoRefreshProviders.isEmpty)
        let isQuotaRefresh = !effectiveRefreshProviders.isEmpty
            || !plannedAutoRefreshTokens.isEmpty
            || !staleAutoRefreshProviders.isEmpty
        if demoMode {
            if snapshot == nil || !snapshotIsDemo {
                snapshot = SampleSnapshot.make(now: Date())
                overrideHistory = SampleSnapshot.makeHistory(now: Date())
            }
            snapshotIsDemo = true
            connectionState = .demo
            lastUpdatedAt = Date()
            activeDiagnostic = nil
            reconcileNotice(manual: manual)
            if isQuotaRefresh {
                let fresh = SampleSnapshot.make(now: now)
                for key in ChanceryControlClient.expandedProviders(refreshProviders) {
                    snapshot?.nativeQuota[key] = fresh.nativeQuota[key]
                }
                let target = singleProviderLabel.map { ChanceryTheme.providerDisplayName($0) } ?? "全部宿主"
                statusNotice = "演示模式：已刷新 \(target) 模拟额度"
            }
            return
        }

        if snapshotIsDemo {
            snapshot = nil
            snapshotIsDemo = false
        }

        // Coalesce duplicate probes and avoid polling over a manual observation.
        // External CC Switch file changes set `pendingExternalRefresh` so they are never silently dropped.
        guard afterClose || (!isRefreshingQuota && (isQuotaRefresh || !isLoading)) else {
            if triggeredByExternalSwitch { pendingExternalRefresh = true }
            return
        }
        if !plannedAutoRefreshTokens.isEmpty || !staleAutoRefreshProviders.isEmpty {
            let canRun = Self.canAcceptAutoQuotaRefresh(
                sameEpoch: expectedAutoRefreshEpoch == nil || expectedAutoRefreshEpoch == contextEpoch,
                pendingExternalRefresh: pendingExternalRefresh,
                isRefreshingQuota: isRefreshingQuota,
                demoMode: demoMode
            )
            var accepted: [String] = []
            if !plannedAutoRefreshTokens.isEmpty {
                accepted = Self.acceptAutoQuotaRefreshPlans(
                    plannedAutoRefreshTokens,
                    schedulingAccepted: canRun,
                    tokens: &autoQuotaRefreshTokens
                )
            }
            if canRun {
                let visibleStale = isUIVisible
                    ? staleAutoRefreshProviders.filter { ExecutionProviders.quotaProbes.contains($0) }
                    : []
                for provider in visibleStale where !accepted.contains(provider) {
                    accepted.append(provider)
                }
                Self.acceptStaleQuotaAttempts(
                    providers: visibleStale,
                    schedulingAccepted: true,
                    now: Date(),
                    dates: &autoStaleQuotaAttemptDates
                )
                accepted = ExecutionProviders.quotaProbes.filter { accepted.contains($0) }
            }
            effectiveRefreshProviders = accepted
            guard !effectiveRefreshProviders.isEmpty else { return }
        } else if !effectiveRefreshProviders.isEmpty {
            let manualTargets = ChanceryControlClient.expandedProviders(effectiveRefreshProviders)
                .filter { ExecutionProviders.quotaProbes.contains($0) }
            Self.acceptStaleQuotaAttempts(
                providers: manualTargets,
                schedulingAccepted: true,
                now: Date(),
                dates: &autoStaleQuotaAttemptDates
            )
        }
        let effectiveSingleProviderLabel = effectiveRefreshProviders.count == 1
            ? effectiveRefreshProviders[0]
            : singleProviderLabel
        let epoch = contextEpoch
        fetchSeq += 1
        let sequence = fetchSeq
        if isQuotaRefresh {
            probeCount += 1
            refreshingProvider = effectiveSingleProviderLabel
        } else {
            pollCount += 1
            if snapshot == nil { connectionState = .connecting }
        }
        defer {
            if epoch == contextEpoch {
                if isQuotaRefresh {
                    probeCount -= 1
                    refreshingProvider = nil
                } else {
                    pollCount -= 1
                }
                if pendingExternalRefresh && pollCount == 0 && probeCount == 0 {
                    pendingExternalRefresh = false
                    Task { @MainActor [weak self] in
                        await self?.handleExternalCCSwitchChange()
                    }
                }
            }
        }

        var autoRefreshPlans: [(provider: String, token: String)] = []
        var staleProviders: [String] = []
        let preFetchStamp = stateRootWatcher?.currentStamp()
        let requestedDelegationLimit: Int? = fullDelegationsLoaded ? nil : Self.defaultDelegationLimit
        do {
            let result = try await client.fetchSnapshotWithMode(
                refreshProviders: effectiveRefreshProviders,
                compact: true,
                delegationLimit: requestedDelegationLimit
            )
            guard contextEpoch == epoch, sequence > lastAppliedSeq else { return }
            lastAppliedSeq = sequence
            lastFetchedStamp = preFetchStamp ?? stateRootWatcher?.currentStamp()
            var incoming = result.snapshot
            if result.mode.isLegacy {
                for key in incoming.nativeQuota.keys { legacyProbeDates[key] = Date() }
                if snapshot?.health?.reason == "legacy_cli_compat" {
                    incoming.nativeQuota.merge(snapshot?.nativeQuota ?? [:]) { current, _ in current }
                }
                if !incoming.nativeQuota.isEmpty { incoming.quotaScope = "legacy_quota_cli" }
            } else {
                legacyProbeDates.removeAll()
            }
            let syncedAt = Date()
            now = syncedAt
            snapshot = incoming
            reconcileNotice(manual: manual)
            snapshotIsDemo = false
            lastUpdatedAt = syncedAt
            activeDiagnostic = nil
            switch result.mode {
            case .full:
                connectionState = .liveFull(cliVersion: result.cliVersion)
            case .legacyReadOnly(let version):
                connectionState = .liveLegacy(cliVersion: version)
            }
            if !result.mode.isLegacy {
                Self.reconcileStaleQuotaAttemptDates(
                    snapshot: incoming,
                    now: syncedAt,
                    previousCardIDs: &lastAutoStaleQuotaCardIDs,
                    dates: &autoStaleQuotaAttemptDates
                )
            }
            if isQuotaRefresh {
                if !isAutoOnlyQuotaRefresh || statusNotice == nil {
                    statusNotice = Self.refreshNotice(for: incoming, providers: effectiveRefreshProviders)
                }
                Self.reconcileAutoQuotaRefreshTokens(snapshot: incoming, tokens: &autoQuotaRefreshTokens)
                let failedProviders = Set(incoming.refreshErrors?.keys.map { $0 } ?? [])
                for provider in ChanceryControlClient.expandedProviders(effectiveRefreshProviders) {
                    guard !failedProviders.contains(provider) else { continue }
                    let binding = incoming.providerBindings?[provider]
                    let reason = binding?.invalidationReason ?? incoming.nativeQuota[provider]?.reason
                    if let token = BindingAutoRefreshRules.completedRefreshToken(
                        binding: binding,
                        quotaReason: reason
                    ) {
                        autoQuotaRefreshTokens[provider] = token
                    }
                }
            } else if !result.mode.isLegacy {
                let followUp = Self.coalescedAutoQuotaFollowUp(
                    snapshot: incoming,
                    isUIVisible: isUIVisible,
                    now: syncedAt,
                    lastAttemptDates: autoStaleQuotaAttemptDates,
                    alreadyAttempted: &autoQuotaRefreshTokens
                )
                autoRefreshPlans = followUp.bindingPlans
                staleProviders = followUp.staleProviders
            }
            if showOverrideHistory && !result.mode.isLegacy {
                await loadOverrideHistory()
            }
        } catch {
            guard contextEpoch == epoch, sequence > lastAppliedSeq else { return }
            lastAppliedSeq = sequence
            if isQuotaRefresh && (!isAutoOnlyQuotaRefresh || statusNotice == nil) {
                statusNotice = "额度探针刷新失败"
            }
            let diag = toDiagnostic(error)
            activeDiagnostic = diag
            connectionState = .error(diag)
        }

        if (!autoRefreshPlans.isEmpty || !staleProviders.isEmpty) && Self.canAcceptAutoQuotaRefresh(
            sameEpoch: contextEpoch == epoch,
            pendingExternalRefresh: pendingExternalRefresh,
            isRefreshingQuota: isRefreshingQuota,
            demoMode: demoMode
        ) {
            let plans = autoRefreshPlans
            let stale = staleProviders
            Task { @MainActor [weak self] in
                await self?.runPlannedAutoQuotaRefresh(
                    plans: plans,
                    staleProviders: stale,
                    expectedEpoch: epoch
                )
            }
        }
    }

    private static func reconcileAutoQuotaRefreshTokens(
        snapshot: ControlSnapshot,
        tokens: inout [String: String]
    ) {
        for provider in ExecutionProviders.quotaProbes {
            let binding = snapshot.providerBindings?[provider]
            let quota = snapshot.nativeQuota[provider]
            tokens[provider] = BindingAutoRefreshRules.retainedAutoRefreshToken(
                tokens[provider],
                binding: binding,
                quotaFreshness: quota?.freshness
            )
        }
    }

    static func plannedAutoQuotaRefreshes(
        snapshot: ControlSnapshot,
        alreadyAttempted: inout [String: String]
    ) -> [(provider: String, token: String)] {
        reconcileAutoQuotaRefreshTokens(snapshot: snapshot, tokens: &alreadyAttempted)
        var plans: [(provider: String, token: String)] = []
        for provider in ExecutionProviders.quotaProbes {
            let binding = snapshot.providerBindings?[provider]
            let quota = snapshot.nativeQuota[provider]
            let reason = binding?.invalidationReason ?? quota?.reason
            if let token = BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
                binding: binding,
                quotaReason: reason,
                quotaFreshness: quota?.freshness,
                previousToken: alreadyAttempted[provider]
            ) {
                plans.append((provider, token))
            }
        }
        return plans
    }

    static func coalescedAutoQuotaFollowUp(
        snapshot: ControlSnapshot,
        isUIVisible: Bool,
        now: Date,
        lastAttemptDates: [String: Date],
        alreadyAttempted: inout [String: String]
    ) -> (bindingPlans: [(provider: String, token: String)], staleProviders: [String]) {
        let bindingPlans = plannedAutoQuotaRefreshes(
            snapshot: snapshot,
            alreadyAttempted: &alreadyAttempted
        )
        let staleProviders = StaleQuotaAutoRefreshRules.dueProviders(
            snapshot: snapshot,
            isUIVisible: isUIVisible,
            now: now,
            lastAttemptDates: lastAttemptDates,
            excluding: Set(bindingPlans.map(\.provider))
        )
        return (bindingPlans, staleProviders)
    }

    static func acceptStaleQuotaAttempts(
        providers: [String],
        schedulingAccepted: Bool,
        now: Date,
        dates: inout [String: Date]
    ) {
        guard schedulingAccepted else { return }
        for provider in providers {
            dates[provider] = now
        }
    }

    static func reconcileStaleQuotaAttemptDates(
        snapshot: ControlSnapshot,
        now: Date = Date(),
        previousCardIDs: inout [String: String],
        dates: inout [String: Date]
    ) {
        for provider in ExecutionProviders.quotaProbes {
            let binding = snapshot.providerBindings?[provider]
            let quota = snapshot.nativeQuota[provider]
            if let cardID = binding?.ccCardShortId, !cardID.isEmpty {
                if let previous = previousCardIDs[provider], previous != cardID {
                    dates.removeValue(forKey: provider)
                }
                previousCardIDs[provider] = cardID
            }
            if let quota, !StaleQuotaAutoRefreshRules.isStaleOrExpired(quota: quota, now: now) {
                dates.removeValue(forKey: provider)
            }
        }
    }

    static func visibleIdleRefreshAction(
        demoMode: Bool,
        isLoading: Bool,
        isRefreshingQuota: Bool,
        isLegacyMode: Bool = false,
        diskChangedOrNeedsRetry: Bool,
        snapshotAvailable: Bool,
        staleProvidersDue: Bool
    ) -> VisibleIdleRefreshAction {
        guard !demoMode, !isLoading, !isRefreshingQuota else { return .none }
        if diskChangedOrNeedsRetry { return .passiveSnapshot }
        if !isLegacyMode && snapshotAvailable && staleProvidersDue { return .staleQuota }
        return .none
    }

    enum VisibleIdleRefreshAction: Equatable {
        case none
        case passiveSnapshot
        case staleQuota
    }

    static func canAcceptAutoQuotaRefresh(
        sameEpoch: Bool,
        pendingExternalRefresh: Bool,
        isRefreshingQuota: Bool,
        demoMode: Bool = false
    ) -> Bool {
        sameEpoch && !pendingExternalRefresh && !isRefreshingQuota && !demoMode
    }

    static func acceptAutoQuotaRefreshPlans(
        _ plans: [(provider: String, token: String)],
        schedulingAccepted: Bool,
        tokens: inout [String: String]
    ) -> [String] {
        guard schedulingAccepted else { return [] }
        var targets: [String] = []
        for plan in plans {
            guard tokens[plan.provider] != plan.token else { continue }
            tokens[plan.provider] = plan.token
            targets.append(plan.provider)
        }
        return targets
    }

    static func refreshNotice(for snapshot: ControlSnapshot, providers: [String]) -> String {
        let failed = Set(snapshot.refreshErrors?.keys.map { $0 } ?? [])
        let requested = ChanceryControlClient.expandedProviders(providers)
        let targets = requested.filter {
            !providers.contains("all") || snapshot.nativeQuota[$0]?.reason != "policy_restricted"
        }
        guard !failed.isEmpty else {
            if targets.isEmpty { return "当前路由没有允许探测的宿主" }
            return "已完成 \(targets.joined(separator: "、")) 原生额度探针刷新"
        }
        let status = Set(targets).isSubset(of: failed) ? "全部失败" : "部分失败"
        return "额度探针刷新\(status)，未刷新 \(failed.sorted().joined(separator: "、"))"
    }

    func loadOverrideHistory() async {
        if demoMode { return }
        let epoch = contextEpoch
        historySeq += 1
        let sequence = historySeq
        if connectionState.isLegacyMode {
            overrideHistory = []
            return
        }
        do {
            let list = try await client.listOverrides(includeHistory: true)
            guard epoch == contextEpoch, sequence == historySeq else { return }
            overrideHistory = list.overrides.filter { $0.status != "active" }
        } catch {
            if epoch == contextEpoch && sequence == historySeq { activeDiagnostic = toDiagnostic(error) }
        }
    }

    func previewAddOverride(_ request: OverrideAddRequest) async {
        guard !isWriting else { return }
        clearPendingOverride()
        let sequence = overrideSeq
        guard !connectionState.isLegacyMode else { previewError = "请升级 CLI 后重试"; return }
        let duration: String
        do { duration = try CommandBuilder.validateScope(request) }
        catch { previewError = error.localizedDescription; return }
        statusNotice = nil
        if demoMode {
            let secs = Self.estimateDemoDuration(duration)
            let rule = TemporaryRule(
                id: "demo-preview",
                status: "would_add",
                kind: request.kind.rawValue,
                provider: request.provider.isEmpty ? "*" : request.provider,
                model: request.model?.isEmpty == true ? nil : request.model,
                effort: request.effort?.isEmpty == true ? nil : request.effort,
                maxActive: request.maxActive,
                modelOrigin: request.modelOrigin?.isEmpty == true ? nil : request.modelOrigin,
                note: request.note?.isEmpty == true ? nil : request.note,
                createdAt: CountdownFormatter.formatISO8601(now),
                expiresAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(TimeInterval(secs))),
                remainingSeconds: secs
            )
            pendingOverridePreview = OverrideMutationResult(
                revision: snapshot?.policy.revision ?? "demo",
                operation: "override_add_preview",
                applied: false,
                overrideRule: rule
            )
            pendingOverrideRequest = request
            activeDiagnostic = nil
            return
        }
        do {
            let preview = try await client.addOverride(request, apply: false)
            guard overrideSeq == sequence else { return }
            guard !preview.applied else { throw ControlClientError.invalidRequest("规则预览返回了异常的发布状态") }
            pendingOverridePreview = preview
            pendingOverrideRequest = request
            activeDiagnostic = nil
        } catch {
            guard overrideSeq == sequence else { return }
            clearPendingOverride()
            previewError = Self.formError(error)
        }
    }

    func clearPendingOverride() {
        overrideSeq += 1
        previewError = nil
        pendingOverridePreview = nil
        pendingOverrideRequest = nil
    }

    func applyPendingOverride(current: OverrideAddRequest) async {
        guard !isWriting else { return }
        guard !connectionState.isLegacyMode, let request = pendingOverrideRequest,
              request == current, let preview = pendingOverridePreview else {
            clearPendingOverride()
            previewError = "表单或连接已变更，请重新预览"
            return
        }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        if demoMode {
            guard let snap = snapshot else { return }
            let newRule = TemporaryRule(
                id: UUID().uuidString.replacingOccurrences(of: "-", with: "").lowercased(),
                status: "active",
                kind: preview.overrideRule.kind,
                provider: preview.overrideRule.provider,
                model: preview.overrideRule.model,
                effort: preview.overrideRule.effort,
                tier: preview.overrideRule.tier,
                maxActive: preview.overrideRule.maxActive,
                modelOrigin: preview.overrideRule.modelOrigin,
                note: preview.overrideRule.note,
                createdAt: preview.overrideRule.createdAt,
                expiresAt: preview.overrideRule.expiresAt,
                remainingSeconds: preview.overrideRule.remainingSeconds
            )
            snapshot?.policy.activeOverrides = [newRule] + snap.activeOverrides
            advanceEpoch()
            if case .newOverride = activeSheet { activeSheet = nil }
            statusNotice = "演示模式：已新增临时规则 \(newRule.scopeSummary)"
            noticeRuleID = newRule.id
            return
        }
        do {
            let result = try await client.addOverride(request, apply: true)
            guard result.applied else { throw ControlClientError.invalidRequest("CLI 未确认规则已生效") }
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            if case .newOverride = activeSheet { activeSheet = nil }
            statusNotice = "已生效临时规则：\(result.overrideRule.scopeSummary)"
            noticeRuleID = result.overrideRule.id
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            clearPendingOverride()
            previewError = Self.publishError(error)
        }
    }

    private static func formError(_ error: Error) -> String {
        guard let clientError = error as? ControlClientError else { return "操作失败，请检查 CLI 连接和表单内容" }
        switch clientError {
        case .commandFailed(let code, let detail):
            if detail.contains("Specify a budget limit") { return BudgetForm.emptyMessage }
            if detail.firstMatch(of: /^[\p{Han}]/) != nil { return detail }
            return "CLI 执行失败（退出码 \(code)），请检查输入内容和策略配置"
        case .decodeFailed: return "无法解析 CLI 返回的数据，请检查版本和连接"
        default: return clientError.localizedDescription
        }
    }

    private static func publishError(_ error: Error) -> String {
        let message = formError(error)
        return message.contains("请重新预览") ? message : message + "，请核对后重新预览"
    }

    func activeRule(_ id: String) -> TemporaryRule? {
        snapshot?.activeOverrides.first {
            $0.id == id && CountdownFormatter.remainingSeconds(for: $0, now: now) > 0
        }
    }

    func requestRevoke(id: String) {
        guard !isWriting, let rule = activeRule(id) else { return }
        let action = Confirmation.revoke(id, rule, contextEpoch)
        present(.confirmation(action))
        if confirmation == action { inspect(.rule(id, isDemo: snapshotIsDemo)) }
    }

    func requestObservation(_ item: ObservationItem, confirm: Bool) {
        guard !isWriting else { return }
        present(.confirmation(.observation(item.id, confirm, item.modelSpec, contextEpoch)))
    }

    func confirm(_ action: Confirmation) async {
        guard confirmation == action, !isWriting, !connectionState.isLegacyMode else { return }
        activeSheet = nil
        isWriting = true
        defer { isWriting = false }
        switch action {
        case let .revoke(id, scope, epoch):
            guard epoch == contextEpoch, let current = activeRule(id),
                  current.model == scope.model, current.scopeSummary == scope.scopeSummary else { return }
            await revokeOverride(id: id)
        case let .observation(id, confirm, spec, epoch):
            guard epoch == contextEpoch,
                  snapshot?.observationsPending?.items.contains(where: { $0.id == id && $0.modelSpec == spec }) == true
            else { return }
            await decideObservation(id: id, confirm: confirm)
        }
    }

    private func revokeOverride(id: String) async {
        let epoch = contextEpoch
        if demoMode {
            guard let snap = snapshot else { return }
            let revoked = snap.activeOverrides.first { $0.id == id }
            let remaining = snap.activeOverrides.filter { $0.id != id }
            if inspectorSelection == .rule(id, isDemo: true) { closeInspector() }
            snapshot?.policy.activeOverrides = remaining
            advanceEpoch()
            if let revoked {
                let archived = TemporaryRule(
                    id: revoked.id,
                    status: "revoked",
                    kind: revoked.kind,
                    provider: revoked.provider,
                    model: revoked.model,
                    effort: revoked.effort,
                    tier: revoked.tier,
                    maxActive: revoked.maxActive,
                    modelOrigin: revoked.modelOrigin,
                    note: revoked.note,
                    createdAt: revoked.createdAt,
                    expiresAt: revoked.expiresAt,
                    remainingSeconds: 0,
                    revokedAt: CountdownFormatter.formatISO8601(now)
                )
                overrideHistory.insert(archived, at: 0)
            }
            statusNotice = "演示模式：已撤销临时规则 \(id.prefix(8))"
            return
        }
        do {
            let result = try await client.revokeOverride(id: id, apply: true)
            guard result.applied, result.overrideRule.id == id else {
                throw ControlClientError.invalidRequest("CLI 未确认该规则已撤销")
            }
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            if inspectorSelection == .rule(id, isDemo: false) { closeInspector() }
            snapshot?.policy.activeOverrides?.removeAll { $0.id == id }
            statusNotice = "已提前撤销临时规则 \(id.prefix(8))"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            activeDiagnostic = toDiagnostic(error)
        }
    }

    func previewBudget(_ request: BudgetUpdateRequest) async {
        guard !isWriting else { return }
        clearPendingBudget()
        if !request.clear && !request.clearCost24h && !request.clearCost7d && !request.clearCostMonth {
            let form = BudgetForm(provider: request.provider, existing: BudgetConfig(merging: request))
            let issue = snapshot == nil
                ? form.error
                : form.error(against: snapshot?.policy.effectiveBudgets[request.provider])
            if let issue {
                previewError = issue
                return
            }
        }
        let sequence = budgetSeq
        guard !connectionState.isLegacyMode else { previewError = "请升级 CLI 后重试"; return }
        statusNotice = nil
        if demoMode {
            let existing = snapshot?.policy.effectiveBudgets[request.provider]
            let updated = request.clear ? nil : BudgetConfig(merging: request, into: existing)
            pendingBudgetPreview = PolicyPreviewResult(
                schema: "demo",
                operation: "budget_preview",
                applied: false,
                baseRevision: snapshot?.policy.revision ?? "a1b2c3d4",
                changed: updated != existing
            )
            pendingBudgetRequest = request
            activeDiagnostic = nil
            return
        }
        do {
            let preview = try await client.previewBudget(request)
            guard budgetSeq == sequence else { return }
            guard !preview.applied else { throw ControlClientError.invalidRequest("预算预览返回了异常的发布状态") }
            pendingBudgetPreview = preview
            pendingBudgetRequest = request
            activeDiagnostic = nil
        } catch {
            guard budgetSeq == sequence else { return }
            clearPendingBudget()
            previewError = Self.formError(error)
        }
    }

    func clearPendingBudget() {
        budgetSeq += 1
        previewError = nil
        pendingBudgetPreview = nil
        pendingBudgetRequest = nil
    }

    func clearPendingSubscriptionOverlay() {
        subscriptionOverlaySeq += 1
        subscriptionOverlayError = nil
        pendingSubscriptionPreview = nil
        pendingSubscriptionRequest = nil
    }

    func previewSubscriptionOverlay(_ request: SubscriptionPolicyUpdateRequest) async {
        guard !isWriting else { return }
        clearPendingSubscriptionOverlay()
        do {
            _ = try CommandBuilder.policySubscriptionSet(stateDir: stateDir, request: request, apply: false)
        } catch {
            subscriptionOverlayError = error.localizedDescription
            return
        }
        let sequence = subscriptionOverlaySeq
        guard !connectionState.isLegacyMode else {
            subscriptionOverlayError = "请升级 CLI 后编辑订阅套餐"
            return
        }
        statusNotice = nil
        if demoMode {
            pendingSubscriptionPreview = PolicyPreviewResult(
                schema: "policy-preview/1",
                operation: "subscription",
                applied: false,
                baseRevision: snapshot?.policy.revision ?? "a1b2c3d4",
                changed: true
            )
            pendingSubscriptionRequest = request
            activeDiagnostic = nil
            return
        }
        do {
            let preview = try await client.previewSubscriptionOverlay(request)
            guard subscriptionOverlaySeq == sequence else { return }
            guard !preview.applied else {
                throw ControlClientError.invalidRequest("订阅套餐预览返回了异常的发布状态")
            }
            pendingSubscriptionPreview = preview
            pendingSubscriptionRequest = request
            activeDiagnostic = nil
        } catch {
            guard subscriptionOverlaySeq == sequence else { return }
            clearPendingSubscriptionOverlay()
            subscriptionOverlayError = Self.formError(error)
        }
    }

    func applyPendingSubscriptionOverlay(current: SubscriptionPolicyUpdateRequest) async {
        guard !isWriting else { return }
        guard !connectionState.isLegacyMode,
              let request = pendingSubscriptionRequest,
              request == current,
              let preview = pendingSubscriptionPreview else {
            clearPendingSubscriptionOverlay()
            subscriptionOverlayError = "表单或连接已变更，请重新预览"
            return
        }
        guard preview.changed != false else { return }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        if demoMode {
            let nextName = request.clearDisplayName ? nil : request.displayName?.trimmingCharacters(in: .whitespacesAndNewlines)
            let nextFee = request.clearMonthlyFee ? nil : request.monthlyFee?.trimmingCharacters(in: .whitespacesAndNewlines)
            let nextCurrency = request.clearMonthlyFee ? nil : (request.currency ?? (nextFee != nil ? "USD" : nil))
            if var tagsMap = snapshot?.subscriptionTags, let currentTags = tagsMap[request.provider] {
                var matched = false
                var updated = currentTags.tags.map { item -> SubscriptionTagItem in
                    guard item.tag == request.tag else { return item }
                    matched = true
                    return SubscriptionTagItem(
                        tag: item.tag,
                        displayName: request.clearDisplayName ? nil : (nextName ?? item.displayName),
                        plan: request.plan ?? item.plan,
                        billingModel: item.billingModel,
                        monthlyFee: request.clearMonthlyFee ? nil : (nextFee ?? item.monthlyFee),
                        currency: request.clearMonthlyFee ? nil : (nextCurrency ?? item.currency),
                        active: item.active,
                        declared: true,
                        fingerprintBound: item.fingerprintBound,
                        sampleCount: item.sampleCount,
                        pageCount: item.pageCount,
                        latestObservedUs: item.latestObservedUs
                    )
                }
                if !matched {
                    updated.append(SubscriptionTagItem(
                        tag: request.tag,
                        displayName: nextName,
                        plan: request.plan,
                        billingModel: "subscription",
                        monthlyFee: nextFee,
                        currency: nextCurrency,
                        active: currentTags.activeTag == request.tag,
                        declared: true,
                        fingerprintBound: false,
                        sampleCount: 0,
                        pageCount: 0,
                        latestObservedUs: nil
                    ))
                }
                tagsMap[request.provider] = ProviderSubscriptionTags(
                    activeTag: currentTags.activeTag,
                    activeDisplayName: currentTags.activeTag == request.tag ? (nextName ?? request.tag) : currentTags.activeDisplayName,
                    quarantined: currentTags.quarantined,
                    generation: (currentTags.generation ?? 1) + 1,
                    tags: updated,
                    untaggedBuckets: currentTags.untaggedBuckets
                )
                snapshot?.subscriptionTags = tagsMap
            }
            if let existing = snapshot?.providerBindings?[request.provider], existing.subscriptionTag == request.tag {
                snapshot?.providerBindings?[request.provider] = ProviderBindingSummary(
                    provider: existing.provider,
                    ccStatus: existing.ccStatus,
                    ccCardShortId: existing.ccCardShortId,
                    ccCategory: existing.ccCategory,
                    ccModeHint: existing.ccModeHint,
                    ccCostMultiplierHint: existing.ccCostMultiplierHint,
                    billingModel: existing.billingModel,
                    billingSource: existing.billingSource,
                    bindingGeneration: (existing.bindingGeneration ?? 0) + 1,
                    subscriptionTag: existing.subscriptionTag,
                    apiChannelTag: existing.apiChannelTag,
                    plan: request.plan ?? existing.plan,
                    monthlyFee: request.clearMonthlyFee ? nil : (nextFee ?? existing.monthlyFee),
                    currency: request.clearMonthlyFee ? nil : (nextCurrency ?? existing.currency),
                    bindingChanged: existing.bindingChanged,
                    invalidationReason: existing.invalidationReason,
                    conflictReason: existing.conflictReason,
                    multiplierConfirmed: existing.multiplierConfirmed,
                    cashBudgetConfigured: existing.cashBudgetConfigured,
                    budgetReminder: existing.budgetReminder,
                    needsIdentityReconciliation: existing.needsIdentityReconciliation,
                    displayName: request.clearDisplayName ? nil : (nextName ?? existing.displayName),
                    displaySource: "policy"
                )
            }
            advanceEpoch()
            if case .subscriptionOverlay = activeSheet { activeSheet = nil }
            statusNotice = "演示模式：已保存 \(ChanceryTheme.providerDisplayName(request.provider)) 订阅套餐信息"
            return
        }
        do {
            guard let revision = preview.baseRevision?.trimmingCharacters(in: .whitespacesAndNewlines), !revision.isEmpty else {
                throw ControlClientError.invalidRequest("预览缺少策略修订号，请升级 CLI 后重新预览")
            }
            var bound = request
            bound.expectedRevision = revision
            let applied = try await client.applySubscriptionOverlay(bound)
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            if case .subscriptionOverlay = activeSheet { activeSheet = nil }
            let shown = request.displayName?.trimmingCharacters(in: .whitespacesAndNewlines)
            let label = (shown?.isEmpty == false ? shown! : request.tag)
            statusNotice = "已保存 \(ChanceryTheme.providerDisplayName(request.provider))「\(label)」套餐信息（版本 \(applied.revision.prefix(8))）"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            clearPendingSubscriptionOverlay()
            subscriptionOverlayError = Self.publishError(error)
        }
    }

    func createAndBindApiChannel(
        provider: String,
        tag: String,
        kind: String,
        pricingMode: String,
        multiplier: String?,
        displayName: String?,
        expectedCardShortId: String? = nil,
        expectedBindingGeneration: Int? = nil
    ) async {
        guard !isWriting else { return }
        channelActionError = nil
        let cleanTag = tag.trimmingCharacters(in: .whitespacesAndNewlines)
        guard cleanTag.wholeMatch(of: /[A-Za-z0-9][A-Za-z0-9_+.~-]*/) != nil else {
            channelActionError = "渠道标识只能包含字母、数字、点、下划线或连字符，例如 cist 或 third-party"
            return
        }
        let cleanMult = multiplier?.trimmingCharacters(in: .whitespacesAndNewlines)
        if pricingMode == "cny_per_official_usd" {
            guard let mult = cleanMult,
                  let match = mult.wholeMatch(of: /([0-9]+)(?:\.([0-9]+))?/) else {
                channelActionError = "第三方倍率必须是正十进制数，例如 0.03 或 0.10"
                return
            }
            let intDigits = match.1.drop(while: { $0 == "0" })
            let fracDigits = (match.2 ?? "").reversed().drop(while: { $0 == "0" })
            guard !(intDigits.isEmpty && fracDigits.isEmpty) else {
                channelActionError = "倍率必须大于 0"
                return
            }
            guard intDigits.count <= 18, fracDigits.count <= 12 else {
                channelActionError = "倍率最多支持 18 位整数和 12 位小数"
                return
            }
        }
        let cleanDisplay = displayName?.trimmingCharacters(in: .whitespacesAndNewlines)
        let effectiveDisplay = (cleanDisplay?.isEmpty == false) ? cleanDisplay : nil
        let effectiveMult = pricingMode == "cny_per_official_usd" ? cleanMult : nil
        let shouldSetDefault = (snapshot?.apiChannels?[provider]?.profiles.isEmpty ?? true)
        let bindDecision = ChannelFormRules.createSubmitAction(capturedCardShortId: expectedCardShortId)

        if demoMode {
            let bindsCard = bindDecision == .bindReviewedCard
            let newProfile = ApiChannelProfileSummary(
                tag: cleanTag,
                kind: kind,
                displayName: effectiveDisplay ?? cleanTag,
                pricingMode: pricingMode,
                multiplier: effectiveMult,
                bound: bindsCard,
                isDefault: shouldSetDefault
            )
            let existing = snapshot?.apiChannels?[provider]
            var profiles = (existing?.profiles ?? []).filter { $0.tag != cleanTag }
            profiles.append(newProfile)
            var channels = snapshot?.apiChannels ?? [:]
            channels[provider] = ApiChannelSummary(
                generation: (existing?.generation ?? 0) + (bindsCard ? 1 : 0),
                activeTag: bindsCard ? cleanTag : (existing?.activeTag ?? "unconfigured"),
                activeKind: bindsCard ? kind : existing?.activeKind,
                activeDisplayName: bindsCard ? (effectiveDisplay ?? cleanTag) : existing?.activeDisplayName,
                activePricingMode: bindsCard ? pricingMode : existing?.activePricingMode,
                activeMultiplier: bindsCard ? effectiveMult : existing?.activeMultiplier,
                bindingState: bindsCard ? "matched" : (existing?.bindingState ?? "unconfigured"),
                bindingSource: bindsCard ? "cc_switch" : existing?.bindingSource,
                conflictReason: bindsCard ? nil : existing?.conflictReason,
                profiles: profiles,
                quarantined: existing?.quarantined ?? []
            )
            snapshot?.apiChannels = channels
            if bindsCard, let oldBinding = snapshot?.providerBindings?[provider] {
                snapshot?.providerBindings?[provider] = ProviderBindingSummary(
                    provider: oldBinding.provider,
                    ccStatus: oldBinding.ccStatus,
                    ccCardShortId: oldBinding.ccCardShortId,
                    ccCategory: oldBinding.ccCategory,
                    ccModeHint: oldBinding.ccModeHint,
                    ccCostMultiplierHint: oldBinding.ccCostMultiplierHint,
                    billingModel: "payg",
                    billingSource: oldBinding.billingSource ?? "cc_switch",
                    bindingGeneration: (oldBinding.bindingGeneration ?? 0) + 1,
                    subscriptionTag: nil,
                    apiChannelTag: cleanTag,
                    plan: nil,
                    monthlyFee: nil,
                    currency: nil,
                    bindingChanged: false,
                    invalidationReason: nil,
                    conflictReason: nil,
                    multiplierConfirmed: true,
                    cashBudgetConfigured: oldBinding.cashBudgetConfigured,
                    budgetReminder: !oldBinding.cashBudgetConfigured,
                    needsIdentityReconciliation: oldBinding.needsIdentityReconciliation,
                    displayName: effectiveDisplay ?? oldBinding.displayName,
                    displaySource: "policy"
                )
            }
            statusNotice = bindsCard
                ? "演示模式：已创建并绑定 \(ChanceryTheme.providerDisplayName(provider)) 渠道「\(effectiveDisplay ?? cleanTag)」"
                : "演示模式：已保存 \(ChanceryTheme.providerDisplayName(provider)) 渠道「\(effectiveDisplay ?? cleanTag)」配置（未绑定卡片）"
            return
        }

        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        var profileSaved = false
        do {
            let rev = snapshot?.policy.revision
            let preview = try await client.previewChannelMultiplier(
                provider: provider,
                tag: cleanTag,
                kind: kind,
                pricingMode: pricingMode,
                multiplier: effectiveMult,
                displayName: effectiveDisplay,
                setDefault: shouldSetDefault,
                expectedRevision: rev
            )
            guard epoch == contextEpoch else { return }
            if preview.changed != false {
                _ = try await client.updateChannelMultiplier(
                    provider: provider,
                    tag: cleanTag,
                    kind: kind,
                    pricingMode: pricingMode,
                    multiplier: effectiveMult,
                    displayName: effectiveDisplay,
                    setDefault: shouldSetDefault,
                    expectedRevision: preview.baseRevision ?? rev,
                    apply: true
                )
            }
            profileSaved = true
            guard epoch == contextEpoch else { return }
            if bindDecision == .bindReviewedCard {
                _ = try await client.bindApiChannel(
                    provider: provider,
                    tag: cleanTag,
                    expectedGeneration: snapshot?.apiChannels?[provider]?.generation,
                    expectedCardShortId: expectedCardShortId,
                    expectedBindingGeneration: expectedBindingGeneration
                )
            }
            guard epoch == contextEpoch else { return }
            statusNotice = bindDecision == .bindReviewedCard
                ? "已确认并绑定 \(ChanceryTheme.providerDisplayName(provider)) 渠道「\(effectiveDisplay ?? cleanTag)」"
                : "已保存 \(ChanceryTheme.providerDisplayName(provider)) 渠道「\(effectiveDisplay ?? cleanTag)」配置（未绑定卡片）"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            if profileSaved && Self.isBindingCASFailure(error) {
                statusNotice = "已保存 \(ChanceryTheme.providerDisplayName(provider)) 渠道「\(effectiveDisplay ?? cleanTag)」配置，绑定未完成"
                channelActionError = "渠道配置已保存到 policy.toml，但 CC Switch 当前卡片或绑定状态已变化，因此未绑定。请刷新后重新打开渠道面板，核对当前卡并重新绑定。"
            } else {
                channelActionError = Self.publishError(error)
            }
        }
    }

    func bindActiveApiChannel(
        provider: String,
        tag: String,
        expectedCardShortId: String? = nil,
        expectedBindingGeneration: Int? = nil
    ) async {
        guard !isWriting else { return }
        channelActionError = nil
        guard ChannelFormRules.hasReviewedCard(expectedCardShortId) else {
            channelActionError = "当前未捕获到可核对的 CC Switch 卡片，请刷新后重新打开渠道面板，确认当前卡片再绑定。"
            return
        }
        if demoMode {
            if var ch = snapshot?.apiChannels?[provider] {
                let target = ch.profiles.first { $0.tag == tag }
                let updatedProfiles = ch.profiles.map { p in
                    ApiChannelProfileSummary(
                        tag: p.tag, kind: p.kind, displayName: p.displayName,
                        pricingMode: p.pricingMode, multiplier: p.multiplier,
                        bound: p.tag == tag ? true : p.bound, isDefault: p.isDefault
                    )
                }
                ch = ApiChannelSummary(
                    generation: ch.generation + 1,
                    activeTag: tag,
                    activeKind: target?.kind ?? ch.activeKind,
                    activeDisplayName: target?.displayName ?? tag,
                    activePricingMode: target?.pricingMode ?? ch.activePricingMode,
                    activeMultiplier: target?.multiplier,
                    bindingState: "matched",
                    bindingSource: "cc_switch",
                    conflictReason: nil,
                    profiles: updatedProfiles,
                    quarantined: ch.quarantined
                )
                snapshot?.apiChannels?[provider] = ch
            }
            statusNotice = "演示模式：已将当前 CC Switch 卡片绑定到 \(tag)"
            return
        }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        do {
            let expectedGen = snapshot?.apiChannels?[provider]?.generation
            let res = try await client.bindApiChannel(
                provider: provider,
                tag: tag,
                expectedGeneration: expectedGen,
                expectedCardShortId: expectedCardShortId,
                expectedBindingGeneration: expectedBindingGeneration
            )
            guard epoch == contextEpoch else { return }
            statusNotice = "已将当前 CC Switch 卡片映射到 \(ChanceryTheme.providerDisplayName(provider)) · \(res.tag)"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            channelActionError = Self.isBindingCASFailure(error)
                ? "CC Switch 当前卡片或绑定状态已变化，本次未绑定。请刷新后重新打开渠道面板，核对当前卡再试。"
                : Self.publishError(error)
        }
    }

    private static func isBindingCASFailure(_ error: Error) -> Bool {
        guard let clientError = error as? ControlClientError,
              case .commandFailed(_, let detail) = clientError else { return false }
        let lower = detail.lowercased()
        return lower.contains("cc_switch_card_changed") || lower.contains("stale_binding_generation")
    }

    func updateChannelMultiplier(provider: String, profile: ApiChannelProfileSummary, newMultiplier: String) async {
        guard !isWriting else { return }
        channelActionError = nil
        let trimmed = newMultiplier.trimmingCharacters(in: .whitespacesAndNewlines)
        guard let match = trimmed.wholeMatch(of: /([0-9]+)(?:\.([0-9]+))?/) else {
            channelActionError = "倍率必须是正十进制数，例如 0.03 或 0.10"
            return
        }
        let intDigits = match.1.drop(while: { $0 == "0" })
        let fracDigits = (match.2 ?? "").reversed().drop(while: { $0 == "0" })
        guard !(intDigits.isEmpty && fracDigits.isEmpty) else {
            channelActionError = "倍率必须大于 0"
            return
        }
        guard intDigits.count <= 18, fracDigits.count <= 12 else {
            channelActionError = "倍率最多支持 18 位整数和 12 位小数"
            return
        }
        if demoMode {
            if let ch = snapshot?.apiChannels?[provider] {
                let updatedProfiles = ch.profiles.map { p in
                    p.tag == profile.tag
                        ? ApiChannelProfileSummary(tag: p.tag, kind: p.kind, displayName: p.displayName,
                                                   pricingMode: p.pricingMode, multiplier: trimmed,
                                                   bound: p.bound, isDefault: p.isDefault)
                        : p
                }
                snapshot?.apiChannels?[provider] = ApiChannelSummary(
                    generation: ch.generation,
                    activeTag: ch.activeTag,
                    activeKind: ch.activeKind,
                    activeDisplayName: ch.activeDisplayName,
                    activePricingMode: ch.activePricingMode,
                    activeMultiplier: ch.activeTag == profile.tag ? trimmed : ch.activeMultiplier,
                    bindingState: ch.bindingState,
                    bindingSource: ch.bindingSource,
                    conflictReason: ch.conflictReason,
                    profiles: updatedProfiles,
                    quarantined: ch.quarantined
                )
            }
            statusNotice = "演示模式：已更新 \(profile.displayName ?? profile.tag) 倍率为 \(trimmed)（历史记录保持原值）"
            return
        }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        do {
            let rev = snapshot?.policy.revision
            // Preflight preview first so policy validation runs before applying.
            let preview = try await client.previewChannelMultiplier(
                provider: provider, tag: profile.tag, kind: profile.kind,
                pricingMode: profile.pricingMode, multiplier: trimmed,
                displayName: profile.displayName, expectedRevision: rev
            )
            guard epoch == contextEpoch else { return }
            if preview.changed == false {
                statusNotice = "\(profile.displayName ?? profile.tag) 倍率已是 \(trimmed)，无需重复保存"
                return
            }
            _ = try await client.updateChannelMultiplier(
                provider: provider, tag: profile.tag, kind: profile.kind,
                pricingMode: profile.pricingMode, multiplier: trimmed,
                displayName: profile.displayName, expectedRevision: preview.baseRevision ?? rev, apply: true
            )
            guard epoch == contextEpoch else { return }
            statusNotice = "已更新 \(profile.displayName ?? profile.tag) 倍率为 \(trimmed)（仅对后续调用生效）"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            channelActionError = Self.publishError(error)
        }
    }

    func previewApiChannelClaim(provider: String, bucket: String, targetTag: String, multiplier: String?) async {
        guard !isWriting else { return }
        channelActionError = nil
        pendingChannelClaimPreview = nil
        if demoMode {
            let ch = snapshot?.apiChannels?[provider]
            let target = ch?.profiles.first { $0.tag == targetTag }
            pendingChannelClaimPreview = ChannelClaimResult(
                provider: provider, bucket: bucket, targetTag: targetTag,
                targetKind: target?.kind, targetPricingMode: target?.pricingMode,
                effectiveMultiplier: multiplier ?? target?.multiplier,
                generation: ch?.generation ?? 0, matchedUnits: 2,
                currentBookedCny: "1.20", projectedCny: "0.36", deltaCny: "-0.84",
                changesActiveChannel: false, applied: false, claimDigest: nil
            )
            return
        }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        do {
            let preview = try await client.claimApiChannel(
                provider: provider, bucket: bucket, targetTag: targetTag,
                multiplier: multiplier, apply: false
            )
            guard epoch == contextEpoch else { return }
            pendingChannelClaimPreview = preview
        } catch {
            guard epoch == contextEpoch else { return }
            channelActionError = Self.formError(error)
        }
    }

    func applyApiChannelClaim(provider: String, bucket: String, targetTag: String, multiplier: String?) async {
        guard !isWriting, let preview = pendingChannelClaimPreview else { return }
        channelActionError = nil
        if demoMode {
            if let ch = snapshot?.apiChannels?[provider] {
                snapshot?.apiChannels?[provider] = ApiChannelSummary(
                    generation: ch.generation + 1,
                    activeTag: ch.activeTag, activeKind: ch.activeKind,
                    activeDisplayName: ch.activeDisplayName, activePricingMode: ch.activePricingMode,
                    activeMultiplier: ch.activeMultiplier, bindingState: ch.bindingState,
                    bindingSource: ch.bindingSource, conflictReason: ch.conflictReason,
                    profiles: ch.profiles,
                    quarantined: ch.quarantined.filter { $0.bucket != bucket }
                )
            }
            pendingChannelClaimPreview = nil
            statusNotice = "演示模式：已认领历史隔离记录至 \(targetTag)（未改变当前活跃渠道）"
            return
        }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        do {
            _ = try await client.claimApiChannel(
                provider: provider, bucket: bucket, targetTag: targetTag,
                multiplier: multiplier, expectedGeneration: preview.generation, apply: true
            )
            guard epoch == contextEpoch else { return }
            pendingChannelClaimPreview = nil
            statusNotice = "已完成历史隔离记录认领至 \(targetTag)（当前活跃渠道不变）"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            channelActionError = Self.publishError(error)
        }
    }

    func applyPendingBudget(current: BudgetUpdateRequest) async {
        guard !isWriting else { return }
        guard !connectionState.isLegacyMode, let request = pendingBudgetRequest,
              request == current, let preview = pendingBudgetPreview else {
            clearPendingBudget()
            previewError = "表单或连接已变更，请重新预览"
            return
        }
        guard preview.changed != false else { return }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        if demoMode {
            applyDemoBudget(request)
            advanceEpoch()
            if case .budget = activeSheet { activeSheet = nil }
            statusNotice = request.clear
                ? "演示模式：已模拟清空 \(ChanceryTheme.providerDisplayName(request.provider)) 预算"
                : "演示模式：已模拟发布 \(ChanceryTheme.providerDisplayName(request.provider)) 预算（不会写入真实状态根）"
            return
        }
        do {
            guard let revision = preview.baseRevision?.trimmingCharacters(in: .whitespacesAndNewlines), !revision.isEmpty else {
                throw ControlClientError.invalidRequest("预览缺少策略修订号，请升级 CLI 后重新预览")
            }
            var bound = request
            bound.expectedRevision = revision
            let applied = try await client.applyBudget(bound)
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            if case .budget = activeSheet { activeSheet = nil }
            statusNotice = request.clear
                ? "已清空 \(ChanceryTheme.providerDisplayName(request.provider)) 预算（版本 \(applied.revision.prefix(8))）"
                : "已发布 \(ChanceryTheme.providerDisplayName(request.provider)) 预算（版本 \(applied.revision.prefix(8))）"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            clearPendingBudget()
            previewError = Self.publishError(error)
        }
    }

    private func decideObservation(id: String, confirm: Bool) async {
        let epoch = contextEpoch
        if demoMode {
            guard let snap = snapshot, let obs = snap.observationsPending else { return }
            let remaining = obs.items.filter { $0.id != id }
            snapshot?.observationsPending = ObservationsPending(count: remaining.count, items: remaining)
            advanceEpoch()
            statusNotice = confirm ? "演示模式：已确认该体感偏差并入档" : "演示模式：已忽略该体感偏差"
            return
        }
        do {
            let result = try await client.decideObservation(id: id, confirm: confirm, apply: true)
            guard result.applied else { throw ControlClientError.invalidRequest("CLI 未确认该审核操作已生效") }
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            let remaining = snapshot?.observationsPending?.items.filter { $0.id != id } ?? []
            snapshot?.observationsPending = ObservationsPending(count: remaining.count, items: remaining)
            statusNotice = confirm ? "已确认并脱敏记录到 model-observations.md" : "已忽略该体感偏差条目"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            activeDiagnostic = toDiagnostic(error)
        }
    }

    private func reconcileNotice(manual: Bool) {
        if manual {
            statusNotice = nil
        } else if let noticeRuleID, activeRule(noticeRuleID) == nil {
            statusNotice = nil
        }
    }

    func dismissNotice() {
        statusNotice = nil
    }

    func switchSubscriptionTag(provider: String, tag: String) async {
        guard !isWriting, !connectionState.isLegacyMode else { return }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        if demoMode {
            guard var tagsMap = snapshot?.subscriptionTags, let current = tagsMap[provider] else { return }
            let updatedTags = current.tags.map { item in
                SubscriptionTagItem(
                    tag: item.tag,
                    displayName: item.displayName,
                    plan: item.plan,
                    billingModel: item.billingModel,
                    monthlyFee: item.monthlyFee,
                    currency: item.currency,
                    active: item.tag == tag,
                    declared: item.declared,
                    fingerprintBound: item.fingerprintBound,
                    sampleCount: item.sampleCount,
                    pageCount: item.pageCount,
                    latestObservedUs: item.latestObservedUs
                )
            }
            let chosenLabel = current.displayName(for: tag)
            tagsMap[provider] = ProviderSubscriptionTags(
                activeTag: tag,
                activeDisplayName: chosenLabel,
                quarantined: false,
                generation: (current.generation ?? 1) + 1,
                tags: updatedTags,
                untaggedBuckets: current.untaggedBuckets
            )
            snapshot?.subscriptionTags = tagsMap
            advanceEpoch()
            statusNotice = "演示模式：已切换 \(ChanceryTheme.providerDisplayName(provider)) 当前订阅为 \(chosenLabel)"
            return
        }
        do {
            let result = try await client.switchSubscriptionTag(
                provider: provider,
                tag: tag,
                routeId: effectiveRouteId
            )
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            let chosen = result.activeTag ?? tag
            let chosenLabel = snapshot?.subscriptionTags?[provider]?.displayName(for: chosen) ?? chosen
            statusNotice = "已将 \(ChanceryTheme.providerDisplayName(provider)) 切换至订阅「\(chosenLabel)」"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            activeDiagnostic = toDiagnostic(error)
        }
    }

    func claimUntaggedBucket(provider: String, untaggedTag: String, targetTag: String) async {
        guard !isWriting, !connectionState.isLegacyMode else { return }
        let epoch = contextEpoch
        isWriting = true
        defer { isWriting = false }
        if demoMode {
            guard var tagsMap = snapshot?.subscriptionTags, let current = tagsMap[provider] else { return }
            let claimed = current.untaggedBuckets.first { $0.bucket == untaggedTag }
            let remainingBuckets = current.untaggedBuckets.filter { $0.bucket != untaggedTag }
            let mergedSamples = claimed?.sampleCount ?? 0
            let nextActive = current.quarantined ? targetTag : (current.activeTag ?? targetTag)
            let updatedTags = current.tags.map { item in
                SubscriptionTagItem(
                    tag: item.tag,
                    displayName: item.displayName,
                    plan: item.plan,
                    billingModel: item.billingModel,
                    monthlyFee: item.monthlyFee,
                    currency: item.currency,
                    active: item.tag == nextActive,
                    declared: item.declared,
                    fingerprintBound: item.tag == targetTag ? true : item.fingerprintBound,
                    sampleCount: item.tag == targetTag ? (item.sampleCount + mergedSamples) : item.sampleCount,
                    pageCount: item.pageCount,
                    latestObservedUs: item.latestObservedUs
                )
            }
            let targetLabel = current.displayName(for: targetTag)
            tagsMap[provider] = ProviderSubscriptionTags(
                activeTag: nextActive,
                activeDisplayName: current.displayName(for: nextActive),
                quarantined: false,
                generation: (current.generation ?? 1) + 1,
                tags: updatedTags,
                untaggedBuckets: remainingBuckets
            )
            snapshot?.subscriptionTags = tagsMap
            advanceEpoch()
            statusNotice = "演示模式：已将 \(mergedSamples) 条未归属样本无损并入「\(targetLabel)」"
            return
        }
        do {
            let result = try await client.claimUntaggedBucket(
                provider: provider,
                untaggedTag: untaggedTag,
                targetTag: targetTag
            )
            guard epoch == contextEpoch else { return }
            advanceEpoch()
            let merged = result.mergedSamples ?? 0
            let dst = result.targetTag ?? targetTag
            let dstLabel = snapshot?.subscriptionTags?[provider]?.displayName(for: dst) ?? dst
            statusNotice = "已将未归属观测无损并入「\(dstLabel)」（合并 \(merged) 条样本）"
            await refreshSnapshot()
        } catch {
            guard epoch == contextEpoch else { return }
            activeDiagnostic = toDiagnostic(error)
        }
    }

    private func toDiagnostic(_ error: Error) -> ConnectionDiagnostic {
        if let clientError = error as? ControlClientError {
            return clientError.toDiagnostic(binaryPath: binaryPath, stateDir: stateDir)
        }
        return ConnectionDiagnostic(
            kind: .commandFailed,
            title: error.localizedDescription,
            guidance: "请检查连接设置或稍后重试。",
            rawDetail: String(describing: error)
        )
    }

    private func applyDemoBudget(_ request: BudgetUpdateRequest) {
        guard var snap = snapshot else { return }
        let provider = request.provider
        var budgets = snap.policy.effectiveBudgets
        let config = BudgetConfig(merging: request, into: budgets[provider])
        budgets[provider] = request.clear ? nil : config
        snap.policy.budgets = budgets
        var usage = snap.recentUsage[provider] ?? ProviderRecentUsage()
        let periodSpecs: [(String, String?, String?)] = [
            ("24h", config.maxCostCny24h, config.maxCostUsd24h),
            ("7d", config.maxCostCny7d, config.maxCostUsd7d),
            ("month", config.maxCostCnyMonth, config.maxCostUsdMonth),
        ]
        let fx = MoneyFormatter.validFXRate(activeFXRate) ?? Decimal(string: "6.6808")!
        let windows = periodSpecs.compactMap { period, cnyLim, usdLim -> CostBudgetWindow? in
            let previous = usage.costBudget?.windows?.first { $0.period == period }
            if let cnyLim, let amount = MoneyFormatter.decimal(cnyLim), amount > 0 {
                let spent = MoneyFormatter.decimal(previous?.accountedAmount) ?? 0
                let remaining = max(0, amount - spent)
                return CostBudgetWindow(
                    period: period,
                    limitUsd: MoneyFormatter.formatNumber(amount / fx),
                    state: remaining <= 0 ? "exhausted" : "ok",
                    coverage: "complete",
                    budgetCurrency: "CNY",
                    limitAmount: cnyLim,
                    accountedAmount: MoneyFormatter.formatNumber(spent),
                    groundedAmount: MoneyFormatter.formatNumber(spent),
                    estimatedUngroundedAmount: "0",
                    ungroundedOpCount: 0,
                    reservedAmount: "0",
                    unresolvedAmount: "0",
                    availableAmount: MoneyFormatter.formatNumber(remaining),
                    remainingUpperBoundAmount: MoneyFormatter.formatNumber(remaining),
                    bookedCashCny: MoneyFormatter.formatNumber(spent),
                    channelBreakdown: previous?.channelBreakdown,
                    accountedUsd: MoneyFormatter.formatNumber(spent / fx),
                    remainingUpperBoundUsd: MoneyFormatter.formatNumber(remaining / fx),
                    costBasis: "adjusted",
                    displayCurrency: "CNY",
                    fxRate: MoneyFormatter.formatNumber(fx)
                )
            }
            if let usdLim, let amount = MoneyFormatter.decimal(usdLim), amount > 0 {
                let cost = previous?.spentUsd ?? "0"
                let remaining = max(0, amount - (MoneyFormatter.decimal(cost) ?? 0))
                return CostBudgetWindow(
                    period: period,
                    limitUsd: usdLim,
                    state: remaining <= 0 ? "exhausted" : "ok",
                    coverage: "complete",
                    budgetCurrency: "USD",
                    limitAmount: usdLim,
                    accountedAmount: cost,
                    groundedAmount: cost,
                    availableAmount: MoneyFormatter.formatNumber(remaining),
                    remainingUpperBoundAmount: MoneyFormatter.formatNumber(remaining),
                    accountedUsd: cost,
                    remainingUpperBoundUsd: MoneyFormatter.formatNumber(remaining),
                    unpricedOrUnsettled: 0
                )
            }
            return nil
        }
        usage.costBudget = request.clear || windows.isEmpty ? nil : CostBudgetStatus(timezone: config.timezone, windows: windows)
        if request.clear && usage == ProviderRecentUsage() {
            snap.recentUsage.removeValue(forKey: provider)
        } else {
            snap.recentUsage[provider] = usage
        }
        snapshot = snap
    }

    static func estimateDemoDuration(_ text: String) -> Int {
        let lower = text.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        let units: [Character: Int] = ["s": 1, "m": 60, "h": 3600, "d": 86400]
        guard let suffix = lower.last, let factor = units[suffix],
              let value = Int(lower.dropLast()), value > 0, value <= Int.max / factor else { return 7200 }
        return value * factor
    }
}

enum SampleSnapshot {
    static func makeHistory(now: Date) -> [TemporaryRule] {
        return [
            TemporaryRule(
                id: "hist0001aaaa2222bbbb3333cccc4444",
                status: "expired",
                kind: "deny",
                provider: "kimi",
                createdAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-28_800)),
                expiresAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-14_400)),
                remainingSeconds: 0
            ),
            TemporaryRule(
                id: "hist0002dddd5555eeee6666ffff7777",
                status: "revoked",
                kind: "concurrency_cap",
                provider: "codex",
                maxActive: 1,
                createdAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-10_800)),
                expiresAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-3_600)),
                remainingSeconds: 0,
                revokedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-5_400))
            ),
        ]
    }

    static func make(now: Date) -> ControlSnapshot {
        let created = CountdownFormatter.formatISO8601(now.addingTimeInterval(-1_800))
        let expiry1 = CountdownFormatter.formatISO8601(now.addingTimeInterval(5_400))
        let expiry2 = CountdownFormatter.formatISO8601(now.addingTimeInterval(14_400))

        return ControlSnapshot(
            contractVersion: "control-plane/1",
            controlCapabilities: ControlCapabilities(),
            stateRootId: "demo-modeb-root",
            asOf: CountdownFormatter.formatISO8601(now),
            health: ControlHealth(status: "ok"),
            policy: PolicySummary(
                revision: "a1b2c3d4",
                source: "policy_file",
                activeOverrides: [
                    TemporaryRule(
                        id: "11112222333344445555666677778888",
                        status: "active",
                        kind: "deny",
                        provider: "agy",
                        model: "claude-opus-5-5",
                        createdAt: created,
                        expiresAt: expiry1,
                        remainingSeconds: 5_400
                    ),
                    TemporaryRule(
                        id: "aaaa2222bbbb4444cccc6666dddd8888",
                        status: "active",
                        kind: "concurrency_cap",
                        provider: "codex",
                        maxActive: 1,
                        createdAt: created,
                        expiresAt: expiry2,
                        remainingSeconds: 14_400
                    ),
                ],
                capabilities: CapabilityPolicySummary(
                    tiers: [
                        CapabilityTierSummary(
                            id: "engineering_review",
                            qualified: [
                                ModelSpecSummary(model: "gpt-6.3-astra", effort: "high"),
                                ModelSpecSummary(model: "claude-opus-5-5", effort: "high"),
                                ModelSpecSummary(model: "gemini-4-neon", effort: "high"),
                            ]
                        ),
                        CapabilityTierSummary(
                            id: "fast_research",
                            qualified: [
                                ModelSpecSummary(model: "claude-haiku-4-5", effort: "medium"),
                                ModelSpecSummary(model: "kimi-code/k3.1-pro-highspeed", effort: "medium"),
                            ]
                        ),
                    ],
                    hardBans: [
                        HardBanSummary(
                            selector: SelectorSummary(provider: "kimi"),
                            disallowedTiers: ["engineering_review", "final_acceptance"],
                            maxContextTokens: nil,
                            reason: "不用于大型工程验收或最终独立复核"
                        ),
                        HardBanSummary(
                            selector: SelectorSummary(model: "claude-haiku-*"),
                            disallowedTiers: nil,
                            maxContextTokens: 100_000,
                            reason: "超过 100K 上下文时质量显著退化"
                        ),
                    ],
                    caveats: [
                        CaveatSummary(
                            selector: SelectorSummary(model: "gpt-6.3-astra"),
                            conditions: ["screenshot_visual_inspection"],
                            code: "screenshot_accuracy_caveat",
                            note: "截图细节核查存在已知缺陷，需人工或替代模型复核"
                        ),
                    ]
                ),
                budgets: [
                    "dsh": BudgetConfig(merging: BudgetUpdateRequest(
                        provider: "dsh", maxCostCny7d: "50.00", maxCostCnyMonth: "100.00", timezone: "Asia/Shanghai"
                    )),
                    "grok": BudgetConfig(merging: BudgetUpdateRequest(
                        provider: "grok", maxCostCny7d: "50.00", maxCostCnyMonth: "100.00", timezone: "Asia/Shanghai"
                    )),
                ]
            ),
            slots: SlotsSummary(
                active: 1,
                limit: 4,
                uncertain: 0,
                open: 2,
                maxOpen: 8,
                waiting: 0,
                providers: [
                    "codex": ProviderSlotSummary(active: 1, limit: 2, waiting: 0, burst: 1, burstAvailable: 0),
                    "agy": ProviderSlotSummary(active: 0, limit: 2, waiting: 0, burst: 1, burstAvailable: 1),
                    "kimi": ProviderSlotSummary(active: 0, limit: 2, waiting: 0, burst: 1, burstAvailable: 1),
                    "dsh": ProviderSlotSummary(active: 0, limit: 2, waiting: 0, burst: 1, burstAvailable: 1),
                ]
            ),
            tasks: [
                TaskSummary(
                    taskId: "t-demo-codex-01",
                    operationId: "op-demo-01",
                    provider: "codex",
                    state: "running",
                    attention: "in_flight",
                    elapsedSeconds: 184,
                    slotState: "executing",
                    delegation: TaskDelegationMetadata(
                        depth: 1,
                        parentTaskId: nil,
                        nestedDelegation: "deny",
                        sameFamily: false,
                        origin: "chancery_created",
                        state: "active",
                        deliverTo: "lead"
                    ),
                    model: "gpt-6.3-astra",
                    reasoningEffort: "high",
                    workspace: "~/Projects/agent-chancery",
                    label: "跨模块契约独立复核"
                ),
            ],
            waitingForApproval: 0,
            recentUsage: [
                "dsh": ProviderRecentUsage(
                    runs5h: 2,
                    tokens5h: 48_200,
                    runs24h: 5,
                    tokens24h: 112_000,
                    costBudget: CostBudgetStatus(
                        timezone: "Asia/Shanghai",
                        windows: [
                            CostBudgetWindow(
                                period: "7d",
                                limitUsd: "7.48",
                                state: "ok",
                                coverage: "estimated_gaps",
                                budgetCurrency: "CNY",
                                limitAmount: "50.00",
                                accountedAmount: "14.80",
                                groundedAmount: "13.20",
                                estimatedUngroundedAmount: "1.60",
                                ungroundedOpCount: 1,
                                ungroundedWarning: true,
                                reservedAmount: "1.20",
                                unresolvedAmount: "0",
                                availableAmount: "34.00",
                                remainingUpperBoundAmount: "35.20",
                                usageFraction: "0.296",
                                bookedCashCny: "13.20",
                                channelBreakdown: [
                                    ChannelBreakdownEntry(
                                        tag: "official", kind: "official", displayName: "DeepSeek 官方 API",
                                        pricingMode: "official_cny_table", records: 12,
                                        officialUsd: "1.98", cashCny: "13.20", cashUsd: "1.98"
                                    ),
                                ],
                                accountedUsd: "2.22",
                                remainingUpperBoundUsd: "5.27",
                                costBasis: "adjusted",
                                displayCurrency: "CNY",
                                fxRate: "6.6808"
                            ),
                            CostBudgetWindow(
                                period: "month",
                                limitUsd: "14.97",
                                state: "ok",
                                coverage: "estimated_gaps",
                                budgetCurrency: "CNY",
                                limitAmount: "100.00",
                                accountedAmount: "31.50",
                                groundedAmount: "29.90",
                                estimatedUngroundedAmount: "1.60",
                                ungroundedOpCount: 1,
                                ungroundedWarning: true,
                                reservedAmount: "1.20",
                                unresolvedAmount: "0",
                                availableAmount: "67.30",
                                remainingUpperBoundAmount: "68.50",
                                usageFraction: "0.315",
                                bookedCashCny: "29.90",
                                channelBreakdown: [
                                    ChannelBreakdownEntry(
                                        tag: "official", kind: "official", displayName: "DeepSeek 官方 API",
                                        pricingMode: "official_cny_table", records: 34,
                                        officialUsd: "4.48", cashCny: "29.90", cashUsd: "4.48"
                                    ),
                                ],
                                accountedUsd: "4.72",
                                remainingUpperBoundUsd: "10.25",
                                costBasis: "adjusted",
                                displayCurrency: "CNY",
                                fxRate: "6.6808"
                            ),
                        ]
                    )
                ),
                "grok": ProviderRecentUsage(
                    runs5h: 1,
                    tokens5h: 18_400,
                    runs24h: 3,
                    tokens24h: 64_500,
                    costBudget: CostBudgetStatus(
                        timezone: "Asia/Shanghai",
                        windows: [
                            CostBudgetWindow(
                                period: "7d",
                                limitUsd: "7.48",
                                state: "ok",
                                coverage: "complete",
                                budgetCurrency: "CNY",
                                limitAmount: "50.00",
                                accountedAmount: "1.30",
                                groundedAmount: "1.30",
                                estimatedUngroundedAmount: "0",
                                ungroundedOpCount: 0,
                                reservedAmount: "0.15",
                                unresolvedAmount: "0",
                                availableAmount: "48.55",
                                remainingUpperBoundAmount: "48.70",
                                usageFraction: "0.026",
                                bookedCashCny: "1.30",
                                channelBreakdown: [
                                    ChannelBreakdownEntry(
                                        tag: "primary", kind: "third_party", displayName: "Grok 主力渠道",
                                        pricingMode: "cny_per_official_usd", multiplier: "0.03",
                                        records: 4, officialUsd: "10.00", cashCny: "0.30", cashUsd: "0.04"
                                    ),
                                    ChannelBreakdownEntry(
                                        tag: "backup", kind: "third_party", displayName: "Grok 备用渠道",
                                        pricingMode: "cny_per_official_usd", multiplier: "0.10",
                                        records: 2, officialUsd: "10.00", cashCny: "1.00", cashUsd: "0.15"
                                    ),
                                ],
                                accountedUsd: "0.19",
                                remainingUpperBoundUsd: "7.29",
                                costBasis: "adjusted",
                                displayCurrency: "CNY",
                                fxRate: "6.6808"
                            ),
                            CostBudgetWindow(
                                period: "month",
                                limitUsd: "14.97",
                                state: "ok",
                                coverage: "complete",
                                budgetCurrency: "CNY",
                                limitAmount: "100.00",
                                accountedAmount: "1.30",
                                groundedAmount: "1.30",
                                estimatedUngroundedAmount: "0",
                                ungroundedOpCount: 0,
                                reservedAmount: "0.15",
                                unresolvedAmount: "0",
                                availableAmount: "98.55",
                                remainingUpperBoundAmount: "98.70",
                                usageFraction: "0.013",
                                bookedCashCny: "1.30",
                                channelBreakdown: [
                                    ChannelBreakdownEntry(
                                        tag: "primary", kind: "third_party", displayName: "Grok 主力渠道",
                                        pricingMode: "cny_per_official_usd", multiplier: "0.03",
                                        records: 4, officialUsd: "10.00", cashCny: "0.30", cashUsd: "0.04"
                                    ),
                                    ChannelBreakdownEntry(
                                        tag: "backup", kind: "third_party", displayName: "Grok 备用渠道",
                                        pricingMode: "cny_per_official_usd", multiplier: "0.10",
                                        records: 2, officialUsd: "10.00", cashCny: "1.00", cashUsd: "0.15"
                                    ),
                                ],
                                accountedUsd: "0.19",
                                remainingUpperBoundUsd: "14.77",
                                costBasis: "adjusted",
                                displayCurrency: "CNY",
                                fxRate: "6.6808"
                            ),
                        ]
                    )
                ),
            ],
            apiChannels: [
                "grok": ApiChannelSummary(
                    generation: 2,
                    activeTag: "primary",
                    activeKind: "third_party",
                    activeDisplayName: "Grok 主力渠道",
                    activePricingMode: "cny_per_official_usd",
                    activeMultiplier: "0.03",
                    bindingState: "matched",
                    bindingSource: "cc_switch",
                    profiles: [
                        ApiChannelProfileSummary(
                            tag: "primary", kind: "third_party", displayName: "Grok 主力渠道",
                            pricingMode: "cny_per_official_usd", multiplier: "0.03", bound: true, isDefault: true
                        ),
                        ApiChannelProfileSummary(
                            tag: "backup", kind: "third_party", displayName: "Grok 备用渠道",
                            pricingMode: "cny_per_official_usd", multiplier: "0.10", bound: true, isDefault: false
                        ),
                    ]
                ),
                "dsh": ApiChannelSummary(
                    generation: 1,
                    activeTag: "official",
                    activeKind: "official",
                    activeDisplayName: "DeepSeek 官方 API",
                    activePricingMode: "official_cny_table",
                    bindingState: "matched",
                    bindingSource: "policy_default",
                    profiles: [
                        ApiChannelProfileSummary(
                            tag: "official", kind: "official", displayName: "DeepSeek 官方 API",
                            pricingMode: "official_cny_table", bound: true, isDefault: true
                        ),
                    ]
                ),
            ],
            taskUsage: [
                TaskUsageEntry(
                    provider: "codex",
                    model: "gpt-6.3-astra",
                    effort: "high",
                    sampleTasks: 24,
                    sharedSubscription: true,
                    meanTokens: 5_824_412,
                    p90Tokens: 9_964_415,
                    meanOperationSecondsPerTask: 786.7
                ),
                TaskUsageEntry(
                    provider: "agy",
                    model: "gemini-4-neon",
                    effort: "high",
                    sampleTasks: 12,
                    sharedSubscription: true,
                    meanTokens: 1_420_000,
                    p90Tokens: 2_380_000,
                    meanOperationSecondsPerTask: 245.0
                ),
                TaskUsageEntry(
                    provider: "kimi",
                    model: "kimi-code/k3.1-pro-highspeed",
                    effort: "medium",
                    sampleTasks: 9,
                    sharedSubscription: true,
                    meanTokens: 640_000,
                    p90Tokens: 1_120_000,
                    meanOperationSecondsPerTask: 132.4
                ),
            ],
            programs: [
                "codex": ProgramStatus(status: "ok", version: "0.177.4", observedAt: created, source: "startup"),
                "agy": ProgramStatus(status: "ok", version: "1.5.30", observedAt: created, source: "startup"),
                "kimi": ProgramStatus(status: "ok", version: "2.10.0", observedAt: created, source: "startup"),
                "dsh": ProgramStatus(status: "ok", version: "0.9.1", observedAt: created, source: "startup"),
            ],
            nativeQuota: [
                "codex": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: created,
                    quotaScope: "shared_modeb_cache",
                    groups: [
                        QuotaGroup(
                            group: "codex",
                            state: "healthy",
                            advisory: "pacing_ok",
                            windows: [
                                QuotaWindow(slot: "primary", remainingPercent: 76.5, resetsAt: expiry2, rolling: false, pacingRatio: 0.58, exhaustsBeforeReset: false),
                            ]
                        ),
                    ]
                ),
                "agy": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: created,
                    quotaScope: "shared_modeb_cache",
                    groups: [
                        QuotaGroup(
                            group: "claude_gpt",
                            state: "ok",
                            advisory: "ahead",
                            windows: [
                                QuotaWindow(slot: "5h", remainingPercent: 100.0, resetsAt: expiry1, rolling: false, pacingRatio: 0.25, paceState: "under_pace", exhaustsBeforeReset: false),
                                QuotaWindow(slot: "7d", remainingPercent: 39.3, resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(414_000)), durationMinutes: 10080, elapsedPercent: 31.55, pacingRatio: 1.92, paceState: "ahead", exhaustsBeforeReset: false),
                            ]
                        ),
                        QuotaGroup(
                            group: "gemini",
                            state: "caution",
                            advisory: "exhausts_before_reset",
                            windows: [
                                QuotaWindow(slot: "5h", remainingPercent: 21.0, resetsAt: expiry2, rolling: false, pacingRatio: 1.45, paceState: "fast", exhaustsBeforeReset: true, projectedExhaustAt: expiry1),
                                QuotaWindow(slot: "7d", remainingPercent: 84.5, resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(432_000)), rolling: false, pacingRatio: 0.78, paceState: "on_pace", exhaustsBeforeReset: false),
                            ]
                        ),
                    ]
                ),
                "kimi": NativeQuotaProvider(
                    freshness: "stale",
                    observedAt: created,
                    quotaScope: "shared_modeb_cache",
                    groups: [
                        QuotaGroup(
                            group: "default",
                            state: "unknown",
                            advisory: "unknown",
                            windows: [
                                QuotaWindow(slot: "5h", remainingPercent: 100.0, resetsAt: nil, rolling: true, resetState: "rolling"),
                                QuotaWindow(slot: "7d", remainingPercent: 39.3, resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(414_000)), durationMinutes: 10080, paceState: "unknown"),
                            ]
                        ),
                    ]
                ),
            ],
            quotaScope: "shared_modeb_cache",
            observationsPending: ObservationsPending(
                count: 1,
                items: [
                    ObservationItem(
                        id: "obs-demo-01",
                        date: "2026-12-14",
                        scenario: "engineering_review",
                        modelSpec: "gpt-6.3-astra [high]",
                        summary: "跨文件协议审查检出率高于预期，适合继续担任主力复核。",
                        evidenceRef: "review/demo-01"
                    ),
                ]
            ),
            delegations: [
                DelegationNode(
                    delegationId: "del-root-1",
                    parentDelegationId: nil,
                    sessionId: "codex-thread-01",
                    provider: "codex",
                    model: "gpt-6.3-astra",
                    effort: "high",
                    depth: 1,
                    deliverTo: "lead",
                    state: "active",
                    origin: "chancery_created",
                    taskId: "t-demo-codex-01", inFlight: true, taskState: "running",
                    businessOutcome: "pending", workspace: "~/Projects/agent-chancery", acceptedAt: created
                ),
                DelegationNode(
                    delegationId: "del-sub-2",
                    parentDelegationId: "del-root-1",
                    sessionId: "agy-conv-02",
                    provider: "agy",
                    model: "claude-sonnet-5-5",
                    effort: "medium",
                    depth: 2,
                    deliverTo: "del-root-1",
                    state: "taken_over",
                    origin: "user_owned", taskId: "t-demo-agy-02", inFlight: false,
                    taskState: "completed", businessOutcome: "succeeded", workspace: "~/Projects/dashboard"
                ),
                DelegationNode(
                    delegationId: "del-3", sessionId: "kimi-03", provider: "kimi",
                    model: "kimi-code/k3.1-pro-highspeed", depth: 1, deliverTo: "lead",
                    state: "historical", origin: "user_attached", taskId: "t-demo-kimi-03",
                    inFlight: false, taskState: "cancelled", businessOutcome: "failed", workspace: "~/Projects/dashboard"
                ),
                DelegationNode(
                    delegationId: "del-4", provider: "dsh", model: #"["deepseek-account","deepseek-v4-pro"]"#,
                    depth: 1, deliverTo: "lead", state: "closed", origin: "chancery_created",
                    taskId: "t-demo-dsh-04", inFlight: false, taskState: "failed",
                    businessOutcome: "failed", workspace: "~/Projects/agent-chancery"
                ),
                DelegationNode(
                    delegationId: "del-5", sessionId: "dsh-05", provider: "dsh",
                    model: #"["deepseek-account","deepseek-flash"]"#, depth: 1, deliverTo: "lead",
                    state: "active", origin: "chancery_created", taskId: "t-demo-dsh-05",
                    inFlight: false, taskState: "completed", businessOutcome: "succeeded",
                    workspace: "~/Projects/dashboard", acceptedAt: created
                ),
            ],
            pricing: PricingSummary(
                displayCurrency: "CNY",
                multiplier: "1.0",
                multiplierSource: "builtin",
                fx: FXMetadata(usdToCny: "6.6808", asOf: "2026-12-11", source: "Federal Reserve H.10"),
                providers: [:],
                policyRevision: "a1b2c3d4"
            ),
            quotaAlerts: [
                QuotaAlert(
                    provider: "codex",
                    quotaGroup: "default",
                    level: "ok",
                    action: "none",
                    window: "7d",
                    left: 76.5,
                    coverage: "cached",
                    observedAt: created
                ),
                QuotaAlert(
                    provider: "agy",
                    quotaGroup: "gemini",
                    level: "ok",
                    action: "none",
                    window: "5h",
                    left: 21.0,
                    coverage: "cached",
                    observedAt: created
                ),
            ],
            resources: ResourcesInventory(
                subscriptions: [
                    SubscriptionInventoryItem(
                        id: "codex_plus",
                        provider: "codex",
                        billingModel: "subscription",
                        accountScope: "personal-openai",
                        quotaGroups: ["default"],
                        bindingState: "matched",
                        plan: PlanEvidenceSummary(configured: "plus", observed: "plus", consistency: "confirmed"),
                        monthlyFee: MonthlyFeeSummary(
                            amount: "20",
                            currency: "USD",
                            displayAmount: "133.62",
                            displayCurrency: "CNY",
                            displayBasis: "fx_converted",
                            fxRate: "6.6808"
                        )
                    ),
                    SubscriptionInventoryItem(
                        id: "agy_pro",
                        provider: "agy",
                        billingModel: "subscription",
                        accountScope: "personal-google",
                        quotaGroups: ["gemini", "claude_gpt"],
                        bindingState: "matched",
                        plan: PlanEvidenceSummary(configured: "pro", observed: "pro", consistency: "confirmed"),
                        monthlyFee: MonthlyFeeSummary(
                            amount: "19.99",
                            currency: "USD",
                            displayAmount: "133.55",
                            displayCurrency: "CNY",
                            displayBasis: "fx_converted",
                            fxRate: "6.6808"
                        )
                    ),
                ],
                quotaPools: [
                    QuotaPoolSummary(
                        provider: "codex",
                        accountScope: "personal-openai",
                        poolAlias: "default",
                        quotaGroup: "default",
                        bindingState: "matched",
                        observationCount: 18,
                        observedAt: created,
                        freshness: "fresh",
                        subscriptionIds: ["codex_plus"]
                    ),
                ],
                conflicts: []
            ),
            capacityCalibration: [
                CapacityCalibrationRow(
                    provider: "codex",
                    quotaGroup: "default",
                    model: "gpt-6.3-astra",
                    effort: "high",
                    basis: "shared_unattributed",
                    observationDays: 28,
                    localTaskCount: 24,
                    sampleCount: 0,
                    uncertainty: "attribution_unavailable"
                ),
            ],
            allocationRecommendations: [
                AllocationRecommendation(
                    action: "conserve",
                    provider: "agy",
                    quotaGroup: "gemini",
                    reason: "exhaustion_risk",
                    requiresLiveAdmission: true,
                    calibrationBasis: "shared_unattributed",
                    evidence: AllocationEvidence(
                        freshness: "fresh",
                        model: "gemini-4-neon",
                        effort: "high",
                        window: "5h",
                        remainingPercent: 21.0,
                        pace: "fast",
                        exhaustsBeforeReset: true
                    )
                ),
            ],
            subscriptionTags: [
                "codex": ProviderSubscriptionTags(
                    activeTag: "codex-plus",
                    quarantined: false,
                    generation: 1,
                    tags: [
                        SubscriptionTagItem(tag: "codex-plus", plan: "plus", billingModel: "subscription", active: true, declared: true, fingerprintBound: true, sampleCount: 38, pageCount: 1),
                    ],
                    untaggedBuckets: []
                ),
                "agy": ProviderSubscriptionTags(
                    activeTag: "agy-pro",
                    quarantined: false,
                    generation: 2,
                    tags: [
                        SubscriptionTagItem(tag: "agy-pro", plan: "pro", billingModel: "subscription", active: true, declared: true, fingerprintBound: true, sampleCount: 42, pageCount: 1),
                        SubscriptionTagItem(tag: "agy-ultra-5x", plan: "ultra", billingModel: "subscription", active: false, declared: true, fingerprintBound: true, sampleCount: 18, pageCount: 1),
                    ],
                    untaggedBuckets: [
                        UntaggedBucketItem(bucket: "untagged:agy:a1b2c3d4", observedPlan: "ultra", hasFingerprint: true, sampleCount: 6, active: false),
                    ]
                ),
                "kimi": ProviderSubscriptionTags(
                    activeTag: "kimi-pro",
                    quarantined: false,
                    generation: 1,
                    tags: [
                        SubscriptionTagItem(tag: "kimi-pro", plan: "pro", billingModel: "subscription", active: true, declared: true, fingerprintBound: false, sampleCount: 14, pageCount: 1),
                    ],
                    untaggedBuckets: []
                ),
            ],
            subscriptionEconomics: SubscriptionEconomicsSnapshot(
                schema: "agent-chancery-quota-economics/v1",
                asOf: CountdownFormatter.formatISO8601(now),
                displayCurrency: "CNY",
                subscriptions: [
                    SubscriptionEconomicsEntry(
                        provider: "codex",
                        subscriptionTag: "codex-plus",
                        active: true,
                        plan: "plus",
                        billingModel: "subscription",
                        historySamples: 38,
                        slots: [
                            SlotEconomicsView(
                                provider: "codex",
                                subscriptionTag: "codex-plus",
                                quotaGroup: "default",
                                slot: "7d",
                                durationMinutes: 10080,
                                maturity: "calibrated_active",
                                warmupProgress: WarmupProgressView(daysObserved: 9.2, deltaPpObserved: 64.0, tasksObserved: 38),
                                displayCurrency: "CNY",
                                fxRate: "6.6808",
                                externalUsageSuspected: false,
                                conversion: EconomicsConversionView(
                                    usdPer1pp: "0.420000",
                                    displayPer1pp: "2.8059",
                                    conservativeUsdPer1pp: "0.380000",
                                    conservativeDisplayPer1pp: "2.5387"
                                ),
                                capacity: EconomicsCapacityView(
                                    latestRemainingPp: "76.5000",
                                    window100ppApiUsd: "42.0000",
                                    window100ppDisplay: "280.59",
                                    remainingApiUsd: "32.1300",
                                    remainingDisplay: "214.65",
                                    observed30dPaceUsd: "138.0000",
                                    observed30dPaceDisplay: "921.95",
                                    projected30dCapacityUsd: "180.0000",
                                    projected30dCapacityDisplay: "1202.54"
                                ),
                                monthlyValue: EconomicsMonthlyValueView(
                                    monthlyFeeUsd: "20.00",
                                    monthlyFeeDisplay: "133.62",
                                    delivered30dValueMultiplier: "6.900",
                                    capacity30dValueMultiplier: "9.000"
                                )
                            ),
                        ]
                    ),
                    SubscriptionEconomicsEntry(
                        provider: "agy",
                        subscriptionTag: "agy-pro",
                        active: true,
                        plan: "pro",
                        billingModel: "subscription",
                        historySamples: 42,
                        slots: [
                            SlotEconomicsView(
                                provider: "agy",
                                subscriptionTag: "agy-pro",
                                quotaGroup: "gemini",
                                slot: "7d",
                                durationMinutes: 10080,
                                maturity: "calibrated_advisory",
                                warmupProgress: WarmupProgressView(daysObserved: 4.5, deltaPpObserved: 22.0, tasksObserved: 19),
                                displayCurrency: "CNY",
                                fxRate: "6.6808",
                                externalUsageSuspected: true,
                                conversion: EconomicsConversionView(
                                    usdPer1pp: "0.350000",
                                    displayPer1pp: "2.3383",
                                    conservativeUsdPer1pp: "0.310000",
                                    conservativeDisplayPer1pp: "2.0710"
                                ),
                                capacity: EconomicsCapacityView(
                                    latestRemainingPp: "84.5000",
                                    window100ppApiUsd: "35.0000",
                                    window100ppDisplay: "233.83",
                                    remainingApiUsd: "29.5750",
                                    remainingDisplay: "197.58",
                                    projected30dCapacityUsd: "150.0000",
                                    projected30dCapacityDisplay: "1002.12"
                                ),
                                monthlyValue: EconomicsMonthlyValueView(
                                    monthlyFeeUsd: "19.99",
                                    monthlyFeeDisplay: "133.55",
                                    capacity30dValueMultiplier: "7.504"
                                )
                            ),
                            SlotEconomicsView(
                                provider: "agy",
                                subscriptionTag: "agy-pro",
                                quotaGroup: "claude_gpt",
                                slot: "7d",
                                durationMinutes: 10080,
                                maturity: "warming_up",
                                warmupProgress: WarmupProgressView(daysObserved: 1.8, deltaPpObserved: 6.2, tasksObserved: 5),
                                displayCurrency: "CNY",
                                fxRate: "6.6808"
                            ),
                        ]
                    ),
                ]
            ),
            pacing: [
                TagPacingView(
                    provider: "codex",
                    subscriptionTag: "codex-plus",
                    quotaGroup: "default",
                    maturity: "calibrated_active",
                    pacingState: "behind",
                    rawDeviationPp: -12.4,
                    effectiveRemaining5hPp: nil,
                    effectiveRemaining7dPp: 76.5,
                    reserveExhausted: false,
                    burst5hGuard: false,
                    dailyCut: PacingDailyCutView(localDate: "2026-12-20", safeBudgetPp: 14.3, anchorRemaining7dPp: 76.5),
                    dailyCutExceeded: false,
                    overflowLocked: false,
                    accelerationAllowed: true,
                    exposure: PacingExposureView(liveHoldCount: 1, unresolvedCount: 0, totalUsd: "0.85", total5hPp: "0", total7dPp: "1.9")
                ),
                TagPacingView(
                    provider: "agy",
                    subscriptionTag: "agy-pro",
                    quotaGroup: "gemini",
                    maturity: "calibrated_advisory",
                    pacingState: "on_pace",
                    rawDeviationPp: 3.1,
                    effectiveRemaining5hPp: 19.2,
                    effectiveRemaining7dPp: 84.5,
                    reserveExhausted: false,
                    burst5hGuard: true,
                    dailyCut: PacingDailyCutView(localDate: "2026-12-20", safeBudgetPp: 15.8, anchorRemaining7dPp: 84.5),
                    dailyCutExceeded: false,
                    overflowLocked: false,
                    accelerationAllowed: false,
                    exposure: PacingExposureView(liveHoldCount: 0, unresolvedCount: 0, totalUsd: "0", total5hPp: "0", total7dPp: "0")
                ),
            ],
            spilloverActive: false
        )
    }
}

func shortID(_ id: String) -> String {
    id.count > 15 ? "\(id.prefix(8))…\(id.suffix(6))" : id
}

extension DelegationNode {
    var receiptLabel: String {
        let host = ChanceryTheme.providerDisplayName(provider)
        let session = sessionId.map { " · 会话 \(shortID($0))" } ?? ""
        return "\(host) · 委托 \(shortID(delegationId))\(session)"
    }
}

extension TemporaryRule {
    var revokeLabel: String { "提前撤销 \(scopeSummary) 规则 \(shortID(id))" }
    func revokeLabel(in context: String) -> String { "\(context)：\(revokeLabel)" }
}
