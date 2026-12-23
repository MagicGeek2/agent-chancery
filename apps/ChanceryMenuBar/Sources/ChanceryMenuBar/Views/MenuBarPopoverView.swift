import AppKit
import SwiftUI
import ChanceryControlCore

/// Compact, glanceable macOS Menu Bar micro-dashboard inspired by OrbStack, CodexBar, and iStat Menus 7.
/// Heavy editing workflows (new rules, budget sheets, full trees) live cleanly in the main Control Center window.
struct MenuBarPopoverView: View {
    @Bindable var store: DashboardStore
    @Environment(\.openWindow) private var openWindow
    @Environment(\.dismiss) private var dismiss
    @Environment(\.colorScheme) private var colorScheme
    @State private var panelAnchor = NSView()

    var body: some View {
        VStack(spacing: 0) {
            headerSection
            Divider()

            ScrollView {
                VStack(alignment: .leading, spacing: 8) {
                    if let diag = store.activeDiagnostic, store.snapshot == nil {
                        popoverDiagnosticCard(diag)
                    } else if let snap = store.snapshot {
                        if let halt = snap.haltSnapshot {
                            popoverHaltBanner(halt)
                        }
                        if !store.pauseAlerts.isEmpty && snap.haltSnapshot == nil {
                            popoverPauseBanner(store.pauseAlerts)
                        }
                        if store.connectionState.isLegacyMode {
                            legacyPillNotice
                        }
                        let remainingAttention = store.pauseAlerts.isEmpty ? store.attentionItems : store.nonPauseAttentionItems
                        if !remainingAttention.isEmpty && snap.haltSnapshot == nil {
                            popoverAttentionStrip(remainingAttention)
                        }
                        Button { openControlCenter(tab: .tasks) } label: {
                            DelegationCounts(snapshot: snap)
                                .frame(maxWidth: .infinity, alignment: .leading)
                        }
                        .buttonStyle(.plain)
                        activityStrip(snap)
                        quotaMiniSection(snap)
                        if !snap.activeOverrides.isEmpty {
                            rulesMiniSection(snap.activeOverrides)
                        }
                    } else {
                        HStack(spacing: 8) {
                            ProgressView().controlSize(.small)
                            Text("正在连接机枢院状态根...")
                                .font(.caption)
                                .foregroundStyle(.secondary)
                        }
                        .frame(maxWidth: .infinity, alignment: .center)
                        .padding(.vertical, 24)
                    }
                }
                .padding(9)
            }
            .scrollBounceBehavior(.basedOnSize)

            Divider()
            footerBar
        }
        .frame(width: 376, height: 520)
        .background(ChanceryTheme.elevatedSurface.ignoresSafeArea())
        .background(PanelAnchor(view: panelAnchor))
        .onReceive(NotificationCenter.default.publisher(for: .openChanceryDashboardWindow)) { _ in
            openControlCenter()
        }
    }

    private var headerSection: some View {
        HStack(spacing: 10) {
            AppBrandIcon(size: 28)

            VStack(alignment: .leading, spacing: 1) {
                HStack(spacing: 6) {
                    Text("机枢院")
                        .font(.headline)
                    sourcePill
                }
                if let snap = store.snapshot {
                    Text("策略 \(snap.policy.revision.prefix(8)) · 槽位 \(snap.slots.active)/\(snap.slots.limit.map(String.init) ?? "∞")")
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(.secondary)
                } else {
                    Text("实时状态概览")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
            }

            Spacer()

            Button {
                Task { await store.refreshSnapshot(manual: true) }
            } label: {
                if store.isLoading {
                    ProgressView().controlSize(.mini)
                } else {
                    Image(systemName: "arrow.clockwise")
                        .accessibilityLabel("刷新快照")
                }
            }
            .buttonStyle(.borderless)
            .help("刷新快照")

            Button {
                openControlCenter()
            } label: {
                Image(systemName: "macwindow")
                    .accessibilityLabel("打开控制中心窗口")
            }
            .buttonStyle(.borderless)
            .help("打开控制中心窗口")
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 10)
    }

    private var sourcePill: some View {
        switch store.connectionState {
        case .demo:
            return StatusPill("演示", tint: colorScheme == .dark ? .cyan : .indigo)
        case .connecting:
            return StatusPill("连接中", tint: .secondary)
        case .liveFull:
            let health = store.snapshot?.effectiveHealthStatus ?? "ok"
            return StatusPill(
                health == "unreliable" ? "已停派" : "实时",
                tint: ChanceryTheme.stateColor(health),
                showDot: true
            )
        case .liveLegacy:
            return StatusPill("只读", tint: .orange, showDot: true)
        case .error:
            return StatusPill("异常", tint: .red, showDot: true)
        }
    }

    private var legacyPillNotice: some View {
        HStack(spacing: 6) {
            Image(systemName: "info.circle.fill")
                .accessibilityHidden(true)
                .font(.caption)
                .foregroundStyle(.orange)
            Text("当前 CLI 仅支持查看和手动探测")
                .font(.caption2)
                .foregroundStyle(.secondary)
            Spacer()
            Button("设置") {
                openControlCenter(openSettings: true)
            }
            .controlSize(.mini)
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 4)
        .popoverCard()
    }

    private func popoverPauseBanner(_ alerts: [QuotaAlert]) -> some View {
        let top = alerts[0]
        let host = ChanceryTheme.providerDisplayName(top.provider)
        let groupText = top.window == "account" ? "" : (top.nonDefaultQuotaGroup.map { " · \(ModelDisplay.label($0))" } ?? "")
        let leftText = top.left.map { String(format: "余 %.1f%%", $0) } ?? (top.friendlyReasonLabel ?? "已受限")
        return HStack(spacing: 8) {
            Image(systemName: "pause.circle.fill")
                .accessibilityHidden(true)
                .font(.caption)
                .foregroundStyle(.red)
            VStack(alignment: .leading, spacing: 1) {
                Text("暂停提醒：\(host)\(groupText)（\(top.friendlyWindowLabel)）\(leftText)")
                    .font(.caption2.weight(.semibold))
                    .foregroundStyle(.red)
                    .lineLimit(1)
                Text(alerts.count > 1 ? "另有 \(alerts.count - 1) 处触线 · 请先保存现场" : top.friendlyActionLabel)
                    .font(.system(size: 10))
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
            }
            Spacer()
            Button("查看") {
                openControlCenter(tab: .quota)
            }
            .controlSize(.mini)
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 6)
        .popoverCard()
    }

    private func popoverAttentionStrip(_ items: [DashboardStore.AttentionItem]) -> some View {
        let top = items[0]
        let tint: Color = top.severity == .critical ? .red : (top.severity == .warning ? .orange : .accentColor)
        return HStack(spacing: 8) {
            Image(systemName: top.systemImage)
                .accessibilityHidden(true)
                .font(.caption)
                .foregroundStyle(tint)
            VStack(alignment: .leading, spacing: 1) {
                Text(top.title)
                    .font(.caption2.weight(.semibold))
                    .lineLimit(1)
                if items.count > 1 {
                    Text("另有 \(items.count - 1) 项需关注事项")
                        .font(.system(size: 10))
                        .foregroundStyle(.secondary)
                }
            }
            Spacer()
            Button("处理") {
                openControlCenter(tab: .overview)
            }
            .controlSize(.mini)
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 5)
        .popoverCard()
    }

    private func popoverHaltBanner(_ halt: HaltSnapshot) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            SymbolLabel("控制面不可靠 · 已停机保护", systemImage: "exclamationmark.octagon.fill")
                .font(.caption.weight(.semibold))
                .foregroundStyle(.red)
            Text("未发出 \(halt.confirmedNotSent.count) · 未知冻结 \(halt.sendUnknownFrozen.count) · 在途保护 \(halt.confirmedInFlight.count)")
                .font(.caption2.monospacedDigit())
                .foregroundStyle(.secondary)
        }
        .padding(8)
        .frame(maxWidth: .infinity, alignment: .leading)
        .popoverCard()
    }

    private func activityStrip(_ snap: ControlSnapshot) -> some View {
        HStack(spacing: 8) {
            miniMetric(
                label: "占用槽位",
                value: "\(snap.slots.active)/\(snap.slots.limit.map(String.init) ?? "∞")",
                tint: snap.slots.active > 0 ? .accentColor : .secondary
            ) {
                openControlCenter(tab: .tasks)
            }
            miniMetric(
                label: "临时规则",
                value: "\(snap.activeOverrides.count)",
                tint: snap.activeOverrides.isEmpty ? .secondary : .orange
            ) {
                openControlCenter(tab: .overrides)
            }
            miniMetric(
                label: "待审偏差",
                value: "\(snap.pendingObservationsCount)",
                tint: snap.pendingObservationsCount > 0 ? .orange : .secondary
            ) {
                openControlCenter(tab: .capabilities)
            }
        }
    }

    private func miniMetric(label: String, value: String, tint: Color, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            VStack(alignment: .leading, spacing: 2) {
                Text(label)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                Text(value)
                    .font(.system(.title3, design: .rounded).weight(.semibold).monospacedDigit())
                    .foregroundStyle(tint == .secondary ? .primary : tint)
            }
            .padding(7)
            .frame(maxWidth: .infinity, alignment: .leading)
            .popoverCard()
        }
        .buttonStyle(.plain)
    }

    private func quotaMiniSection(_ snap: ControlSnapshot) -> some View {
        VStack(alignment: .leading, spacing: 5) {
            HStack(spacing: 6) {
                Text("订阅额度与预算")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                if snap.spilloverActive == true {
                    StatusPill("按量分流中", tint: .blue)
                }
                if !store.quarantinedBuckets.isEmpty {
                    Button {
                        openControlCenter(tab: .quota)
                    } label: {
                        StatusPill("待认领 \(store.quarantinedBuckets.count)", tint: .orange)
                    }
                    .buttonStyle(.plain)
                }
                Spacer()
                Button {
                    Task { await store.refreshSnapshot(refreshQuota: true) }
                } label: {
                    HStack(spacing: 3) {
                        if store.isRefreshingQuota {
                            ProgressView().controlSize(.mini)
                        } else {
                            Image(systemName: "antenna.radiowaves.left.and.right")
                                .accessibilityHidden(true)
                        }
                        Text(store.isRefreshingQuota ? "探测中" : "探测额度")
                    }
                    .font(.caption2)
                }
                .buttonStyle(.borderless)
                .disabled(store.isRefreshingQuota)
            }

            let localProviders = ExecutionProviders.ordered.filter { provider in
                PopoverBindingRules.includesLocalProvider(
                    provider: provider,
                    binding: snap.providerBindings?[provider],
                    hasRecentUsage: snap.recentUsage[provider] != nil,
                    hasConfiguredBudget: snap.policy.effectiveBudgets[provider] != nil
                )
            }
            let providers = ExecutionProviders.quotaProbes.filter {
                snap.nativeQuota[$0]?.groups.isEmpty == false
                    && PopoverBindingRules.allowsNativeSubscriptionRow(binding: snap.providerBindings?[$0])
            }.sorted { lhs, rhs in
                let left = snap.nativeQuota[lhs]?.severity(now: store.now) ?? .normal
                let right = snap.nativeQuota[rhs]?.severity(now: store.now) ?? .normal
                return left == right ? lhs < rhs : left > right
            }
            if providers.isEmpty && localProviders.isEmpty {
                HStack {
                    Text("尚未探测实时额度，点击右上角「探测额度」查询。")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                    Spacer()
                }
                .padding(8)
                .popoverCard()
            } else {
                VStack(spacing: 5) {
                    ForEach(providers, id: \.self) { provider in
                        if let quota = snap.nativeQuota[provider] {
                            ForEach(quota.orderedGroups(now: store.now)) { group in
                                QuotaGroupSummary(provider: provider, group: group, now: store.now, stale: quota.freshness == "stale")
                                    .padding(.vertical, 4)
                            }
                        }
                    }

                    let currency = store.effectiveDisplayCurrency
                    let fxRate = store.activeFXRate
                    ForEach(localProviders, id: \.self) { provider in
                        let windows = snap.recentUsage[provider]?.costBudget?.windows ?? []
                        let unbudgeted = snap.recentUsage[provider]?.usageCost?.windows?.first
                        let bindingInfo = snap.providerBindings?[provider]
                        let presentation = PopoverBindingRules.localPresentation(
                            binding: bindingInfo,
                            hasBudgetWindows: !windows.isEmpty
                        )
                        if presentation.showsFallbackRow || presentation.alert != nil {
                            HStack(alignment: .top, spacing: 6) {
                                ProviderIconView(provider, size: 14, framed: false)
                                VStack(alignment: .leading, spacing: 3) {
                                    HStack {
                                        Text(ChanceryTheme.providerDisplayName(provider))
                                        Spacer()
                                        if let alert = presentation.alert {
                                            Text(alert.title)
                                                .font(.caption2.weight(.semibold))
                                                .foregroundStyle(.orange)
                                        } else if let unbudgeted {
                                            Text("\(unbudgeted.period) \(unbudgeted.isEstimate ? "已知 " : "")\(unbudgeted.formattedSpent(currency: currency, fallbackFXRate: fxRate))")
                                                .font(.caption2.weight(.semibold).monospacedDigit())
                                                .foregroundStyle(unbudgeted.isEstimate ? .orange : .secondary)
                                        } else if bindingInfo?.billingModel == "payg" {
                                            Text("API 按量 · 按实付记账").foregroundStyle(.secondary)
                                        } else {
                                            Text("按本地用量管理").foregroundStyle(.secondary)
                                        }
                                    }
                                    if let detail = presentation.alert?.detail {
                                        Text(detail)
                                            .font(.caption2)
                                            .foregroundStyle(.orange)
                                            .fixedSize(horizontal: false, vertical: true)
                                    }
                                }
                            }
                            .font(.caption)
                        }
                        ForEach(windows.prefix(1)) { win in
                            if win.hasLimit {
                                let segs = win.cashBarSegments
                                VStack(alignment: .leading, spacing: 3) {
                                    HStack(spacing: 6) {
                                        ProviderIconView(provider, size: 14, framed: false)
                                        Text("\(ChanceryTheme.providerDisplayName(provider)) 预算 (\(win.period))")
                                            .font(.caption.weight(.medium))
                                        Spacer()
                                        Text("\(win.showsKnownCostPrefix ? "已知成本 " : "")\(win.formattedSpent(currency: currency, fallbackFXRate: fxRate)) / \(win.formattedLimit(currency: currency, fallbackFXRate: fxRate))")
                                            .font(.caption2.weight(.semibold).monospacedDigit())
                                            .foregroundStyle(.secondary)
                                    }
                                    if win.isHardBudgetWarning, let warning = win.pricingWarning {
                                        Text(warning)
                                            .font(.caption2).foregroundStyle(.orange)
                                    }
                                    SegmentedCashGaugeBar(
                                        grounded: segs.grounded,
                                        pending: segs.pending,
                                        unresolved: segs.unresolved,
                                        tint: ChanceryTheme.spendTint(usedRatio: segs.total),
                                        height: 5
                                    )
                                }
                                .help(win.cashBarTooltip(currency: currency, fallbackFXRate: fxRate) ?? "")
                            }
                        }
                    }
                }
                .padding(8)
                .popoverCard()
            }
        }
    }

    private func rulesMiniSection(_ rules: [TemporaryRule]) -> some View {
        VStack(alignment: .leading, spacing: 5) {
            HStack {
                Text("生效中的临时规则")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                Spacer()
                Button("管理 ›") {
                    openControlCenter(tab: .overrides)
                }
                .buttonStyle(.borderless)
                .font(.caption2)
                .foregroundStyle(Color.accentColor)
            }

            VStack(spacing: 6) {
                ForEach(rules.prefix(3)) { rule in
                    let rem = CountdownFormatter.remainingSeconds(for: rule, now: store.now)
                    let tint = ChanceryTheme.overrideKindTint(rule.kind)
                    HStack(spacing: 8) {
                        RoundedRectangle(cornerRadius: 1.5)
                            .fill(tint)
                            .frame(width: 3, height: 24)
                        VStack(alignment: .leading, spacing: 1) {
                            Text(rule.scopeSummary)
                                .font(.caption.weight(.medium))
                                .lineLimit(1)
                            Text("剩余 \(CountdownFormatter.formatCompact(seconds: rem))")
                                .font(.caption2.monospacedDigit())
                                .foregroundStyle(rem <= 600 ? .orange : .secondary)
                        }
                        Spacer()
                        Button("撤销") {
                            openControlCenter(tab: .overrides)
                            store.requestRevoke(id: rule.id)
                        }
                        .disabled(store.isWriting || rem <= 0)
                        .controlSize(.mini)
                    }
                    .padding(.horizontal, 8)
                    .padding(.vertical, 4)
                    .popoverCard()
                }
            }
        }
    }

    private func popoverDiagnosticCard(_ diag: ConnectionDiagnostic) -> some View {
        VStack(alignment: .leading, spacing: 8) {
            SymbolLabel(diag.title, systemImage: "exclamationmark.triangle.fill")
                .font(.caption.weight(.semibold))
                .foregroundStyle(.red)
            Text(diag.guidance)
                .textSelection(.enabled)
                .font(.caption2)
                .foregroundStyle(.secondary)
            HStack(spacing: 8) {
                Button("连接设置") {
                    openControlCenter(openSettings: true)
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.small)
                Button("看演示") {
                    store.switchToDemoMode()
                }
                .controlSize(.small)
            }
        }
        .padding(8)
        .frame(maxWidth: .infinity, alignment: .leading)
        .popoverCard()
    }

    private var footerBar: some View {
        HStack {
            Text(CountdownFormatter.formatRelativeUpdated(store.lastUpdatedAt, now: store.now))
                .font(.caption2.monospacedDigit())
                .foregroundStyle(.secondary)
            Spacer()
            Button("打开控制中心") {
                openControlCenter()
            }
            .buttonStyle(.bordered)
            .controlSize(.small)

            Button("退出") {
                NSApplication.shared.terminate(nil)
            }
            .buttonStyle(.borderless)
            .font(.caption)
            .foregroundStyle(.secondary)
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 8)
    }

    private func openControlCenter(tab: DashboardStore.Tab? = nil, openSettings: Bool = false) {
        if let tab {
            store.selectedTab = tab
        }
        if openSettings {
            store.presentSettings()
        }
        // Only hide the panel hosting this view. Another panel may be a file chooser or editor.
        let panel = panelAnchor.window
        dismiss()
        if let panel, panel.isVisible { panel.orderOut(nil) }
        openWindow(id: "dashboard")
        NSApp.activate(ignoringOtherApps: true)
        DispatchQueue.main.async {
            guard let window = NSApp.windows.first(where: {
                $0.title == DashboardWindowView.windowTitle && !($0 is NSPanel)
            }) else { return }
            if window.isMiniaturized { window.deminiaturize(nil) }
            window.makeKeyAndOrderFront(nil)
            window.orderFrontRegardless()
        }
    }
}

private struct PanelAnchor: NSViewRepresentable {
    let view: NSView
    func makeNSView(context: Context) -> NSView { view }
    func updateNSView(_ nsView: NSView, context: Context) {}
}

private extension View {
    func popoverCard() -> some View {
        let shape = RoundedRectangle(cornerRadius: 8, style: .continuous)
        return background(ChanceryTheme.cardBackground, in: shape)
            .overlay(shape.strokeBorder(ChanceryTheme.cardBorder))
    }
}
