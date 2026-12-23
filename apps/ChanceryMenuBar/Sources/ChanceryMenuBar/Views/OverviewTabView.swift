import SwiftUI
import ChanceryControlCore

struct OverviewTabView: View {
    @Bindable var store: DashboardStore

    private let orderedProviders = ExecutionProviders.ordered

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            if let snap = store.snapshot {
                if let halt = snap.haltSnapshot {
                    HaltSnapshotBannerCard(halt: halt)
                }

                if !store.pauseAlerts.isEmpty {
                    overviewPauseBanner(store.pauseAlerts)
                }

                if store.connectionState.isLegacyMode {
                    legacyCompatBanner
                }

                Button { store.selectedTab = .tasks } label: {
                    DelegationCounts(snapshot: snap)
                }
                .buttonStyle(.plain)
                kpiGrid(snap)
                let attention = store.attentionItems
                if !attention.isEmpty {
                    attentionInboxSection(attention)
                }

                SectionHeader("宿主态势与配额", subtitle: "并发槽位占用、CLI 版本与配额余量一屏总览") {
                    Button {
                        Task { await store.refreshSnapshot(refreshQuota: true) }
                    } label: {
                        HStack(spacing: 4) {
                            if store.isRefreshingQuota {
                                ProgressView()
                                    .controlSize(.mini)
                            } else {
                                Image(systemName: "antenna.radiowaves.left.and.right")
                                    .accessibilityHidden(true)
                            }
                            Text(store.isRefreshingQuota ? "探测中..." : "刷新额度")
                        }
                    }
                    .controlSize(.small)
                    .disabled(store.isRefreshingQuota)
                }

                providerOverviewGrid(snap)

                bottomSplitSection(snap)
            }
        }
    }

    private func overviewPauseBanner(_ alerts: [QuotaAlert]) -> some View {
        let first = alerts[0]
        let host = ChanceryTheme.providerDisplayName(first.provider)
        let groupText = first.window == "account" ? "" : (first.nonDefaultQuotaGroup.map { " · \(ModelDisplay.label($0))" } ?? "")
        let leftText = first.left.map { String(format: "剩余 %.1f%%", $0) } ?? (first.friendlyReasonLabel ?? "已受限")
        return SurfaceCard(accentBarColor: .red, padding: 12) {
            HStack(alignment: .center, spacing: 12) {
                Image(systemName: "pause.circle.fill")
                    .accessibilityHidden(true)
                    .font(.title3)
                    .foregroundStyle(.red)
                VStack(alignment: .leading, spacing: 2) {
                    Text(alerts.count > 1
                         ? "低额度暂停提醒：\(host)\(groupText) 等 \(alerts.count) 处已触及暂停线"
                         : "低额度暂停提醒：\(host)\(groupText)（\(first.friendlyWindowLabel)）\(leftText)")
                        .font(.callout.weight(.semibold))
                    Text(first.friendlyActionLabel)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button("查看配额") {
                    store.selectedTab = .quota
                }
                .controlSize(.small)
                .buttonStyle(.borderedProminent)
                .tint(.red)
            }
        }
        .accessibilityIdentifier("chancery.overview.pauseBanner")
    }

    private var legacyCompatBanner: some View {
        SurfaceCard(accentBarColor: .orange, padding: 12) {
            HStack(alignment: .center, spacing: 12) {
                Image(systemName: "info.circle.fill")
                    .accessibilityHidden(true)
                    .font(.title3)
                    .foregroundStyle(.orange)
                VStack(alignment: .leading, spacing: 2) {
                    Text("当前 CLI 仅支持读取（\(store.connectionState.cliVersion ?? "版本未知")）")
                        .font(.callout.weight(.semibold))
                    Text("当前 CLI 缺少 control 命令。请切换至 v0.4.0 后管理会话和规则。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button("切换 CLI") {
                    store.presentSettings()
                }
                .controlSize(.small)
            }
        }
    }

    private func attentionInboxSection(_ items: [DashboardStore.AttentionItem]) -> some View {
        let topSeverity = items.first?.severity ?? .info
        let accent: Color = switch topSeverity {
        case .critical: .red
        case .warning: .orange
        case .info: .accentColor
        }
        return SurfaceCard(accentBarColor: accent, padding: 13) {
            VStack(alignment: .leading, spacing: 10) {
                HStack(spacing: 8) {
                    Image(systemName: "bell.badge.fill")
                        .accessibilityHidden(true)
                        .font(.callout)
                        .foregroundStyle(accent)
                    Text("需关注收件箱")
                        .font(.callout.weight(.semibold))
                    StatusPill("\(items.count) 项待处理", tint: accent)
                    Spacer()
                    Text("平时静默，仅在需要判断或介入时浮现")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }

                VStack(spacing: 6) {
                    ForEach(items.prefix(5)) { item in
                        let rowTint: Color = switch item.severity {
                        case .critical: .red
                        case .warning: .orange
                        case .info: .accentColor
                        }
                        HStack(spacing: 10) {
                            Image(systemName: item.systemImage)
                                .accessibilityHidden(true)
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(rowTint)
                                .frame(width: 22, height: 22)
                                .background(rowTint.opacity(0.13))
                                .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))

                            VStack(alignment: .leading, spacing: 1) {
                                HStack(spacing: 6) {
                                    Text(item.title)
                                        .font(.caption.weight(.semibold))
                                        .lineLimit(1)
                                    StatusPill(item.badge, tint: rowTint)
                                }
                                Text(item.detail)
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                                    .lineLimit(1)
                            }
                            Spacer()
                            Button(item.actionTitle) {
                                store.performAttentionAction(item.action)
                            }
                            .accessibilityLabel(item.actionLabel)
                            .accessibilityIdentifier("chancery.overview.attention.\(item.id)")
                            .controlSize(.mini)
                        }
                        .padding(.horizontal, 9)
                        .padding(.vertical, 7)
                        .background(ChanceryTheme.subtleFill)
                        .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                    }
                }
            }
        }
    }

    private func kpiGrid(_ snap: ControlSnapshot) -> some View {
        let lowestQuota = lowestQuotaSummary(snap)
        let activeRuleCount = snap.activeOverrides.count
        let soonestRuleText: String = {
            guard let soonest = snap.activeOverrides
                .map({ CountdownFormatter.remainingSeconds(for: $0, now: store.now) })
                .filter({ $0 > 0 })
                .min() else {
                return activeRuleCount == 0 ? "当前无临时覆盖" : "规则已到期"
            }
            return "最快 \(CountdownFormatter.formatCompact(seconds: soonest)) 后过期"
        }()

        let attentionCount = store.attentionItems.count

        return LazyVGrid(
            columns: [GridItem(.adaptive(minimum: 155, maximum: 260), spacing: 12, alignment: .top)],
            spacing: 12
        ) {
            MetricTile(
                title: "执行槽位",
                value: "\(snap.slots.active) / \(snap.slots.limit.map(String.init) ?? "∞")",
                detail: "开放 \(snap.slots.open ?? snap.slots.active)/\(snap.slots.maxOpen.map(String.init) ?? "∞") · 等待 \(snap.slots.waiting ?? 0)",
                systemImage: "cpu",
                tint: snap.slots.active > 0 ? .accentColor : .secondary
            )

            MetricTile(
                title: "生效临时规则",
                value: "\(activeRuleCount)",
                detail: store.connectionState.isLegacyMode ? "当前 CLI 不支持" : soonestRuleText,
                systemImage: "timer",
                tint: activeRuleCount > 0 ? .orange : .secondary
            )

            MetricTile(
                title: "最紧缺配额",
                value: lowestQuota.valueText,
                detail: lowestQuota.detailText,
                systemImage: "gauge.with.dots.needle.67percent",
                tint: lowestQuota.tint
            )

            MetricTile(
                title: "需关注事项",
                value: "\(attentionCount)",
                detail: attentionCount == 0 ? "全部健康 · 无阻断" : "审批 \(snap.waitingForApproval) · 委托 \(snap.attentionDelegations.count) · 偏差 \(snap.pendingObservationsCount)",
                systemImage: attentionCount > 0 ? "bell.badge.fill" : "checkmark.seal",
                tint: attentionCount > 0 ? .orange : Color(red: 0.16, green: 0.67, blue: 0.44)
            )
        }
    }

    private func providerOverviewGrid(_ snap: ControlSnapshot) -> some View {
        let extra = Set(snap.slots.providers.keys).union(snap.nativeQuota.keys).subtracting(orderedProviders)
        let allNames = orderedProviders + extra.sorted()
        return LazyVGrid(
            columns: [GridItem(.adaptive(minimum: 270, maximum: 460), spacing: 12, alignment: .top)],
            spacing: 12
        ) {
            ForEach(allNames, id: \.self) { provider in
                providerTile(provider: provider, snap: snap)
            }
        }
    }

    private func providerTile(provider: String, snap: ControlSnapshot) -> some View {
        let pool = snap.slots.providers[provider]
        let program = snap.programs[provider]
        let supportsQuotaProbe = ExecutionProviders.quotaProbes.contains(provider)
        let quota = supportsQuotaProbe ? snap.nativeQuota[provider] : nil
        let usage = snap.recentUsage[provider]
        let posture = snap.policy.delegation?.posture?[provider]?.tier
        let color = ChanceryTheme.providerColor(provider)
        let isRefreshingThis = store.refreshingProvider == provider

        let severity = quota?.severity(now: store.now) ?? .normal
        return SurfaceCard(accentBarColor: severity == .normal ? nil : severity.tint, padding: 13, interactive: quota != nil) {
            VStack(alignment: .leading, spacing: 10) {
                HStack(spacing: 6) {
                    ProviderChip(provider)
                        .layoutPriority(2)
                    if let ver = program?.version {
                        Text("v\(ChanceryTheme.formatProgramVersion(ver))")
                            .font(.caption2.monospacedDigit())
                            .foregroundStyle(.secondary)
                    }
                    Spacer(minLength: 0)
                    if let posture {
                        StatusPill(posture, tint: posture == "conserve" ? .orange : .secondary)
                    }
                    if let pool {
                        Text("\(pool.active)/\(pool.limit.map(String.init) ?? "∞")")
                            .font(.caption.weight(.semibold).monospacedDigit())
                            .foregroundStyle(.secondary)
                    }
                    if supportsQuotaProbe {
                        Button {
                            Task { await store.refreshQuota(providers: [provider]) }
                        } label: {
                            if isRefreshingThis {
                                ProgressView().controlSize(.mini)
                            } else {
                                Image(systemName: "arrow.clockwise")
                                    .accessibilityLabel("刷新 \(ChanceryTheme.providerDisplayName(provider)) 额度")
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                            }
                        }
                        .buttonStyle(.borderless)
                        .disabled(store.isRefreshingQuota)
                        .help("单独探测 \(ChanceryTheme.providerDisplayName(provider)) 实时额度")
                    }
                }
                .lineLimit(1)

                if let pool {
                    HStack {
                        SlotMatrixView(
                            active: pool.active,
                            limit: pool.limit,
                            burstAvailable: pool.burstAvailable,
                            tint: color
                        )
                        Spacer()
                        if pool.burstAvailable > 0 {
                            Text("+\(pool.burstAvailable) 突发")
                                .font(.caption2.weight(.medium))
                                .foregroundStyle(Color(red: 0.16, green: 0.67, blue: 0.44))
                        } else if pool.waiting > 0 {
                            Text("\(pool.waiting) 排队")
                                .font(.caption2.weight(.medium))
                                .foregroundStyle(.orange)
                        }
                    }
                }

                Divider()
                    .opacity(0.6)

                if let quota, !quota.groups.isEmpty {
                    VStack(alignment: .leading, spacing: 10) {
                        ForEach(quota.orderedGroups(now: store.now)) { group in
                            QuotaGroupSummary(provider: provider, group: group, now: store.now, stale: quota.freshness == "stale")
                        }
                    }
                    .contentShape(Rectangle())
                    .onTapGesture {
                        store.inspect(.quota(provider, isDemo: store.snapshotIsDemo))
                    }
                } else if let costWindows = usage?.costBudget?.windows, !costWindows.isEmpty {
                    let currency = store.effectiveDisplayCurrency
                    let fxRate = store.activeFXRate
                    let ch = store.snapshot?.apiChannels?[provider]
                    VStack(alignment: .leading, spacing: 7) {
                        if let ch {
                            HStack(spacing: 4) {
                                Image(systemName: ch.isAlertState ? "exclamationmark.triangle.fill" : "link.circle.fill")
                                    .font(.caption2)
                                    .foregroundStyle(ch.isAlertState ? .orange : .secondary)
                                Text(ch.friendlyLabel)
                                    .font(.caption2)
                                    .foregroundStyle(ch.isAlertState ? .orange : .secondary)
                                    .lineLimit(1)
                            }
                        }
                        ForEach(costWindows.prefix(2)) { win in
                            let segs = win.cashBarSegments
                            VStack(alignment: .leading, spacing: 3) {
                                HStack {
                                    Text("预算 · \(win.period)")
                                        .font(.caption2.weight(.medium))
                                        .foregroundStyle(.secondary)
                                    Spacer()
                                    Text("\(win.showsKnownCostPrefix ? "已知成本 " : "")\(win.formattedSpent(currency: currency, fallbackFXRate: fxRate)) / \(win.formattedLimit(currency: currency, fallbackFXRate: fxRate))")
                                        .font(.caption2.weight(.semibold).monospacedDigit())
                                }
                                if win.hasLimit {
                                    SegmentedCashGaugeBar(
                                        grounded: segs.grounded,
                                        pending: segs.pending,
                                        unresolved: segs.unresolved,
                                        tint: ChanceryTheme.spendTint(usedRatio: segs.total),
                                        height: 5
                                    )
                                    HStack {
                                        Text(win.formattedZero(currency: currency))
                                        Spacer()
                                        Text(win.formattedLimit(currency: currency, fallbackFXRate: fxRate))
                                    }
                                    .font(.system(size: 9).monospacedDigit())
                                    .foregroundStyle(.tertiary)
                                }
                                if win.isHardBudgetWarning, let warning = win.pricingWarning {
                                    Text(warning)
                                        .font(.caption2)
                                        .foregroundStyle(.orange)
                                        .lineLimit(2)
                                }
                            }
                            .help(win.cashBarTooltip(currency: currency, fallbackFXRate: fxRate) ?? "")
                        }
                    }
                } else if !supportsQuotaProbe, let usageWin = usage?.usageCost?.windows?.first {
                    let currency = store.effectiveDisplayCurrency
                    let fxRate = store.activeFXRate
                    VStack(alignment: .leading, spacing: 3) {
                        HStack {
                            Text(usageWin.isEstimate ? "近 \(usageWin.period) 已知花费" : "近 \(usageWin.period) API 等价花费")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            Spacer()
                            Text(usageWin.formattedSpent(currency: currency, fallbackFXRate: fxRate))
                                .font(.caption2.weight(.semibold).monospacedDigit())
                        }
                        if let warning = usageWin.pricingWarning {
                            Text(warning)
                                .font(.caption2)
                                .foregroundStyle(.orange)
                        }
                    }
                } else {
                    HStack {
                        let emptyReason: String = {
                            if !supportsQuotaProbe { return "无原生额度窗口，可在「额度与预算」查看本地用量或设置预算。" }
                            if quota?.reason == "policy_restricted" { return "未绑定策略路由，请在设置核对 route-id" }
                            return "尚未观测原生额度，点击右上角图标探测"
                        }()
                        Text(emptyReason)
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        Spacer()
                    }
                }
            }
        }
    }

    private func bottomSplitSection(_ snap: ControlSnapshot) -> some View {
        LazyVGrid(
            columns: [GridItem(.adaptive(minimum: 300, maximum: 560), spacing: 14, alignment: .top)],
            alignment: .leading,
            spacing: 14
        ) {
            VStack(alignment: .leading, spacing: 10) {
                SectionHeader("生效中临时规则") {
                    HStack(spacing: 8) {
                        if !store.connectionState.isLegacyMode {
                            Button {
                                store.openNewOverrideSheet()
                            } label: {
                                SymbolLabel("新增", systemImage: "plus")
                            }
                            .controlSize(.mini)
                        }
                        Button("全部 ›") {
                            store.selectedTab = .overrides
                        }
                        .accessibilityLabel("查看全部临时规则")
                        .accessibilityIdentifier("chancery.overview.allOverrides")
                        .buttonStyle(.borderless)
                        .font(.caption)
                        .foregroundStyle(Color.accentColor)
                    }
                }

                if snap.activeOverrides.isEmpty {
                    EmptyStateCard(
                        icon: "timer",
                        title: "无临时规则生效",
                        message: store.connectionState.isLegacyMode
                            ? "当前 CLI 不支持临时规则。"
                            : "需要临时禁用某模型或收紧并发时，随时点击「新增」。"
                    )
                } else {
                    VStack(spacing: 8) {
                        ForEach(snap.activeOverrides.prefix(3)) { rule in
                            compactRuleRow(rule)
                        }
                    }
                }
            }

            VStack(alignment: .leading, spacing: 10) {
                SectionHeader("任务与会话") {
                    Button("全部 ›") {
                        store.selectedTab = .tasks
                    }
                    .accessibilityLabel("查看全部任务与会话")
                    .accessibilityIdentifier("chancery.overview.allTasks")
                    .buttonStyle(.borderless)
                    .font(.caption)
                    .foregroundStyle(Color.accentColor)
                }

                let attentionDels = snap.attentionDelegations
                let ended = (snap.delegations ?? []).reversed().filter { $0.lifecycle == .awaitingClose }
                if !snap.tasks.isEmpty || !attentionDels.isEmpty || !ended.isEmpty {
                    VStack(spacing: 8) {
                        ForEach(snap.tasks.prefix(4)) { task in
                            compactTaskRow(task)
                                .onTapGesture { store.inspect(.task(task.taskId, isDemo: store.snapshotIsDemo)) }
                        }
                        ForEach(Array(ended.prefix(3)) + attentionDels.prefix(3)) { node in
                            compactDelegationRow(node)
                                .onTapGesture { store.inspect(.delegation(node.delegationId, isDemo: store.snapshotIsDemo)) }
                        }
                    }
                } else {
                    let historyTotal = snap.delegations?.count ?? 0
                    let sessionsTotal = snap.sessions?.count ?? 0
                    EmptyStateCard(
                        icon: "checkmark.circle",
                        title: "当前全部空闲",
                        message: historyTotal > 0
                            ? "没有在途任务或需关注的异常委托。状态根累计沉淀 \(sessionsTotal) 个原生会话与 \(historyTotal) 条委托记录，可在「任务与委托」按需检索。"
                            : "状态根中没有在途任务或等待审批的委托。"
                    )
                }
            }
        }
    }

    private func compactRuleRow(_ rule: TemporaryRule) -> some View {
        let rem = CountdownFormatter.remainingSeconds(for: rule, now: store.now)
        let fraction = CountdownFormatter.remainingFraction(for: rule, now: store.now)
        let tint = ChanceryTheme.overrideKindTint(rule.kind)

        return SurfaceCard(accentBarColor: tint, padding: 10, interactive: true) {
            VStack(alignment: .leading, spacing: 6) {
                HStack(spacing: 6) {
                    StatusPill(ChanceryTheme.overrideKindLabel(rule.kind), tint: tint)
                    Text(rule.scopeSummary)
                        .font(.caption.weight(.semibold))
                        .lineLimit(1)
                    Spacer()
                    Text(CountdownFormatter.formatCompact(seconds: rem))
                        .font(.caption.weight(.semibold).monospacedDigit())
                        .foregroundStyle(rem <= 600 ? .orange : .primary)
                }
                if let fraction {
                    SleekGaugeBar(value: fraction, tint: rem <= 600 ? .orange : tint, height: 3.5)
                }
            }
            .contentShape(Rectangle())
            .onTapGesture { store.inspect(.rule(rule.id, isDemo: store.snapshotIsDemo)) }
        }
    }

    private func compactDelegationRow(_ node: DelegationNode) -> some View {
        let stateColor = node.lifecycle.tint
        return SurfaceCard(accentBarColor: stateColor, padding: 10, interactive: true) {
            HStack(spacing: 8) {
                if node.depth > 1 {
                    Image(systemName: "arrow.turn.down.right")
                        .accessibilityHidden(true)
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
                ProviderChip(node.provider, compact: true)
                VStack(alignment: .leading, spacing: 3) {
                    if let model = node.model {
                        Text(ModelDisplay.label(model) + (node.effort.map { " [\($0)]" } ?? ""))
                            .font(.caption)
                            .lineLimit(1)
                    }
                    DelegationMetadataLine(node: node)
                }
                Spacer()
                VStack(alignment: .trailing, spacing: 4) {
                    StatusPill(node.statusLabel, tint: stateColor)
                    LocalCloseAction(store: store, node: node, scope: .overview)
                }
            }
            .contentShape(Rectangle())
        }
    }

    private func compactTaskRow(_ task: TaskSummary) -> some View {
        let label = task.attention ?? task.state
        let color = ChanceryTheme.stateColor(label)
        return SurfaceCard(accentBarColor: ChanceryTheme.providerColor(task.provider), padding: 10, interactive: true) {
            HStack(spacing: 8) {
                ProviderChip(task.provider, compact: true)
                VStack(alignment: .leading, spacing: 1) {
                    Text(task.label ?? shortID(task.taskId))
                        .font(.caption.weight(.medium))
                        .lineLimit(1)
                    if let model = task.model {
                        Text(ModelDisplay.label(model) + (task.reasoningEffort.map { " [\($0)]" } ?? ""))
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }
                Spacer()
                Text(CountdownFormatter.formatElapsed(seconds: task.elapsedSeconds))
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.secondary)
                StatusPill(ChanceryTheme.taskAttentionLabel(label), tint: color, showDot: true)
            }
            .contentShape(Rectangle())
        }
    }

    private func lowestQuotaSummary(_ snap: ControlSnapshot) -> (valueText: String, detailText: String, tint: Color) {
        var best: (provider: String, window: QuotaWindow, stale: Bool)?
        for (provider, info) in snap.nativeQuota {
            for win in info.groups.flatMap(\.windows) where win.remainingPercent != nil || win.severity(now: store.now) != .normal {
                if let best, !win.higherPressure(than: best.window, now: store.now) { continue }
                best = (provider, win, info.freshness == "stale")
            }
        }
        guard let best else { return ("—", "尚未执行额度探针", .secondary) }
        let win = best.window
        let stale = best.stale ? "较旧 · " : ""
        let detail = "\(stale)\(best.provider) · \(win.friendlySlotLabel) · \(win.paceLabel(now: store.now))"
        return (win.remainingPercent.map { String(format: "%.1f%%", $0) } ?? "—", detail, win.severity(now: store.now).tint)
    }
}
