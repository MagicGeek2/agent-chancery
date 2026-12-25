import SwiftUI
import ChanceryControlCore

/// Linear / Apple HIG inspired right-hand `.inspector` drawer displaying contextual details,
/// copyable CLI equivalents, and direct actions without disturbing the left list's scroll position.
struct InspectorPanelView: View {
    @Bindable var store: DashboardStore
    @State private var copiedKey: String?

    var body: some View {
        VStack(spacing: 0) {
            HStack {
                Text(headerTitle)
                    .font(.callout.weight(.semibold))
                Spacer()
                Button {
                    store.closeInspector()
                } label: {
                    Image(systemName: "xmark")
                        .accessibilityLabel("关闭详情检查器")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.borderless)
                .help("关闭详情检查器 (⌘I)")
                .accessibilityIdentifier("chancery.inspector.close")
            }
            .padding(.horizontal, 14)
            .padding(.vertical, 10)

            Divider()

            ScrollView {
                VStack(alignment: .leading, spacing: 14) {
                    if let selection = store.inspectorSelection {
                        switch selection {
                        case let .task(id, demo):
                            if demo == store.snapshotIsDemo, let task = store.snapshot?.tasks.first(where: { $0.taskId == id }),
                               !["completed", "failed", "cancelled", "closed", "ended"].contains(task.state) {
                                taskInspector(task)
                            } else { unavailable }
                        case let .delegation(id, demo):
                            if demo == store.snapshotIsDemo,
                               let node = store.snapshot?.delegations?.first(where: { $0.delegationId == id }) {
                                delegationInspector(node)
                            } else { unavailable }
                        case let .rule(id, demo):
                            if demo == store.snapshotIsDemo, let rule = store.activeRule(id) {
                                ruleInspector(rule)
                            } else { unavailable }
                        case let .quota(provider, demo):
                            if demo == store.snapshotIsDemo, let quota = store.snapshot?.nativeQuota[provider] {
                                quotaInspector(provider: provider, quota: quota)
                            } else { unavailable }
                        case let .capabilityTier(id, demo):
                            if demo == store.snapshotIsDemo,
                               let tier = store.snapshot?.policy.capabilities?.tiers.first(where: { $0.id == id }) {
                                capabilityTierInspector(tier)
                            } else { unavailable }
                        case let .hardBan(id, demo):
                            if demo == store.snapshotIsDemo,
                               let ban = store.snapshot?.policy.capabilities?.hardBans.first(where: { $0.id == id }) {
                                hardBanInspector(ban)
                            } else { unavailable }
                        }
                    } else {
                        VStack(spacing: 8) {
                            Image(systemName: "sidebar.right")
                                .accessibilityHidden(true)
                                .font(.title2)
                                .foregroundStyle(.secondary)
                            Text("点击任意任务、委托、规则或配额卡片查看上下文详情。")
                                .font(.caption)
                                .foregroundStyle(.secondary)
                                .multilineTextAlignment(.center)
                        }
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 48)
                    }
                }
                .padding(14)
            }
        }
        .background(ChanceryTheme.elevatedSurface)
    }

    private var unavailable: some View {
        SurfaceCard(accentBarColor: .orange) {
            SymbolLabel("该对象已不在当前快照中，或已结束、失效。", systemImage: "clock.badge.exclamationmark")
        }
    }

    private var headerTitle: String {
        switch store.inspectorSelection {
        case .task: return "在途任务详情"
        case .delegation: return "委托节点详情"
        case .rule: return "临时规则详情"
        case .quota(let provider, _): return "\(ChanceryTheme.providerDisplayName(provider)) 配额诊断"
        case .capabilityTier: return "能力档位详情"
        case .hardBan: return "能力硬禁令详情"
        case nil: return "详情检查器"
        }
    }

    private func taskInspector(_ task: TaskSummary) -> some View {
        let statusText = task.attention ?? task.state
        return VStack(alignment: .leading, spacing: 12) {
            HStack {
                ProviderChip(task.provider)
                Spacer()
                StatusPill(ChanceryTheme.taskAttentionLabel(statusText), tint: ChanceryTheme.stateColor(statusText), showDot: true)
            }

            Text("任务执行期间无法关闭会话。").font(.caption2).foregroundStyle(.secondary)
            inspectorField("任务标识", value: task.taskId, mono: true, copyKey: "task-\(task.taskId)")
            if !task.operationId.isEmpty {
                inspectorField("当前操作 ID", value: task.operationId, mono: true, copyKey: "op-\(task.operationId)")
            }
            if let model = task.model {
                inspectorField("执行模型", value: ModelDisplay.label(model) + (task.reasoningEffort.map { " [\($0)]" } ?? ""), mono: true)
            }
            if let ws = task.workspace {
                inspectorField("工作区路径", value: ws, mono: true, copyKey: "ws-\(ws)")
            }
            inspectorField("已运行时长", value: CountdownFormatter.formatElapsed(seconds: task.elapsedSeconds))
            if let slotState = task.slotState {
                inspectorField("槽位状态", value: slotState)
            }
            if let del = task.delegation {
                Divider()
                Text("委托上下文")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                if let origin = del.origin {
                    inspectorField("会话归属", value: ChanceryTheme.originLabel(origin))
                }
                if let deliverTo = del.deliverTo {
                    inspectorField("交付对象", value: deliverTo, mono: true)
                }
                if let depth = del.depth {
                    inspectorField("委派深度", value: "深度 \(depth)")
                }
                if let nested = del.nestedDelegation {
                    inspectorField("再委派权限", value: nested)
                }
            }

            Divider()
            cliPreviewBlock(
                .task(task.provider),
                copyKey: "cli-task-\(task.taskId)"
            )
        }
    }

    private func delegationInspector(_ node: DelegationNode) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            HStack {
                ProviderChip(node.provider)
                Spacer()
                StatusPill(node.statusLabel, tint: node.lifecycle.tint, showDot: node.inFlight == true)
            }

            LocalCloseAction(store: store, node: node, scope: .inspector, explain: true)
            if let id = node.taskId { inspectorField("任务 ID", value: id, mono: true, copyKey: "task-\(id)") }
            if let ws = node.workspace { inspectorField("工作区路径", value: ws, mono: true, copyKey: "ws-\(ws)") }
            if let state = node.taskState { inspectorField("任务状态", value: state) }
            if let outcome = node.businessOutcome { inspectorField("业务结果", value: outcome) }
            if let time = node.acceptedAt {
                inspectorField("接收时间", value: CountdownFormatter.formatShortLocalTime(time, now: store.now))
            }
            if let model = node.model {
                inspectorField("模型与档位", value: ModelDisplay.label(model) + (node.effort.map { " [\($0)]" } ?? ""), mono: true)
            }
            if let origin = node.origin {
                inspectorField("原生会话归属", value: ChanceryTheme.originLabel(origin))
            }
            inspectorField("委派深度", value: "深度 \(node.depth)")
            inspectorField("交付目标", value: node.deliverTo, mono: true)
            inspectorField("委托 ID", value: node.delegationId, mono: true, copyKey: "del-\(node.delegationId)")
            if let parent = node.parentDelegationId {
                inspectorField("上级委托 ID", value: parent, mono: true, copyKey: "pdel-\(parent)")
            }
            if let sid = node.sessionId {
                inspectorField("会话 ID", value: sid, mono: true, copyKey: "sid-\(sid)")
            }

            if node.state == "user_intervened" {
                SurfaceCard(accentBarColor: .orange, padding: 10) {
                    Text("用户已向该原生会话直接补充指示；按 ADR-0001 约定，原有委托关系仍保持有效，仅在显式接管后才会解除。")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
            }
        }
    }

    private func ruleInspector(_ rule: TemporaryRule) -> some View {
        let tint = ChanceryTheme.overrideKindTint(rule.kind)
        return VStack(alignment: .leading, spacing: 12) {
            HStack {
                StatusPill(ChanceryTheme.overrideKindLabel(rule.kind), tint: tint)
                Spacer()
                StatusPill(rule.status == "active" ? "生效中" : (rule.status == "revoked" ? "已撤销" : "已过期"), tint: rule.status == "active" ? tint : .secondary)
            }

            inspectorField("作用范围", value: rule.scopeSummary, mono: true)
            if let origin = rule.modelOrigin {
                inspectorField("限定模型厂商", value: origin, mono: true)
            }
            if let note = rule.note, !note.isEmpty {
                inspectorField("规则备注", value: note)
            }
            inspectorField("创建时间", value: CountdownFormatter.formatShortLocalTime(rule.createdAt, now: store.now))
            inspectorField("自动过期时间", value: CountdownFormatter.formatShortLocalTime(rule.expiresAt, now: store.now))
            if rule.status == "active" {
                TimelineView(.periodic(from: .now, by: 1)) { context in
                    let liveRem = CountdownFormatter.remainingSeconds(for: rule, now: context.date)
                    inspectorField("剩余时长", value: CountdownFormatter.format(seconds: liveRem))
                }
            }
            inspectorField("规则 ID", value: rule.id, mono: true, copyKey: "rule-\(rule.id)")

            if rule.status == "active" && !store.connectionState.isLegacyMode {
                Button(role: .destructive) {
                    store.requestRevoke(id: rule.id)
                } label: {
                    SymbolLabel("提前撤销此规则", systemImage: "xmark.circle")
                        .frame(maxWidth: .infinity)
                }
                .accessibilityLabel(rule.revokeLabel(in: "详情检查器"))
                .accessibilityIdentifier("chancery.inspector.revoke.\(rule.id)")
                .buttonStyle(.bordered)
                .disabled(store.isWriting)
                .controlSize(.small)
            }

            Divider()
            cliPreviewBlock(
                .rule(rule.id),
                copyKey: "cli-revoke-\(rule.id)"
            )
        }
    }

    private func quotaInspector(provider: String, quota: NativeQuotaProvider) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            HStack {
                ProviderChip(provider)
                Spacer()
                StatusPill(quota.freshness == "stale" ? "数据较旧 · 估算" : ChanceryTheme.freshnessLabel(quota.freshness), tint: .secondary)
                    .fixedSize(horizontal: true, vertical: false)
            }

            if let observed = quota.observedAt {
                inspectorField("上次探测时间", value: CountdownFormatter.formatShortLocalTime(observed, now: store.now))
            }
            if let scope = quota.quotaScope {
                inspectorField("缓存作用域", value: scope, mono: true)
            }
            if let allowed = quota.ordinaryUsageAllowed {
                inspectorField("常规派发许可", value: allowed ? "允许常规派发" : "已触发限流保护")
            }

            let providerAlerts = (store.pauseAlerts + store.warnAlerts).filter { $0.provider == provider }
            if !providerAlerts.isEmpty {
                VStack(alignment: .leading, spacing: 6) {
                    Text("低额度预警状态")
                        .font(.caption2.weight(.semibold))
                        .foregroundStyle(.secondary)
                    ForEach(providerAlerts) { alert in
                        let groupPrefix = alert.window == "account" ? "" : (alert.nonDefaultQuotaGroup.map { "\(ModelDisplay.label($0)) · " } ?? "")
                        let leftText = alert.left.map { String(format: "剩余 %.1f%%", $0) } ?? (alert.friendlyReasonLabel ?? "已受限")
                        SurfaceCard(accentBarColor: alert.isPause ? .red : .orange, padding: 8) {
                            VStack(alignment: .leading, spacing: 3) {
                                HStack {
                                    Text("\(groupPrefix)\(alert.friendlyWindowLabel) · \(leftText)")
                                        .font(.caption.weight(.semibold))
                                        .lineLimit(1)
                                    Spacer()
                                    StatusPill(alert.friendlyLevelLabel, tint: alert.isPause ? .red : .orange)
                                        .fixedSize(horizontal: true, vertical: false)
                                }
                                Text(alert.friendlyActionLabel)
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                            }
                        }
                    }
                }
            }

            let providerSubs = (store.snapshot?.resources?.subscriptions ?? []).filter { $0.provider == provider }
            if !providerSubs.isEmpty {
                let currency = store.effectiveDisplayCurrency
                let fxRate = store.activeFXRate
                VStack(alignment: .leading, spacing: 6) {
                    Text("关联订阅资产")
                        .font(.caption2.weight(.semibold))
                        .foregroundStyle(.secondary)
                    ForEach(providerSubs) { sub in
                        let planDesc = [
                            SubscriptionTierDisplay.friendlyPlanLabel(sub.plan?.configured ?? sub.plan?.observed),
                            sub.plan?.friendlyConsistencyLabel,
                            sub.monthlyFee.map { "\($0.formatted(currency: currency, fallbackFXRate: fxRate))/月" },
                        ].compactMap { $0 }.joined(separator: " · ")
                        inspectorField(sub.effectiveDisplayName, value: planDesc.isEmpty ? sub.friendlyBindingLabel : planDesc)
                    }
                }
            }

            let providerRecs = (store.snapshot?.allocationRecommendations ?? []).filter { $0.provider == provider }
            if !providerRecs.isEmpty {
                VStack(alignment: .leading, spacing: 4) {
                    Text("条件式分流建议")
                        .font(.caption2.weight(.semibold))
                        .foregroundStyle(.secondary)
                    ForEach(providerRecs) { rec in
                        HStack(spacing: 6) {
                            Text(rec.quotaGroup == "default" ? "默认池" : ModelDisplay.label(rec.quotaGroup))
                                .font(.caption2.weight(.medium))
                                .lineLimit(1)
                            StatusPill(rec.friendlyActionLabel, tint: rec.action == "avoid" ? .red : (rec.action == "conserve" ? .orange : .secondary))
                                .fixedSize(horizontal: true, vertical: false)
                            Text(rec.friendlyReasonLabel)
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                                .lineLimit(1)
                        }
                    }
                }
            }

            ForEach(quota.orderedGroups(now: store.now)) { group in
                VStack(alignment: .leading, spacing: 6) {
                    HStack(spacing: 6) {
                        if group.group != "default" && group.group.caseInsensitiveCompare(provider) != .orderedSame {
                            QuotaGroupMark(provider: provider, group: group.group, size: 13)
                        }
                        Text(ModelDisplay.label(group.group))
                            .font(.caption.weight(.semibold))
                        Spacer()
                        QuotaGroupBadge(group: group, now: store.now)
                    }
                    ForEach(group.orderedWindows(now: store.now)) { win in
                        VStack(alignment: .leading, spacing: 4) {
                            QuotaWindowView(window: win, now: store.now)
                            if let elapsed = win.elapsed(now: store.now) {
                                Text(String(format: "窗口进度已过 %.1f%%", elapsed))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                            }
                            if let ratio = win.pacingRatio {
                                Text(String(format: "速率比 %.2f×", ratio))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                            }
                            if let burn = win.burnPpPerHour {
                                Text(String(format: "近期消耗 %.2f%%/小时", burn))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                            }
                        }
                        .padding(8)
                        .background(ChanceryTheme.subtleFill)
                        .clipShape(RoundedRectangle(cornerRadius: 7, style: .continuous))
                    }
                }
            }

            Button {
                Task { await store.refreshQuota(providers: [provider]) }
            } label: {
                SymbolLabel("定向刷新 \(ChanceryTheme.providerDisplayName(provider)) 额度", systemImage: "antenna.radiowaves.left.and.right")
                    .frame(maxWidth: .infinity)
            }
            .buttonStyle(.borderedProminent)
            .controlSize(.small)
            .disabled(store.isRefreshingQuota)

            Divider()
            cliPreviewBlock(
                .quota(provider),
                copyKey: "cli-quota-\(provider)"
            )
        }
    }

    private func capabilityTierInspector(_ tier: CapabilityTierSummary) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            HStack {
                Text(tier.id)
                    .font(.callout.weight(.bold).monospaced())
                Spacer()
                StatusPill("\(tier.qualified.count) 项合格", tint: .accentColor)
            }
            if let note = tier.note, !note.isEmpty {
                inspectorField("说明", value: note)
            }
            VStack(alignment: .leading, spacing: 6) {
                Text("准入模型与档位")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                ForEach(tier.qualified, id: \.label) { item in
                    Text(item.label)
                        .font(.caption.monospaced())
                        .padding(.horizontal, 8)
                        .padding(.vertical, 5)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .background(ChanceryTheme.subtleFill)
                        .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))
                }
            }
        }
    }

    private func hardBanInspector(_ ban: HardBanSummary) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            StatusPill("不可越过硬禁令", tint: .red)
            inspectorField("目标选择器", value: ban.selector.label, mono: true)
            if let tiers = ban.disallowedTiers, !tiers.isEmpty {
                inspectorField("禁派档位", value: tiers.joined(separator: ", "), mono: true)
            }
            if let maxCtx = ban.maxContextTokens {
                inspectorField("上下文上限", value: "\(maxCtx / 1000)K tokens")
            }
            inspectorField("禁令依据", value: ban.reason)
        }
    }

    private func inspectorField(_ label: String, value: String, mono: Bool = false, copyKey: String? = nil) -> some View {
        VStack(alignment: .leading, spacing: 3) {
            HStack {
                Text(label)
                    .font(.caption2.weight(.semibold))
                    .foregroundStyle(.secondary)
                Spacer()
                if let copyKey {
                    Button(copiedKey == copyKey ? "已复制" : "复制") {
                        copyToPasteboard(value)
                        copiedKey = copyKey
                    }
                    .accessibilityLabel("复制\(label)")
                    .accessibilityIdentifier("chancery.inspector.copy.\(copyKey.prefix(while: { $0 != "-" }))")
                    .buttonStyle(.borderless)
                    .font(.caption2)
                    .foregroundStyle(Color.accentColor)
                }
            }
            Text(value)
                .font(mono ? .caption.monospaced() : .caption)
                .foregroundStyle(.primary)
                .textSelection(.enabled)
        }
    }

    enum PreviewAction {
        case task(String)
        case rule(String)
        case quota(String)
    }

    static func cliPreview(_ action: PreviewAction, isDemo: Bool, binary: String, stateDir: String,
                           routeArgs: [String]) -> (title: String, command: String) {
        let root = isDemo ? "<DEMO_STATE_ROOT>" : stateDir
        let title: String
        let arguments: [String]
        switch action {
        case .task(let provider):
            title = "终端查看在途状态"
            arguments = ["ps", "--state-dir", root, "--provider", provider, "--json", "--compact"]
        case .rule(let id):
            title = "等价撤销命令"
            arguments = CommandBuilder.overrideRevoke(stateDir: root, ruleId: id, apply: !isDemo)
        case .quota(let provider):
            title = "等价探针命令"
            arguments = CommandBuilder.controlSnapshot(stateDir: root, refreshProviders: [provider],
                                                       routeArgs: isDemo ? [] : routeArgs)
        }
        return (isDemo ? "示例命令（演示模式，仅预览不写入）" : title,
                CommandBuilder.displayCommand(binary: isDemo ? "chancery" : binary, arguments: arguments))
    }

    private func cliPreviewBlock(_ action: PreviewAction, copyKey: String) -> some View {
        let (title, command) = Self.cliPreview(action, isDemo: store.snapshotIsDemo, binary: store.binaryPath,
                                               stateDir: store.stateDir, routeArgs: store.effectiveRouteArgs)
        return VStack(alignment: .leading, spacing: 5) {
            HStack {
                Text(title)
                    .font(.caption2.weight(.semibold))
                    .foregroundStyle(.secondary)
                Spacer()
                Button(copiedKey == copyKey ? "已复制" : "复制命令") {
                    copyToPasteboard(command)
                    copiedKey = copyKey
                }
                .accessibilityLabel("复制\(title)")
                .accessibilityIdentifier("chancery.inspector.copy.command")
                .buttonStyle(.borderless)
                .font(.caption2)
                .foregroundStyle(Color.accentColor)
            }
            Text(command)
                .font(.system(size: 10.5, design: .monospaced))
                .foregroundStyle(.secondary)
                .textSelection(.enabled)
                .padding(8)
                .frame(maxWidth: .infinity, alignment: .leading)
                .background(ChanceryTheme.subtleFill)
                .clipShape(RoundedRectangle(cornerRadius: 7, style: .continuous))
        }
    }
}
