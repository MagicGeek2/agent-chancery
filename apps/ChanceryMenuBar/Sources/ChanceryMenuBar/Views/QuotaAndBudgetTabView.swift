import SwiftUI
import ChanceryControlCore

struct QuotaAndBudgetTabView: View {
    @Bindable var store: DashboardStore

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            if let snap = store.snapshot {
                if !store.pauseAlerts.isEmpty {
                    pauseAlertsBanner(store.pauseAlerts)
                }
                if !store.quarantinedBuckets.isEmpty {
                    quarantineClaimBanner(store.quarantinedBuckets)
                }
                subscriptionQuotaSection(snap)
                if hasEconomicsOrPacingData(snap) {
                    subscriptionEconomicsAndPacingSection(snap)
                }
                if store.connectionState.isLegacyMode {
                    SymbolLabel("当前 CLI 只支持查看。请切换至 v0.4.0 后编辑预算。", systemImage: "lock")
                }
                budgetSection(snap)
                if hasSubscriptionOrCapacityData(snap) {
                    subscriptionAndCapacitySection(snap)
                }
                if !snap.taskUsage.isEmpty {
                    taskUsageBenchmarkSection(snap.taskUsage)
                }
            }
        }
    }

    private func pauseAlertsBanner(_ alerts: [QuotaAlert]) -> some View {
        SurfaceCard(accentBarColor: .red, padding: 12) {
            VStack(alignment: .leading, spacing: 8) {
                HStack(spacing: 8) {
                    Image(systemName: "pause.circle.fill")
                        .accessibilityHidden(true)
                        .foregroundStyle(.red)
                    Text("低额度暂停提醒")
                        .font(.callout.weight(.semibold))
                    StatusPill("共 \(alerts.count) 处触线", tint: .red)
                    Spacer()
                }
                ForEach(alerts) { alert in
                    let host = ChanceryTheme.providerDisplayName(alert.provider)
                    let groupText = alert.window == "account" ? "" : (alert.nonDefaultQuotaGroup.map { " · \(ModelDisplay.label($0))" } ?? "")
                    let leftText = alert.left.map { String(format: "剩余 %.1f%%", $0) } ?? (alert.friendlyReasonLabel ?? "已受限")
                    HStack(spacing: 8) {
                        Text("\(host)\(groupText)（\(alert.friendlyWindowLabel)）")
                            .font(.caption.weight(.semibold))
                        Text(leftText)
                            .font(.caption.monospacedDigit())
                            .foregroundStyle(.red)
                        Spacer()
                        Text(alert.friendlyActionLabel)
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }
            }
        }
        .accessibilityIdentifier("chancery.quota.pauseBanner")
    }

    private func subscriptionQuotaSection(_ snap: ControlSnapshot) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            SectionHeader("细粒度订阅额度", subtitle: quotaScopeSubtitle(snap.quotaScope)) {
                Button {
                    Task { await store.refreshSnapshot(refreshQuota: true) }
                } label: {
                    HStack(spacing: 5) {
                        if store.isRefreshingQuota {
                            ProgressView().controlSize(.mini)
                        } else {
                            Image(systemName: "antenna.radiowaves.left.and.right")
                                .accessibilityHidden(true)
                        }
                        Text(store.isRefreshingQuota ? "正在探测..." : "显式刷新额度")
                    }
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.small)
                .disabled(store.isRefreshingQuota)
            }

            if let errors = snap.refreshErrors, !errors.isEmpty {
                SurfaceCard(accentBarColor: .orange, padding: 12) {
                    VStack(alignment: .leading, spacing: 6) {
                        SymbolLabel("额度探针刷新出错", systemImage: "exclamationmark.triangle.fill")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.orange)
                        ForEach(errors.keys.sorted(), id: \.self) { provider in
                            if let err = errors[provider] {
                                HStack(spacing: 6) {
                                    Text(ChanceryTheme.providerDisplayName(provider))
                                        .font(.caption2.weight(.bold))
                                        .foregroundStyle(.secondary)
                                    Text(err.message)
                                        .font(.caption2)
                                        .foregroundStyle(.secondary)
                                        .lineLimit(2)
                                }
                            }
                        }
                    }
                }
            }

            let probes = ExecutionProviders.quotaProbes.filter { snap.nativeQuota[$0] != nil }
            if probes.isEmpty {
                EmptyStateCard(
                    icon: "gauge.with.dots.needle.67percent",
                    title: "尚未获取原生额度快照",
                    message: "只读刷新不会自动启动外部探针进程。点击右上角「显式刷新额度」可立即查询 Codex / AGY / Kimi 的最新模型池余量。"
                ) {
                    Button("立即探测一次") {
                        Task { await store.refreshSnapshot(refreshQuota: true) }
                    }
                    .buttonStyle(.borderedProminent)
                    .controlSize(.small)
                    .padding(.top, 4)
                }
            } else {
                LazyVGrid(
                    columns: [GridItem(.adaptive(minimum: 310, maximum: 520), spacing: 14, alignment: .top)],
                    alignment: .leading,
                    spacing: 14
                ) {
                    ForEach(probes, id: \.self) { provider in
                        if let quota = snap.nativeQuota[provider] {
                            providerQuotaCard(provider: provider, quota: quota)
                        }
                    }
                }
            }
        }
    }

    private func quarantineClaimBanner(_ entries: [DashboardStore.QuarantinedBucketEntry]) -> some View {
        let canWrite = !store.isWriting && !store.connectionState.isLegacyMode
        return SurfaceCard(accentBarColor: .orange, padding: 12) {
            VStack(alignment: .leading, spacing: 10) {
                HStack(spacing: 8) {
                    Image(systemName: "tray.and.arrow.down.fill")
                        .accessibilityHidden(true)
                        .foregroundStyle(.orange)
                    Text("发现未归属的订阅观测数据")
                        .font(.callout.weight(.semibold))
                    StatusPill("待认领 \(entries.count)", tint: .orange)
                    Spacer()
                }
                Text("检测到切换了新账号或新套餐，相关记录已自动隔离，避免与原订阅折算混算。确认归属后将无损并入对应订阅。")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)

                ForEach(entries) { entry in
                    ViewThatFits(in: .horizontal) {
                        HStack(spacing: 10) {
                            quarantineBucketSummary(entry)
                            Spacer(minLength: 8)
                            quarantineClaimControls(entry, canWrite: canWrite)
                        }
                        VStack(alignment: .leading, spacing: 8) {
                            quarantineBucketSummary(entry)
                            quarantineClaimControls(entry, canWrite: canWrite)
                        }
                    }
                    .padding(10)
                    .background(ChanceryTheme.subtleFill)
                    .clipShape(RoundedRectangle(cornerRadius: ChanceryTheme.innerRadius, style: .continuous))
                }
            }
        }
        .accessibilityIdentifier("chancery.quota.quarantineBanner")
    }

    private func quarantineBucketSummary(_ entry: DashboardStore.QuarantinedBucketEntry) -> some View {
        HStack(spacing: 8) {
            ProviderChip(entry.provider, compact: true)
            VStack(alignment: .leading, spacing: 2) {
                Text(entry.bucket.bucket)
                    .font(.caption.weight(.semibold).monospaced())
                    .lineLimit(1)
                    .truncationMode(.middle)
                let planPart = entry.bucket.observedPlan.map { "观测套餐 \($0) · " } ?? ""
                Text("\(planPart)累计 \(entry.bucket.sampleCount) 条采样")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
            }
        }
    }

    @ViewBuilder
    private func quarantineClaimControls(_ entry: DashboardStore.QuarantinedBucketEntry, canWrite: Bool) -> some View {
        if entry.candidateTags.isEmpty {
            Text("请先在 policy.toml 声明目标订阅")
                .font(.caption2)
                .foregroundStyle(.secondary)
        } else if entry.candidateTags.count <= 2 {
            HStack(spacing: 6) {
                ForEach(entry.candidateTags, id: \.self) { target in
                    Button("并入 \(target)") {
                        Task {
                            await store.claimUntaggedBucket(
                                provider: entry.provider,
                                untaggedTag: entry.bucket.bucket,
                                targetTag: target
                            )
                        }
                    }
                    .buttonStyle(.borderedProminent)
                    .controlSize(.small)
                    .disabled(!canWrite)
                    .accessibilityIdentifier("chancery.quota.claim.\(entry.provider).\(target)")
                }
            }
        } else {
            Menu("一键并入订阅") {
                ForEach(entry.candidateTags, id: \.self) { target in
                    Button("并入 \(target)") {
                        Task {
                            await store.claimUntaggedBucket(
                                provider: entry.provider,
                                untaggedTag: entry.bucket.bucket,
                                targetTag: target
                            )
                        }
                    }
                }
            }
            .controlSize(.small)
            .disabled(!canWrite)
        }
    }

    private func providerQuotaCard(provider: String, quota: NativeQuotaProvider) -> some View {
        let isRefreshingThis = store.refreshingProvider == provider
        let severity = quota.severity(now: store.now)
        let tagInfo = store.snapshot?.subscriptionTags?[provider]
        return SurfaceCard(accentBarColor: severity == .normal ? nil : severity.tint, padding: 14, interactive: true) {
            VStack(alignment: .leading, spacing: 12) {
                HStack(spacing: 8) {
                    ProviderChip(provider)
                    if let tagInfo, let active = tagInfo.activeTag, !active.isEmpty {
                        providerTagControl(provider: provider, tagInfo: tagInfo, activeTag: active)
                    }
                    StatusPill(quota.freshness == "stale" ? "数据较旧 · 估算" : ChanceryTheme.freshnessLabel(quota.freshness),
                               tint: quota.freshness == "stale" ? .orange : .secondary)
                        .fixedSize(horizontal: true, vertical: false)
                    Spacer()
                    if store.connectionState.isLegacyMode, let date = store.legacyProbeDates[provider] {
                        Text("探测 " + date.formatted(date: .numeric, time: .shortened))
                            .font(.caption2.monospacedDigit())
                    } else if let observed = quota.observedAt {
                        Text(CountdownFormatter.formatShortLocalTime(observed, now: store.now))
                            .font(.caption2.monospacedDigit())
                            .foregroundStyle(.secondary)
                    }
                    Button {
                        Task { await store.refreshQuota(providers: [provider]) }
                    } label: {
                        if isRefreshingThis {
                            ProgressView().controlSize(.mini)
                        } else {
                            Image(systemName: "arrow.clockwise")
                                .accessibilityLabel("刷新 \(ChanceryTheme.providerDisplayName(provider)) 额度")
                                .font(.caption2)
                        }
                    }
                    .buttonStyle(.borderless)
                    .disabled(store.isRefreshingQuota)
                    .help("单独探测 \(ChanceryTheme.providerDisplayName(provider)) 实时额度")
                }

                if quota.groups.isEmpty {
                    let msg: String = {
                        if quota.reason == "policy_restricted" {
                            return "未绑定策略路由（policy_restricted），请在「连接设置」核对 --route-id。"
                        }
                        return quota.reason.map { "未观测（\($0)）" } ?? "当前无可用额度窗口数据。"
                    }()
                    Text(msg)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                } else {
                    VStack(spacing: 12) {
                        ForEach(quota.orderedGroups(now: store.now)) { group in
                            quotaGroupBlock(provider: provider, group: group)
                        }
                    }
                }
            }
            .contentShape(Rectangle())
            .onTapGesture {
                store.inspect(.quota(provider, isDemo: store.snapshotIsDemo))
            }
        }
    }

    @ViewBuilder
    private func providerTagControl(provider: String, tagInfo: ProviderSubscriptionTags, activeTag: String) -> some View {
        let canSwitch = !store.isWriting
            && !store.connectionState.isLegacyMode
            && !tagInfo.tags.isEmpty
            && (tagInfo.tags.count > 1 || tagInfo.quarantined)
        if canSwitch {
            Menu {
                ForEach(tagInfo.tags) { item in
                    Button {
                        Task { await store.switchSubscriptionTag(provider: provider, tag: item.tag) }
                    } label: {
                        let planSuffix = item.plan.map { " (\($0))" } ?? ""
                        let prefix = item.active ? "✓ " : ""
                        Text("\(prefix)\(item.tag)\(planSuffix) · \(item.sampleCount) 样本")
                    }
                }
            } label: {
                HStack(spacing: 4) {
                    Image(systemName: tagInfo.quarantined ? "exclamationmark.triangle.fill" : "tag.fill")
                        .font(.system(size: 9))
                    Text(activeTag)
                        .font(.caption2.weight(.semibold))
                        .lineLimit(1)
                        .truncationMode(.middle)
                    Image(systemName: "chevron.down")
                        .font(.system(size: 8, weight: .bold))
                }
                .padding(.horizontal, 7)
                .padding(.vertical, 3)
                .foregroundStyle(tagInfo.quarantined ? Color.orange : Color.accentColor)
                .background((tagInfo.quarantined ? Color.orange : Color.accentColor).opacity(0.12))
                .clipShape(Capsule())
            }
            .menuStyle(.borderlessButton)
            .frame(maxWidth: 155, alignment: .leading)
            .accessibilityLabel("切换 \(ChanceryTheme.providerDisplayName(provider)) 订阅标签")
            .accessibilityIdentifier("chancery.quota.tagSwitcher.\(provider)")
        } else {
            StatusPill(activeTag, tint: tagInfo.quarantined ? .orange : .accentColor)
                .frame(maxWidth: 145, alignment: .leading)
        }
    }

    private func hasEconomicsOrPacingData(_ snap: ControlSnapshot) -> Bool {
        let hasEcon = !(snap.subscriptionEconomics?.subscriptions.isEmpty ?? true)
        let hasPacing = !(snap.pacing?.isEmpty ?? true)
        return hasEcon || hasPacing || snap.spilloverActive == true
    }

    private func subscriptionEconomicsAndPacingSection(_ snap: ControlSnapshot) -> some View {
        let currency = store.effectiveDisplayCurrency
        let fxRate = store.activeFXRate
        let entries = snap.subscriptionEconomics?.subscriptions ?? []
        let pacingList = snap.pacing ?? []
        return VStack(alignment: .leading, spacing: 12) {
            SectionHeader("订阅折算与 7 天消耗节奏", subtitle: "按多天累计真实用量折算每 1% 额度对应的官方 API 价值，并在不降低能力标准的前提下平滑 7 天余量。") {
                HStack(spacing: 6) {
                    if snap.spilloverActive == true {
                        StatusPill("预算内按量分流中", tint: .blue, showDot: true)
                    }
                    Button(currency == .cny ? "切美元 $" : "切人民币 ¥") {
                        store.displayCurrency = (currency == .cny) ? .usd : .cny
                    }
                    .buttonStyle(.bordered)
                    .controlSize(.mini)
                    .disabled(store.activeFXRate == nil)
                    .help(store.activeFXRate == nil ? "当前快照未提供汇率，暂按美元显示" : "本地即时切换人民币 / 美元显示，不触发网络请求")
                }
            }

            if !entries.isEmpty {
                LazyVGrid(
                    columns: [GridItem(.adaptive(minimum: 320, maximum: 540), spacing: 14, alignment: .top)],
                    alignment: .leading,
                    spacing: 14
                ) {
                    ForEach(entries) { entry in
                        let entryPacing = pacingList.filter {
                            $0.provider == entry.provider && $0.subscriptionTag == entry.subscriptionTag
                        }
                        subscriptionEconomicsCard(entry: entry, pacingRows: entryPacing, currency: currency, fxRate: fxRate)
                    }
                }
            } else if !pacingList.isEmpty {
                SurfaceCard(padding: 12) {
                    VStack(alignment: .leading, spacing: 8) {
                        ForEach(pacingList) { row in
                            pacingSummaryRow(row)
                        }
                    }
                }
            }
        }
        .accessibilityIdentifier("chancery.quota.economicsSection")
    }

    private func subscriptionEconomicsCard(
        entry: SubscriptionEconomicsEntry,
        pacingRows: [TagPacingView],
        currency: DisplayCurrency,
        fxRate: String?
    ) -> some View {
        let preferredSlots = entry.slots.sorted { lhs, rhs in
            let lIs7d = (lhs.slot == "7d" || lhs.durationMinutes == 10080)
            let rIs7d = (rhs.slot == "7d" || rhs.durationMinutes == 10080)
            if lIs7d != rIs7d { return lIs7d }
            let lRank = lhs.maturity == "calibrated_active" ? 0 : (lhs.maturity == "calibrated_advisory" ? 1 : 2)
            let rRank = rhs.maturity == "calibrated_active" ? 0 : (rhs.maturity == "calibrated_advisory" ? 1 : 2)
            if lRank != rRank { return lRank < rRank }
            return lhs.quotaGroup < rhs.quotaGroup
        }
        return SurfaceCard(accentBarColor: entry.active ? Color.accentColor : nil, padding: 14) {
            VStack(alignment: .leading, spacing: 12) {
                HStack(spacing: 8) {
                    ProviderChip(entry.provider, compact: true)
                    Text(entry.subscriptionTag)
                        .font(.callout.weight(.semibold))
                        .lineLimit(1)
                        .truncationMode(.middle)
                    if entry.active {
                        StatusPill("当前使用", tint: .accentColor)
                    }
                    Spacer()
                    if let plan = entry.plan, !plan.isEmpty {
                        Text(plan)
                            .font(.caption2.weight(.medium))
                            .foregroundStyle(.secondary)
                    }
                    Text("\(entry.historySamples) 采样")
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(.secondary)
                }

                if preferredSlots.isEmpty {
                    Text("该订阅尚无累计窗口样本，等待后续正常任务自然积累。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                } else {
                    // Attach each quota group's 7d pacing row at most once (preferring its 7d slot).
                    let primarySlotIdByGroup: [String: String] = {
                        var map: [String: String] = [:]
                        for s in preferredSlots where map[s.quotaGroup] == nil {
                            map[s.quotaGroup] = s.id
                        }
                        return map
                    }()
                    VStack(spacing: 10) {
                        ForEach(preferredSlots) { slot in
                            let matchingPacing = primarySlotIdByGroup[slot.quotaGroup] == slot.id
                                ? pacingRows.first { $0.quotaGroup == slot.quotaGroup }
                                : nil
                            slotEconomicsRow(slot: slot, pacing: matchingPacing, currency: currency, fxRate: fxRate)
                        }
                    }
                }

                let unmatchedPacing = pacingRows.filter { row in
                    !preferredSlots.contains { $0.quotaGroup == row.quotaGroup }
                }
                if !unmatchedPacing.isEmpty {
                    VStack(spacing: 6) {
                        ForEach(unmatchedPacing) { row in
                            pacingSummaryRow(row)
                        }
                    }
                }
            }
        }
    }

    private func slotEconomicsRow(
        slot: SlotEconomicsView,
        pacing: TagPacingView?,
        currency: DisplayCurrency,
        fxRate: String?
    ) -> some View {
        let slotFX = MoneyFormatter.firstValidFXRate(slot.fxRate, fxRate)
        let poolLabel = slot.quotaGroup == "default" ? "" : "\(ModelDisplay.label(slot.quotaGroup)) · "
        return VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 6) {
                Text("\(poolLabel)\(slot.friendlySlotLabel)")
                    .font(.caption.weight(.semibold))
                StatusPill(slot.friendlyMaturityLabel, tint: maturityTint(slot.maturity))
                    .fixedSize(horizontal: true, vertical: false)
                Spacer()
                if let mult = slot.monthlyValue?.capacity30dValueMultiplier,
                   let multNum = MoneyFormatter.decimal(mult), multNum > 0 {
                    Text("月等价 \(MoneyFormatter.formatNumber(multNum))× 月费")
                        .font(.caption2.weight(.semibold).monospacedDigit())
                        .foregroundStyle(Color(red: 0.16, green: 0.67, blue: 0.44))
                }
            }

            if slot.maturity == "warming_up", let warm = slot.warmupProgress {
                VStack(alignment: .leading, spacing: 4) {
                    SleekGaugeBar(value: warm.advisoryCompletionRatio, tint: .accentColor, height: 5)
                    Text(String(
                        format: "积累中：已观测 %.1f/%.0f 天 · 累计消耗 %.1f/%.0f%% · 有效任务 %d/%d 轮",
                        warm.daysObserved, warm.daysRequiredAdvisory,
                        warm.deltaPpObserved, warm.deltaPpRequired,
                        warm.tasksObserved, warm.tasksRequired
                    ))
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                }
            } else if let conv = slot.conversion, conv.usdPer1pp != nil {
                let per1pp = conv.formattedPer1pp(currency: currency, fxRate: slotFX, serverCurrency: slot.displayCurrency)
                let winFull = slot.capacity?.formattedWindow100pp(currency: currency, fxRate: slotFX, serverCurrency: slot.displayCurrency) ?? "—"
                let winRem = slot.capacity?.formattedRemaining(currency: currency, fxRate: slotFX, serverCurrency: slot.displayCurrency) ?? "—"
                let cap30d = slot.capacity?.formattedProjected30d(currency: currency, fxRate: slotFX, serverCurrency: slot.displayCurrency) ?? "—"

                HStack(spacing: 8) {
                    economicsMetricCell(label: "每 1% 折合 API", value: per1pp)
                    economicsMetricCell(label: "满额 / 当前余量", value: "\(winFull) / 余 \(winRem)")
                    economicsMetricCell(label: "30 天折合容量", value: cap30d)
                }

                if slot.externalUsageSuspected {
                    HStack(spacing: 4) {
                        Image(systemName: "info.circle.fill")
                            .font(.caption2)
                            .foregroundStyle(.orange)
                        Text("检测到站外消耗，当前按本地已知用量给出保守下界")
                            .font(.caption2)
                            .foregroundStyle(.orange)
                    }
                }
            }

            if let pacing {
                pacingSummaryRow(pacing)
            }
        }
        .padding(10)
        .background(ChanceryTheme.subtleFill)
        .clipShape(RoundedRectangle(cornerRadius: ChanceryTheme.innerRadius, style: .continuous))
    }

    private func economicsMetricCell(label: String, value: String) -> some View {
        VStack(alignment: .leading, spacing: 2) {
            Text(label)
                .font(.caption2)
                .foregroundStyle(.secondary)
                .lineLimit(1)
            Text(value)
                .font(.caption.weight(.semibold).monospacedDigit())
                .lineLimit(1)
                .minimumScaleFactor(0.85)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private func pacingSummaryRow(_ pacing: TagPacingView) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            HStack(spacing: 6) {
                StatusPill(pacing.friendlyPacingLabel, tint: pacingTint(pacing))
                    .fixedSize(horizontal: true, vertical: false)
                if let cut = pacing.dailyCut {
                    Text(String(format: "今日安全配额 %.1f%%", cut.safeBudgetPp))
                        .font(.caption2.monospacedDigit())
                        .foregroundStyle(pacing.dailyCutExceeded ? .orange : .secondary)
                }
                if pacing.burst5hGuard && pacing.pacingState != "behind" {
                    StatusPill("5h 突发护栏", tint: .orange)
                        .fixedSize(horizontal: true, vertical: false)
                }
                Spacer()
            }
            if let exp = pacing.exposure, exp.liveHoldCount > 0 || exp.unresolvedCount > 0 {
                let ppText = exp.total7dPp.flatMap(Double.init).map { String(format: " · 预占 7d %.1f%%", $0) } ?? ""
                let unresolvedText = exp.unresolvedCount > 0 ? " · 含 \(exp.unresolvedCount) 笔待确认" : ""
                Text("在途预留 \(exp.liveHoldCount) 笔\(ppText)\(unresolvedText)")
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(exp.unresolvedCount > 0 ? .orange : .secondary)
            }
        }
    }

    private func maturityTint(_ maturity: String) -> Color {
        switch maturity {
        case "calibrated_active": return Color(red: 0.16, green: 0.67, blue: 0.44)
        case "calibrated_advisory": return .blue
        default: return .secondary
        }
    }

    private func pacingTint(_ pacing: TagPacingView) -> Color {
        if pacing.reserveExhausted || pacing.overflowLocked { return .red }
        if pacing.burst5hGuard || pacing.dailyCutExceeded || pacing.pacingState == "ahead" { return .orange }
        if pacing.pacingState == "behind" { return Color(red: 0.16, green: 0.67, blue: 0.44) }
        return .secondary
    }

    private func quotaGroupBlock(provider: String, group: QuotaGroup) -> some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 6) {
                if group.group != "default" && group.group.caseInsensitiveCompare(provider) != .orderedSame {
                    QuotaGroupMark(provider: provider, group: group.group, size: 14)
                }
                Text(ModelDisplay.label(group.group))
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.primary)
                Spacer()
                QuotaGroupBadge(group: group, now: store.now)
            }

            ForEach(group.orderedWindows(now: store.now)) { window in
                VStack(alignment: .leading, spacing: 5) {
                    QuotaWindowView(window: window, now: store.now)
                    let elapsed = window.elapsed(now: store.now)
                    if window.exhaustsBeforeReset == true || window.pacingRatio != nil || elapsed != nil || window.burnPpPerHour != nil {
                        HStack(spacing: 8) {
                            if window.exhaustsBeforeReset == true {
                                Image(systemName: "flame.fill")
                                    .accessibilityHidden(true)
                                    .font(.caption2)
                                    .foregroundStyle(.orange)
                                Text(exhaustionWarningText(for: window))
                                    .font(.caption2.weight(.medium))
                                    .foregroundStyle(.orange)
                            } else if let ratio = window.pacingRatio {
                                Text(String(format: "节奏 %.2f×", ratio))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                            }
                            if let elapsed {
                                Text(String(format: "窗口已过 %.0f%%", elapsed))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                            }
                            if let burn = window.burnPpPerHour {
                                Text(String(format: "速率 %.2f%%/h", burn))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                            }
                            Spacer()
                        }
                    }
                }
                .padding(10)
                .background(ChanceryTheme.subtleFill)
                .clipShape(RoundedRectangle(cornerRadius: ChanceryTheme.innerRadius, style: .continuous))
            }
        }
    }

    private func budgetSection(_ snap: ControlSnapshot) -> some View {
        let activeUsageProviders = Set(snap.recentUsage.compactMap { provider, usage -> String? in
            if snap.policy.effectiveBudgets[provider] != nil { return provider }
            if usage.costBudget?.windows?.isEmpty == false { return provider }
            if (usage.runs5h ?? 0) > 0 || (usage.runs24h ?? 0) > 0 { return provider }
            if !ExecutionProviders.quotaProbes.contains(provider) { return provider }
            if let win = usage.usageCost?.windows?.first,
               let spent = MoneyFormatter.decimal(win.effectiveSpentUsd), spent > 0 {
                return provider
            }
            return nil
        })
        let providers = activeUsageProviders.union(snap.policy.effectiveBudgets.keys)
        let isLegacy = store.connectionState.isLegacyMode
        return VStack(alignment: .leading, spacing: 12) {
            SectionHeader("本地周期用量与手工预算", subtitle: "本地金额可随时在人民币与美元间切换（不发起网络或探针请求）；预算软上限仍以美元配置。") {
                Button {
                    store.openBudgetSheet(provider: "dsh")
                } label: {
                    SymbolLabel("配置手工预算", systemImage: "slider.horizontal.3")
                }
                .accessibilityIdentifier("chancery.budget.open")
                .controlSize(.small)
                .disabled(isLegacy)
            }

            ViewThatFits(in: .horizontal) {
                HStack(spacing: 12) {
                    currencyPicker
                    if let provenance = store.fxProvenanceText {
                        fxProvenanceLabel(provenance)
                    }
                    Spacer(minLength: 0)
                }
                VStack(alignment: .leading, spacing: 6) {
                    currencyPicker
                    if let provenance = store.fxProvenanceText {
                        fxProvenanceLabel(provenance)
                    }
                }
            }

            if providers.isEmpty {
                EmptyStateCard(
                    icon: "dollarsign.circle",
                    title: "暂无本地用量或手工预算记录",
                    message: "你可以为 Grok Build、DSH 等执行者配置 24 小时 / 7 天 / 月度 USD 软预算，防止意外超支。"
                ) {
                    Button("为 Grok Build 配置预算") {
                        store.openBudgetSheet(provider: "grok")
                    }
                    .controlSize(.small)
                    .disabled(isLegacy)
                    .padding(.top, 4)
                }
            } else {
                LazyVGrid(
                    columns: [GridItem(.adaptive(minimum: 310, maximum: 520), spacing: 14, alignment: .top)],
                    alignment: .leading,
                    spacing: 14
                ) {
                    ForEach(ExecutionProviders.sorted(providers), id: \.self) { provider in
                        budgetCard(provider: provider, usage: snap.recentUsage[provider] ?? ProviderRecentUsage(), isLegacy: isLegacy)
                    }
                }
            }
        }
    }

    private var currencyPicker: some View {
        Picker("显示币种", selection: $store.displayCurrency) {
            ForEach(DisplayCurrency.allCases) { currency in
                Text(currency.shortLabel).tag(currency)
            }
        }
        .pickerStyle(.segmented)
        .labelsHidden()
        .frame(width: 156)
        .accessibilityLabel("金额显示币种")
        .accessibilityIdentifier("chancery.budget.currency")
    }

    private func fxProvenanceLabel(_ provenance: String) -> some View {
        HStack(spacing: 5) {
            Image(systemName: store.currencyDegradedToUSD ? "exclamationmark.triangle.fill" : "arrow.triangle.2.circlepath")
                .accessibilityHidden(true)
                .font(.caption2)
                .foregroundStyle(store.currencyDegradedToUSD ? .orange : .secondary)
            Text(provenance)
                .font(.caption2)
                .foregroundStyle(store.currencyDegradedToUSD ? .orange : .secondary)
        }
        .accessibilityIdentifier("chancery.budget.fxProvenance")
    }

    private func budgetCard(provider: String, usage: ProviderRecentUsage, isLegacy: Bool) -> some View {
        let currency = store.effectiveDisplayCurrency
        let fxRate = store.activeFXRate
        return SurfaceCard(padding: 14) {
            VStack(alignment: .leading, spacing: 12) {
                HStack {
                    ProviderChip(provider)
                    if let tz = usage.costBudget?.timezone ?? usage.usageCost?.timezone {
                        Text(tz)
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                    Spacer()
                    Button("调整") {
                        store.openBudgetSheet(provider: provider)
                    }
                    .accessibilityLabel("调整 \(ChanceryTheme.providerDisplayName(provider)) 预算")
                    .accessibilityIdentifier("chancery.budget.edit.\(provider)")
                    .controlSize(.mini)
                    .disabled(isLegacy)
                }

                if let config = store.snapshot?.policy.effectiveBudgets[provider] {
                    let limits = [
                        config.maxRuns5h.map { "5h \($0) 次" },
                        config.maxRuns24h.map { "24h \($0) 次" },
                        config.maxTokens5h.map { "5h \($0) Token" },
                        config.maxTokens24h.map { "24h \($0) Token" },
                    ].compactMap { $0 }
                    if !limits.isEmpty {
                        Text("上限 " + limits.joined(separator: " · ")).font(.caption)
                    }
                }

                if usage.runs5h != nil || usage.runs24h != nil {
                    HStack(spacing: 10) {
                        if let r5 = usage.runs5h, let t5 = usage.tokens5h {
                            usageMiniChip(label: "近 5 小时", value: "\(r5) 次 · \(CountdownFormatter.formatTokenCount(t5)) tok")
                        }
                        if let r24 = usage.runs24h, let t24 = usage.tokens24h {
                            usageMiniChip(label: "近 24 小时", value: "\(r24) 次 · \(CountdownFormatter.formatTokenCount(t24)) tok")
                        }
                    }
                }

                if let windows = usage.costBudget?.windows, !windows.isEmpty {
                    VStack(spacing: 10) {
                        ForEach(windows) { win in
                            VStack(alignment: .leading, spacing: 5) {
                                HStack(alignment: .firstTextBaseline) {
                                    Text(periodLabel(win.period))
                                        .font(.caption.weight(.semibold))
                                    Spacer()
                                    Text("\(win.isEstimate ? "已知成本" : "已用") \(win.formattedSpent(currency: currency, fallbackFXRate: fxRate)) / \(win.formattedLimit(currency: currency, fallbackFXRate: fxRate))")
                                        .font(.caption.weight(.semibold).monospacedDigit())
                                    if let rem = win.formattedRemaining(currency: currency, fallbackFXRate: fxRate) {
                                        Text("余 \(rem)")
                                            .font(.caption2.monospacedDigit())
                                            .foregroundStyle(.secondary)
                                    }
                                }
                                if win.hasDistinctMultiplier {
                                    Text("基础价 \(win.formattedBase(currency: currency, fallbackFXRate: fxRate)) · 倍率折算 \(win.formattedAdjusted(currency: currency, fallbackFXRate: fxRate))")
                                        .font(.caption2.monospacedDigit())
                                        .foregroundStyle(.secondary)
                                }
                                if let warning = win.pricingWarning {
                                    Text("剩余上界 \(win.formattedRemainingUpperBound(currency: currency, fallbackFXRate: fxRate)) · \(warning)")
                                        .font(.caption).foregroundStyle(.orange)
                                }
                                if let spent = Double(win.effectiveSpentUsd ?? ""), let limit = Double(win.limitUsd ?? ""), limit > 0 {
                                    let ratio = min(max(spent / limit, 0), 1)
                                    SleekGaugeBar(value: ratio, tint: ChanceryTheme.spendTint(usedRatio: ratio), height: 6)
                                }
                            }
                            .padding(10)
                            .background(ChanceryTheme.subtleFill)
                            .clipShape(RoundedRectangle(cornerRadius: ChanceryTheme.innerRadius, style: .continuous))
                        }
                    }
                } else if let usageWindows = usage.usageCost?.windows, !usageWindows.isEmpty {
                    VStack(spacing: 8) {
                        ForEach(usageWindows) { win in
                            VStack(alignment: .leading, spacing: 4) {
                                HStack(alignment: .firstTextBaseline) {
                                    Text(win.isEstimate ? "近 \(win.period) 已知花费" : "近 \(win.period) API 等价花费")
                                        .font(.caption.weight(.semibold))
                                    Spacer()
                                    Text(win.formattedSpent(currency: currency, fallbackFXRate: fxRate))
                                        .font(.caption.weight(.semibold).monospacedDigit())
                                }
                                if win.hasDistinctMultiplier {
                                    Text("基础价 \(win.formattedBase(currency: currency, fallbackFXRate: fxRate)) · 倍率折算 \(win.formattedAdjusted(currency: currency, fallbackFXRate: fxRate))")
                                        .font(.caption2.monospacedDigit())
                                        .foregroundStyle(.secondary)
                                }
                                if let warning = win.pricingWarning {
                                    Text(warning)
                                        .font(.caption2)
                                        .foregroundStyle(.orange)
                                }
                            }
                            .padding(10)
                            .background(ChanceryTheme.subtleFill)
                            .clipShape(RoundedRectangle(cornerRadius: ChanceryTheme.innerRadius, style: .continuous))
                        }
                    }
                }
            }
        }
    }

    private func hasSubscriptionOrCapacityData(_ snap: ControlSnapshot) -> Bool {
        let hasSubs = !(snap.resources?.subscriptions.isEmpty ?? true)
        let hasConflicts = !(snap.resources?.conflicts.isEmpty ?? true)
        let hasCalibration = !(snap.capacityCalibration?.isEmpty ?? true)
        let hasRecs = !(snap.allocationRecommendations?.isEmpty ?? true)
        return hasSubs || hasConflicts || hasCalibration || hasRecs
    }

    private func subscriptionAndCapacitySection(_ snap: ControlSnapshot) -> some View {
        let currency = store.effectiveDisplayCurrency
        let fxRate = store.activeFXRate
        return VStack(alignment: .leading, spacing: 12) {
            SectionHeader("订阅资产与产能参考", subtitle: "只读展示已声明订阅、绑定核对状态与条件式分流建议（实际派发仍需实时准入）") {
                if let count = snap.resources?.subscriptions.count, count > 0 {
                    StatusPill("\(count) 项订阅", tint: .secondary)
                }
            }

            if let conflicts = snap.resources?.conflicts, !conflicts.isEmpty {
                SurfaceCard(accentBarColor: .orange, padding: 12) {
                    VStack(alignment: .leading, spacing: 6) {
                        SymbolLabel("检测到订阅绑定冲突", systemImage: "exclamationmark.triangle.fill")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.orange)
                        ForEach(conflicts) { conflict in
                            Text("\(ChanceryTheme.providerDisplayName(conflict.provider))（\(conflict.quotaGroup ?? "default")）：\(conflict.subscriptionIds.joined(separator: " / ")) · \(conflict.friendlyReasonLabel)")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                        }
                    }
                }
            }

            if let subs = snap.resources?.subscriptions, !subs.isEmpty {
                LazyVGrid(
                    columns: [GridItem(.adaptive(minimum: 260, maximum: 460), spacing: 12, alignment: .top)],
                    alignment: .leading,
                    spacing: 12
                ) {
                    ForEach(subs) { sub in
                        let conflict = sub.bindingState == "conflict" || sub.plan?.consistency == "conflict"
                        SurfaceCard(accentBarColor: conflict ? .orange : nil, padding: 12) {
                            VStack(alignment: .leading, spacing: 8) {
                                HStack(spacing: 6) {
                                    ProviderChip(sub.provider, compact: true)
                                    Text(sub.id)
                                        .font(.caption.weight(.semibold))
                                        .lineLimit(1)
                                    Spacer()
                                    StatusPill(sub.friendlyBindingLabel, tint: conflict ? .orange : (sub.bindingState == "matched" ? .green : .secondary))
                                }
                                HStack(spacing: 8) {
                                    if let plan = sub.plan {
                                        let planName = plan.configured ?? plan.observed ?? "未声明套餐"
                                        Text("\(sub.friendlyBillingLabel) · \(planName)")
                                            .font(.caption2)
                                            .foregroundStyle(.secondary)
                                        StatusPill(plan.friendlyConsistencyLabel, tint: plan.consistency == "conflict" ? .orange : .secondary)
                                    } else {
                                        Text(sub.friendlyBillingLabel)
                                            .font(.caption2)
                                            .foregroundStyle(.secondary)
                                    }
                                    Spacer()
                                    if let fee = sub.monthlyFee {
                                        Text("\(fee.formatted(currency: currency, fallbackFXRate: fxRate))/月")
                                            .font(.caption.weight(.semibold).monospacedDigit())
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let recs = snap.allocationRecommendations ?? []
            let cals = snap.capacityCalibration ?? []
            if !recs.isEmpty || !cals.isEmpty {
                SurfaceCard(padding: 12) {
                    VStack(alignment: .leading, spacing: 8) {
                        if !recs.isEmpty {
                            Text("分流与节奏建议")
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                            ForEach(recs.prefix(8)) { rec in
                                HStack(spacing: 8) {
                                    ProviderChip(rec.provider, compact: true)
                                    Text(rec.quotaGroup == "default" ? "默认池" : ModelDisplay.label(rec.quotaGroup))
                                        .font(.caption.weight(.medium))
                                        .lineLimit(1)
                                    StatusPill(rec.friendlyActionLabel, tint: recommendationTint(rec.action))
                                        .fixedSize(horizontal: true, vertical: false)
                                    Text(rec.friendlyReasonLabel)
                                        .font(.caption2)
                                        .foregroundStyle(.secondary)
                                        .lineLimit(1)
                                    Spacer()
                                    if let left = rec.evidence?.remainingPercent {
                                        Text(String(format: "余 %.1f%%", left))
                                            .font(.caption2.monospacedDigit())
                                            .foregroundStyle(.secondary)
                                    }
                                }
                                .padding(.vertical, 2)
                            }
                        }
                        if !recs.isEmpty && !cals.isEmpty {
                            Divider()
                        }
                        if !cals.isEmpty {
                            Text("本地产能校准")
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                            ForEach(cals.prefix(8)) { row in
                                HStack(spacing: 8) {
                                    ProviderChip(row.provider, compact: true)
                                    let tierSuffix = row.taskTier.map { " · \($0)" } ?? ""
                                    Text(ModelDisplay.label(row.model) + (row.effort.map { " [\($0)]" } ?? "") + tierSuffix)
                                        .font(.caption.monospaced())
                                        .lineLimit(1)
                                    Spacer()
                                    Text("\(row.localTaskCount) 轮历史")
                                        .font(.caption2.monospacedDigit())
                                        .foregroundStyle(.secondary)
                                    StatusPill(row.friendlyStatusLabel, tint: row.estimatedRemainingTasks != nil ? .accentColor : .secondary)
                                        .fixedSize(horizontal: true, vertical: false)
                                }
                                .padding(.vertical, 2)
                            }
                        }
                    }
                }
            }
        }
    }

    private func recommendationTint(_ action: String) -> Color {
        switch action {
        case "prefer_for_eligible_work": return Color(red: 0.16, green: 0.67, blue: 0.44)
        case "conserve": return .orange
        case "avoid": return .red
        default: return .secondary
        }
    }

    private func taskUsageBenchmarkSection(_ entries: [TaskUsageEntry]) -> some View {
        let sorted = entries.sorted { lhs, rhs in
            if lhs.sampleTasks != rhs.sampleTasks { return lhs.sampleTasks > rhs.sampleTasks }
            return lhs.model < rhs.model
        }
        return VStack(alignment: .leading, spacing: 10) {
            SectionHeader("近期模型实跑开销参考", subtitle: "基于本地历史任务统计的单任务平均 Token、P90 与平均耗时（用于模型与档位成本对比）") {
                StatusPill("\(sorted.count) 组配置", tint: .secondary)
            }

            SurfaceCard(padding: 12) {
                VStack(spacing: 6) {
                    HStack {
                        Text("宿主与模型档位")
                            .frame(maxWidth: .infinity, alignment: .leading)
                        Text("样本")
                            .frame(width: 44, alignment: .trailing)
                        Text("均值 Token")
                            .frame(width: 88, alignment: .trailing)
                        Text("P90 Token")
                            .frame(width: 88, alignment: .trailing)
                        Text("均值耗时")
                            .frame(width: 72, alignment: .trailing)
                    }
                    .font(.caption2.weight(.semibold))
                    .foregroundStyle(.secondary)
                    .padding(.horizontal, 6)

                    Divider()

                    ForEach(sorted.prefix(12)) { item in
                        HStack(spacing: 6) {
                            HStack(spacing: 6) {
                                ProviderChip(item.provider, compact: true)
                                Text(ModelDisplay.label(item.model) + (item.effort.map { " [\($0)]" } ?? ""))
                                    .font(.caption.monospaced())
                                    .lineLimit(1)
                            }
                            .frame(maxWidth: .infinity, alignment: .leading)

                            Text("\(item.sampleTasks)")
                                .font(.caption.monospacedDigit())
                                .foregroundStyle(.secondary)
                                .frame(width: 44, alignment: .trailing)

                            Text(item.meanTokens.map { CountdownFormatter.formatTokenCount(Int($0)) } ?? "—")
                                .font(.caption.weight(.medium).monospacedDigit())
                                .frame(width: 88, alignment: .trailing)

                            Text(item.p90Tokens.map { CountdownFormatter.formatTokenCount(Int($0)) } ?? "—")
                                .font(.caption.monospacedDigit())
                                .foregroundStyle(.secondary)
                                .frame(width: 88, alignment: .trailing)

                            Text(item.meanOperationSecondsPerTask.map { CountdownFormatter.formatElapsed(seconds: Int($0)) } ?? "—")
                                .font(.caption.monospacedDigit())
                                .foregroundStyle(.secondary)
                                .frame(width: 72, alignment: .trailing)
                        }
                        .padding(.horizontal, 6)
                        .padding(.vertical, 4)
                    }
                }
            }
        }
    }

    private func usageMiniChip(label: String, value: String) -> some View {
        VStack(alignment: .leading, spacing: 2) {
            Text(label)
                .font(.caption2)
                .foregroundStyle(.secondary)
            Text(value)
                .font(.caption.weight(.semibold).monospacedDigit())
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 6)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(ChanceryTheme.subtleFill)
        .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
    }

    private func quotaScopeSubtitle(_ scope: String?) -> String {
        switch scope {
        case "shared_modeb_cache": return "数据源：mode-b/2 共享观测缓存"
        case "this_cli_process": return "数据源：当前 CLI 进程按需探针"
        case "legacy_quota_cli": return "显示最近一次手动探测结果，普通轮询不会更新额度"
        case "legacy_unobserved": return "点击「显式刷新额度」查询实时余量"
        default: return "按模型池区分余量与重置窗口，不把高余量池与紧缺池混为一谈"
        }
    }

    private func periodLabel(_ period: String) -> String {
        switch period {
        case "24h": return "24 小时预算"
        case "7d": return "7 天预算"
        case "month": return "自然月预算"
        default: return "预算 · \(period)"
        }
    }

    private func exhaustionWarningText(for window: QuotaWindow) -> String {
        var text = "按当前速率"
        if let ratio = window.pacingRatio {
            text += String(format: "（%.2f×）", ratio)
        }
        if let projected = window.projectedExhaustAt {
            text += "预计 \(CountdownFormatter.formatShortLocalTime(projected, now: store.now)) 提前耗尽"
        } else {
            text += "将在重置前耗尽"
        }
        return text
    }
}

struct BudgetForm: Equatable {
    let provider: String
    var maxCost24h, maxCost7d, maxCostMonth: String
    var maxRuns5h, maxTokens5h, maxRuns24h, maxTokens24h: String
    var timezone, note: String

    init(provider: String, existing: BudgetConfig? = nil) {
        self.provider = provider
        maxCost24h = existing?.maxCostUsd24h ?? ""
        maxCost7d = existing?.maxCostUsd7d ?? ""
        maxCostMonth = existing?.maxCostUsdMonth ?? ""
        maxRuns5h = existing?.maxRuns5h.map(String.init) ?? ""
        maxTokens5h = existing?.maxTokens5h.map(String.init) ?? ""
        maxRuns24h = existing?.maxRuns24h.map(String.init) ?? ""
        maxTokens24h = existing?.maxTokens24h.map(String.init) ?? ""
        timezone = existing?.timezone ?? ""
        note = existing?.note ?? ""
    }

    private func field(_ raw: String) -> String? {
        let value = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        return value.isEmpty ? nil : value
    }

    static let emptyMessage = "请至少填写一项预算上限、结算时区或备注"

    var error: String? {
        if [maxCost24h, maxCost7d, maxCostMonth, maxRuns5h, maxTokens5h, maxRuns24h,
            maxTokens24h, timezone, note].compactMap(field).isEmpty {
            return Self.emptyMessage
        }
        if let tz = field(timezone) {
            // Foundation can accept a valid identifier followed by a NUL and arbitrary text.
            let isRegionName = tz.wholeMatch(of: /[A-Za-z_]+(?:\/[A-Za-z0-9_+-]+)+/) != nil
            guard (tz == "UTC" || isRegionName), TimeZone(identifier: tz) != nil else {
                return ControlClientError.invalidBudgetTimezone
            }
        }
        for text in [maxRuns5h, maxTokens5h, maxRuns24h, maxTokens24h].compactMap(field) {
            if text.hasPrefix("-") { return "次数和 Token 上限不能为负数" }
            if text.allSatisfy({ $0 == "0" }) { return "次数和 Token 上限必须大于 0" }
            guard text.wholeMatch(of: /[0-9]+/) != nil else {
                return "次数和 Token 上限必须是正整数"
            }
            if Int(text) == nil { return "次数或 Token 上限数值超出支持范围" }
        }
        for text in [maxCost24h, maxCost7d, maxCostMonth].compactMap(field) {
            if text.hasPrefix("-") { return "USD 金额不能为负数" }
            guard let match = text.wholeMatch(of: /([0-9]+)(?:\.([0-9]+))?/) else {
                return "USD 金额必须是正十进制数，例如 5.00"
            }
            let integer = match.1.drop(while: { $0 == "0" })
            let fraction = (match.2 ?? "").reversed().drop(while: { $0 == "0" })
            if integer.isEmpty && fraction.isEmpty { return "USD 金额必须大于 0" }
            guard integer.count <= 18, fraction.count <= 12 else {
                return "USD 金额最多支持 18 位整数和 12 位小数"
            }
        }
        return nil
    }

    func error(against existing: BudgetConfig?) -> String? {
        if let fieldError = error { return fieldError }
        let hasCost = ![maxCost24h, maxCost7d, maxCostMonth].compactMap(field).isEmpty
            || existing?.hasCostLimit == true
        if field(timezone) != nil && !hasCost {
            return ControlClientError.budgetTimezoneRequiresCostLimit
        }
        let hasAnyLimit = hasCost
            || ![maxRuns5h, maxTokens5h, maxRuns24h, maxTokens24h].compactMap(field).isEmpty
            || existing?.hasAnyLimit == true
        if !hasAnyLimit {
            return ControlClientError.budgetRequiresAtLeastOneLimit
        }
        return nil
    }

    // Python Decimal counts trailing zeros in the exponent. Preserve ordinary input such as 5.50.
    private func costField(_ raw: String) -> String? {
        guard let text = field(raw) else { return nil }
        guard let dot = text.firstIndex(of: ".") else { return text }
        let digits = text[text.index(after: dot)...]
        guard digits.count > 12, digits.dropFirst(12).allSatisfy({ $0 == "0" }) else { return text }
        return String(text[...dot] + digits.prefix(12))
    }

    func request(clear: Bool) -> BudgetUpdateRequest {
        BudgetUpdateRequest(provider: provider,
            maxRuns5h: field(maxRuns5h).flatMap(Int.init), maxRuns24h: field(maxRuns24h).flatMap(Int.init),
            maxTokens5h: field(maxTokens5h).flatMap(Int.init), maxTokens24h: field(maxTokens24h).flatMap(Int.init),
            maxCostUsd24h: costField(maxCost24h), maxCostUsd7d: costField(maxCost7d), maxCostUsdMonth: costField(maxCostMonth),
            timezone: field(timezone), note: field(note), clear: clear)
    }
}

struct BudgetEditorSheet: View {
    @Bindable var store: DashboardStore
    let initialProvider: String
    @Environment(\.dismiss) private var dismiss

    @State private var composing = false
    @State private var form = BudgetForm(provider: "dsh")

    private let providers = ExecutionProviders.ordered

    var body: some View {
        let hasExistingBudget = store.snapshot?.policy.effectiveBudgets[form.provider] != nil
        let formError = validationError(for: form)
        VStack(alignment: .leading, spacing: 16) {
            HStack {
                VStack(alignment: .leading, spacing: 2) {
                    Text("配置手工预算")
                        .font(.headline)
                    Text("通过 chancery policy budget 先预检再发布，确保 policy.toml 校验通过。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    store.clearPendingBudget()
                    dismiss()
                } label: {
                    Image(systemName: "xmark.circle.fill")
                        .accessibilityLabel("关闭预算编辑器")
                        .accessibilityIdentifier("chancery.budget.close")
                        .font(.title3)
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.borderless)
            }

            HStack(spacing: 8) {
                ForEach(providers, id: \.self) { p in
                    let selected = form.provider == p
                    Button {
                        if !selected { load(p) }
                    } label: {
                        ProviderChip(p, compact: true)
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 7)
                            .background(selected ? ChanceryTheme.providerColor(p).opacity(0.16) : ChanceryTheme.subtleFill)
                            .overlay(
                                RoundedRectangle(cornerRadius: 8, style: .continuous)
                                    .strokeBorder(selected ? ChanceryTheme.providerColor(p) : Color.clear, lineWidth: 1.2)
                            )
                            .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                    }
                    .buttonStyle(.plain)
                    .accessibilityIdentifier("chancery.budget.provider.\(p)")
                }
            }

            VStack(alignment: .leading, spacing: 6) {
                Text("留空保持原值（彻底移除请使用“预览清空”）").font(.caption)
                if form.provider != "dsh" {
                    Text("美元预算按已定价的记录估算，缺少价格或尚未结算的用量不计入已知开销。")
                        .font(.caption).foregroundStyle(.orange).fixedSize(horizontal: false, vertical: true)
                }
                Text("USD 成本软上限")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                HStack(spacing: 8) {
                    labeledField("24h USD", "maxCost24h", text: $form.maxCost24h)
                    labeledField("7d USD", "maxCost7d", text: $form.maxCost7d)
                    labeledField("月度 USD", "maxCostMonth", text: $form.maxCostMonth)
                }
            }

            VStack(alignment: .leading, spacing: 6) {
                HStack(spacing: 8) {
                    labeledField("5h 最大次数", "maxRuns5h", text: $form.maxRuns5h)
                    labeledField("5h 最大 Token", "maxTokens5h", text: $form.maxTokens5h)
                }
                Text("24 小时调用与 Token 软上限")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                HStack(spacing: 8) {
                    labeledField("最大次数", "maxRuns24h", text: $form.maxRuns24h)
                    labeledField("最大 Token", "maxTokens24h", text: $form.maxTokens24h)
                    labeledField("月度结算时区", "timezone", text: $form.timezone)
                }
            }

            labeledField("备注（可选）", "note", text: $form.note)

            if let preview = store.pendingBudgetPreview {
                SurfaceCard(accentBarColor: .accentColor, padding: 11) {
                    HStack(spacing: 8) {
                        Image(systemName: "checkmark.seal.fill")
                            .accessibilityHidden(true)
                            .foregroundStyle(Color.accentColor)
                        VStack(alignment: .leading, spacing: 2) {
                            Text("预检通过（基线 \(preview.baseRevision?.prefix(8) ?? "-")）")
                                .font(.caption.weight(.semibold))
                            let summary = if preview.changed == false {
                                "当前预算与现有配置一致，无需重复发布"
                            } else if store.pendingBudgetRequest?.clear == true {
                                "将移除 \(ChanceryTheme.providerDisplayName(form.provider)) 的全部预算限制"
                            } else {
                                "确认后将发布新预算"
                            }
                            Text(summary)
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                        }
                    }
                }
            }

            if let issue = store.previewError ?? (store.pendingBudgetRequest?.clear == true ? nil : formError) {
                Text(issue)
                    .font(.caption)
                    .foregroundStyle(.red)
                    .fixedSize(horizontal: false, vertical: true)
            }

            Divider()

            HStack {
                Button("预览清空") {
                    preview(clear: true)
                }
                .accessibilityIdentifier("chancery.budget.clear")
                .disabled(composing || !hasExistingBudget)
                .help(hasExistingBudget ? "预览移除当前宿主的手工预算" : "当前宿主尚未配置手工预算，无需清空")
                Spacer()
                Button("取消") {
                    store.clearPendingBudget()
                    dismiss()
                }
                .accessibilityIdentifier("chancery.budget.cancel")
                .keyboardShortcut(.cancelAction)
                Button("预览变更") {
                    preview(clear: false)
                }
                .accessibilityIdentifier("chancery.budget.preview")
                .keyboardShortcut(.return, modifiers: .command)
                .disabled(composing || formError != nil)
                if let preview = store.pendingBudgetPreview, preview.changed != false,
                   let pending = store.pendingBudgetRequest, !pending.clear || hasExistingBudget {
                    Button(pending.clear ? "确认清空预算" : "确认发布预算",
                           role: pending.clear ? .destructive : nil) {
                        let current = form.request(clear: pending.clear)
                        Task { await store.applyPendingBudget(current: current) }
                    }
                    .accessibilityIdentifier("chancery.budget.apply")
                    .buttonStyle(.borderedProminent)
                    .tint(pending.clear ? .red : .accentColor)
                    .disabled(!pending.clear && formError != nil)
                }
            }
        }
        .padding(20)
        .frame(width: 520)
        .disabled(store.isWriting)
        .onAppear { load(initialProvider) }
        .onChange(of: form) { _, _ in store.clearPendingBudget() }
        .onDisappear { store.clearPendingBudget() }
    }

    private func validationError(for candidate: BudgetForm) -> String? {
        guard let snapshot = store.snapshot else { return candidate.error }
        return candidate.error(against: snapshot.policy.effectiveBudgets[candidate.provider])
    }

    private func preview(clear: Bool) {
        let draft = form
        Task {
            guard draft == form, !composing, clear || validationError(for: draft) == nil else { return }
            await store.previewBudget(draft.request(clear: clear))
        }
    }

    private func load(_ provider: String) {
        store.clearPendingBudget()
        form = BudgetForm(provider: provider, existing: store.snapshot?.policy.effectiveBudgets[provider])
    }

    private func labeledField(_ title: String, _ key: String, text: Binding<String>) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(title)
                .font(.caption2)
                .foregroundStyle(.secondary)
            AccessibleTextField(title: title, placeholder: "留空保持原值",
                identifier: "chancery.budget.\(key)", text: text, composing: $composing,
                invalidatePreview: store.clearPendingBudget)
        }
    }
}
