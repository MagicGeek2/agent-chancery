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
                    Button("并入 \(entry.label(for: target))") {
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
                    Button("并入 \(entry.label(for: target))") {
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
        let bindingInfo = store.snapshot?.providerBindings?[provider]
        let hasConflict = bindingInfo?.hasBindingConflict == true
        let isPaygMode = bindingInfo?.billingModel == "payg"
            || quota.reason == "cc_switch_payg_mode"
            || bindingInfo?.invalidationReason == "cc_switch_payg_mode"
        let needsMultiplier = bindingInfo?.needsMultiplierConfirmation == true
        let cardJustSwitched = bindingInfo?.invalidationReason == "cc_switch_card_changed"
            || quota.reason == "cc_switch_card_changed"
        let tierBadge = (isPaygMode || cardJustSwitched || hasConflict)
            ? nil
            : (bindingInfo?.compactTierBadge ?? tagInfo?.activeItem?.compactHeaderBadge)
        let activeOverlayTag = tagInfo?.activeTag ?? bindingInfo?.subscriptionTag ?? "\(provider)-default"
        let cardAccent: Color? = hasConflict
            ? .red
            : (needsMultiplier ? .orange : (severity == .normal ? nil : severity.tint))
        return SurfaceCard(accentBarColor: cardAccent, padding: 14, interactive: true) {
            VStack(alignment: .leading, spacing: 12) {
                HStack(spacing: 8) {
                    ProviderChip(provider)
                    if hasConflict {
                        StatusPill("绑定冲突", tint: .red)
                            .fixedSize(horizontal: true, vertical: false)
                    } else if isPaygMode {
                        if let name = bindingInfo?.effectiveDisplayName, !name.isEmpty {
                            StatusPill(name, tint: .secondary)
                                .frame(maxWidth: 165, alignment: .leading)
                        }
                        StatusPill(needsMultiplier ? "待确认倍率" : "API 按量", tint: .orange)
                            .fixedSize(horizontal: true, vertical: false)
                    } else if let tagInfo, let active = tagInfo.activeTag, !active.isEmpty {
                        providerTagControl(provider: provider, tagInfo: tagInfo, activeTag: active, bindingInfo: bindingInfo)
                    } else if let name = bindingInfo?.effectiveDisplayName, !name.isEmpty {
                        StatusPill(name, tint: .accentColor)
                            .frame(maxWidth: 165, alignment: .leading)
                    }
                    if let tierBadge, !tierBadge.isEmpty {
                        StatusPill(tierBadge, tint: .secondary)
                            .fixedSize(horizontal: true, vertical: false)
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
                    if !isPaygMode && !hasConflict && !store.connectionState.isLegacyMode {
                        Button("套餐") {
                            store.openSubscriptionOverlaySheet(provider: provider, tag: activeOverlayTag)
                        }
                        .buttonStyle(.bordered)
                        .controlSize(.mini)
                        .help("配置该订阅的档位（如 Pro 200 / Pro 100）、月费与显示名")
                        .accessibilityIdentifier("chancery.quota.editOverlay.\(provider)")
                    }
                    if !isPaygMode {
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
                }

                if let conflictText = bindingInfo?.friendlyConflictLabel {
                    HStack(alignment: .top, spacing: 6) {
                        Image(systemName: "exclamationmark.octagon.fill")
                            .font(.caption)
                            .foregroundStyle(.red)
                        Text(conflictText)
                            .font(.caption2)
                            .foregroundStyle(.red)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                    .padding(8)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(Color.red.opacity(0.08))
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                } else if isPaygMode && needsMultiplier {
                    HStack(spacing: 8) {
                        Image(systemName: "exclamationmark.triangle.fill")
                            .font(.caption)
                            .foregroundStyle(.orange)
                        Text("已切至 API 按量卡片，确认实付倍率前已拦截自动派发。")
                            .font(.caption2)
                            .foregroundStyle(.orange)
                            .fixedSize(horizontal: false, vertical: true)
                        Spacer(minLength: 4)
                        Button("确认 API 倍率") {
                            store.openChannelSheet(provider: provider)
                        }
                        .buttonStyle(.borderedProminent)
                        .controlSize(.mini)
                        .disabled(store.connectionState.isLegacyMode)
                        .accessibilityIdentifier("chancery.quota.confirmMultiplier.\(provider)")
                    }
                    .padding(8)
                    .background(Color.orange.opacity(0.10))
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                } else if isPaygMode && bindingInfo?.budgetReminder == true {
                    HStack(spacing: 8) {
                        Image(systemName: "info.circle")
                            .font(.caption)
                            .foregroundStyle(.secondary)
                        Text("当前未设人民币现金预算上限，已按确认倍率正常记账。")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        Spacer(minLength: 4)
                        Button("设置预算（可选）") {
                            store.openBudgetSheet(provider: provider)
                        }
                        .controlSize(.mini)
                        .disabled(store.connectionState.isLegacyMode)
                    }
                    .padding(8)
                    .background(ChanceryTheme.subtleFill)
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                }

                if quota.groups.isEmpty {
                    Text(quota.emptyQuotaMessage(
                        isPayg: isPaygMode, cardChanged: cardJustSwitched,
                        refreshing: isRefreshingThis || store.isRefreshingQuota
                    ))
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
    private func providerTagControl(
        provider: String,
        tagInfo: ProviderSubscriptionTags,
        activeTag: String,
        bindingInfo: ProviderBindingSummary? = nil
    ) -> some View {
        let displayLabel: String = {
            if let bName = bindingInfo?.displayName?.trimmingCharacters(in: .whitespacesAndNewlines), !bName.isEmpty {
                return bName
            }
            return tagInfo.displayName(for: activeTag)
        }()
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
                        let tierSuffix = item.tierAndFeeSummary.map { " (\($0))" } ?? ""
                        let prefix = item.active ? "✓ " : ""
                        Text("\(prefix)\(item.effectiveDisplayName)\(tierSuffix) · \(item.sampleCount) 样本")
                    }
                }
            } label: {
                HStack(spacing: 4) {
                    Image(systemName: tagInfo.quarantined ? "exclamationmark.triangle.fill" : "tag.fill")
                        .font(.system(size: 9))
                    Text(displayLabel)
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
            .frame(maxWidth: 185, alignment: .leading)
            .accessibilityLabel("切换 \(ChanceryTheme.providerDisplayName(provider)) 订阅标签")
            .accessibilityIdentifier("chancery.quota.tagSwitcher.\(provider)")
        } else {
            StatusPill(displayLabel, tint: tagInfo.quarantined ? .orange : .accentColor)
                .frame(maxWidth: 175, alignment: .leading)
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
                    .help(store.activeFXRate == nil
                          ? (store.hasNativeCnyBudget ? "当前快照未提供汇率，原生人民币预算按人民币显示" : "当前快照未提供汇率，暂按美元显示")
                          : "本地即时切换人民币 / 美元显示，不触发网络请求")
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
                    Text(entry.effectiveDisplayName)
                        .font(.callout.weight(.semibold))
                        .lineLimit(1)
                        .truncationMode(.middle)
                    if entry.active {
                        StatusPill("当前使用", tint: .accentColor)
                    }
                    Spacer()
                    if let tier = entry.tierSummaryText, !tier.isEmpty {
                        Text(tier)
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
        let channelProviders = Set((snap.apiChannels ?? [:]).keys)
        let paygBoundProviders = Set((snap.providerBindings ?? [:]).compactMap { provider, info in
            (info.billingModel == "payg" || info.needsMultiplierConfirmation) ? provider : nil
        })
        let providers = activeUsageProviders
            .union(snap.policy.effectiveBudgets.keys)
            .union(channelProviders)
            .union(paygBoundProviders)
        let isLegacy = store.connectionState.isLegacyMode
        return VStack(alignment: .leading, spacing: 12) {
            SectionHeader("按量渠道与现金预算", subtitle: "自动跟随 CC Switch 活跃渠道按倍率或官方人民币价表算账；24h / 7d / 月度上限统一硬拦截。") {
                Button {
                    store.openBudgetSheet(provider: "grok")
                } label: {
                    SymbolLabel("配置现金预算", systemImage: "slider.horizontal.3")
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
                    message: "你可以为 Grok Build、DSH 等执行者配置 24 小时 / 7 天 / 月度人民币或美元预算上限，防止意外超支。"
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
        .disabled(store.activeFXRate == nil)
        .help(store.activeFXRate == nil
              ? (store.hasNativeCnyBudget ? "当前快照未提供汇率，暂锁定按原生人民币显示" : "当前快照未提供汇率，暂锁定按美元显示")
              : "本地即时切换人民币 / 美元显示")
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

    private func cashLegend(_ win: CostBudgetWindow, tint: Color, currency: DisplayCurrency, fxRate: String?) -> some View {
        HStack(spacing: 12) {
            if let amount = win.formattedGrounded(currency: currency, fallbackFXRate: fxRate) {
                cashLegendItem("已确认 \(amount)", tint: tint)
            }
            if let pending = win.formattedPendingTotal(currency: currency, fallbackFXRate: fxRate) {
                cashLegendItem("估算/待结算 \(pending)", tint: SegmentedCashGaugeBar.pendingTint(for: tint))
            }
            if win.hasUnresolved {
                let amount = win.formattedUnresolved(currency: currency, fallbackFXRate: fxRate)
                cashLegendItem("未决敞口 \(amount)", tint: SegmentedCashGaugeBar.unresolvedTint)
            }
        }
        .font(.caption2.monospacedDigit())
        .foregroundStyle(.secondary)
        .help(win.cashBarTooltip(currency: currency, fallbackFXRate: fxRate) ?? "")
    }

    private func cashLegendItem(_ label: String, tint: Color) -> some View {
        HStack(spacing: 4) {
            Circle().fill(tint).frame(width: 6, height: 6)
            Text(label)
        }
    }

    private func budgetCard(provider: String, usage: ProviderRecentUsage, isLegacy: Bool) -> some View {
        let currency = store.effectiveDisplayCurrency
        let fxRate = store.activeFXRate
        let channelInfo = store.snapshot?.apiChannels?[provider]
        let bindingInfo = store.snapshot?.providerBindings?[provider]
        let needsMultiplier = bindingInfo?.needsMultiplierConfirmation == true
        let hasConflict = bindingInfo?.hasBindingConflict == true
        let cardAccent: Color? = hasConflict
            ? .red
            : ((channelInfo?.isAlertState == true || needsMultiplier) ? .orange : nil)
        return SurfaceCard(accentBarColor: cardAccent, padding: 14) {
            VStack(alignment: .leading, spacing: 12) {
                HStack {
                    ProviderChip(provider)
                    if let tz = usage.costBudget?.timezone ?? usage.usageCost?.timezone {
                        Text(tz)
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                    Spacer()
                    Button("调整预算") {
                        store.openBudgetSheet(provider: provider)
                    }
                    .accessibilityLabel("调整 \(ChanceryTheme.providerDisplayName(provider)) 预算")
                    .accessibilityIdentifier("chancery.budget.edit.\(provider)")
                    .controlSize(.mini)
                    .disabled(isLegacy)
                }

                if let conflictText = bindingInfo?.friendlyConflictLabel {
                    HStack(spacing: 6) {
                        Image(systemName: "exclamationmark.octagon.fill")
                            .font(.caption)
                            .foregroundStyle(.red)
                        Text(conflictText)
                            .font(.caption2)
                            .foregroundStyle(.red)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                    .padding(.horizontal, 9)
                    .padding(.vertical, 6)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .background(Color.red.opacity(0.08))
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                } else if needsMultiplier {
                    HStack(spacing: 6) {
                        Image(systemName: "exclamationmark.triangle.fill")
                            .font(.caption)
                            .foregroundStyle(.orange)
                        Text("待确认 API 倍率（已拦截自动派发）")
                            .font(.caption.weight(.medium))
                            .foregroundStyle(.orange)
                            .lineLimit(1)
                        Spacer(minLength: 4)
                        Button("确认倍率") {
                            store.openChannelSheet(provider: provider)
                        }
                        .accessibilityIdentifier("chancery.budget.confirmMultiplier.\(provider)")
                        .buttonStyle(.borderedProminent)
                        .controlSize(.mini)
                        .disabled(isLegacy)
                    }
                    .padding(.horizontal, 9)
                    .padding(.vertical, 6)
                    .background(Color.orange.opacity(0.10))
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                }

                // Follow-CC-Switch channel status capsule on its own row (narrow 310pt safe; no duplicate switcher).
                if let ch = channelInfo {
                    HStack(spacing: 6) {
                        Image(systemName: ch.isAlertState ? "exclamationmark.triangle.fill" : "link.circle.fill")
                            .font(.caption)
                            .foregroundStyle(ch.isAlertState ? .orange : Color.accentColor)
                        Text(ch.friendlyLabel)
                            .font(.caption.weight(.medium))
                            .foregroundStyle(ch.isAlertState ? .orange : .primary)
                            .lineLimit(1)
                        Spacer(minLength: 4)
                        if !ch.quarantined.isEmpty {
                            StatusPill("待认领 \(ch.quarantined.count)", tint: .orange)
                        }
                        Button(ch.isAlertState || !ch.quarantined.isEmpty ? "处理" : "渠道") {
                            store.openChannelSheet(provider: provider)
                        }
                        .accessibilityIdentifier("chancery.channel.manage.\(provider)")
                        .controlSize(.mini)
                        .disabled(isLegacy)
                    }
                    .padding(.horizontal, 9)
                    .padding(.vertical, 6)
                    .background(ch.isAlertState ? Color.orange.opacity(0.10) : ChanceryTheme.subtleFill)
                    .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                }

                if bindingInfo?.budgetReminder == true {
                    HStack(spacing: 5) {
                        Image(systemName: "info.circle")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        Text("未设人民币现金上限，当前仅按确认倍率记录实付花费（可随时设置预算上限）。")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                            .fixedSize(horizontal: false, vertical: true)
                    }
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
                            let segs = win.cashBarSegments
                            let tint = ChanceryTheme.spendTint(usedRatio: segs.total)
                            VStack(alignment: .leading, spacing: 6) {
                                HStack(alignment: .firstTextBaseline) {
                                    Text(periodLabel(win.period))
                                        .font(.caption.weight(.semibold))
                                    Spacer()
                                    Text("\(win.showsKnownCostPrefix ? "已知成本" : "已用") \(win.formattedSpent(currency: currency, fallbackFXRate: fxRate)) / \(win.formattedLimit(currency: currency, fallbackFXRate: fxRate))")
                                        .font(.caption.weight(.semibold).monospacedDigit())
                                    if let avail = win.formattedAvailable(currency: currency, fallbackFXRate: fxRate) {
                                        Text("可用 \(avail)")
                                            .font(.caption2.monospacedDigit())
                                            .foregroundStyle(.secondary)
                                    }
                                }
                                if win.hasLimit {
                                    SegmentedCashGaugeBar(
                                        grounded: segs.grounded,
                                        pending: segs.pending,
                                        unresolved: segs.unresolved,
                                        tint: tint,
                                        height: 7
                                    )
                                    .help(win.cashBarTooltip(currency: currency, fallbackFXRate: fxRate) ?? "")
                                }
                                if win.hasUncertainSpendSegment {
                                    cashLegend(win, tint: tint, currency: currency, fxRate: fxRate)
                                } else if win.hasLimit {
                                    HStack {
                                        Text(win.formattedZero(currency: currency, fallbackFXRate: fxRate))
                                        Spacer()
                                        Text(win.formattedLimit(currency: currency, fallbackFXRate: fxRate))
                                    }
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                                }
                                if win.isHardBudgetWarning, let warning = win.pricingWarning {
                                    HStack(spacing: 4) {
                                        Image(systemName: "exclamationmark.triangle.fill")
                                            .font(.caption2)
                                            .foregroundStyle(.orange)
                                        Text(warning)
                                            .font(.caption2)
                                            .foregroundStyle(.orange)
                                            .fixedSize(horizontal: false, vertical: true)
                                    }
                                }
                                if let breakdown = win.channelBreakdown, !breakdown.isEmpty {
                                    DisclosureGroup("渠道支出明细（\(breakdown.count)）") {
                                        VStack(alignment: .leading, spacing: 4) {
                                            ForEach(breakdown) { item in
                                                HStack {
                                                    Text(item.label)
                                                        .font(.caption2)
                                                        .foregroundStyle(.secondary)
                                                    Spacer()
                                                    Text(MoneyFormatter.formatAmount(
                                                        amountRaw: item.cashCny,
                                                        sourceCurrency: "CNY",
                                                        targetCurrency: currency,
                                                        fxRate: MoneyFormatter.firstValidFXRate(win.fxRate, fxRate)
                                                    ))
                                                    .font(.caption2.weight(.semibold).monospacedDigit())
                                                }
                                            }
                                        }
                                        .padding(.top, 4)
                                    }
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                                } else if win.hasDistinctMultiplier {
                                    Text("基础价 \(win.formattedBase(currency: currency, fallbackFXRate: fxRate)) · 倍率折算 \(win.formattedAdjusted(currency: currency, fallbackFXRate: fxRate))")
                                        .font(.caption2.monospacedDigit())
                                        .foregroundStyle(.secondary)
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
        let subOnly = (snap.resources?.subscriptions ?? []).filter { sub in
            let bm = (sub.billingModel ?? "subscription").lowercased()
            return bm != "payg" && bm != "pay_as_you_go"
        }
        let hasSubs = !subOnly.isEmpty
        let hasConflicts = !(snap.resources?.conflicts.isEmpty ?? true)
        let hasCalibration = !(snap.capacityCalibration?.isEmpty ?? true)
        let hasRecs = !(snap.allocationRecommendations?.isEmpty ?? true)
        return hasSubs || hasConflicts || hasCalibration || hasRecs
    }

    private func subscriptionAndCapacitySection(_ snap: ControlSnapshot) -> some View {
        let currency = store.effectiveDisplayCurrency
        let fxRate = store.activeFXRate
        let filteredSubs = (snap.resources?.subscriptions ?? []).filter { sub in
            let bm = (sub.billingModel ?? "subscription").lowercased()
            return bm != "payg" && bm != "pay_as_you_go"
        }
        return VStack(alignment: .leading, spacing: 12) {
            SectionHeader("订阅资产与产能参考", subtitle: "只读展示已声明订阅、绑定核对状态与条件式分流建议（实际派发仍需实时准入）") {
                if !filteredSubs.isEmpty {
                    StatusPill("\(filteredSubs.count) 项订阅", tint: .secondary)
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

            if !filteredSubs.isEmpty {
                LazyVGrid(
                    columns: [GridItem(.adaptive(minimum: 260, maximum: 460), spacing: 12, alignment: .top)],
                    alignment: .leading,
                    spacing: 12
                ) {
                    ForEach(filteredSubs) { sub in
                        let conflict = sub.bindingState == "conflict" || sub.plan?.consistency == "conflict"
                        SurfaceCard(accentBarColor: conflict ? .orange : nil, padding: 12) {
                            VStack(alignment: .leading, spacing: 8) {
                                HStack(spacing: 6) {
                                    ProviderChip(sub.provider, compact: true)
                                    Text(sub.effectiveDisplayName)
                                        .font(.caption.weight(.semibold))
                                        .lineLimit(1)
                                    Spacer()
                                    if !store.connectionState.isLegacyMode {
                                        Button("编辑") {
                                            store.openSubscriptionOverlaySheet(provider: sub.provider, tag: sub.id)
                                        }
                                        .buttonStyle(.borderless)
                                        .font(.caption2)
                                        .help("修改该订阅的档位、月费与显示名")
                                    }
                                    StatusPill(sub.friendlyBindingLabel, tint: conflict ? .orange : (sub.bindingState == "matched" ? .green : .secondary))
                                }
                                HStack(spacing: 8) {
                                    if let plan = sub.plan {
                                        let planName = SubscriptionTierDisplay.friendlyPlanLabel(plan.configured ?? plan.observed) ?? "未声明套餐"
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
    var budgetCurrency: DisplayCurrency
    var maxCost24h, maxCost7d, maxCostMonth: String
    var clearCost24h: Bool = false
    var clearCost7d: Bool = false
    var clearCostMonth: Bool = false
    var maxRuns5h, maxTokens5h, maxRuns24h, maxTokens24h: String
    var timezone, note: String

    init(provider: String, existing: BudgetConfig? = nil, defaultCurrency: DisplayCurrency = .usd, allowCny: Bool = true) {
        self.provider = provider
        let cur: DisplayCurrency = if !allowCny {
            .usd
        } else if let existing, existing.hasCostLimit {
            existing.preferredBudgetCurrency
        } else {
            defaultCurrency
        }
        self.budgetCurrency = cur
        if cur == .cny {
            maxCost24h = existing?.maxCostCny24h ?? ""
            maxCost7d = existing?.maxCostCny7d ?? ""
            maxCostMonth = existing?.maxCostCnyMonth ?? ""
        } else {
            maxCost24h = existing?.maxCostUsd24h ?? ""
            maxCost7d = existing?.maxCostUsd7d ?? ""
            maxCostMonth = existing?.maxCostUsdMonth ?? ""
        }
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

    var hasAnyPeriodClear: Bool {
        clearCost24h || clearCost7d || clearCostMonth
    }

    var error: String? {
        if !hasAnyPeriodClear && [maxCost24h, maxCost7d, maxCostMonth, maxRuns5h, maxTokens5h, maxRuns24h,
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
        let ccyPrefix = budgetCurrency == .cny ? "人民币" : "USD "
        let example = budgetCurrency == .cny ? "50.00" : "5.00"
        let maxFrac = budgetCurrency == .cny ? 2 : 12
        for text in [maxCost24h, maxCost7d, maxCostMonth].compactMap(field) {
            if text.hasPrefix("-") { return "\(ccyPrefix)金额不能为负数" }
            guard let match = text.wholeMatch(of: /([0-9]+)(?:\.([0-9]+))?/) else {
                return "\(ccyPrefix)金额必须是正十进制数，例如 \(example)"
            }
            let integer = match.1.drop(while: { $0 == "0" })
            let fraction = (match.2 ?? "").reversed().drop(while: { $0 == "0" })
            if integer.isEmpty && fraction.isEmpty { return "\(ccyPrefix)金额必须大于 0" }
            guard integer.count <= 18, fraction.count <= maxFrac else {
                return "\(ccyPrefix)金额最多支持 18 位整数和 \(maxFrac) 位小数"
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

    // Python Decimal counts trailing zeros in the exponent. Preserve ordinary input such as 50.00.
    private func costField(_ raw: String) -> String? {
        guard let text = field(raw) else { return nil }
        let limit = budgetCurrency == .cny ? 2 : 12
        guard let dot = text.firstIndex(of: ".") else { return text }
        let digits = text[text.index(after: dot)...]
        guard digits.count > limit, digits.dropFirst(limit).allSatisfy({ $0 == "0" }) else { return text }
        return String(text[...dot] + digits.prefix(limit))
    }

    func request(clear: Bool) -> BudgetUpdateRequest {
        if budgetCurrency == .cny {
            return BudgetUpdateRequest(
                provider: provider,
                maxRuns5h: field(maxRuns5h).flatMap(Int.init), maxRuns24h: field(maxRuns24h).flatMap(Int.init),
                maxTokens5h: field(maxTokens5h).flatMap(Int.init), maxTokens24h: field(maxTokens24h).flatMap(Int.init),
                maxCostCny24h: clearCost24h ? nil : costField(maxCost24h),
                maxCostCny7d: clearCost7d ? nil : costField(maxCost7d),
                maxCostCnyMonth: clearCostMonth ? nil : costField(maxCostMonth),
                clearCost24h: clearCost24h, clearCost7d: clearCost7d, clearCostMonth: clearCostMonth,
                timezone: field(timezone), note: field(note), clear: clear
            )
        }
        return BudgetUpdateRequest(
            provider: provider,
            maxRuns5h: field(maxRuns5h).flatMap(Int.init), maxRuns24h: field(maxRuns24h).flatMap(Int.init),
            maxTokens5h: field(maxTokens5h).flatMap(Int.init), maxTokens24h: field(maxTokens24h).flatMap(Int.init),
            maxCostUsd24h: clearCost24h ? nil : costField(maxCost24h),
            maxCostUsd7d: clearCost7d ? nil : costField(maxCost7d),
            maxCostUsdMonth: clearCostMonth ? nil : costField(maxCostMonth),
            clearCost24h: clearCost24h, clearCost7d: clearCost7d, clearCostMonth: clearCostMonth,
            timezone: field(timezone), note: field(note), clear: clear
        )
    }
}

struct BudgetEditorSheet: View {
    @Bindable var store: DashboardStore
    let initialProvider: String
    @Environment(\.dismiss) private var dismiss

    @State private var composing = false
    @State private var form = BudgetForm(provider: "grok")

    private let providers = ExecutionProviders.ordered

    var body: some View {
        let hasExistingBudget = store.snapshot?.policy.effectiveBudgets[form.provider] != nil
        let formError = validationError(for: form)
        let cnySupported = store.supportsNativeCnyBudget
        let unitTag = form.budgetCurrency == .cny ? "CNY ¥" : "USD $"
        VStack(alignment: .leading, spacing: 16) {
            HStack {
                VStack(alignment: .leading, spacing: 2) {
                    Text("配置现金与周期预算")
                        .font(.headline)
                    Text("通过 chancery policy budget 先预检再发布；支持原生人民币上限，24h / 7d / 月度统一硬拦截。")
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
                let existingCfg = store.snapshot?.policy.effectiveBudgets[form.provider]
                HStack {
                    Text("预算币种与现金上限（留空保持原值）")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Spacer()
                    Picker("预算币种", selection: Binding(
                        get: { form.budgetCurrency },
                        set: { next in
                            guard next != form.budgetCurrency else { return }
                            guard next == .usd || cnySupported else { return }
                            // Currency-switch safety: clear numeric inputs so $20 is never silently saved as ¥20!
                            form.budgetCurrency = next
                            form.maxCost24h = ""
                            form.maxCost7d = ""
                            form.maxCostMonth = ""
                            form.clearCost24h = false
                            form.clearCost7d = false
                            form.clearCostMonth = false
                            store.clearPendingBudget()
                        }
                    )) {
                        Text("人民币 ¥").tag(DisplayCurrency.cny)
                        Text("美元 $").tag(DisplayCurrency.usd)
                    }
                    .pickerStyle(.segmented)
                    .labelsHidden()
                    .frame(width: 152)
                    .disabled(!cnySupported && form.budgetCurrency == .usd)
                    .accessibilityIdentifier("chancery.budget.currencyPicker")
                }
                if !cnySupported {
                    Text("当前连接的旧版 CLI 仅支持美元预算上限，升级 CLI 后可启用原生人民币预算。")
                        .font(.caption2).foregroundStyle(.orange)
                }
                HStack(alignment: .top, spacing: 8) {
                    periodCostField(
                        title: "24h \(unitTag)", key: "maxCost24h", text: $form.maxCost24h,
                        clearFlag: $form.clearCost24h,
                        otherCurrencyNote: form.budgetCurrency == .cny ? existingCfg?.maxCostUsd24h.map { "现为 $\($0)" } : existingCfg?.maxCostCny24h.map { "现为 ¥\($0)" },
                        hasExisting: existingCfg?.maxCostCny24h != nil || existingCfg?.maxCostUsd24h != nil
                    )
                    periodCostField(
                        title: "7d \(unitTag)", key: "maxCost7d", text: $form.maxCost7d,
                        clearFlag: $form.clearCost7d,
                        otherCurrencyNote: form.budgetCurrency == .cny ? existingCfg?.maxCostUsd7d.map { "现为 $\($0)" } : existingCfg?.maxCostCny7d.map { "现为 ¥\($0)" },
                        hasExisting: existingCfg?.maxCostCny7d != nil || existingCfg?.maxCostUsd7d != nil
                    )
                    periodCostField(
                        title: "月度 \(unitTag)", key: "maxCostMonth", text: $form.maxCostMonth,
                        clearFlag: $form.clearCostMonth,
                        otherCurrencyNote: form.budgetCurrency == .cny ? existingCfg?.maxCostUsdMonth.map { "现为 $\($0)" } : existingCfg?.maxCostCnyMonth.map { "现为 ¥\($0)" },
                        hasExisting: existingCfg?.maxCostCnyMonth != nil || existingCfg?.maxCostUsdMonth != nil
                    )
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
        form = BudgetForm(
            provider: provider,
            existing: store.snapshot?.policy.effectiveBudgets[provider],
            defaultCurrency: store.supportsNativeCnyBudget ? .cny : .usd,
            allowCny: store.supportsNativeCnyBudget
        )
    }

    private func periodCostField(
        title: String,
        key: String,
        text: Binding<String>,
        clearFlag: Binding<Bool>,
        otherCurrencyNote: String?,
        hasExisting: Bool
    ) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            HStack(spacing: 4) {
                Text(title)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                Spacer(minLength: 0)
                if hasExisting && store.supportsNativeCnyBudget {
                    Button(clearFlag.wrappedValue ? "取消清除" : "清除") {
                        clearFlag.wrappedValue.toggle()
                        if clearFlag.wrappedValue { text.wrappedValue = "" }
                        store.clearPendingBudget()
                    }
                    .buttonStyle(.borderless)
                    .font(.caption2)
                    .foregroundStyle(clearFlag.wrappedValue ? .orange : .secondary)
                }
            }
            if clearFlag.wrappedValue {
                Text("保存后将移除此周期上限")
                    .font(.caption2)
                    .foregroundStyle(.orange)
                    .padding(.vertical, 5)
            } else {
                AccessibleTextField(title: title, placeholder: otherCurrencyNote ?? "留空保持原值",
                    identifier: "chancery.budget.\(key)", text: text, composing: $composing,
                    invalidatePreview: store.clearPendingBudget)
            }
        }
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

/// Compact channel management sheet (NO duplicate CC Switch switcher!).
/// Lets the user inspect the tracked CC Switch channel, bind an unrecognized CC Switch card,
/// create & bind a new channel profile for newly switched PAYG cards (with read-only CC Switch hint),
/// update a channel's multiplier, or perform a 2-step historical claim with delta preview.
struct ApiChannelSheet: View {
    @Bindable var store: DashboardStore
    let provider: String
    @Environment(\.dismiss) private var dismiss

    @State private var editingTag: String?
    @State private var multiplierDraft: String = ""
    @State private var claimTargetTags: [String: String] = [:]
    @State private var showCreateForm: Bool = false
    @State private var newTag: String = ""
    @State private var newDisplayName: String = ""
    @State private var newPricingMode: String = "cny_per_official_usd"
    @State private var newMultiplier: String = ""
    @State private var initializedCreateDraft: Bool = false
    @State private var reviewedBinding: ProviderBindingSummary?
    @State private var readOnlyLocalName: String?

    var body: some View {
        let ch = store.snapshot?.apiChannels?[provider]
        let liveBinding = store.snapshot?.providerBindings?[provider]
        let bindingInfo = initializedCreateDraft ? reviewedBinding : liveBinding
        let isThirdPartyCard = ChannelFormRules.isThirdPartyCard(
            provider: provider,
            ccCategory: bindingInfo?.ccCategory,
            billingModel: bindingInfo?.billingModel
        )
        let createSubmitAction = ChannelFormRules.createSubmitAction(
            capturedCardShortId: bindingInfo?.ccCardShortId
        )
        let needsSetup = ch == nil || ch?.profiles.isEmpty == true || bindingInfo?.needsMultiplierConfirmation == true
        VStack(alignment: .leading, spacing: 14) {
            HStack {
                VStack(alignment: .leading, spacing: 2) {
                    Text("\(ChanceryTheme.providerDisplayName(provider)) · API 渠道与计价")
                        .font(.headline)
                    Text("渠道切换在 CC Switch 中操作，机枢院只读跟踪并按确认后的渠道倍率核算实付金额。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    dismiss()
                } label: {
                    Image(systemName: "xmark.circle.fill")
                        .font(.title3)
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.borderless)
            }

            if let conflictText = bindingInfo?.friendlyConflictLabel {
                SurfaceCard(accentBarColor: .red, padding: 10) {
                    HStack(alignment: .top, spacing: 6) {
                        Image(systemName: "exclamationmark.octagon.fill")
                            .font(.caption)
                            .foregroundStyle(.red)
                        Text(conflictText)
                            .font(.caption2)
                            .foregroundStyle(.red)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                }
            }

            if let ch {
                SurfaceCard(accentBarColor: ch.isAlertState ? .orange : .accentColor, padding: 10) {
                    HStack {
                        VStack(alignment: .leading, spacing: 2) {
                            Text("当前识别渠道")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            Text(ch.friendlyLabel)
                                .font(.callout.weight(.semibold))
                        }
                        Spacer()
                        StatusPill(ch.isAlertState ? "需核对" : "已对齐", tint: ch.isAlertState ? .orange : .green)
                    }
                }

                if !ch.profiles.isEmpty {
                    VStack(alignment: .leading, spacing: 8) {
                        Text("已声明计价渠道")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.secondary)
                        ForEach(ch.profiles) { prof in
                            VStack(alignment: .leading, spacing: 6) {
                                HStack {
                                    VStack(alignment: .leading, spacing: 2) {
                                        Text(prof.displayName ?? prof.tag)
                                            .font(.caption.weight(.semibold))
                                        Text("\(prof.kind == "official" ? "官方直连" : "第三方中转") · \(prof.pricingDescription)\(prof.bound ? " · 已绑定" : " · 未绑定")")
                                            .font(.caption2)
                                            .foregroundStyle(.secondary)
                                    }
                                    Spacer()
                                    if prof.pricingMode == "cny_per_official_usd" {
                                        Button(editingTag == prof.tag ? "收起" : "改倍率") {
                                            if editingTag == prof.tag {
                                                editingTag = nil
                                            } else {
                                                editingTag = prof.tag
                                                multiplierDraft = prof.multiplier ?? ""
                                            }
                                        }
                                        .controlSize(.mini)
                                    }
                                    Button("绑定当前卡") {
                                        Task {
                                            await store.bindActiveApiChannel(
                                                provider: provider,
                                                tag: prof.tag,
                                                expectedCardShortId: bindingInfo?.ccCardShortId,
                                                expectedBindingGeneration: bindingInfo?.bindingGeneration
                                            )
                                        }
                                    }
                                    .controlSize(.mini)
                                    .disabled(createSubmitAction == .saveProfileOnly)
                                    .help(
                                        createSubmitAction == .bindReviewedCard
                                            ? "将已核对的 CC Switch 活跃卡片映射到此计价渠道"
                                            : "当前未捕获到可核对的 CC Switch 卡片，请刷新后重新打开渠道面板"
                                    )
                                }
                                if editingTag == prof.tag {
                                    HStack(spacing: 8) {
                                        TextField("倍率（元 / $1 官方价）", text: $multiplierDraft)
                                            .textFieldStyle(.roundedBorder)
                                            .font(.caption)
                                        Button("保存倍率") {
                                            Task {
                                                await store.updateChannelMultiplier(
                                                    provider: provider, profile: prof, newMultiplier: multiplierDraft
                                                )
                                                editingTag = nil
                                            }
                                        }
                                        .controlSize(.small)
                                        .buttonStyle(.borderedProminent)
                                    }
                                }
                            }
                            .padding(9)
                            .background(ChanceryTheme.subtleFill)
                            .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                        }
                    }
                }

                if !ch.quarantined.isEmpty {
                    Divider()
                    VStack(alignment: .leading, spacing: 8) {
                        Text("历史未归属隔离记录（两步认领，不改当前渠道）")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.orange)
                        ForEach(ch.quarantined) { q in
                            let defaultTarget = ch.profiles.first?.tag ?? ""
                            let targetBinding = Binding<String>(
                                get: { claimTargetTags[q.bucket] ?? defaultTarget },
                                set: { next in
                                    claimTargetTags[q.bucket] = next
                                    store.pendingChannelClaimPreview = nil
                                }
                            )
                            let shortLabel = q.bucket.split(separator: ":").last.map(String.init) ?? q.bucket
                            HStack {
                                Text("未归属卡片 · \(shortLabel)（\(q.count) 次）")
                                    .font(.caption2.monospacedDigit())
                                Spacer()
                                Picker("归属渠道", selection: targetBinding) {
                                    ForEach(ch.profiles) { p in
                                        Text(p.displayName ?? p.tag).tag(p.tag)
                                    }
                                }
                                .labelsHidden()
                                .frame(width: 140)
                                Button("预览认领") {
                                    let target = targetBinding.wrappedValue
                                    Task {
                                        await store.previewApiChannelClaim(
                                            provider: provider, bucket: q.bucket, targetTag: target,
                                            multiplier: nil
                                        )
                                    }
                                }
                                .controlSize(.mini)
                            }
                        }
                        if let preview = store.pendingChannelClaimPreview {
                            let targetLabel = ch.profiles.first(where: { $0.tag == preview.targetTag })?.displayName ?? preview.targetTag
                            SurfaceCard(accentBarColor: .orange, padding: 10) {
                                VStack(alignment: .leading, spacing: 6) {
                                    Text("预览：\(preview.matchedUnits) 条记录归属至 \(targetLabel)")
                                        .font(.caption.weight(.semibold))
                                    Text("预计实付 ¥\(preview.projectedCny)（差额 ¥\(preview.deltaCny)）· 仅补录历史，不改变当前活跃渠道")
                                        .font(.caption2)
                                        .foregroundStyle(.secondary)
                                    HStack {
                                        Spacer()
                                        Button("确认认领") {
                                            Task {
                                                await store.applyApiChannelClaim(
                                                    provider: provider, bucket: preview.bucket,
                                                    targetTag: preview.targetTag,
                                                    multiplier: preview.effectiveMultiplier
                                                )
                                            }
                                        }
                                        .controlSize(.small)
                                        .buttonStyle(.borderedProminent)
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if showCreateForm || needsSetup {
                Divider()
                VStack(alignment: .leading, spacing: 8) {
                    HStack {
                        Text(needsSetup && createSubmitAction == .bindReviewedCard ? "新增并绑定当前 API 卡片" : "新增 API 渠道配置")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(needsSetup ? .orange : .secondary)
                        Spacer()
                        if !needsSetup {
                            Button("收起") { showCreateForm = false }
                                .buttonStyle(.borderless)
                                .font(.caption2)
                        }
                    }
                    HStack(spacing: 8) {
                        VStack(alignment: .leading, spacing: 3) {
                            Text("渠道标识（ASCII）")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            TextField("例如 cist", text: $newTag)
                                .textFieldStyle(.roundedBorder)
                                .font(.caption.monospaced())
                                .accessibilityIdentifier("chancery.channel.newTag")
                        }
                        VStack(alignment: .leading, spacing: 3) {
                            Text("显示名称")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            TextField(
                                readOnlyLocalName == nil ? "例如 CIST API" : "留空则仅本地跟随 CC Switch 显示",
                                text: $newDisplayName
                            )
                                .textFieldStyle(.roundedBorder)
                                .font(.caption)
                                .accessibilityIdentifier("chancery.channel.newDisplayName")
                        }
                    }
                    if let readOnlyLocalName {
                        Text("当前本地卡片：\(readOnlyLocalName)（只读，不会自动写入策略）")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                    Picker("计价方式", selection: $newPricingMode) {
                        Text("第三方倍率（元 / $1 官方价）").tag("cny_per_official_usd")
                        if !isThirdPartyCard {
                            Text("官方美元直连").tag("official_usd")
                            if provider == "dsh" {
                                Text("官方人民币价表").tag("official_cny_table")
                            }
                        }
                    }
                    .pickerStyle(.segmented)
                    .labelsHidden()
                    .onChange(of: newPricingMode) { _, requested in
                        newPricingMode = ChannelFormRules.pricingMode(
                            requested: requested,
                            isThirdPartyCard: isThirdPartyCard
                        )
                    }

                    if isThirdPartyCard {
                        Text("第三方 API 渠道必须手动确认人民币 / 官方美元倍率，不能使用官方直连计价。")
                            .font(.caption2)
                            .foregroundStyle(.orange)
                            .fixedSize(horizontal: false, vertical: true)
                    }

                    if newPricingMode == "cny_per_official_usd" {
                        VStack(alignment: .leading, spacing: 4) {
                            Text("确认实付倍率（必填，如 0.03 表示官方 $1 实际花费 ¥0.03）")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            TextField("请输入已核对的实付倍率，例如 0.03", text: $newMultiplier)
                                .textFieldStyle(.roundedBorder)
                                .font(.caption.monospaced())
                                .accessibilityIdentifier("chancery.channel.newMultiplier")
                            if let hint = bindingInfo?.ccCostMultiplierHint, !hint.isEmpty {
                                Text("CC Switch 卡片备注参考值：\(hint)（仅供参考，不会自动采用，请手动核对输入）")
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                            }
                        }
                    }

                    HStack {
                        Spacer()
                        Button(createSubmitAction.buttonTitle) {
                            let pricingMode = ChannelFormRules.pricingMode(
                                requested: newPricingMode,
                                isThirdPartyCard: isThirdPartyCard
                            )
                            let kind = pricingMode == "cny_per_official_usd" ? "third_party" : "official"
                            Task {
                                await store.createAndBindApiChannel(
                                    provider: provider,
                                    tag: newTag,
                                    kind: kind,
                                    pricingMode: pricingMode,
                                    multiplier: pricingMode == "cny_per_official_usd" ? newMultiplier : nil,
                                    displayName: newDisplayName,
                                    expectedCardShortId: bindingInfo?.ccCardShortId,
                                    expectedBindingGeneration: bindingInfo?.bindingGeneration
                                )
                                if store.channelActionError == nil {
                                    showCreateForm = false
                                }
                            }
                        }
                        .buttonStyle(.borderedProminent)
                        .controlSize(.small)
                        .accessibilityIdentifier("chancery.channel.createAndBind")
                    }
                }
                .padding(10)
                .background(needsSetup ? Color.orange.opacity(0.08) : ChanceryTheme.subtleFill)
                .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
            } else {
                HStack {
                    Button {
                        showCreateForm = true
                    } label: {
                        SymbolLabel("新增 API 渠道", systemImage: "plus")
                    }
                    .controlSize(.small)
                    Spacer()
                }
            }

            if let err = store.channelActionError {
                Text(err)
                    .font(.caption)
                    .foregroundStyle(.red)
                    .fixedSize(horizontal: false, vertical: true)
            }

            HStack {
                Spacer()
                Button("完成") { dismiss() }
                    .keyboardShortcut(.cancelAction)
            }
        }
        .padding(20)
        .frame(width: 520)
        .disabled(store.isWriting)
        .onAppear {
            if let ch = store.snapshot?.apiChannels?[provider], let first = ch.profiles.first?.tag {
                for q in ch.quarantined {
                    if claimTargetTags[q.bucket] == nil {
                        claimTargetTags[q.bucket] = first
                    }
                }
            }
            if !initializedCreateDraft {
                reviewedBinding = liveBinding
                let draft = ChannelFormRules.createDraft(
                    displayName: liveBinding?.displayName,
                    displaySource: liveBinding?.displaySource
                )
                newTag = draft.tag
                newDisplayName = draft.displayName
                readOnlyLocalName = draft.readOnlyLocalName
                newPricingMode = ChannelFormRules.pricingMode(
                    requested: newPricingMode,
                    isThirdPartyCard: isThirdPartyCard
                )
                // Never pre-fill newMultiplier from CC Switch cost_multiplier hint!
                newMultiplier = ""
                initializedCreateDraft = true
            }
        }
    }
}

/// 1-click subscription tier / monthly fee / display_name overlay editor (`chancery policy subscription set`).
/// Uses local `@State` drafts initialized once on appear so 15s background polling never clobbers user input.
struct SubscriptionOverlaySheet: View {
    @Bindable var store: DashboardStore
    let provider: String
    let initialTag: String
    @Environment(\.dismiss) private var dismiss

    @State private var tagDraft: String = ""
    @State private var displayNameDraft: String = ""
    @State private var planDraft: String = ""
    @State private var monthlyFeeDraft: String = ""
    @State private var currencyDraft: String = "USD"
    @State private var clearDisplayName: Bool = false
    @State private var clearMonthlyFee: Bool = false
    @State private var initialized: Bool = false

    struct TierPreset: Identifiable {
        let id: String
        let label: String
        let plan: String
        let fee: String
        let currency: String
    }

    private var presets: [TierPreset] { Self.presets(for: provider) }

    static func presets(for provider: String) -> [TierPreset] {
        switch provider {
        case "codex":
            return [
                TierPreset(id: "pro_200", label: "Pro 200 · $200/月", plan: "pro_200", fee: "200", currency: "USD"),
                TierPreset(id: "pro_100", label: "Pro 100 · $100/月", plan: "pro_100", fee: "100", currency: "USD"),
                TierPreset(id: "plus", label: "Plus · $20/月", plan: "plus", fee: "20", currency: "USD"),
            ]
        case "agy":
            return [
                TierPreset(id: "ultra_5x", label: "Ultra 5x · $99.99/月", plan: "ultra_5x", fee: "99.99", currency: "USD"),
                TierPreset(id: "ultra_20x", label: "Ultra 20x · $199.99/月", plan: "ultra_20x", fee: "199.99", currency: "USD"),
                TierPreset(id: "pro", label: "Pro · $19.99/月", plan: "pro", fee: "19.99", currency: "USD"),
            ]
        case "kimi":
            return [
                TierPreset(id: "allegretto", label: "Allegretto · ¥199/月", plan: "allegretto", fee: "199", currency: "CNY"),
                TierPreset(id: "pro", label: "Pro · ¥199/月", plan: "pro", fee: "199", currency: "CNY"),
            ]
        default:
            return [
                TierPreset(id: "pro", label: "Pro · ¥100/月", plan: "pro", fee: "100", currency: "CNY"),
            ]
        }
    }

    private var currentRequest: SubscriptionPolicyUpdateRequest {
        SubscriptionPolicyUpdateRequest(
            provider: provider,
            tag: tagDraft.trimmingCharacters(in: .whitespacesAndNewlines),
            plan: planDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : planDraft.trimmingCharacters(in: .whitespacesAndNewlines),
            displayName: clearDisplayName ? nil : (displayNameDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : displayNameDraft.trimmingCharacters(in: .whitespacesAndNewlines)),
            clearDisplayName: clearDisplayName,
            monthlyFee: clearMonthlyFee ? nil : (monthlyFeeDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : monthlyFeeDraft.trimmingCharacters(in: .whitespacesAndNewlines)),
            currency: clearMonthlyFee ? nil : (monthlyFeeDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : currencyDraft),
            clearMonthlyFee: clearMonthlyFee
        )
    }

    private var localValidationError: String? {
        if tagDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return "请填写订阅标识（ASCII 键名，例如 bonde-james）"
        }
        if planDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return "请选择或填写套餐档位（如 pro_200、pro_100）"
        }
        return nil
    }

    var body: some View {
        let bindingInfo = store.snapshot?.providerBindings?[provider]
        let readOnlyLocalName = bindingInfo?.displaySource == "cc_switch" ? bindingInfo?.displayName : nil
        VStack(alignment: .leading, spacing: 14) {
            HStack {
                VStack(alignment: .leading, spacing: 2) {
                    Text("\(ChanceryTheme.providerDisplayName(provider)) · 订阅档位与月费设置")
                        .font(.headline)
                    Text("只补充 CC Switch 未记录的商业档位（如 Pro 200 / Pro 100）、月费与显示名；写入 policy.toml 前先预检。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    store.clearPendingSubscriptionOverlay()
                    dismiss()
                } label: {
                    Image(systemName: "xmark.circle.fill")
                        .font(.title3)
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.borderless)
            }

            VStack(alignment: .leading, spacing: 6) {
                Text("快捷档位预设")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                HStack(spacing: 8) {
                    ForEach(presets) { preset in
                        let selected = planDraft == preset.plan && monthlyFeeDraft == preset.fee && !clearMonthlyFee
                        Button(preset.label) {
                            planDraft = preset.plan
                            monthlyFeeDraft = preset.fee
                            currencyDraft = preset.currency
                            clearMonthlyFee = false
                            store.clearPendingSubscriptionOverlay()
                        }
                        .buttonStyle(.bordered)
                        .tint(selected ? .accentColor : .secondary)
                        .controlSize(.small)
                        .accessibilityIdentifier("chancery.subOverlay.preset.\(preset.id)")
                    }
                }
            }

            VStack(alignment: .leading, spacing: 10) {
                HStack(spacing: 10) {
                    VStack(alignment: .leading, spacing: 4) {
                        Text("订阅标识（后台键名）")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        TextField("例如 bonde-james", text: $tagDraft)
                            .textFieldStyle(.roundedBorder)
                            .font(.caption.monospaced())
                            .onChange(of: tagDraft) { _, _ in store.clearPendingSubscriptionOverlay() }
                            .accessibilityIdentifier("chancery.subOverlay.tag")
                    }
                    VStack(alignment: .leading, spacing: 4) {
                        Text("套餐档位（plan）")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        TextField("例如 pro_200 或 pro_100", text: $planDraft)
                            .textFieldStyle(.roundedBorder)
                            .font(.caption.monospaced())
                            .onChange(of: planDraft) { _, _ in store.clearPendingSubscriptionOverlay() }
                            .accessibilityIdentifier("chancery.subOverlay.plan")
                    }
                }

                VStack(alignment: .leading, spacing: 4) {
                    HStack {
                        Text("展示名称（保留空格与原样连字符，例如 Bonde James 或 team-alpha）")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        Spacer()
                        Toggle("清除", isOn: $clearDisplayName)
                            .toggleStyle(.checkbox)
                            .font(.caption2)
                            .onChange(of: clearDisplayName) { _, cleared in
                                if cleared { displayNameDraft = "" }
                                store.clearPendingSubscriptionOverlay()
                            }
                    }
                    TextField(
                        readOnlyLocalName == nil ? "留空则不设置显示名" : "留空则仅本地跟随 CC Switch 显示",
                        text: $displayNameDraft
                    )
                        .textFieldStyle(.roundedBorder)
                        .font(.caption)
                        .disabled(clearDisplayName)
                        .onChange(of: displayNameDraft) { _, _ in store.clearPendingSubscriptionOverlay() }
                        .accessibilityIdentifier("chancery.subOverlay.displayName")
                    if let readOnlyLocalName {
                        Text("当前本地卡片：\(readOnlyLocalName)（只读，不会自动写入策略）")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }

                VStack(alignment: .leading, spacing: 4) {
                    HStack {
                        Text("月费与币种")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                        Spacer()
                        Toggle("清除月费", isOn: $clearMonthlyFee)
                            .toggleStyle(.checkbox)
                            .font(.caption2)
                            .onChange(of: clearMonthlyFee) { _, cleared in
                                if cleared { monthlyFeeDraft = "" }
                                store.clearPendingSubscriptionOverlay()
                            }
                    }
                    HStack(spacing: 8) {
                        TextField("例如 200", text: $monthlyFeeDraft)
                            .textFieldStyle(.roundedBorder)
                            .font(.caption.monospacedDigit())
                            .disabled(clearMonthlyFee)
                            .onChange(of: monthlyFeeDraft) { _, _ in store.clearPendingSubscriptionOverlay() }
                            .accessibilityIdentifier("chancery.subOverlay.monthlyFee")
                        Picker("币种", selection: $currencyDraft) {
                            Text("USD $").tag("USD")
                            Text("CNY ¥").tag("CNY")
                        }
                        .pickerStyle(.segmented)
                        .labelsHidden()
                        .frame(width: 132)
                        .disabled(clearMonthlyFee)
                        .onChange(of: currencyDraft) { _, _ in store.clearPendingSubscriptionOverlay() }
                    }
                }
            }

            if let preview = store.pendingSubscriptionPreview {
                SurfaceCard(accentBarColor: .accentColor, padding: 10) {
                    HStack(spacing: 8) {
                        Image(systemName: "checkmark.seal.fill")
                            .foregroundStyle(Color.accentColor)
                        VStack(alignment: .leading, spacing: 2) {
                            Text("预检通过（基线 \(preview.baseRevision?.prefix(8) ?? "-")）")
                                .font(.caption.weight(.semibold))
                            Text(preview.changed == false ? "当前配置与 policy.toml 一致，无需重复保存" : "确认后将更新订阅档位与展示信息")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                        }
                    }
                }
            }

            if let issue = store.subscriptionOverlayError ?? localValidationError {
                Text(issue)
                    .font(.caption)
                    .foregroundStyle(.red)
                    .fixedSize(horizontal: false, vertical: true)
            }

            Divider()

            HStack {
                Spacer()
                Button("取消") {
                    store.clearPendingSubscriptionOverlay()
                    dismiss()
                }
                .keyboardShortcut(.cancelAction)
                Button("预览变更") {
                    let req = currentRequest
                    Task { await store.previewSubscriptionOverlay(req) }
                }
                .disabled(localValidationError != nil)
                .accessibilityIdentifier("chancery.subOverlay.preview")
                if let preview = store.pendingSubscriptionPreview, preview.changed != false {
                    Button("确认保存") {
                        let req = currentRequest
                        Task { await store.applyPendingSubscriptionOverlay(current: req) }
                    }
                    .buttonStyle(.borderedProminent)
                    .disabled(localValidationError != nil)
                    .accessibilityIdentifier("chancery.subOverlay.apply")
                }
            }
        }
        .padding(20)
        .frame(width: 510)
        .disabled(store.isWriting)
        .onAppear {
            guard !initialized else { return }
            initialized = true
            store.clearPendingSubscriptionOverlay()
            tagDraft = initialTag
            let tagItem = store.snapshot?.subscriptionTags?[provider]?.tags.first { $0.tag == initialTag }
            let resourceItem = store.snapshot?.resources?.subscriptions.first { $0.id == initialTag && $0.provider == provider }
            let bindingItem = store.snapshot?.providerBindings?[provider]
            let declaredDisplayName = tagItem?.declared == true
                ? tagItem?.displayName
                : resourceItem?.displayName
            displayNameDraft = ChannelFormRules.subscriptionDisplayNameDraft(
                declaredDisplayName: declaredDisplayName,
                bindingDisplayName: bindingItem?.subscriptionTag == initialTag ? bindingItem?.displayName : nil,
                bindingDisplaySource: bindingItem?.displaySource
            )
            planDraft = tagItem?.plan
                ?? resourceItem?.plan?.configured
                ?? (bindingItem?.subscriptionTag == initialTag ? bindingItem?.plan : nil)
                ?? presets.first?.plan
                ?? ""
            monthlyFeeDraft = tagItem?.monthlyFee
                ?? resourceItem?.monthlyFee?.amount
                ?? (bindingItem?.subscriptionTag == initialTag ? bindingItem?.monthlyFee : nil)
                ?? ""
            currencyDraft = (tagItem?.currency
                ?? resourceItem?.monthlyFee?.currency
                ?? (bindingItem?.subscriptionTag == initialTag ? bindingItem?.currency : nil)
                ?? "USD").uppercased()
        }
        .onDisappear { store.clearPendingSubscriptionOverlay() }
    }
}
