import SwiftUI
import ChanceryControlCore

struct OverridesTabView: View {
    @Bindable var store: DashboardStore

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            if store.connectionState.isLegacyMode {
                legacyNoticeCard
            }

            activeSection

            if !store.connectionState.isLegacyMode {
                quickPresetsSection
                historySection
            }
        }
    }

    private var legacyNoticeCard: some View {
        SurfaceCard(accentBarColor: .orange, padding: 14) {
            HStack(spacing: 12) {
                Image(systemName: "clock.arrow.circlepath")
                    .accessibilityHidden(true)
                    .font(.title2)
                    .foregroundStyle(.orange)
                VStack(alignment: .leading, spacing: 3) {
                    Text("当前 CLI 不支持临时规则")
                        .font(.callout.weight(.semibold))
                    Text("请在连接设置中选择支持临时规则的 v0.4.0 CLI。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button("切换 CLI") {
                    store.presentSettings()
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.small)
            }
        }
    }

    private var activeSection: some View {
        let rules = store.snapshot?.activeOverrides ?? []
        return VStack(alignment: .leading, spacing: 10) {
            SectionHeader("当前生效的临时规则", subtitle: "每秒实时刷新剩余时长，到期后自动失效并保留历史记录") {
                HStack(spacing: 8) {
                    StatusPill("\(rules.count) 条生效", tint: rules.isEmpty ? .secondary : .orange)
                    if !store.connectionState.isLegacyMode {
                        Button {
                            store.openNewOverrideSheet()
                        } label: {
                            SymbolLabel("新增临时规则", systemImage: "plus")
                        }
                        .accessibilityIdentifier("chancery.override.new")
                        .buttonStyle(.borderedProminent)
                        .controlSize(.small)
                    }
                }
            }

            if rules.isEmpty {
                EmptyStateCard(
                    icon: "timer",
                    title: "暂无生效中的临时规则",
                    message: "当某个模型暂时限流、质量抖动或需要保守控制预算时，可随时添加定时失效的临时规则。"
                ) {
                    if !store.connectionState.isLegacyMode {
                        Button("新建第一条规则") {
                            store.openNewOverrideSheet()
                        }
                        .buttonStyle(.borderedProminent)
                        .controlSize(.small)
                        .padding(.top, 4)
                    }
                }
            } else {
                VStack(spacing: 10) {
                    ForEach(rules) { rule in
                        activeRuleCard(rule)
                    }
                }
            }
        }
    }

    private func activeRuleCard(_ rule: TemporaryRule) -> some View {
        let rem = CountdownFormatter.remainingSeconds(for: rule, now: store.now)
        let fraction = CountdownFormatter.remainingFraction(for: rule, now: store.now)
        let tint = ChanceryTheme.overrideKindTint(rule.kind)
        let expiringSoon = rem > 0 && rem <= 600

        return SurfaceCard(accentBarColor: tint, padding: 14, interactive: true) {
            VStack(alignment: .leading, spacing: 10) {
                HStack(alignment: .center, spacing: 10) {
                    VStack(alignment: .leading, spacing: 5) {
                        HStack(spacing: 6) {
                            StatusPill(ChanceryTheme.overrideKindLabel(rule.kind), tint: tint)
                            if rule.provider == "*" {
                                StatusPill("全部宿主", tint: .purple)
                            } else {
                                ProviderChip(rule.provider, compact: true)
                            }
                            if let origin = rule.modelOrigin, !origin.isEmpty {
                                HStack(spacing: 4) {
                                    if let mark = BrandMark.forProvider(origin) {
                                        BrandIconView(mark, size: 12, framed: false)
                                    }
                                    StatusPill("厂商 \(origin)", tint: .indigo)
                                }
                            }
                            if let target = secondaryScopeLabel(for: rule) {
                                Image(systemName: "chevron.right")
                                    .accessibilityHidden(true)
                                    .font(.system(size: 9, weight: .semibold))
                                    .foregroundStyle(.secondary)
                                Text(target)
                                    .font(.callout.weight(.semibold).monospaced())
                                    .foregroundStyle(.primary)
                                    .lineLimit(1)
                            }
                        }

                        if let note = rule.note, !note.isEmpty {
                            Text(note)
                                .font(.caption)
                                .foregroundStyle(.secondary)
                                .lineLimit(1)
                        }

                        HStack(spacing: 10) {
                            SymbolLabel("到期 \(CountdownFormatter.formatShortLocalTime(rule.expiresAt, now: store.now))", systemImage: "calendar.badge.clock")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            Text("ID \(shortID(rule.id))")
                                .font(.caption2.monospaced())
                                .foregroundStyle(.secondary)
                        }
                    }

                    Spacer()

                    VStack(alignment: .trailing, spacing: 2) {
                        Text(CountdownFormatter.format(seconds: rem))
                            .font(.system(.callout, design: .rounded).weight(.semibold).monospacedDigit())
                            .foregroundStyle(expiringSoon ? .orange : .primary)
                        Text(expiringSoon ? "即将到期" : "剩余有效时间")
                            .font(.caption2)
                            .foregroundStyle(expiringSoon ? Color.orange : Color.secondary.opacity(0.75))
                    }

                    Button("提前撤销") {
                        store.requestRevoke(id: rule.id)
                    }
                    .accessibilityLabel(rule.revokeLabel(in: "规则列表"))
                    .accessibilityIdentifier("chancery.override.revoke.\(rule.id)")
                    .disabled(store.isWriting || rem <= 0)
                    .controlSize(.small)
                }

                if let fraction {
                    SleekGaugeBar(value: fraction, tint: expiringSoon ? .orange : tint, height: 4)
                }
            }
            .contentShape(Rectangle())
            .onTapGesture {
                store.inspect(.rule(rule.id, isDemo: store.snapshotIsDemo))
            }
        }
    }

    private var quickPresetsSection: some View {
        VStack(alignment: .leading, spacing: 10) {
            SectionHeader("高频快捷模板", subtitle: "点击带入预设参数并打开预检，确认后再写入状态根")

            LazyVGrid(columns: [GridItem(.adaptive(minimum: 200, maximum: 320), spacing: 10)], spacing: 10) {
                presetButton(
                    title: "Codex 收紧姿态 4h",
                    subtitle: "posture · conserve",
                    brand: .codex,
                    badgeSymbol: "gauge.with.dots.needle.33percent",
                    tint: .orange
                ) {
                    store.openNewOverrideSheet(seed: OverrideAddRequest(kind: .posture, provider: "codex", tier: "conserve", duration: "4h"))
                }

                presetButton(
                    title: "临时禁用 AGY 2h",
                    subtitle: "deny · agy 整家",
                    brand: .agy,
                    badgeSymbol: "nosign",
                    tint: .red
                ) {
                    store.openNewOverrideSheet(seed: OverrideAddRequest(kind: .deny, provider: "agy", duration: "2h"))
                }

                presetButton(
                    title: "按厂商禁 DeepSeek 2h",
                    subtitle: "deny · origin=deepseek",
                    brand: .dsh,
                    badgeSymbol: "nosign",
                    tint: .red
                ) {
                    store.openNewOverrideSheet(seed: OverrideAddRequest(kind: .deny, provider: "*", modelOrigin: "deepseek", note: "临时屏蔽 DeepSeek", duration: "2h"))
                }

                presetButton(
                    title: "限制 Codex 并发 1 (6h)",
                    subtitle: "concurrency_cap · max=1",
                    brand: .codex,
                    badgeSymbol: "square.split.1x2",
                    tint: .indigo
                ) {
                    store.openNewOverrideSheet(seed: OverrideAddRequest(kind: .concurrencyCap, provider: "codex", maxActive: 1, duration: "6h"))
                }
            }
        }
    }

    private func presetButton(
        title: String,
        subtitle: String,
        brand: BrandMark,
        badgeSymbol: String,
        tint: Color,
        action: @escaping () -> Void
    ) -> some View {
        Button(action: action) {
            SurfaceCard(padding: 11, interactive: true) {
                HStack(spacing: 9) {
                    ZStack(alignment: .bottomTrailing) {
                        BrandIconView(brand, size: 26, framed: true)
                        Image(systemName: badgeSymbol)
                            .accessibilityHidden(true)
                            .font(.system(size: 8.5, weight: .bold))
                            .foregroundStyle(.white)
                            .frame(width: 13, height: 13)
                            .background(tint)
                            .clipShape(Circle())
                            .overlay(Circle().strokeBorder(ChanceryTheme.cardBackground, lineWidth: 1.2))
                            .offset(x: 3, y: 3)
                    }
                    VStack(alignment: .leading, spacing: 1) {
                        Text(title)
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.primary)
                            .lineLimit(1)
                        Text(subtitle)
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                            .lineLimit(1)
                    }
                    Spacer(minLength: 0)
                }
            }
        }
        .buttonStyle(.plain)
    }

    private var historySection: some View {
        SurfaceCard(padding: 12) {
            DisclosureGroup(isExpanded: $store.showOverrideHistory) {
                if store.overrideHistory.isEmpty {
                    Text("暂无已过期或已撤销的历史规则记录。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                        .padding(.top, 8)
                } else {
                    VStack(spacing: 8) {
                        ForEach(store.overrideHistory) { rule in
                            HStack(spacing: 10) {
                                StatusPill(rule.status == "revoked" ? "已撤销" : "已过期", tint: .secondary)
                                Text(ChanceryTheme.overrideKindLabel(rule.kind))
                                    .font(.caption.weight(.medium))
                                Text(rule.scopeSummary)
                                    .font(.caption.monospaced())
                                    .foregroundStyle(.secondary)
                                    .lineLimit(1)
                                Spacer()
                                Text(CountdownFormatter.formatShortLocalTime(rule.revokedAt ?? rule.expiresAt, now: store.now))
                                    .font(.caption2.monospacedDigit())
                                    .foregroundStyle(.secondary)
                                Button("再次启用") {
                                    let kind = OverrideKind(rawValue: rule.kind) ?? .deny
                                    let seed = OverrideAddRequest(
                                        kind: kind,
                                        provider: rule.provider,
                                        model: rule.model,
                                        effort: rule.effort,
                                        tier: rule.tier,
                                        maxActive: rule.maxActive,
                                        modelOrigin: rule.modelOrigin,
                                        note: rule.note,
                                        duration: "2h"
                                    )
                                    store.openNewOverrideSheet(seed: seed)
                                }
                                .accessibilityLabel("再次启用 \(rule.scopeSummary) 规则 \(shortID(rule.id))")
                                .accessibilityIdentifier("chancery.override.reuse.\(rule.id)")
                                .controlSize(.mini)
                            }
                            .padding(.vertical, 3)
                        }
                    }
                    .padding(.top, 8)
                }
            } label: {
                HStack {
                    SymbolLabel("历史规则模板（已过期 / 已撤销）", systemImage: "clock.arrow.2.circlepath")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.primary)
                    Spacer()
                    if !store.overrideHistory.isEmpty {
                        Text("\(store.overrideHistory.count) 条可复用")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }
            }
            .onChange(of: store.showOverrideHistory) { _, expanded in
                if expanded {
                    Task { await store.loadOverrideHistory() }
                }
            }
        }
    }

    private func secondaryScopeLabel(for rule: TemporaryRule) -> String? {
        var parts: [String] = []
        if let model = rule.model, !model.isEmpty { parts.append(ModelDisplay.label(model)) }
        if let effort = rule.effort, !effort.isEmpty { parts.append("[\(effort)]") }
        if let tier = rule.tier, !tier.isEmpty { parts.append("姿态 \(tier)") }
        if let maxActive = rule.maxActive { parts.append("上限 \(maxActive)") }
        return parts.isEmpty ? nil : parts.joined(separator: " ")
    }
}

struct NewOverrideSheet: View {
    @Bindable var store: DashboardStore
    let seed: OverrideAddRequest?
    @Environment(\.dismiss) private var dismiss

    @State private var composing = false
    @State private var kind: OverrideKind = .deny
    @State private var provider: String = "agy"
    @State private var modelOrigin: String = ""
    @State private var model: String = ""
    @State private var effort: String = ""
    @State private var note: String = ""
    @State private var postureTier: String = "conserve"
    @State private var maxActive: Int = 1
    @State private var duration: String = "2h"

    private let providers = ExecutionProviders.ordered
    private let origins = ["openai", "anthropic", "google", "moonshot", "deepseek", "xai"]
    private let durations = ["30m", "2h", "6h", "1d"]

    // Reapplying an unchanged rule must send its original wire ID.
    private var wireModel: String {
        if let raw = seed?.model, model == ModelDisplay.label(raw) { return raw }
        return model
    }

    private var request: OverrideAddRequest {
        OverrideAddRequest(kind: kind, provider: provider,
                           model: kind == .deny ? wireModel : nil, effort: kind == .deny ? effort : nil,
                           tier: kind == .posture ? postureTier : nil,
                           maxActive: kind == .concurrencyCap ? maxActive : nil,
                           modelOrigin: kind == .deny ? modelOrigin : nil,
                           note: kind == .deny ? note : nil, duration: duration)
    }

    private var scopeError: String? {
        do { try CommandBuilder.validateScope(request); return nil }
        catch { return error.localizedDescription }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 16) {
            HStack {
                VStack(alignment: .leading, spacing: 2) {
                    Text("新增临时规则")
                        .font(.headline)
                    Text("所有变更必须先经 CLI 预检，确认后再写入状态根并自动计时失效。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    store.clearPendingOverride()
                    dismiss()
                } label: {
                    Image(systemName: "xmark.circle.fill")
                        .accessibilityLabel("关闭新增临时规则")
                        .accessibilityIdentifier("chancery.override.close")
                        .font(.title3)
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.borderless)
            }

            VStack(alignment: .leading, spacing: 6) {
                Text("规则类型")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                Picker("规则类型", selection: $kind) {
                    ForEach(OverrideKind.allCases) { item in
                        Text(item.displayName).tag(item)
                    }
                }
                .accessibilityIdentifier("chancery.override.kind")
                .pickerStyle(.segmented)
                .labelsHidden()
            }

            Picker("目标宿主", selection: $provider) {
                if kind == .deny { Text("全部宿主").tag("*") }
                ForEach(providers, id: \.self) { p in
                    Text(ChanceryTheme.providerDisplayName(p)).tag(p)
                }
                if provider != "*" && !providers.contains(provider) { Text(provider).tag(provider) }
            }
            .accessibilityIdentifier("chancery.override.provider")

            if kind == .deny {
                Picker("模型厂商过滤", selection: $modelOrigin) {
                    Text("不限").tag("")
                    ForEach(origins, id: \.self) { origin in Text(origin).tag(origin) }
                    if !modelOrigin.isEmpty && !origins.contains(modelOrigin) { Text(modelOrigin).tag(modelOrigin) }
                }
                .accessibilityIdentifier("chancery.override.origin")
                HStack(spacing: 10) {
                    VStack(alignment: .leading, spacing: 4) {
                        Text("限定模型名称（可选）")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.secondary)
                        AccessibleTextField(title: "限定模型名称", placeholder: "例如 claude-opus-5-5",
                            identifier: "chancery.override.model", text: $model, composing: $composing,
                            invalidatePreview: store.clearPendingOverride)
                    }
                    VStack(alignment: .leading, spacing: 4) {
                        Text("推理档位（可选）")
                            .font(.caption.weight(.semibold))
                            .foregroundStyle(.secondary)
                        AccessibleTextField(title: "推理档位", placeholder: "如 high",
                            identifier: "chancery.override.effort", text: $effort, composing: $composing,
                            invalidatePreview: store.clearPendingOverride)
                            .frame(width: 120)
                    }
                }
                VStack(alignment: .leading, spacing: 4) {
                    Text("备注原因（可选）")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    AccessibleTextField(title: "备注原因", placeholder: "例如：接口限流，2 小时后自动恢复",
                        identifier: "chancery.override.note", text: $note, composing: $composing, monospaced: false,
                        invalidatePreview: store.clearPendingOverride)
                }
            } else if kind == .posture {
                VStack(alignment: .leading, spacing: 6) {
                    Text("目标容量姿态")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Picker("目标姿态", selection: $postureTier) {
                        Text("balanced（均衡）").tag("balanced")
                        Text("conserve（保守省额）").tag("conserve")
                    }
                    .accessibilityIdentifier("chancery.override.tier")
                    .pickerStyle(.segmented)
                    .labelsHidden()
                }
            } else {
                HStack {
                    Text("并发活跃上限")
                        .font(.callout.weight(.medium))
                    Spacer()
                    Stepper("\(maxActive) 个槽位", value: $maxActive, in: 0...16)
                        .accessibilityIdentifier("chancery.override.maxActive")
                        .monospacedDigit()
                }
                .padding(10)
                .background(ChanceryTheme.subtleFill)
                .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
            }

            VStack(alignment: .leading, spacing: 6) {
                Text("有效时长")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(.secondary)
                HStack(spacing: 8) {
                    ForEach(durations, id: \.self) { preset in
                        Button(preset) { duration = preset }
                            .accessibilityIdentifier("chancery.override.duration.\(preset)")
                            .buttonStyle(.bordered)
                            .tint(duration == preset ? .accentColor : .secondary)
                    }
                    AccessibleTextField(title: "有效时长", placeholder: "自定义如 4h",
                        identifier: "chancery.override.duration", text: $duration, composing: $composing,
                        invalidatePreview: store.clearPendingOverride)
                        .frame(width: 96)
                }
            }

            if let preview = store.pendingOverridePreview, let pending = store.pendingOverrideRequest {
                OverridePreviewCard(preview: preview, now: store.now, request: pending)
            }

            if let issue = scopeError ?? store.previewError {
                Text(issue)
                    .font(.caption)
                    .foregroundStyle(.red)
            }

            Divider()

            HStack {
                Button("取消") {
                    store.clearPendingOverride()
                    dismiss()
                }
                .accessibilityIdentifier("chancery.override.cancel")
                .keyboardShortcut(.cancelAction)
                Spacer()
                Button("预览变更") {
                    let current = request
                    Task {
                        guard current == request, !composing else { return }
                        await store.previewAddOverride(current)
                    }
                }
                .accessibilityIdentifier("chancery.override.preview")
                .keyboardShortcut(.return, modifiers: .command)
                .disabled(composing || scopeError != nil)
                if store.pendingOverridePreview != nil {
                    Button("确认发布") {
                        let current = request
                        Task { await store.applyPendingOverride(current: current) }
                    }
                    .accessibilityIdentifier("chancery.override.apply")
                    .buttonStyle(.borderedProminent)
                }
            }
        }
        .padding(20)
        .frame(width: 500)
        .disabled(store.isWriting)
        .onChange(of: request) { _, _ in store.clearPendingOverride() }
        .onChange(of: kind) { _, newKind in
            if newKind != .deny && provider == "*" { provider = "agy" }
        }
        .onDisappear { store.clearPendingOverride() }
        .onAppear {
            if let seed {
                kind = seed.kind
                provider = seed.provider.isEmpty ? "*" : seed.provider
                modelOrigin = seed.modelOrigin ?? ""
                model = seed.model.map(ModelDisplay.label) ?? ""
                effort = seed.effort ?? ""
                note = seed.note ?? ""
                postureTier = seed.tier ?? "conserve"
                maxActive = seed.maxActive ?? 1
                duration = seed.duration
            }
        }
    }
}

struct OverridePreviewCard: View {
    let preview: OverrideMutationResult
    let now: Date

    var request: OverrideAddRequest?

    var timingText: String {
        let duration = request.flatMap { try? CommandBuilder.validateDuration($0.duration) }
            ?? CountdownFormatter.format(seconds: preview.overrideRule.remainingSeconds)
        let expiry = CountdownFormatter.formatShortLocalTime(preview.overrideRule.expiresAt, now: now)
        return "有效时长 \(duration) · 预计到期 \(expiry)"
    }

    static let scrollableThreshold = 100
    static let scrollableViewportHeight: CGFloat = 96

    var summaryText: String {
        let rule = preview.overrideRule
        let scope = "\(ChanceryTheme.overrideKindLabel(rule.kind)) · \(rule.scopeSummary)"
        let note = (rule.note ?? request?.note ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        return note.isEmpty ? scope : "\(scope)\n备注原因　\(note)"
    }

    var body: some View {
        SurfaceCard(accentBarColor: .accentColor, padding: 12) {
            VStack(alignment: .leading, spacing: 4) {
                SymbolLabel("预检通过，等待确认发布", systemImage: "checkmark.seal.fill")
                    .font(.caption.weight(.semibold))
                    .foregroundStyle(Color.accentColor)
                let summary = Text(summaryText)
                    .font(.callout.weight(.semibold))
                    .lineLimit(nil)
                    .fixedSize(horizontal: false, vertical: true)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .textSelection(.enabled)
                if summaryText.count > Self.scrollableThreshold {
                    ScrollView(.vertical) {
                        summary
                            .padding(.trailing, 8)
                    }
                    .scrollIndicators(.visible)
                    .frame(height: Self.scrollableViewportHeight)
                } else {
                    summary
                }
                Text(timingText)
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }
        }
    }
}
