import SwiftUI
import ChanceryControlCore

struct CapabilitiesTabView: View {
    @Bindable var store: DashboardStore

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            capabilityGateSection
            DisclosureGroup("Grok Build 权限说明") {
                VStack(alignment: .leading, spacing: 5) {
                    Text("可用模式由 policy.toml 中的 [permissions.grok] 决定。旧策略缺少此项时只允许默认模式。")
                    Text("workspace-write（默认）在工作区沙箱内自动批准工具。")
                    Text("read-only 使用只读沙箱，并禁用 Edit、Write 和 Bash。")
                    Text("full-access 关闭沙箱并自动批准工具。")
                    Text("ask 在工作区沙箱内沿用原生审批规则，已放行的工具不会再次询问。")
                }
                .font(.caption)
                .frame(maxWidth: .infinity, alignment: .leading)
            }
            observationsSection
        }
    }

    private var capabilityGateSection: some View {
        VStack(alignment: .leading, spacing: 12) {
            SectionHeader("能力门禁表（[capabilities]）", subtitle: "先做能力准入硬门禁，再做额度与成本优化；严禁静默降级")

            if let caps = store.snapshot?.policy.capabilities {
                if caps.tiers.isEmpty && caps.hardBans.isEmpty && caps.caveats.isEmpty {
                    capabilityHelp(title: "尚未配置能力门禁条目", detail: "当前未定义 [capabilities]，不影响默认派发。")
                } else {
                    if !caps.tiers.isEmpty {
                        VStack(alignment: .leading, spacing: 8) {
                            Text("能力档位（capabilities.tiers）")
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                            LazyVGrid(
                                columns: [GridItem(.adaptive(minimum: 300, maximum: 540), spacing: 12)],
                                alignment: .leading,
                                spacing: 12
                            ) {
                                ForEach(caps.tiers) { tier in
                                    SurfaceCard(accentBarColor: .accentColor, padding: 13, interactive: true) {
                                        VStack(alignment: .leading, spacing: 8) {
                                            HStack {
                                                Text(tier.id)
                                                    .font(.callout.weight(.semibold).monospaced())
                                                Spacer()
                                                StatusPill("\(tier.qualified.count) 个合格配置", tint: .accentColor)
                                            }
                                            if let note = tier.note, !note.isEmpty {
                                                Text(note)
                                                    .font(.caption2)
                                                    .foregroundStyle(.secondary)
                                            }
                                            FlowTagRow(tags: tier.qualified.map(\.label))
                                        }
                                        .contentShape(Rectangle())
                                        .onTapGesture {
                                            store.inspect(.capabilityTier(tier.id, isDemo: store.snapshotIsDemo))
                                        }
                                    }
                                }
                            }
                        }
                    }

                    if !caps.hardBans.isEmpty {
                        VStack(alignment: .leading, spacing: 8) {
                            Text("硬禁令（不可越过）")
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                            VStack(spacing: 8) {
                                ForEach(caps.hardBans) { ban in
                                    SurfaceCard(accentBarColor: .red, padding: 12, interactive: true) {
                                        VStack(alignment: .leading, spacing: 5) {
                                            HStack(spacing: 8) {
                                                StatusPill("硬禁令", tint: .red)
                                                if let mark = BrandMark.forModelOrGroup(ban.selector.label) {
                                                    BrandIconView(mark, size: 14, framed: false)
                                                }
                                                Text(ban.selector.label)
                                                    .font(.callout.weight(.semibold).monospaced())
                                                Spacer()
                                                if let maxCtx = ban.maxContextTokens {
                                                    StatusPill("> \(maxCtx / 1000)K 上下文禁派", tint: .red)
                                                } else if let tiers = ban.disallowedTiers {
                                                    Text(tiers.joined(separator: " · "))
                                                        .font(.caption2.monospaced())
                                                        .foregroundStyle(.red)
                                                }
                                            }
                                            Text(ban.reason)
                                                .font(.caption)
                                                .foregroundStyle(.secondary)
                                        }
                                        .contentShape(Rectangle())
                                        .onTapGesture {
                                            store.inspect(.hardBan(ban.id, isDemo: store.snapshotIsDemo))
                                        }
                                    }
                                }
                            }
                        }
                    }

                    if !caps.caveats.isEmpty {
                        VStack(alignment: .leading, spacing: 8) {
                            Text("已知缺陷提示（Caveats）")
                                .font(.caption.weight(.semibold))
                                .foregroundStyle(.secondary)
                            VStack(spacing: 8) {
                                ForEach(caps.caveats) { caveat in
                                    SurfaceCard(accentBarColor: .orange, padding: 12) {
                                        VStack(alignment: .leading, spacing: 5) {
                                            HStack(spacing: 8) {
                                                StatusPill("缺陷告警", tint: .orange)
                                                if let mark = BrandMark.forModelOrGroup(caveat.selector.label) {
                                                    BrandIconView(mark, size: 14, framed: false)
                                                }
                                                Text(caveat.selector.label)
                                                    .font(.callout.weight(.semibold).monospaced())
                                                Spacer()
                                                Text(caveat.code)
                                                    .font(.caption2.monospaced())
                                                    .foregroundStyle(.orange)
                                            }
                                            Text(caveat.note)
                                                .font(.caption)
                                                .foregroundStyle(.secondary)
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } else {
                capabilityHelp(title: "当前快照未提供能力策略摘要", detail: "未定义 [capabilities] 时，默认派发不受影响。")
            }
        }
    }

    private func capabilityHelp(title: String, detail: String) -> some View {
        EmptyStateCard(
            icon: "checkmark.shield",
            title: title,
            message: detail + "如需配置，请在状态根的 policy.toml 中添加 [capabilities.tiers] 和 [capabilities.hard_bans]。"
        ) {
            Button("复制 policy.toml 路径") {
                let root = store.snapshotIsDemo ? "<DEMO_STATE_ROOT>" : store.stateDir
                copyToPasteboard((root as NSString).appendingPathComponent("policy.toml"))
            }
            .controlSize(.small)
        }
    }

    private var observationsSection: some View {
        let items = store.snapshot?.observationsPending?.items ?? []
        return VStack(alignment: .leading, spacing: 10) {
            SectionHeader("待确认的模型体感偏差", subtitle: "来自 chancery-review 复盘收集，经你确认后才脱敏写入个人观测日志") {
                StatusPill("\(items.count) 条待审核", tint: items.isEmpty ? .secondary : .orange)
            }

            if items.isEmpty {
                EmptyStateCard(
                    icon: "text.badge.checkmark",
                    title: "当前没有待确认的模型体感偏差",
                    message: "所有历史偏差记录均已处理完毕。"
                )
            } else {
                VStack(spacing: 10) {
                    ForEach(items) { item in
                        SurfaceCard(accentBarColor: .orange, padding: 14) {
                            VStack(alignment: .leading, spacing: 8) {
                                HStack(spacing: 8) {
                                    if let mark = BrandMark.forModelOrGroup(item.modelSpec) {
                                        BrandIconView(mark, size: 15, framed: false)
                                    }
                                    Text(ModelDisplay.label(item.modelSpec))
                                        .font(.callout.weight(.semibold).monospaced())
                                    StatusPill(item.scenario, tint: .indigo)
                                    Spacer()
                                    Text(item.date)
                                        .font(.caption2.monospacedDigit())
                                        .foregroundStyle(.secondary)
                                }
                                Text(item.summary)
                                    .font(.callout)
                                    .foregroundStyle(.primary)
                                HStack {
                                    if let ref = item.evidenceRef {
                                        SymbolLabel("证据 \(ref)", systemImage: "doc.text.magnifyingglass")
                                            .font(.caption2.monospaced())
                                            .foregroundStyle(.secondary)
                                    }
                                    Spacer()
                                    Button("忽略") {
                                        store.requestObservation(item, confirm: false)
                                    }
                                    .accessibilityLabel("忽略 \(ModelDisplay.label(item.modelSpec)) \(shortID(item.id))")
                                    .accessibilityIdentifier("chancery.observation.dismiss.\(item.id)")
                                    .controlSize(.small)
                                    Button("确认入档") {
                                        store.requestObservation(item, confirm: true)
                                    }
                                    .accessibilityLabel("确认入档 \(ModelDisplay.label(item.modelSpec)) \(shortID(item.id))")
                                    .accessibilityIdentifier("chancery.observation.confirm.\(item.id)")
                                    .buttonStyle(.borderedProminent)
                                    .controlSize(.small)
                                }
                                .disabled(store.isWriting)
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Horizontal wrapping tag layout for model+effort chips.
struct FlowTagRow: View {
    let tags: [String]

    var body: some View {
        WrappingLayout(spacing: 6) {
            ForEach(tags, id: \.self) { tag in
                HStack(spacing: 5) {
                    if let mark = BrandMark.forModelOrGroup(tag) {
                        BrandIconView(mark, size: 13, framed: false)
                    }
                    Text(tag)
                        .font(.caption.monospaced())
                        .foregroundStyle(.primary)
                        .fixedSize(horizontal: false, vertical: true)
                }
                .padding(.horizontal, 8)
                .padding(.vertical, 4)
                .help(tag)
                .background(ChanceryTheme.subtleFill)
                .overlay(
                    RoundedRectangle(cornerRadius: 6, style: .continuous)
                        .strokeBorder(ChanceryTheme.cardBorder, lineWidth: 0.6)
                )
                .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))
            }
        }
    }
}
