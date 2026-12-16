import AppKit
import SwiftUI
import ChanceryControlCore

/// Linear / Raycast inspired global ⌘K Command Palette for instant fuzzy access to all control-plane actions.
struct CommandPaletteView: View {
    @Bindable var store: DashboardStore
    @Environment(\.dismiss) private var dismiss
    @State private var query: String
    @State private var selectedCommandID: String?
    @State private var hasExecuted: Bool = false
    @FocusState private var isSearchFocused: Bool

    init(store: DashboardStore, initialQuery: String = "") {
        self.store = store
        self._query = State(initialValue: initialQuery)
    }

    struct PaletteCommand: Identifiable {
        let id: String
        let title: String
        let subtitle: String
        let category: String
        let systemImage: String
        let brandMark: BrandMark?
        let tint: Color
        let keywords: [String]
        let shortcut: String?
        var enabled = true
        let perform: () -> Void

        init(
            id: String,
            title: String,
            subtitle: String,
            category: String,
            systemImage: String,
            brandMark: BrandMark? = nil,
            tint: Color,
            keywords: [String],
            shortcut: String?,
            enabled: Bool = true,
            perform: @escaping () -> Void
        ) {
            self.id = id
            self.title = title
            self.subtitle = subtitle
            self.category = category
            self.systemImage = systemImage
            self.brandMark = brandMark
            self.tint = tint
            self.keywords = keywords
            self.shortcut = shortcut
            self.enabled = enabled
            self.perform = perform
        }
    }

    private var allCommands: [PaletteCommand] {
        var list: [PaletteCommand] = [
            PaletteCommand(
                id: "refresh-snapshot",
                title: "刷新控制面快照",
                subtitle: "只读刷新策略、槽位、委托与共享缓存（不触发外部探针）",
                category: "控制面",
                systemImage: "arrow.clockwise",
                tint: .accentColor,
                keywords: ["refresh", "reload", "snapshot", "shuaxin", "刷新", "同步"],
                shortcut: "⌘R",
                perform: { Task { await store.refreshSnapshot(manual: true) } }
            ),
            PaletteCommand(
                id: "refresh-quota-all",
                title: "显式刷新全部宿主额度",
                subtitle: "按当前路由探测 Codex、Kimi 与 AGY 的可用配额",
                category: "配额",
                systemImage: "antenna.radiowaves.left.and.right",
                tint: Color(red: 0.16, green: 0.67, blue: 0.44),
                keywords: ["quota", "refresh", "all", "probe", "edu", "额度", "探测", "配额"],
                shortcut: "⌘⇧R",
                perform: { Task { await store.refreshSnapshot(refreshQuota: true) } }
            ),
            PaletteCommand(
                id: "refresh-quota-codex",
                title: "仅探测 Codex 额度",
                subtitle: "定向刷新 Codex 订阅窗口余量",
                category: "配额",
                systemImage: "terminal.fill",
                brandMark: .codex,
                tint: ChanceryTheme.providerColor("codex"),
                keywords: ["codex", "quota", "gpt", "astra", "刷新", "额度"],
                shortcut: nil,
                perform: { Task { await store.refreshQuota(providers: ["codex"]) } }
            ),
            PaletteCommand(
                id: "refresh-quota-agy",
                title: "仅探测 AGY 额度",
                subtitle: "定向刷新 AGY 的 gemini 与 claude_gpt 模型池",
                category: "配额",
                systemImage: "sparkles",
                brandMark: .agy,
                tint: ChanceryTheme.providerColor("agy"),
                keywords: ["agy", "antigravity", "gemini", "claude", "quota", "额度"],
                shortcut: nil,
                perform: { Task { await store.refreshQuota(providers: ["agy"]) } }
            ),
            PaletteCommand(
                id: "refresh-quota-kimi",
                title: "仅探测 Kimi 额度",
                subtitle: "定向刷新 Kimi 5h 滚动窗与 7d 周窗余量",
                category: "配额",
                systemImage: "moon.stars.fill",
                brandMark: .kimi,
                tint: ChanceryTheme.providerColor("kimi"),
                keywords: ["kimi", "moonshot", "quota", "额度"],
                shortcut: nil,
                perform: { Task { await store.refreshQuota(providers: ["kimi"]) } }
            ),
        ]

        if !store.connectionState.isLegacyMode {
            list.append(contentsOf: [
                PaletteCommand(
                    id: "new-override",
                    title: "新增临时规则...",
                    subtitle: "创建定时自动失效的禁用、收紧姿态或并发封顶规则",
                    category: "临时规则",
                    systemImage: "plus.circle.fill",
                    tint: .orange,
                    keywords: ["override", "rule", "deny", "ban", "new", "临时", "规则", "禁用"],
                    shortcut: "⌘N",
                    perform: { store.transitionFromPalette(to: .newOverride(nil)) }
                ),
                PaletteCommand(
                    id: "preset-deny-origin-deepseek",
                    title: "模板：按厂商临时禁用 DeepSeek 2h",
                    subtitle: "deny --model-origin deepseek --duration 2h（先预检）",
                    category: "临时规则",
                    systemImage: "nosign",
                    brandMark: .dsh,
                    tint: .red,
                    keywords: ["deepseek", "origin", "deny", "ban", "禁用", "厂商"],
                    shortcut: nil,
                    perform: {
                        store.transitionFromPalette(to: .newOverride(OverrideAddRequest(
                            kind: .deny,
                            provider: "*",
                            modelOrigin: "deepseek",
                            note: "临时避开 DeepSeek 线路抖动",
                            duration: "2h"
                        )))
                    }
                ),
                PaletteCommand(
                    id: "preset-conserve-codex",
                    title: "模板：Codex 临时收紧为保守姿态 4h",
                    subtitle: "posture codex --tier conserve --duration 4h（先预检）",
                    category: "临时规则",
                    systemImage: "gauge.with.dots.needle.33percent",
                    brandMark: .codex,
                    tint: .orange,
                    keywords: ["codex", "conserve", "posture", "保守", "省额"],
                    shortcut: nil,
                    perform: {
                        store.transitionFromPalette(to: .newOverride(OverrideAddRequest(
                            kind: .posture,
                            provider: "codex",
                            tier: "conserve",
                            duration: "4h"
                        )))
                    }
                ),
            ])

            if let rules = store.snapshot?.activeOverrides {
                for rule in rules {
                    list.append(PaletteCommand(
                        id: "revoke-\(rule.id)",
                        title: "撤销临时规则：\(rule.scopeSummary)",
                        subtitle: "\(ChanceryTheme.overrideKindLabel(rule.kind)) · ID \(shortID(rule.id))",
                        category: "临时规则",
                        systemImage: "xmark.circle",
                        tint: .red,
                        keywords: ["revoke", "remove", "delete", "撤销", rule.provider, rule.model ?? "", rule.modelOrigin ?? ""],
                        shortcut: nil,
                        perform: { store.paletteRevokeID = rule.id }
                    ))
                }
            }
        }

        for provider in ["dsh", "kimi", "codex", "agy"] {
            list.append(PaletteCommand(
                id: "budget-\(provider)",
                title: "配置 \(ChanceryTheme.providerDisplayName(provider)) 手工预算...",
                subtitle: store.connectionState.isLegacyMode ? "请升级 CLI 后编辑预算" : "设置 24h / 7d / 月度 USD 软上限或调用次数上限",
                category: "预算",
                systemImage: "dollarsign.circle",
                brandMark: BrandMark.forProvider(provider),
                tint: ChanceryTheme.providerColor(provider),
                keywords: ["budget", "usd", "cost", "预算", provider],
                shortcut: nil,
                enabled: !store.connectionState.isLegacyMode,
                perform: { store.transitionFromPalette(to: .budget(provider)) }
            ))
        }

        for (idx, tab) in DashboardStore.Tab.allCases.enumerated() {
            list.append(PaletteCommand(
                id: "nav-\(tab.rawValue)",
                title: "前往「\(tab.rawValue)」",
                subtitle: tab.subtitle,
                category: "导航",
                systemImage: tab.systemImage,
                tint: .secondary,
                keywords: [tab.rawValue, tab.subtitle, "tab", "go", "导航"],
                shortcut: "⌘\(idx + 1)",
                perform: { store.selectedTab = tab }
            ))
        }

        list.append(contentsOf: [
            PaletteCommand(
                id: "toggle-inspector",
                title: store.isInspectorPresented ? "隐藏右侧详情检查器" : "显示右侧详情检查器",
                subtitle: "切换右侧上下文详情抽屉",
                category: "视图",
                systemImage: "sidebar.right",
                tint: .secondary,
                keywords: ["inspector", "drawer", "detail", "详情", "抽屉"],
                shortcut: "⌘I",
                perform: { store.isInspectorPresented.toggle() }
            ),
            PaletteCommand(
                id: "toggle-demo-live",
                title: store.demoMode ? "切换到实时状态根（mode-b/1）" : "切换到离线演示数据",
                subtitle: store.demoMode ? store.stateDir : "使用模拟快照预览全部面板",
                category: "数据源",
                systemImage: store.demoMode ? "dot.radiowaves.left.and.right" : "sparkles.rectangle.stack",
                tint: .indigo,
                keywords: ["demo", "live", "mode", "source", "实时", "演示"],
                shortcut: nil,
                perform: {
                    if store.demoMode { store.switchToLiveMode() } else { store.switchToDemoMode() }
                }
            ),
            PaletteCommand(
                id: "open-settings",
                title: "打开连接与路由设置...",
                subtitle: "查看自动发现的 route-id、受管 CLI 与登录自启",
                category: "设置",
                systemImage: "gearshape",
                tint: .secondary,
                keywords: ["settings", "config", "route", "path", "设置", "路径"],
                shortcut: "⌘,",
                perform: { store.transitionFromPalette(to: .settings) }
            ),
            PaletteCommand(
                id: "copy-state-dir",
                title: "复制 mode-b/1 状态根路径",
                subtitle: store.stateDir,
                category: "剪贴板",
                systemImage: "doc.on.doc",
                tint: .secondary,
                keywords: ["copy", "path", "state", "root", "复制", "路径"],
                shortcut: nil,
                perform: {
                    copyToPasteboard(store.stateDir)
                    store.statusNotice = "已复制状态根路径到剪贴板"
                }
            ),
        ])

        if let rev = store.snapshot?.policy.revision {
            list.append(PaletteCommand(
                id: "copy-policy-rev",
                title: "复制当前策略修订号",
                subtitle: rev,
                category: "剪贴板",
                systemImage: "number",
                tint: .secondary,
                keywords: ["copy", "revision", "policy", "复制", "策略"],
                shortcut: nil,
                perform: {
                    copyToPasteboard(rev)
                    store.statusNotice = "已复制策略修订号 \(rev.prefix(12))"
                }
            ))
        }

        return list
    }

    private var filteredCommands: [PaletteCommand] {
        let q = query.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        if q.isEmpty { return allCommands }
        let tokens = q.split(separator: " ").map(String.init)
        return allCommands.filter { cmd in
            let haystack = ([cmd.title, cmd.subtitle, cmd.category] + cmd.keywords).joined(separator: " ").lowercased()
            return tokens.allSatisfy { haystack.contains($0) }
        }
    }

    var body: some View {
        VStack(spacing: 0) {
            HStack(spacing: 10) {
                Image(systemName: "magnifyingglass")
                    .accessibilityHidden(true)
                    .font(.title3)
                    .foregroundStyle(.secondary)
                TextField("输入命令、宿主、规则或页面名称...", text: $query)
                    .accessibilityIdentifier("chancery.palette.search")
                    .textFieldStyle(.plain)
                    .font(.title3)
                    .focused($isSearchFocused)
                    .onSubmit {
                        executeSelected()
                    }
                if !query.isEmpty {
                    Button {
                        query = ""
                    } label: {
                        Image(systemName: "xmark.circle.fill")
                            .accessibilityLabel("清空搜索")
                            .foregroundStyle(.secondary)
                    }
                    .buttonStyle(.borderless)
                }
                Button {
                    dismiss()
                } label: {
                    Text("ESC")
                        .font(.system(size: 10, weight: .semibold, design: .monospaced))
                        .foregroundStyle(.secondary)
                        .padding(.horizontal, 6)
                        .padding(.vertical, 2)
                        .background(ChanceryTheme.subtleFill)
                        .clipShape(RoundedRectangle(cornerRadius: 4, style: .continuous))
                }
                .buttonStyle(.plain)
                .keyboardShortcut(.cancelAction)
                .accessibilityLabel("关闭命令面板")
                .accessibilityIdentifier("chancery.palette.cancel")
            }
            .padding(.horizontal, 16)
            .padding(.vertical, 13)

            Divider()

            if filteredCommands.isEmpty {
                VStack(spacing: 8) {
                    Image(systemName: "magnifyingglass")
                        .accessibilityHidden(true)
                        .font(.title2)
                        .foregroundStyle(.secondary)
                    Text("没有匹配「\(query)」的命令")
                        .font(.callout)
                        .foregroundStyle(.secondary)
                }
                .frame(maxWidth: .infinity, minHeight: 200)
            } else {
                ScrollViewReader { proxy in
                    ScrollView {
                        LazyVStack(spacing: 3) {
                            ForEach(filteredCommands) { cmd in
                                commandRow(cmd, isSelected: cmd.id == selectedCommandID)
                                    .opacity(cmd.enabled ? 1 : 0.55)
                                    .id(cmd.id)
                                    .onTapGesture {
                                        execute(cmd)
                                    }
                            }
                        }
                        .padding(8)
                    }
                    .frame(maxHeight: 340)
                    .onChange(of: selectedCommandID) { _, id in
                        if let id { proxy.scrollTo(id, anchor: .center) }
                    }
                }
            }

            Divider()

            HStack(spacing: 12) {
                SymbolLabel("选择", systemImage: "arrow.up.arrow.down")
                SymbolLabel("执行", systemImage: "return")
                Spacer()
                Text("共 \(filteredCommands.count) 条命令")
            }
            .font(.caption2)
            .foregroundStyle(.secondary)
            .padding(.horizontal, 14)
            .padding(.vertical, 8)
        }
        .frame(width: 560)
        .background(ChanceryTheme.elevatedSurface)
        .background {
            Button("执行选中命令") {
                if let textView = NSApp.keyWindow?.firstResponder as? NSTextView, textView.hasMarkedText() {
                    return
                }
                _ = executeSelected()
            }
            .keyboardShortcut(.defaultAction)
            .frame(width: 0, height: 0)
            .opacity(0.001)
            .allowsHitTesting(false)
            .accessibilityHidden(true)
        }
        .onAppear {
            hasExecuted = false
            isSearchFocused = true
            selectedCommandID = selectableIDs.first
        }
        .onChange(of: SelectionInput(query: query, ids: selectableIDs)) { old, new in
            selectedCommandID = new.selection(retaining: selectedCommandID, queryChanged: old.query != new.query)
        }
        .onKeyPress(.upArrow) { move(-1) }
        .onKeyPress(.downArrow) { move(1) }
        .onKeyPress(.return) {
            if let textView = NSApp.keyWindow?.firstResponder as? NSTextView, textView.hasMarkedText() {
                return .ignored
            }
            return executeSelected() ? .handled : .ignored
        }
        .onKeyPress(.escape) {
            dismiss()
            return .handled
        }
    }

    private func commandRow(_ cmd: PaletteCommand, isSelected: Bool) -> some View {
        HStack(spacing: 10) {
            if let brand = cmd.brandMark {
                BrandIconView(brand, size: 26, framed: true)
                    .background(isSelected ? Color.white.opacity(0.18) : Color.clear)
                    .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))
            } else {
                Image(systemName: cmd.systemImage)
                    .accessibilityHidden(true)
                    .font(.system(size: 13, weight: .semibold))
                    .foregroundStyle(isSelected ? .white : cmd.tint)
                    .frame(width: 26, height: 26)
                    .background(isSelected ? Color.white.opacity(0.22) : cmd.tint.opacity(0.13))
                    .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))
            }

            VStack(alignment: .leading, spacing: 1) {
                HStack(spacing: 6) {
                    Text(cmd.title)
                        .font(.callout.weight(.medium))
                        .foregroundStyle(isSelected ? .white : .primary)
                        .lineLimit(1)
                    Text(cmd.category)
                        .font(.caption2)
                        .foregroundStyle(isSelected ? Color.white.opacity(0.75) : .secondary)
                        .padding(.horizontal, 5)
                        .padding(.vertical, 1)
                        .background(isSelected ? Color.white.opacity(0.16) : ChanceryTheme.subtleFill)
                        .clipShape(Capsule())
                }
                Text(cmd.subtitle)
                    .font(.caption2)
                    .foregroundStyle(isSelected ? Color.white.opacity(0.82) : .secondary)
                    .lineLimit(1)
            }

            Spacer(minLength: 6)

            if let shortcut = cmd.shortcut {
                Text(shortcut)
                    .font(.system(size: 11, weight: .medium, design: .monospaced))
                    .foregroundStyle(isSelected ? Color.white.opacity(0.9) : .secondary)
                    .padding(.horizontal, 6)
                    .padding(.vertical, 2)
                    .background(isSelected ? Color.white.opacity(0.18) : ChanceryTheme.subtleFill)
                    .clipShape(RoundedRectangle(cornerRadius: 4, style: .continuous))
            }
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 7)
        .background(isSelected ? Color.accentColor : Color.clear)
        .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
        .contentShape(Rectangle())
    }

    struct SelectionInput: Equatable {
        let query: String
        let ids: [String]

        func selection(retaining id: String?, queryChanged: Bool) -> String? {
            if let id, ids.contains(id) { return id }
            // A poll removing the selected rule must never silently select another one.
            return queryChanged ? ids.first : nil
        }
    }

    private var selectableIDs: [String] { filteredCommands.filter(\.enabled).map(\.id) }

    private func move(_ delta: Int) -> KeyPress.Result {
        let ids = selectableIDs
        guard !ids.isEmpty else { return .ignored }
        let index = ids.firstIndex { $0 == selectedCommandID } ?? (delta > 0 ? -1 : 0)
        selectedCommandID = ids[(index + delta + ids.count) % ids.count]
        return .handled
    }

    @discardableResult
    private func executeSelected() -> Bool {
        guard let command = filteredCommands.first(where: { $0.id == selectedCommandID }) else { return false }
        return execute(command)
    }

    @discardableResult
    private func execute(_ selected: PaletteCommand) -> Bool {
        guard !hasExecuted else { return false }
        guard let cmd = filteredCommands.first(where: { $0.id == selected.id && $0.enabled }) else { return false }
        guard store.activeSheet == .commandPalette else { return false }
        hasExecuted = true
        cmd.perform()
        if store.activeSheet == .commandPalette {
            store.activeSheet = nil
            dismiss()
        }
        return true
    }
}
