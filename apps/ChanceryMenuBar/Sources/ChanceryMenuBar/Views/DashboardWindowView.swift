import AppKit
import SwiftUI
import ChanceryControlCore

struct DashboardWindowView: View {
    static let windowTitle = "机枢院控制中心"
    @Bindable var store: DashboardStore
    @State private var showRawError = false

    var body: some View {
        NavigationSplitView {
            VStack(spacing: 0) {
                sidebarHeader
                List(DashboardStore.Tab.allCases, selection: $store.selectedTab) { tab in
                    sidebarRow(for: tab)
                        .accessibilityIdentifier(tab.accessibilityID)
                        .tag(tab)
                }
                .listStyle(.sidebar)

                Divider()
                sidebarStatusFooter
            }
            .navigationSplitViewColumnWidth(min: 192, ideal: 214, max: 248)
        } detail: {
            ZStack {
                ChanceryTheme.canvasBackground
                    .ignoresSafeArea()

                VStack(spacing: 0) {
                    if let error = store.closeError {
                        HStack {
                            SymbolLabel(error, systemImage: "exclamationmark.triangle.fill")
                                .foregroundStyle(.red)
                            Spacer()
                            Button("知道了") { store.closeError = nil }
                        }
                        .font(.caption)
                        .padding(10)
                    }
                    if let diag = store.activeDiagnostic, store.snapshot != nil {
                        inlineDiagnosticStrip(diag)
                    } else if let notice = store.statusNotice {
                        inlineNoticeStrip(notice)
                    }

                    if store.snapshot == nil {
                        disconnectedCanvas
                    } else {
                        ScrollViewReader { scrollProxy in
                            ScrollView {
                                VStack(alignment: .leading, spacing: 18) {
                                    pageHeader
                                        .id("chancery.tab.top")
                                    switch store.selectedTab {
                                    case .overview:
                                        OverviewTabView(store: store)
                                    case .overrides:
                                        OverridesTabView(store: store)
                                    case .quota:
                                        QuotaAndBudgetTabView(store: store)
                                    case .tasks:
                                        TasksAndDelegationsTabView(store: store)
                                    case .capabilities:
                                        CapabilitiesTabView(store: store)
                                    }
                                }
                                .padding(.horizontal, 22)
                                .padding(.vertical, 18)
                            }
                            .onChange(of: store.selectedTab) { _, _ in
                                scrollProxy.scrollTo("chancery.tab.top", anchor: .top)
                            }
                        }
                    }
                }
            }
            .frame(minWidth: 460)
            .navigationTitle(Self.windowTitle)
            .navigationSubtitle(store.selectedTab.rawValue)
            .inspector(isPresented: $store.isInspectorPresented) {
                InspectorPanelView(store: store)
                    .inspectorColumnWidth(min: 260, ideal: 296, max: 360)
            }
            .toolbar {
                ToolbarItemGroup(placement: .primaryAction) {
                    Button {
                        store.presentCommandPalette()
                    } label: {
                        HStack(spacing: 5) {
                            Image(systemName: "magnifyingglass")
                                .accessibilityHidden(true)
                                .font(.caption)
                            Text("命令")
                                .font(.caption)
                            Text("⌘K")
                                .font(.system(size: 10, weight: .medium, design: .monospaced))
                                .foregroundStyle(.secondary)
                        }
                        .padding(.horizontal, 8)
                        .padding(.vertical, 3)
                        .background(ChanceryTheme.subtleFill)
                        .clipShape(Capsule())
                    }
                    .buttonStyle(.plain)
                    .help("打开全局命令面板 (⌘K)")
                    .accessibilityIdentifier("chancery.toolbar.commands")

                    dataSourceMenu

                    if !store.connectionState.isLegacyMode && store.snapshot != nil {
                        Button {
                            store.openNewOverrideSheet()
                        } label: {
                            SymbolLabel("新增临时规则", systemImage: "plus")
                        }
                        .help("新增临时覆盖规则 (⌘N)")
                        .accessibilityIdentifier("chancery.toolbar.newOverride")
                    }

                    Button {
                        Task { await store.refreshSnapshot(manual: true) }
                    } label: {
                        if store.isLoading {
                            ProgressView()
                                .controlSize(.small)
                        } else {
                            SymbolLabel("刷新快照", systemImage: "arrow.clockwise")
                        }
                    }
                    .disabled(store.isLoading)
                    .help("只读刷新快照，不启动原生额度探针 (⌘R)")
                    .accessibilityIdentifier("chancery.toolbar.refresh")

                    Button {
                        store.isInspectorPresented.toggle()
                    } label: {
                        SymbolLabel("详情检查器", systemImage: "sidebar.right")
                    }
                    .help("显示或隐藏右侧上下文详情检查器 (⌘I)")
                    .accessibilityIdentifier("chancery.toolbar.inspector")

                    Button {
                        store.presentSettings()
                    } label: {
                        SymbolLabel("连接设置", systemImage: "gearshape")
                    }
                    .help("管理 CLI 路径、状态根与偏好设置 (⌘,)")
                    .accessibilityIdentifier("chancery.toolbar.settings")
                }
            }
            .sheet(item: $store.activeSheet, onDismiss: store.sheetDidDismiss) { sheet in
                switch sheet {
                case .settings:
                    ConnectionSettingsSheet(store: store)
                case .newOverride(let seed):
                    NewOverrideSheet(store: store, seed: seed)
                case .budget(let provider):
                    BudgetEditorSheet(store: store, initialProvider: provider)
                case .channelAction(let provider):
                    ApiChannelSheet(store: store, provider: provider)
                case .subscriptionOverlay(let provider, let tag):
                    SubscriptionOverlaySheet(store: store, provider: provider, initialTag: tag)
                case .commandPalette:
                    CommandPaletteView(store: store)
                case .confirmation(let action):
                    ConfirmationSheet(store: store, action: action)
                }
            }
        }
        .navigationSplitViewStyle(.balanced)
        .frame(minWidth: 960, minHeight: 580)
    }

    private var sidebarHeader: some View {
        HStack(spacing: 9) {
            AppBrandIcon(size: 30)
            VStack(alignment: .leading, spacing: 0) {
                Text("机枢院")
                    .font(.system(.callout, design: .default).weight(.semibold))
                Text("Agent Chancery")
                    .font(.system(size: 10, weight: .medium))
                    .foregroundStyle(.secondary)
            }
            Spacer()
        }
        .padding(.horizontal, 14)
        .padding(.top, 10)
        .padding(.bottom, 6)
    }

    private func sidebarRow(for tab: DashboardStore.Tab) -> some View {
        let isSelected = store.selectedTab == tab
        let count = store.badgeCount(for: tab)
        return HStack(spacing: 8) {
            SymbolLabel(tab.rawValue, systemImage: tab.systemImage)
                .lineLimit(1)
            Spacer()
            if count > 0 {
                Text("\(count)")
                    .font(.caption2.weight(.semibold).monospacedDigit())
                    .padding(.horizontal, 6.5)
                    .padding(.vertical, 1.5)
                    .background(isSelected ? Color.white.opacity(0.26) : Color.primary.opacity(0.08))
                    .foregroundStyle(isSelected ? Color.white : Color.secondary)
                    .clipShape(Capsule())
            }
        }
        .padding(.vertical, 2)
    }

    private var sidebarStatusFooter: some View {
        Button {
            store.presentSettings()
        } label: {
            VStack(alignment: .leading, spacing: 6) {
                HStack(spacing: 6) {
                    Circle()
                        .fill(connectionDotColor)
                        .frame(width: 7.5, height: 7.5)
                    Text(connectionTitle)
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.primary)
                        .lineLimit(1)
                    Spacer()
                    if let snap = store.snapshot, !store.connectionState.isError {
                        Text(snap.policy.revision.prefix(8))
                            .font(.caption2.monospaced())
                            .foregroundStyle(.secondary)
                    }
                }

                if let subtitle = connectionSubtitle {
                    Text(subtitle)
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                        .lineLimit(2)
                        .multilineTextAlignment(.leading)
                }

                HStack {
                    RelativeUpdatedText(date: store.lastUpdatedAt)
                    Spacer()
                    Image(systemName: "chevron.right")
                        .accessibilityHidden(true)
                        .font(.system(size: 9, weight: .semibold))
                        .foregroundStyle(.secondary)
                }
            }
            .padding(12)
            .frame(maxWidth: .infinity, alignment: .leading)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .help("点击管理数据源与 CLI 连接")
    }

    private var dataSourceMenu: some View {
        Menu {
            Button {
                store.switchToLiveMode()
            } label: {
                SymbolLabel("实时状态根（mode-b/2）", systemImage: store.demoMode ? "circle" : "checkmark.circle.fill")
            }
            .accessibilityValue(!store.demoMode ? "已选中" : "未选中")

            Button {
                store.switchToDemoMode()
            } label: {
                SymbolLabel("离线演示数据", systemImage: store.demoMode ? "checkmark.circle.fill" : "circle")
            }
            .accessibilityValue(store.demoMode ? "已选中" : "未选中")

            Divider()

            Button {
                store.presentSettings()
            } label: {
                SymbolLabel("配置 CLI 与状态根路径...", systemImage: "slider.horizontal.3")
            }
        } label: {
            HStack(spacing: 5) {
                Circle()
                    .fill(connectionDotColor)
                    .frame(width: 6.5, height: 6.5)
                Text(toolbarSourceLabel)
                    .font(.caption.weight(.medium))
            }
            .padding(.horizontal, 8)
            .padding(.vertical, 3)
            .background(connectionDotColor.opacity(0.12))
            .clipShape(Capsule())
        }
        .menuStyle(.borderlessButton)
        .fixedSize()
        .help("切换数据源（实时状态根 / 演示模式）")
        .accessibilityIdentifier("chancery.toolbar.source")
    }

    private var pageHeader: some View {
        HStack(alignment: .bottom, spacing: 12) {
            VStack(alignment: .leading, spacing: 3) {
                Text(store.selectedTab.rawValue)
                    .font(.title2.weight(.bold))
                Text(store.selectedTab.subtitle)
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }
            Spacer()
            if let snap = store.snapshot {
                HStack(spacing: 6) {
                    if store.demoMode {
                        StatusPill("演示快照", tint: .indigo)
                    } else if store.connectionState.isLegacyMode {
                        StatusPill("CLI 只读", tint: .orange)
                    }
                    StatusPill("策略 \(snap.policy.revision.prefix(8))", tint: .secondary)
                }
            }
        }
    }

    private var disconnectedCanvas: some View {
        VStack {
            Spacer()
            if case .connecting = store.connectionState {
                SurfaceCard(padding: 28) {
                    VStack(spacing: 12) {
                        ProgressView()
                            .controlSize(.regular)
                        Text("正在读取实时状态根...")
                            .font(.headline)
                        Text(store.stateDir)
                            .font(.caption.monospaced())
                            .foregroundStyle(.secondary)
                    }
                    .frame(maxWidth: .infinity)
                }
                .frame(maxWidth: 460)
            } else if let diag = store.activeDiagnostic {
                SurfaceCard(accentBarColor: .red, padding: 24) {
                    VStack(alignment: .leading, spacing: 14) {
                        HStack(spacing: 10) {
                            Image(systemName: "exclamationmark.triangle.fill")
                                .accessibilityHidden(true)
                                .font(.title2)
                                .foregroundStyle(.red)
                            VStack(alignment: .leading, spacing: 2) {
                                Text(diag.title)
                                    .font(.headline)
                                Text("实时状态根连接受阻")
                                    .font(.caption)
                                    .foregroundStyle(.secondary)
                            }
                        }

                        Text(diag.guidance)
                            .textSelection(.enabled)
                            .font(.callout)
                            .foregroundStyle(.secondary)

                        HStack(spacing: 10) {
                            Button("打开连接设置") {
                                store.presentSettings()
                            }
                            .buttonStyle(.borderedProminent)

                            Button("重试连接") {
                                Task { await store.refreshSnapshot(manual: true) }
                            }

                            Spacer()

                            Button("切换演示模式") {
                                store.switchToDemoMode()
                            }
                            .foregroundStyle(.secondary)
                        }

                        if let raw = diag.rawDetail, !raw.isEmpty {
                            DisclosureGroup("查看技术详情", isExpanded: $showRawError) {
                                Text(raw)
                                    .font(.system(.caption2, design: .monospaced))
                                    .foregroundStyle(.secondary)
                                    .textSelection(.enabled)
                                    .padding(8)
                                    .frame(maxWidth: .infinity, alignment: .leading)
                                    .background(ChanceryTheme.subtleFill)
                                    .clipShape(RoundedRectangle(cornerRadius: 6, style: .continuous))
                                    .padding(.top, 4)
                            }
                            .font(.caption)
                            .foregroundStyle(.secondary)
                        }
                    }
                }
                .frame(maxWidth: 560)
            } else {
                EmptyStateCard(
                    icon: "building.columns",
                    title: "尚未加载状态快照",
                    message: "点击下方按钮连接实时状态根，或先以演示模式浏览全部功能。"
                ) {
                    HStack(spacing: 10) {
                        Button("连接实时根") { store.switchToLiveMode() }
                            .buttonStyle(.borderedProminent)
                        Button("浏览演示数据") { store.switchToDemoMode() }
                    }
                    .padding(.top, 4)
                }
                .frame(maxWidth: 460)
            }
            Spacer()
        }
        .padding(24)
    }

    private func inlineDiagnosticStrip(_ diag: ConnectionDiagnostic) -> some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack(spacing: 10) {
                Image(systemName: "exclamationmark.triangle.fill")
                    .accessibilityHidden(true)
                    .foregroundStyle(.red)
                VStack(alignment: .leading, spacing: 1) {
                    Text(diag.title)
                        .font(.caption.weight(.semibold))
                    Text(diag.guidance)
                        .textSelection(.enabled)
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button("连接设置") {
                    store.presentSettings()
                }
                .controlSize(.mini)
                if !store.demoMode {
                    Button("演示模式") {
                        store.switchToDemoMode()
                    }
                    .controlSize(.mini)
                }
                Button {
                    store.activeDiagnostic = nil
                } label: {
                    Image(systemName: "xmark")
                        .accessibilityLabel("关闭错误提示")
                        .font(.caption2)
                }
                .buttonStyle(.borderless)
            }
            if let raw = diag.rawDetail, !raw.isEmpty {
                DisclosureGroup("查看原始输出", isExpanded: $showRawError) {
                    Text(raw)
                        .font(.system(.caption2, design: .monospaced))
                        .foregroundStyle(.secondary)
                        .textSelection(.enabled)
                        .lineLimit(8)
                        .padding(.top, 2)
                }
                .font(.caption2)
                .foregroundStyle(.secondary)
            }
        }
        .padding(.horizontal, 18)
        .padding(.vertical, 10)
        .background(Color.red.opacity(0.08))
        .overlay(alignment: .bottom) { Divider() }
    }

    private func inlineNoticeStrip(_ text: String) -> some View {
        HStack(spacing: 8) {
            Image(systemName: "checkmark.circle.fill")
                .accessibilityHidden(true)
                .foregroundStyle(Color(red: 0.16, green: 0.67, blue: 0.44))
            Text(text)
                .font(.caption)
                .foregroundStyle(.primary)
            Spacer()
            Button {
                store.dismissNotice()
            } label: {
                Image(systemName: "xmark")
                    .accessibilityLabel("关闭通知")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
            }
            .buttonStyle(.borderless)
        }
        .padding(.horizontal, 18)
        .padding(.vertical, 8)
        .background(Color(red: 0.16, green: 0.67, blue: 0.44).opacity(0.09))
        .overlay(alignment: .bottom) { Divider() }
    }

    private var connectionDotColor: Color {
        switch store.connectionState {
        case .demo:
            return .indigo
        case .connecting:
            return .secondary
        case .liveFull:
            return ChanceryTheme.stateColor(store.snapshot?.effectiveHealthStatus ?? "ok")
        case .liveLegacy:
            return .orange
        case .error:
            return .red
        }
    }

    private var connectionTitle: String {
        switch store.connectionState {
        case .demo:
            return "演示模式"
        case .connecting:
            return "正在连接..."
        case .liveFull:
            switch store.snapshot?.effectiveHealthStatus {
            case "unreliable": return "控制面不可靠"
            case "degraded": return "实时 · 降级"
            default: return "实时 · 运行正常"
            }
        case .liveLegacy:
            return "实时 · 只读"
        case .error:
            return "连接失败"
        }
    }

    private var toolbarSourceLabel: String {
        switch store.connectionState {
        case .demo: return "演示数据"
        case .connecting: return "连接中"
        case .liveFull: return "实时状态根"
        case .liveLegacy: return "实时（只读）"
        case .error: return "连接异常"
        }
    }

    private var connectionSubtitle: String? {
        switch store.connectionState {
        case .error(let diag):
            return diag.title
        case .liveLegacy(let ver):
            return "\(ver ?? "只读 CLI") · 槽位和任务只读，额度需手动探测"
        case .demo, .liveFull:
            guard let snap = store.snapshot else { return nil }
            let versions = snap.programs.keys.sorted().compactMap { name -> String? in
                guard let v = snap.programs[name]?.version else { return nil }
                return "\(name) \(ChanceryTheme.formatProgramVersion(v))"
            }
            return versions.isEmpty ? URL(fileURLWithPath: store.stateDir).lastPathComponent : versions.joined(separator: " · ")
        case .connecting:
            return "正在探测 CLI 与状态根..."
        }
    }
}

struct ConnectionSettingsSheet: View {
    let store: DashboardStore
    @State private var draftBinaryPath = ""
    @State private var draftStateDir = ""
    @State private var draftManualRouteId = ""
    @State private var draftDemoMode = false
    @State private var draftRoute: ControlRouteProfile?
    @State private var candidates: [BinaryCandidate] = []
    @State private var scanRequest = 0
    @State private var isScanning = false
    @State private var isApplying = false
    @Environment(\.dismiss) private var dismiss

    private var binaryPath: String { ControlClientConfiguration.normalizeUserPath(draftBinaryPath) }
    private var stateDir: String { ControlClientConfiguration.normalizeUserPath(draftStateDir) }
    private var missingLivePath: Bool { !draftDemoMode && (binaryPath.isEmpty || stateDir.isEmpty) }

    private var usesManualRoute: Bool {
        let route = draftManualRouteId.trimmingCharacters(in: .whitespacesAndNewlines)
        return !route.isEmpty && route != draftRoute?.routeId
    }

    private func scanCandidates() async {
        guard !isScanning else { return }
        isScanning = true
        defer { isScanning = false }
        let result = await store.client.discoverCandidateBinaries(currentPath: binaryPath)
        if !Task.isCancelled { candidates = result }
    }

    private var candidateList: some View {
        VStack(spacing: 6) {
            ForEach(candidates) { item in candidateRow(item) }
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 16) {
            HStack {
                VStack(alignment: .leading, spacing: 2) {
                    Text("连接与偏好设置")
                        .font(.headline)
                    Text("机枢院控制中心严格通过受管 CLI 读取状态，不直接读写 SQLite。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    dismiss()
                } label: {
                    Image(systemName: "xmark.circle.fill")
                        .accessibilityLabel("关闭连接设置")
                        .font(.title3)
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.borderless)
            }

            SurfaceCard(padding: 12) {
                VStack(alignment: .leading, spacing: 10) {
                    Toggle("演示模式（离线模拟全套控制面卡片）", isOn: $draftDemoMode)
                        .toggleStyle(.switch)

                    Divider()

                    Toggle("登录 macOS 时自动启动机枢院菜单栏", isOn: Binding(
                        get: { store.launchAtLoginEnabled },
                        set: { store.setLaunchAtLogin($0) }
                    ))
                    .toggleStyle(.switch)
                    .disabled(!store.launchAtLoginSupported)

                    if !store.launchAtLoginSupported {
                        Text("通过打包后的 ChanceryMenuBar.app 打开即可启用登录自启。")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                }
            }

            VStack(alignment: .leading, spacing: 8) {
                HStack {
                    Text("自动检测到的本机 chancery CLI")
                        .font(.caption.weight(.semibold))
                        .foregroundStyle(.secondary)
                    Spacer()
                    Button {
                        scanRequest += 1
                    } label: {
                        HStack(spacing: 4) {
                            if isScanning {
                                ProgressView().controlSize(.mini)
                            } else {
                                Image(systemName: "magnifyingglass")
                                    .accessibilityHidden(true)
                            }
                            Text("重新扫描")
                        }
                    }
                    .controlSize(.mini)
                    .disabled(isScanning)
                }

                if candidates.isEmpty {
                    Text("点击「重新扫描」或下方「浏览...」手动选择任意 chancery 可执行文件（含开发版 .venv/bin/chancery）。")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                        .padding(8)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .background(ChanceryTheme.subtleFill)
                        .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
                } else if candidates.count > 3 {
                    ScrollView { candidateList }
                        .frame(height: 168)
                } else {
                    candidateList
                }
            }

            VStack(alignment: .leading, spacing: 10) {
                VStack(alignment: .leading, spacing: 5) {
                    Text("chancery 可执行文件路径")
                        .font(.caption.weight(.semibold))
                    HStack(spacing: 6) {
                        TextField("~/.local/share/agent-chancery/current/bin/chancery", text: $draftBinaryPath)
                            .accessibilityLabel("可执行文件路径")
                            .accessibilityIdentifier("chancery.settings.binary")
                            .textFieldStyle(.roundedBorder)
                            .font(.caption.monospaced())
                        Button("浏览...") {
                            pickPath(directoriesOnly: false) { chosen in
                                draftBinaryPath = chosen
                            }
                        }
                        .accessibilityLabel("选择可执行文件")
                        .controlSize(.small)
                    }
                }

                VStack(alignment: .leading, spacing: 5) {
                    Text("状态根路径（mode-b/2，旧版 mode-b/1 需先升级）")
                        .font(.caption.weight(.semibold))
                    HStack(spacing: 6) {
                        TextField("~/.local/state/agent-chancery/root", text: $draftStateDir)
                            .accessibilityLabel("状态根路径")
                            .accessibilityIdentifier("chancery.settings.stateDir")
                            .textFieldStyle(.roundedBorder)
                            .font(.caption.monospaced())
                        Button("浏览...") {
                            pickPath(directoriesOnly: true) { chosen in
                                draftStateDir = chosen
                            }
                        }
                        .accessibilityLabel("选择状态根目录")
                        .controlSize(.small)
                    }
                    if missingLivePath {
                        Text("实时模式必须填写 chancery 可执行文件路径与状态根路径，或点击「恢复受管默认路径」")
                            .font(.caption)
                            .foregroundStyle(.red)
                            .fixedSize(horizontal: false, vertical: true)
                    } else if !stateDir.isEmpty && stateDir != store.stateDir {
                        Text("点击「应用并刷新」后将切换状态根")
                            .font(.caption)
                            .foregroundStyle(.orange)
                    }
                }

                VStack(alignment: .leading, spacing: 5) {
                    HStack {
                        Text("共享配额路由绑定（--route-id）")
                            .font(.caption.weight(.semibold))
                        Spacer()
                        if usesManualRoute {
                            StatusPill("手动路由", tint: .secondary)
                        } else if let profile = draftRoute {
                            StatusPill("已自动匹配 \(profile.sourceClient)", tint: Color(red: 0.16, green: 0.67, blue: 0.44))
                        } else {
                            StatusPill("未自动匹配", tint: .orange)
                        }
                    }
                    HStack(spacing: 6) {
                        TextField(
                            draftRoute?.routeId ?? "留空自动从本机 MCP 配置读取",
                            text: $draftManualRouteId
                        )
                        .accessibilityIdentifier("chancery.settings.route")
                        .accessibilityLabel("路由 ID")
                        .textFieldStyle(.roundedBorder)
                        .font(.caption.monospaced())
                        Button("重新探测") {
                            draftRoute = RouteDiscovery.discoverRouteProfile(stateDir: stateDir)
                        }
                        .controlSize(.small)
                    }
                    if usesManualRoute {
                        Text("仅使用手动指定的路由 ID，不附加自动发现的路径或权限参数。").font(.caption2)
                    } else if let profile = draftRoute {
                        Text("来源：\(profile.sourceLocation)（附带 \(max(0, (profile.controlArgs.count / 2) - 1)) 项路径或权限参数，用于命中共享额度缓存）")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                            .lineLimit(2)
                    }
                }
            }

            Divider()

            HStack {
                Button("恢复受管默认路径") {
                    let paths = ControlClientConfiguration.defaultLocal()
                    draftBinaryPath = paths.binaryPath
                    draftStateDir = paths.stateDir
                    draftManualRouteId = ""
                }
                Spacer()
                Button("关闭") {
                    dismiss()
                }
                .accessibilityIdentifier("chancery.settings.cancel")
                .keyboardShortcut(.cancelAction)
                Button(isApplying ? "正在刷新…" : "应用并刷新") {
                    isApplying = true
                    Task {
                        await store.applyConnectionSettings(binaryPath: binaryPath, stateDir: stateDir,
                                                            manualRouteId: draftManualRouteId, demoMode: draftDemoMode)
                    }
                }
                .accessibilityIdentifier("chancery.settings.apply")
                .buttonStyle(.borderedProminent)
                .disabled(missingLivePath)
            }
        }
        .padding(20)
        .frame(width: 560)
        .disabled(isApplying)
        .interactiveDismissDisabled(isApplying)
        .onAppear {
            draftBinaryPath = store.binaryPath
            draftStateDir = store.stateDir
            draftManualRouteId = store.manualRouteId
            draftDemoMode = store.demoMode
            draftRoute = store.detectedRouteProfile
        }
        .task(id: scanRequest) { await scanCandidates() }
        .onChange(of: stateDir) { _, root in
            draftRoute = RouteDiscovery.discoverRouteProfile(stateDir: root)
        }
    }

    private func candidateRow(_ item: BinaryCandidate) -> some View {
        let isCurrent = !binaryPath.isEmpty && item.path == URL(fileURLWithPath: binaryPath).standardizedFileURL.path
        let tint: Color = switch item.capability {
        case .fullControlPlane: Color(red: 0.16, green: 0.67, blue: 0.44)
        case .legacyReadOnly: .orange
        case .notFound, .invalid: .red
        }
        return HStack(spacing: 8) {
            VStack(alignment: .leading, spacing: 2) {
                HStack(spacing: 6) {
                    Text(item.sourceLabel == "当前配置" ? "扫描路径" : item.sourceLabel)
                        .font(.caption.weight(.semibold))
                    if let ver = item.version {
                        Text(ver)
                            .font(.caption2.monospaced())
                            .foregroundStyle(.secondary)
                    }
                    StatusPill(item.capability.displayName, tint: tint)
                }
                Text(item.path)
                    .font(.caption2.monospaced())
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
                    .truncationMode(.middle)
            }
            Spacer()
            if isCurrent {
                StatusPill("当前", tint: .accentColor)
            } else if item.capability == .fullControlPlane || item.capability == .legacyReadOnly {
                Button("使用") {
                    draftBinaryPath = item.path
                }
                .accessibilityLabel("使用 \(item.path)")
                .accessibilityIdentifier("chancery.settings.select")
                .controlSize(.mini)
            }
        }
        .padding(8)
        .background(isCurrent ? Color.accentColor.opacity(0.08) : ChanceryTheme.subtleFill)
        .clipShape(RoundedRectangle(cornerRadius: 8, style: .continuous))
    }

    private func pickPath(directoriesOnly: Bool, onSelected: (String) -> Void) {
        let panel = NSOpenPanel()
        panel.canChooseFiles = !directoriesOnly
        panel.canChooseDirectories = directoriesOnly
        panel.allowsMultipleSelection = false
        panel.showsHiddenFiles = true
        panel.message = directoriesOnly ? "选择机枢院 mode-b/2 状态根目录" : "选择 chancery 可执行文件"
        if panel.runModal() == .OK, let url = panel.url {
            onSelected(url.path)
        }
    }
}

struct ConfirmationSheet: View {
    let store: DashboardStore
    let action: DashboardStore.Confirmation

    private var prompt: (title: String, detail: String) {
        switch action {
        case let .revoke(id, rule, _):
            ("确认撤销临时规则", "\(rule.scopeSummary)\n规则 ID \(id)")
        case let .observation(id, confirm, model, _):
            (confirm ? "确认将体感偏差入档" : "确认忽略体感偏差", "\(ModelDisplay.label(model))\n记录 ID \(id)")
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            Text(prompt.title).font(.headline)
            Text(prompt.detail).textSelection(.enabled)
            Divider()
            HStack {
                Spacer()
                Button("取消") { store.activeSheet = nil }
                    .keyboardShortcut(.cancelAction)
                    .accessibilityIdentifier("chancery.confirmation.cancel")
                Button(prompt.title, role: .destructive) {
                    Task { await store.confirm(action) }
                }
                .disabled(store.isWriting)
                .accessibilityIdentifier("chancery.confirmation.confirm")
            }
        }
        .padding(20)
        .frame(width: 410)
    }
}
