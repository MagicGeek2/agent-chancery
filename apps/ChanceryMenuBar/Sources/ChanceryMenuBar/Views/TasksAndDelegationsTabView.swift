import SwiftUI
import ChanceryControlCore

struct HaltSnapshotBannerCard: View {
    let halt: HaltSnapshot
    @State private var expanded = false

    var body: some View {
        SurfaceCard(accentBarColor: .red, padding: 14) {
            VStack(alignment: .leading, spacing: 10) {
                HStack(alignment: .center, spacing: 10) {
                    Image(systemName: "exclamationmark.octagon.fill")
                        .accessibilityHidden(true)
                        .font(.title3)
                        .foregroundStyle(.red)
                    VStack(alignment: .leading, spacing: 2) {
                        Text("机枢院停机断点快照（ADR-0007）")
                            .font(.callout.weight(.semibold))
                            .foregroundStyle(.red)
                        Text("严禁重放发送未知任务，也不盲目取消健康在途任务；待排障确认后再恢复。")
                            .font(.caption)
                            .foregroundStyle(.secondary)
                    }
                    Spacer()
                    Button(expanded ? "收起明细" : "查看明细") {
                        withAnimation(.spring(response: 0.3, dampingFraction: 0.85)) {
                            expanded.toggle()
                        }
                    }
                    .controlSize(.small)
                }

                HStack(spacing: 8) {
                    StatusPill("未发出 \(halt.confirmedNotSent.count)", tint: .secondary)
                    StatusPill("未知冻结 \(halt.sendUnknownFrozen.count)", tint: .orange, showDot: !halt.sendUnknownFrozen.isEmpty)
                    StatusPill("在途保护 \(halt.confirmedInFlight.count)", tint: .blue, showDot: !halt.confirmedInFlight.isEmpty)
                }

                if expanded {
                    Divider()
                    VStack(alignment: .leading, spacing: 6) {
                        haltGroupList(title: "发送未知（已冻结）", items: halt.sendUnknownFrozen, tint: .orange)
                        haltGroupList(title: "确认在途（保持保护）", items: halt.confirmedInFlight, tint: .blue)
                        haltGroupList(title: "确认未发出", items: halt.confirmedNotSent, tint: .secondary)
                    }
                }
            }
        }
    }

    @ViewBuilder
    private func haltGroupList(title: String, items: [HaltTaskEntry], tint: Color) -> some View {
        if !items.isEmpty {
            VStack(alignment: .leading, spacing: 4) {
                Text(title)
                    .font(.caption2.weight(.semibold))
                    .foregroundStyle(tint)
                ForEach(items) { item in
                    HStack(spacing: 6) {
                        Text(ChanceryTheme.providerDisplayName(item.provider))
                            .font(.caption2.weight(.bold))
                        Text(item.taskId)
                            .font(.caption2.monospaced())
                            .foregroundStyle(.secondary)
                        if let note = item.note {
                            Text(note)
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                                .lineLimit(1)
                        }
                    }
                }
            }
        }
    }
}

extension DelegationLifecycle {
    var tint: Color {
        switch self {
        case .running: .blue
        case .awaitingClose, .intervened: .orange
        case .takenOver, .hostManaged: .purple
        case .halted: .red
        default: .secondary
        }
    }
}

struct DelegationCounts: View {
    let snapshot: ControlSnapshot

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            HStack {
                StatusPill("执行中 \(snapshot.runningCount)", tint: .blue)
                StatusPill("已结束·待关闭 \(snapshot.awaitingCloseCount)",
                           tint: snapshot.awaitingCloseCount > 0 ? .orange : .secondary)
            }
            if snapshot.delegations != nil {
                Text("历史已停 \(snapshot.count(.historical)) · 已接管 \(snapshot.count(.takenOver)) · 已关闭 \(snapshot.count(.closed))")
                    .font(.caption2.monospacedDigit())
                    .foregroundStyle(.secondary)
            }
        }
    }
}

struct DelegationMetadataLine: View {
    let node: DelegationNode

    var body: some View {
        let details = [node.workspaceBasename, node.taskState, node.businessOutcome].compactMap { $0 }
        if !details.isEmpty {
            Text(details.joined(separator: " · "))
                .font(.caption2)
                .foregroundStyle(.secondary)
                .textSelection(.enabled)
        }
    }
}

enum DelegationRowScope: String {
    case overview
    case attention
    case history
    case inspector

    var labelPrefix: String {
        switch self {
        case .overview: "总览"
        case .attention: "需关注"
        case .history: "历史"
        case .inspector: "详情"
        }
    }
}

extension DelegationNode {
    func copySessionAccessibilityLabel(scope: DelegationRowScope) -> String {
        guard let sid = sessionId else { return "" }
        return "\(scope.labelPrefix)：复制会话 ID \(shortID(sid))"
    }

    func copySessionAccessibilityID(scope: DelegationRowScope) -> String {
        "chancery.task.\(scope.rawValue).copySession.\(id)"
    }

    func closeAccessibilityLabel(scope: DelegationRowScope) -> String {
        "\(scope.labelPrefix)：关闭会话 \(receiptLabel)"
    }

    func closeAccessibilityID(scope: DelegationRowScope) -> String {
        "chancery.task.\(scope.rawValue).close.\(id)"
    }
}

struct LocalCloseAction: View {
    let store: DashboardStore
    let node: DelegationNode
    var scope: DelegationRowScope = .history
    var explain = false

    var body: some View {
        if node.canCloseLocally, let id = node.taskId {
            let busy = store.closingTaskIDs.contains(id)
            let epoch = store.contextEpoch
            VStack(alignment: .leading, spacing: 4) {
                Button(busy ? "关闭中…" : "关闭会话") {
                    Task { await store.closeTask(node, epoch: epoch) }
                }
                .controlSize(.small)
                .disabled(busy || store.isWriting || (!store.demoMode &&
                    (!store.connectionState.isLiveConnected || store.connectionState.isLegacyMode)))
                .accessibilityLabel(node.closeAccessibilityLabel(scope: scope))
                .accessibilityIdentifier(node.closeAccessibilityID(scope: scope))
                .help("仅在本地关闭任务，保留原生会话")
                if explain {
                    Text("仅在本地关闭任务，保留原生会话。").font(.caption2).foregroundStyle(.secondary)
                }
            }
        } else if node.state != "closed" {
            Text(reason).font(.caption2).foregroundStyle(.secondary)
        }
    }

    private var reason: String {
        if node.state == "taken_over" { return "用户已接管，请在原宿主管理" }
        if node.origin == "user_owned" || node.origin == "user_attached" { return "用户会话，请在原宿主管理" }
        if node.inFlight == true { return "任务结束后可关闭" }
        return "信息不全，无法关闭"
    }
}

struct TasksAndDelegationsTabView: View {
    @Bindable var store: DashboardStore
    @State private var copiedId: String?
    @State private var stateFilter: DelegationFilter = .all
    @State private var providerFilter: String = "all"
    @State private var attentionLimit = 8
    @State private var searchText: String = ""
    @State private var visibleLimit: Int = 25

    enum DelegationFilter: String, CaseIterable, Identifiable {
        case all = "全部"
        case attention = "需关注"
        case active = "执行中"
        case awaitingClose = "已结束·待关闭"
        case hostManaged = "原宿主管理"
        case historical = "历史已停"
        case takenOver = "已接管"
        case closed = "已关闭"

        var id: String { rawValue }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            if let snap = store.snapshot {
                if let halt = snap.haltSnapshot {
                    HaltSnapshotBannerCard(halt: halt)
                }

                DelegationCounts(snapshot: snap)
                slotMatrixSection(snap.slots)

                activeTasksSection(snap.tasks)

                let attention = snap.attentionDelegations
                if !attention.isEmpty {
                    attentionDelegationsSection(attention)
                }

                if let delegations = snap.delegations, !delegations.isEmpty {
                    delegationHistorySection(
                        delegations,
                        sessionsCount: snap.effectiveSessionsCount,
                        totalDelegations: snap.effectiveDelegationsTotal,
                        truncated: snap.isDelegationsTruncated
                    )
                }
            }
        }
    }

    private func slotMatrixSection(_ slots: SlotsSummary) -> some View {
        VStack(alignment: .leading, spacing: 10) {
            SectionHeader("并发槽位矩阵", subtitle: "实心块为占用槽位，灰块为空闲槽位，绿色虚线为首会话突发槽位") {
                HStack(spacing: 6) {
                    StatusPill("执行 \(slots.active)/\(slots.limit.map(String.init) ?? "∞")", tint: slots.active > 0 ? .accentColor : .secondary)
                    StatusPill("开放 \(slots.open ?? slots.active)/\(slots.maxOpen.map(String.init) ?? "∞")", tint: .secondary)
                }
            }

            if slots.providers.isEmpty {
                EmptyStateCard(
                    icon: "square.grid.3x2",
                    title: "当前采用全局统一并发计数",
                    message: "当前策略未启用分宿主执行池，所有宿主共享全局上限（\(slots.active)/\(slots.limit.map(String.init) ?? "∞")）。"
                )
            } else {
                LazyVGrid(
                    columns: [GridItem(.adaptive(minimum: 250, maximum: 440), spacing: 12)],
                    spacing: 12
                ) {
                    ForEach(slots.providers.keys.sorted(), id: \.self) { name in
                        if let pool = slots.providers[name] {
                            providerSlotCard(name: name, pool: pool)
                        }
                    }
                }
            }
        }
    }

    private func providerSlotCard(name: String, pool: ProviderSlotSummary) -> some View {
        let color = ChanceryTheme.providerColor(name)
        return SurfaceCard(padding: 13) {
            VStack(alignment: .leading, spacing: 10) {
                HStack {
                    ProviderChip(name)
                    Spacer()
                    Text("\(pool.active) / \(pool.limit.map(String.init) ?? "∞")")
                        .font(.system(.callout, design: .rounded).weight(.semibold).monospacedDigit())
                }

                HStack {
                    SlotMatrixView(
                        active: pool.active,
                        limit: pool.limit,
                        burstAvailable: pool.burstAvailable,
                        tint: color
                    )
                    Spacer()
                    if pool.burstAvailable > 0 {
                        StatusPill("+\(pool.burstAvailable) 突发", tint: Color(red: 0.16, green: 0.67, blue: 0.44))
                    }
                    if pool.waiting > 0 {
                        StatusPill("\(pool.waiting) 等待", tint: .orange)
                    }
                }

                if !pool.blockedBy.isEmpty {
                    Text("受限原因：\(pool.blockedBy.joined(separator: ", "))")
                        .font(.caption2)
                        .foregroundStyle(.orange)
                        .lineLimit(1)
                }
            }
        }
    }

    private func attentionDelegationsSection(_ nodes: [DelegationNode]) -> some View {
        VStack(alignment: .leading, spacing: 10) {
            SectionHeader("需关注委托（介入 / 接管 / 冻结）", subtitle: "点击打开右侧详情检查器，查看原生会话归属与交付关系") {
                StatusPill("\(nodes.count) 个需关注", tint: .orange, showDot: true)
            }

            LazyVStack(spacing: 8) {
                ForEach(nodes.prefix(attentionLimit)) { node in
                    delegationTreeRow(node, scope: .attention)
                }
                if nodes.count > attentionLimit {
                    Button("显示更多需关注委托") { attentionLimit += 16 }
                }
            }
        }
    }

    static func filterHistory(_ nodes: [DelegationNode], searchText: String, stateFilter: DelegationFilter,
                              providerFilter: String) -> [DelegationNode] {
        // Backend returns oldest-first; reverse so newest delegations appear at the top.
        let q = searchText.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        return nodes.reversed().filter { node in
            switch stateFilter {
            case .all: break
            case .attention: if !node.requiresAttention { return false }
            case .active: if node.lifecycle != .running { return false }
            case .awaitingClose: if node.lifecycle != .awaitingClose { return false }
            case .hostManaged: if !node.endedAtHost { return false }
            case .historical: if node.lifecycle != .historical { return false }
            case .takenOver: if node.lifecycle != .takenOver { return false }
            case .closed: if node.lifecycle != .closed { return false }
            }
            if providerFilter != "all" && node.provider != providerFilter {
                return false
            }
            if !q.isEmpty {
                let hay = [
                    node.provider,
                    ChanceryTheme.providerDisplayName(node.provider),
                    node.workspaceBasename ?? "",
                    node.taskId ?? "",
                    node.taskState ?? "",
                    node.businessOutcome ?? "",
                    node.model ?? "",
                    node.effort ?? "",
                    node.delegationId,
                    node.sessionId ?? "",
                    node.deliverTo,
                    node.origin ?? "",
                ].joined(separator: " ").lowercased()
                if !hay.contains(q) { return false }
            }
            return true
        }
    }

    private var historyPickers: some View {
        HStack(spacing: 8) {
            Picker("状态筛选", selection: $stateFilter) {
                ForEach(DelegationFilter.allCases) { f in
                    Text(f.rawValue).tag(f)
                }
            }
            .accessibilityIdentifier("chancery.tasks.status")
            .pickerStyle(.menu)
            .labelsHidden()
            .frame(width: 150)
            .onChange(of: stateFilter) { _, next in
                visibleLimit = 25
                if next == .historical || next == .closed || next == .hostManaged || next == .takenOver {
                    Task { await store.loadAllDelegationsIfNeeded() }
                }
            }

            Picker("宿主", selection: $providerFilter) {
                Text("全部宿主").tag("all")
                ForEach(ExecutionProviders.ordered, id: \.self) { provider in
                    Text(ChanceryTheme.providerDisplayName(provider)).tag(provider)
                }
            }
            .accessibilityIdentifier("chancery.tasks.provider")
            .labelsHidden()
            .frame(width: 125)
            .onChange(of: providerFilter) { _, next in
                visibleLimit = 25
                if next != "all" {
                    Task { await store.loadAllDelegationsIfNeeded() }
                }
            }
        }
    }

    private var historySearch: some View {
        TextField("搜索工作区、模型或 ID", text: $searchText)
            .accessibilityIdentifier("chancery.tasks.search")
            .textFieldStyle(.roundedBorder)
            .font(.caption)
            .onChange(of: searchText) { _, next in
                visibleLimit = 25
                if !next.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                    Task { await store.loadAllDelegationsIfNeeded() }
                }
            }
            .frame(minWidth: 160)
    }

    private func delegationHistorySection(
        _ nodes: [DelegationNode],
        sessionsCount: Int,
        totalDelegations: Int,
        truncated: Bool
    ) -> some View {
        let filtered = Self.filterHistory(nodes, searchText: searchText, stateFilter: stateFilter, providerFilter: providerFilter)
        let displayed = filtered.prefix(visibleLimit)

        return VStack(alignment: .leading, spacing: 10) {
            SectionHeader(
                "委托与历史会话",
                subtitle: truncated
                    ? "默认展示活跃及最近 \(nodes.count) 条委托（共 \(totalDelegations) 条），搜索或筛选时自动按需加载全量"
                    : "最新委托排在前面。点击记录可查看会话详情"
            ) {
                HStack(spacing: 6) {
                    if sessionsCount > 0 {
                        StatusPill("\(sessionsCount) 会话", tint: .secondary)
                    }
                    StatusPill(
                        truncated ? "已载 \(nodes.count) / 共 \(totalDelegations) 条" : "\(filtered.count) / \(totalDelegations) 条",
                        tint: .accentColor
                    )
                }
            }

            HStack(spacing: 8) {
                historyPickers
                historySearch
            }

            if displayed.isEmpty {
                EmptyStateCard(
                    icon: "line.3.horizontal.decrease.circle",
                    title: store.isLoadingAllDelegations ? "正在加载全部历史委托..." : "没有匹配的委托记录",
                    message: store.isLoadingAllDelegations
                        ? "正在从状态根补全更早的委托历史。"
                        : "尝试切换状态筛选或清空搜索关键词。"
                )
            } else {
                LazyVStack(spacing: 7) {
                    ForEach(displayed) { node in
                        delegationTreeRow(node, scope: .history)
                    }

                    if filtered.count > displayed.count {
                        Button {
                            visibleLimit += 40
                        } label: {
                            Text("加载更多（已缓存中还有 \(filtered.count - displayed.count) 条）")
                                .font(.caption)
                                .frame(maxWidth: .infinity)
                                .padding(.vertical, 6)
                        }
                        .buttonStyle(.bordered)
                        .controlSize(.small)
                        .padding(.top, 4)
                    } else if truncated {
                        Button {
                            Task { await store.loadAllDelegationsIfNeeded() }
                        } label: {
                            HStack(spacing: 6) {
                                if store.isLoadingAllDelegations {
                                    ProgressView().controlSize(.mini)
                                }
                                Text(store.isLoadingAllDelegations
                                    ? "正在加载全部 \(totalDelegations) 条历史委托..."
                                    : "加载全部历史委托（共 \(totalDelegations) 条）")
                                    .font(.caption)
                            }
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 6)
                        }
                        .buttonStyle(.bordered)
                        .controlSize(.small)
                        .disabled(store.isLoadingAllDelegations)
                        .padding(.top, 4)
                    }
                }
            }
        }
    }

    private func delegationTreeRow(_ node: DelegationNode, scope: DelegationRowScope) -> some View {
        let stateColor = node.lifecycle.tint
        let indent = CGFloat(max(0, node.depth - 1)) * 22
        let isSelected = store.inspectorSelection == .delegation(node.delegationId, isDemo: store.snapshotIsDemo) && store.isInspectorPresented

        return HStack(alignment: .top, spacing: 0) {
            if node.depth > 1 {
                HStack(spacing: 0) {
                    Spacer().frame(width: max(0, indent - 18))
                    TreeBranchConnector()
                        .frame(width: 18, height: 34)
                }
            }

            SurfaceCard(
                accentBarColor: isSelected ? .accentColor : stateColor,
                padding: 11,
                interactive: true
            ) {
                HStack(spacing: 10) {
                    VStack(alignment: .leading, spacing: 4) {
                        HStack(spacing: 7) {
                            ProviderChip(node.provider, compact: true)
                            if let model = node.model {
                                Text(ModelDisplay.label(model) + (node.effort.map { " [\($0)]" } ?? ""))
                                    .font(.caption.weight(.semibold).monospaced())
                                    .lineLimit(1)
                            } else {
                                Text("委托 \(shortID(node.delegationId))")
                                    .font(.caption.weight(.medium).monospaced())
                                    .foregroundStyle(.secondary)
                            }
                            if let origin = node.origin, origin != "chancery_created" {
                                StatusPill(ChanceryTheme.originLabel(origin), tint: .purple)
                            }
                        }

                        DelegationMetadataLine(node: node)
                        WrappingLayout(spacing: 6) {
                            Text("深度 \(node.depth) · 交付给 \(node.deliverTo)")
                                .font(.caption2)
                                .foregroundStyle(.secondary)
                            if let sid = node.sessionId {
                                Text("会话 \(shortID(sid))")
                                    .font(.caption2.monospaced())
                                    .foregroundStyle(.secondary)
                                    .fixedSize(horizontal: true, vertical: false)
                                    .help(sid)
                            }
                        }
                    }

                    Spacer()

                    VStack(alignment: .trailing, spacing: 5) {
                        StatusPill(node.statusLabel, tint: stateColor, showDot: node.requiresAttention || node.inFlight == true)
                            .fixedSize(horizontal: true, vertical: false)
                        LocalCloseAction(store: store, node: node, scope: scope)
                    }

                    if let sid = node.sessionId {
                        Button(copiedId == sid ? "已复制" : "复制会话") {
                            copyToPasteboard(sid)
                            copiedId = sid
                        }
                        .accessibilityLabel(node.copySessionAccessibilityLabel(scope: scope))
                        .accessibilityIdentifier(node.copySessionAccessibilityID(scope: scope))
                        .controlSize(.mini)
                    }
                }
                .contentShape(Rectangle())
                .onTapGesture {
                    store.inspect(.delegation(node.delegationId, isDemo: store.snapshotIsDemo))
                }
            }
        }
    }

    private func activeTasksSection(_ tasks: [TaskSummary]) -> some View {
        VStack(alignment: .leading, spacing: 10) {
            SectionHeader("执行中", subtitle: "包含等待交互的任务。执行结束前无法关闭会话") {
                StatusPill("\(tasks.count) 个任务", tint: tasks.isEmpty ? .secondary : .accentColor)
            }

            if tasks.isEmpty {
                EmptyStateCard(
                    icon: "checkmark.circle",
                    title: "当前没有在途任务",
                    message: "所有并发槽位目前均处于空闲状态；当主控通过机枢院派发任务时，这里会实时显示运行状态与耗时。"
                )
            } else {
                VStack(spacing: 8) {
                    ForEach(tasks) { task in
                        let statusText = task.attention ?? task.state
                        let tint = ChanceryTheme.stateColor(statusText)
                        SurfaceCard(accentBarColor: ChanceryTheme.providerColor(task.provider), padding: 12, interactive: true) {
                            HStack(alignment: .center, spacing: 10) {
                                VStack(alignment: .leading, spacing: 5) {
                                    HStack(spacing: 8) {
                                        ProviderChip(task.provider, compact: true)
                                        Text(task.label ?? shortID(task.taskId))
                                            .font(.callout.weight(.semibold))
                                            .lineLimit(1)
                                        if let model = task.model {
                                            Text(ModelDisplay.label(model) + (task.reasoningEffort.map { " [\($0)]" } ?? ""))
                                                .font(.caption.monospaced())
                                                .lineLimit(1)
                                                .truncationMode(.middle)
                                                .foregroundStyle(.secondary)
                                        }
                                    }
                                    HStack(spacing: 10) {
                                        Text("ID \(shortID(task.taskId))")
                                            .font(.caption2.monospaced())
                                            .foregroundStyle(.secondary)
                                        if let ws = task.workspace {
                                            SymbolLabel(URL(fileURLWithPath: ws).lastPathComponent, systemImage: "folder")
                                                .font(.caption2)
                                                .foregroundStyle(.secondary)
                                        }
                                        SymbolLabel("已运行 \(CountdownFormatter.formatElapsed(seconds: task.elapsedSeconds))", systemImage: "clock")
                                            .font(.caption2.monospacedDigit())
                                            .foregroundStyle(.secondary)
                                    }
                                }
                                Spacer()
                                StatusPill(ChanceryTheme.taskAttentionLabel(statusText), tint: tint, showDot: true)
                                Button(copiedId == task.taskId ? "已复制" : "复制 ID") {
                                    copyToPasteboard(task.taskId)
                                    copiedId = task.taskId
                                }
                                .accessibilityLabel("复制任务 ID \(shortID(task.taskId))")
                                .accessibilityIdentifier("chancery.task.copy.\(task.taskId)")
                                .controlSize(.mini)
                            }
                            .contentShape(Rectangle())
                            .onTapGesture {
                                store.inspect(.task(task.taskId, isDemo: store.snapshotIsDemo))
                            }
                        }
                    }
                }
            }
        }
    }

    private func orderTreeNodes(_ nodes: [DelegationNode]) -> [DelegationNode] {
        let byParent = Dictionary(grouping: nodes, by: { $0.parentDelegationId ?? "" })
        var visited = Set<String>()
        var result: [DelegationNode] = []

        func visit(_ node: DelegationNode) {
            guard !visited.contains(node.delegationId) else { return }
            visited.insert(node.delegationId)
            result.append(node)
            for child in byParent[node.delegationId] ?? [] {
                visit(child)
            }
        }

        let roots = nodes.filter { node in
            guard let parent = node.parentDelegationId else { return true }
            return !nodes.contains(where: { $0.delegationId == parent })
        }
        for root in roots {
            visit(root)
        }
        for node in nodes where !visited.contains(node.delegationId) {
            visit(node)
        }
        return result
    }
}

/// Crisp vector L-branch connector for visual delegation trees.
private struct TreeBranchConnector: View {
    var body: some View {
        Canvas { context, size in
            var path = Path()
            let midX = size.width * 0.35
            let midY = size.height * 0.62
            path.move(to: CGPoint(x: midX, y: 0))
            path.addLine(to: CGPoint(x: midX, y: midY - 5))
            path.addQuadCurve(
                to: CGPoint(x: midX + 5, y: midY),
                control: CGPoint(x: midX, y: midY)
            )
            path.addLine(to: CGPoint(x: size.width - 2, y: midY))
            context.stroke(path, with: .color(.secondary.opacity(0.45)), lineWidth: 1.5)
        }
    }
}
