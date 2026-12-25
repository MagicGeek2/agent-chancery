import Foundation
import os

public struct ControlClientConfiguration: Sendable, Equatable {
    public let binaryPath: String
    public let stateDir: String
    public let routeArgs: [String]
    public let extraPath: String?

    public init(
        binaryPath: String,
        stateDir: String,
        routeArgs: [String] = [],
        extraPath: String? = nil
    ) {
        self.binaryPath = Self.normalizeUserPath(binaryPath)
        self.stateDir = Self.normalizeUserPath(stateDir)
        self.routeArgs = routeArgs
        self.extraPath = extraPath
    }

    public static func normalizeUserPath(
        _ raw: String, homeDirectory: URL = FileManager.default.homeDirectoryForCurrentUser
    ) -> String {
        let path = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if path == "~" || path == "~/" { return homeDirectory.path }
        guard path.hasPrefix("~/") else { return path }
        return homeDirectory.appendingPathComponent(String(path.dropFirst(2)), isDirectory: false).path
    }

    public static func defaultLocal(homeDirectory: URL = FileManager.default.homeDirectoryForCurrentUser) -> ControlClientConfiguration {
        let stableBin = homeDirectory
            .appendingPathComponent(".local/share/agent-chancery/bin/chancery")
            .path
        let currentBin = homeDirectory
            .appendingPathComponent(".local/share/agent-chancery/current/bin/chancery")
            .path
        let binary = FileManager.default.isExecutableFile(atPath: stableBin) ? stableBin : currentBin
        let state = homeDirectory
            .appendingPathComponent(".local/state/agent-chancery/root")
            .path
        return ControlClientConfiguration(binaryPath: binary, stateDir: state)
    }
}

public enum ControlClientError: Error, LocalizedError, Sendable {
    public static let invalidBudgetTimezone = "月度结算时区无效，请输入标准 IANA 时区，例如 Asia/Shanghai 或 UTC"
    public static let budgetTimezoneRequiresCostLimit = "配置月度结算时区时，请同时填写至少一项成本上限（或留空时区）"
    public static let budgetRequiresAtLeastOneLimit = "首次配置预算时，请至少填写一项次数、Token 或成本上限"

    case staleRevision
    case invalidRequest(String)
    case cancelled
    case timedOut(TimeInterval)
    case binaryNotFound(String)
    case legacyUnsupportedFeature(feature: String, cliVersion: String?)
    case commandFailed(exitCode: Int32, stderr: String)
    case decodeFailed(String)

    public var errorDescription: String? {
        switch self {
        case .staleRevision: return "策略已被其他会话修改（版本冲突），请重新预览加载最新基线后再发布"
        case .invalidRequest(let detail): return detail
        case .cancelled: return "CLI 执行已取消"
        case .timedOut(let seconds): return "CLI 执行超时（\(seconds) 秒）"
        case .binaryNotFound(let path):
            return "未找到受管 chancery 可执行文件：\(path)"
        case .legacyUnsupportedFeature(let feature, let version):
            let verText = version.map { "（\($0)）" } ?? ""
            return "当前受管 CLI\(verText)暂不支持「\(feature)」，请切换至 v0.4.0 CLI。"
        case .commandFailed(let code, let stderr):
            let trimmed = stderr.trimmingCharacters(in: .whitespacesAndNewlines)
            return trimmed.isEmpty ? "chancery 命令退出码 \(code)" : trimmed
        case .decodeFailed(let detail):
            return "无法解析控制面 JSON：\(detail)"
        }
    }

    public func toDiagnostic(binaryPath: String, stateDir: String) -> ConnectionDiagnostic {
        switch self {
        case .invalidRequest, .staleRevision, .cancelled, .timedOut:
            return ConnectionDiagnostic(kind: .commandFailed, title: localizedDescription,
                                        guidance: "请检查输入和最新快照，确认操作结果后再试。", rawDetail: nil)
        case .binaryNotFound(let path):
            return ConnectionDiagnostic(
                kind: .binaryNotFound,
                title: "未找到 chancery 可执行文件",
                guidance: "请在「连接设置」中确认 CLI 路径，或从候选列表中选择可用的 chancery 版本。",
                rawDetail: path
            )
        case .legacyUnsupportedFeature(let feature, let version):
            let ver = version ?? "只读 CLI"
            return ConnectionDiagnostic(
                kind: .legacyUnsupportedWrite,
                title: "当前 CLI（\(ver)）不支持\(feature)",
                guidance: "请在连接设置中切换至 v0.4.0 后管理临时规则或预算。",
                rawDetail: "binary: \(binaryPath)"
            )
        case .decodeFailed(let detail):
            return ConnectionDiagnostic(
                kind: .decodeFailed,
                title: "控制面数据解析失败",
                guidance: "CLI 返回的内容与预期 JSON 契约不一致，可展开下方技术详情排查。",
                rawDetail: detail
            )
        case .commandFailed(let code, let stderr):
            let lower = stderr.lowercased()
            if lower.contains("state upgrade") || (lower.contains("mode-b/1") && lower.contains("upgrade")) {
                let command = CommandBuilder.displayCommand(binary: "chancery", arguments: ["state", "upgrade", "--state-dir", stateDir])
                return ConnectionDiagnostic(
                    kind: .commandFailed,
                    title: "需要将状态目录从 mode-b/1 升级到 mode-b/2",
                    guidance: "请先停止共用此目录的活跃会话、服务和监听进程，再在终端执行以下命令。升级后重新连接。\n\(command)",
                    rawDetail: stderr
                )
            }
            if lower.contains("does not exist") || lower.contains("not initialized") || lower.contains("no such file") {
                return ConnectionDiagnostic(
                    kind: .stateRootNotInitialized,
                    title: "状态根目录尚未初始化或路径无效",
                    guidance: "请确认 mode-b/2 状态根路径（当前：\(stateDir)）已通过 chancery serve 初始化。",
                    rawDetail: stderr
                )
            }
            if lower.contains("invalid choice: 'override'") || lower.contains("invalid choice: 'control'") {
                return ConnectionDiagnostic(
                    kind: .legacyUnsupportedWrite,
                    title: "当前 CLI 不支持此操作",
                    guidance: "请在连接设置中选择支持 control 命令的 v0.4.0 CLI。",
                    rawDetail: stderr
                )
            }
            let firstMeaningfulLine = stderr
                .split(separator: "\n")
                .map { $0.trimmingCharacters(in: .whitespaces) }
                .first { !$0.isEmpty && !$0.lowercased().hasPrefix("usage:") }
            return ConnectionDiagnostic(
                kind: .commandFailed,
                title: firstMeaningfulLine ?? "chancery 命令执行失败（退出码 \(code)）",
                guidance: "请检查状态目录权限、CLI 路径或展开下方原始输出定位问题。",
                rawDetail: stderr.isEmpty ? "exit code \(code)" : stderr
            )
        }
    }
}

public struct ProcessOutput: Sendable {
    public let exitCode: Int32
    public let stdout: Data
    public let stderr: Data

    public init(exitCode: Int32, stdout: Data, stderr: Data) {
        self.exitCode = exitCode
        self.stdout = stdout
        self.stderr = stderr
    }
}

public protocol CLIProcessRunner: Sendable {
    func run(binary: String, arguments: [String]) async throws -> ProcessOutput
}

public struct FoundationProcessRunner: CLIProcessRunner {
    public let extraPath: String?

    public init(extraPath: String? = nil) {
        self.extraPath = extraPath
    }

    public func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
        let probe = arguments.first == "quota" || arguments.contains("--refresh-quota")
        return try await run(binary: binary, arguments: arguments, timeoutSeconds: probe ? 60 : 30)
    }

    public func run(binary: String, arguments: [String], timeoutSeconds: TimeInterval) async throws -> ProcessOutput {
        let binary = ControlClientConfiguration.normalizeUserPath(binary)
        guard FileManager.default.isExecutableFile(atPath: binary) else {
            throw ControlClientError.binaryNotFound(binary)
        }
        var env = ProcessInfo.processInfo.environment
        env["PATH"] = Self.mergedPath(existing: env["PATH"], extra: extraPath)
        let invocation = ProcessInvocation()
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                invocation.start(binary, arguments, env, timeoutSeconds, continuation)
            }
        } onCancel: {
            invocation.stop(.cancelled)
        }
    }

    static func mergedPath(
        existing: String?,
        extra: String?,
        homeDirectory: URL = FileManager.default.homeDirectoryForCurrentUser
    ) -> String {
        let home = homeDirectory.path
        let defaults = [
            "\(home)/.local/bin",
            "\(home)/.kimi-code/bin",
            "/opt/homebrew/bin",
            "/usr/local/bin",
            "/usr/bin",
            "/bin",
            "/usr/sbin",
            "/sbin",
        ]
        var seen = Set<String>()
        var parts: [String] = []
        func appendEntries(_ raw: String?) {
            guard let raw else { return }
            for entry in raw.split(separator: ":").map(String.init) where !entry.isEmpty {
                if seen.insert(entry).inserted {
                    parts.append(entry)
                }
            }
        }
        appendEntries(existing)
        for item in defaults where seen.insert(item).inserted {
            parts.append(item)
        }
        for entry in (extra ?? "").split(separator: ":") where entry.hasPrefix("/") {
            appendEntries(String(entry))
        }
        return parts.joined(separator: ":")
    }
}

/// Read-only local route discovery over Chancery's `registrations.json` and client MCP configs.
/// Extracts only the whitelisted CLI flags accepted by `chancery control` (never reads credentials or SQLite).
public enum RouteDiscovery {
    private static let allowedControlFlags: Set<String> = [
        "--route-id",
        "--agy-binary",
        "--kimi-binary",
        "--dsh-binary",
        "--dsh-home",
        "--grok-binary",
        "--grok-home",
        "--codex-binary",
        "--codex-home",
        "--codex-queue-binary",
        "--kimi-permission-mode",
        "--dsh-permission-policy",
        "--codex-allow-permission",
    ]

    private static let preferredClientOrder = ["agy", "claude", "kimi", "codex"]

    private struct RegistrationRow: Decodable {
        let client: String
        let scope: String
        let location: String
        let stateDir: String

        enum CodingKeys: String, CodingKey {
            case client
            case scope
            case location
            case stateDir = "state_dir"
        }
    }

    public static func discoverRouteProfile(
        stateDir: String,
        homeDirectory: URL = FileManager.default.homeDirectoryForCurrentUser,
        installDir: URL? = nil
    ) -> ControlRouteProfile? {
        func expand(_ raw: String) -> String {
            ControlClientConfiguration.normalizeUserPath(raw, homeDirectory: homeDirectory)
        }
        let rootPath = expand(stateDir)
        guard !rootPath.isEmpty else { return nil }
        let targetRoot = normalizePath(rootPath)
        let install = installDir ?? homeDirectory.appendingPathComponent(".local/share/agent-chancery")
        let inventoryURL = install.appendingPathComponent("registrations.json")

        var candidates: [(client: String, location: String)] = []
        var registeredLocations = Set<String>()
        if let data = try? Data(contentsOf: inventoryURL),
           let rows = try? JSONDecoder().decode([RegistrationRow].self, from: data) {
            for row in rows {
                let path = expand(row.location)
                guard path.hasPrefix("/") else { continue }
                registeredLocations.insert(normalizePath(path))
                guard row.scope == "user", normalizePath(expand(row.stateDir)) == targetRoot else { continue }
                candidates.append((row.client, path))
            }
        }

        // Fall back to well-known user MCP config paths if inventory is absent or didn't match.
        let fallbacks: [(String, String)] = [
            ("agy", homeDirectory.appendingPathComponent(".gemini/config/mcp_config.json").path),
            ("claude", homeDirectory.appendingPathComponent(".claude.json").path),
            ("kimi", homeDirectory.appendingPathComponent(".kimi-code/mcp.json").path),
            ("codex", homeDirectory.appendingPathComponent(".codex/config.toml").path),
        ]
        for fb in fallbacks where !registeredLocations.contains(normalizePath(fb.1)) {
            candidates.append(fb)
        }

        candidates.sort { lhs, rhs in
            let li = preferredClientOrder.firstIndex(of: lhs.client) ?? Int.max
            let ri = preferredClientOrder.firstIndex(of: rhs.client) ?? Int.max
            return li < ri
        }

        for item in candidates {
            guard preferredClientOrder.contains(item.client),
                  let data = try? Data(contentsOf: URL(fileURLWithPath: item.location)) else { continue }
            let entry: MCPEntry?
            if item.client == "codex" {
                entry = CodexConfig.entry(in: data)
            } else {
                entry = (try? JSONDecoder().decode(JSONConfig.self, from: data))?.mcpServers.agent_chancery
            }
            guard let entry, entry.disabled != true, entry.enabled != false,
                  !entry.command.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
                  entry.args.first == "serve" else { continue }
            let extracted = extractControlArgs(from: entry.args)
            guard let route = extracted.routeId, !route.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
                  let root = extracted.stateDir, !root.isEmpty, normalizePath(expand(root)) == targetRoot else { continue }
            return ControlRouteProfile(routeId: route, sourceClient: item.client, sourceLocation: item.location,
                                       controlArgs: extracted.controlArgs, extraPath: entry.env?.PATH)
        }
        return nil
    }

    public static func extractControlArgs(from serveArgs: [String]) -> (routeId: String?, stateDir: String?, controlArgs: [String]) {
        var routeId: String?
        var stateDir: String?
        var filtered: [String] = []

        var idx = 0
        while idx < serveArgs.count {
            let token = serveArgs[idx]
            idx += 1
            if token == "--" { break }
            let parts = token.split(separator: "=", maxSplits: 1, omittingEmptySubsequences: false)
            guard let key = parts.first else { continue }
            let flag = String(key)
            guard flag == "--state-dir" || allowedControlFlags.contains(flag) else { continue }
            let value: String
            if parts.count == 2 {
                value = String(parts[1])
            } else {
                guard idx < serveArgs.count else { return (nil, nil, []) }
                value = serveArgs[idx]
                idx += 1
            }
            guard !value.isEmpty, !value.hasPrefix("--") else { return (nil, nil, []) }
            if flag == "--state-dir" {
                guard stateDir == nil else { return (nil, nil, []) }
                stateDir = value
                continue
            }
            if flag == "--route-id" {
                guard routeId == nil else { return (nil, nil, []) }
                routeId = value
            }
            filtered.append(contentsOf: [flag, value])
        }
        return (routeId, stateDir, filtered)
    }

    private struct JSONConfig: Decodable {
        struct Servers: Decodable { let agent_chancery: MCPEntry? }
        let mcpServers: Servers
    }

    private static func normalizePath(_ raw: String) -> String {
        let expanded = (raw as NSString).expandingTildeInPath
        return URL(fileURLWithPath: expanded).resolvingSymlinksInPath().standardizedFileURL.path
    }
}

private struct LegacyPolicyShowPayload: Decodable {
    let stateRoot: String?
    let revision: String
    let source: String
    let delegation: PolicyDelegationSummary?
    let costBudget: CostBudgetStatus?

    enum CodingKeys: String, CodingKey {
        case stateRoot = "state_root"
        case revision
        case source
        case delegation
        case costBudget = "cost_budget"
    }
}

private struct LegacyPsPayload: Decodable {
    let slots: SlotsSummary
    let tasks: [TaskSummary]
}

private struct LegacyQuotaPayload: Decodable {
    let quotas: [String: NativeQuotaProvider]?
    let errors: [String: ControlErrorBody]?
}

public struct ChanceryControlClient: Sendable {
    public let config: ControlClientConfiguration
    private let runner: any CLIProcessRunner

    public init(
        config: ControlClientConfiguration,
        runner: (any CLIProcessRunner)? = nil
    ) {
        self.config = config
        self.runner = runner ?? FoundationProcessRunner(extraPath: config.extraPath)
    }

    public func fetchSnapshot(refreshProviders: [String] = []) async throws -> ControlSnapshot {
        try await fetchSnapshotWithMode(refreshProviders: refreshProviders).snapshot
    }

    private static let unsupportedLocalLabelsBinaries = OSAllocatedUnfairLock(initialState: Set<String>())
    private static let unsupportedCompactBinaries = OSAllocatedUnfairLock(initialState: Set<String>())
    private static let unsupportedDelegationLimitBinaries = OSAllocatedUnfairLock(initialState: Set<String>())

    public static func resetLocalLabelsCacheForTests() {
        unsupportedLocalLabelsBinaries.withLock { $0.removeAll() }
        unsupportedCompactBinaries.withLock { $0.removeAll() }
        unsupportedDelegationLimitBinaries.withLock { $0.removeAll() }
    }

    /// Keys capability-fallback sets by path + target inode/size/mtime (`stat` follows symlinks)
    /// so an in-place CLI upgrade at the same path immediately re-enables new flags.
    private static func binaryCacheKey(for path: String) -> String {
        var info = stat()
        guard stat(path, &info) == 0 else { return path }
        return "\(path)|\(info.st_dev)|\(info.st_ino)|\(info.st_size)|\(info.st_mtimespec.tv_sec)|\(info.st_mtimespec.tv_nsec)"
    }

    private static func isFlagUnsupported(
        _ lock: OSAllocatedUnfairLock<Set<String>>,
        binaryPath: String,
        cachedKey: inout String?
    ) -> Bool {
        let isEmpty = lock.withLock { $0.isEmpty }
        if isEmpty { return false }
        let key = cachedKey ?? {
            let computed = binaryCacheKey(for: binaryPath)
            cachedKey = computed
            return computed
        }()
        return lock.withLock { $0.contains(key) }
    }

    private static func markFlagUnsupported(
        _ lock: OSAllocatedUnfairLock<Set<String>>,
        binaryPath: String,
        cachedKey: inout String?
    ) {
        let key = cachedKey ?? {
            let computed = binaryCacheKey(for: binaryPath)
            cachedKey = computed
            return computed
        }()
        lock.withLock { _ = $0.insert(key) }
    }

    /// Fetches a live snapshot via `chancery control --json`.
    /// When pointing at a managed release that lacks the
    /// `control` subcommand, transparently degrades to read-only `policy show` + `ps --json` (+ `quota --json`
    /// when refresh is explicitly requested) without ever touching SQLite directly.
    public func fetchSnapshotWithMode(
        refreshProviders: [String] = [],
        compact: Bool = false,
        delegationLimit: Int? = nil
    ) async throws -> SnapshotFetchResult {
        var cacheKey: String?
        var useLocalLabels = !Self.isFlagUnsupported(
            Self.unsupportedLocalLabelsBinaries, binaryPath: config.binaryPath, cachedKey: &cacheKey
        )
        var useCompact = compact && !Self.isFlagUnsupported(
            Self.unsupportedCompactBinaries, binaryPath: config.binaryPath, cachedKey: &cacheKey
        )
        var useLimit: Int? = Self.isFlagUnsupported(
            Self.unsupportedDelegationLimitBinaries, binaryPath: config.binaryPath, cachedKey: &cacheKey
        ) ? nil : delegationLimit

        var output = ProcessOutput(exitCode: 0, stdout: Data(), stderr: Data())
        var stderrText = ""
        for _ in 0..<4 {
            let args = CommandBuilder.controlSnapshot(
                stateDir: config.stateDir,
                refreshProviders: refreshProviders,
                routeArgs: config.routeArgs,
                localLabels: useLocalLabels,
                compact: useCompact,
                delegationLimit: useLimit
            )
            output = try await runner.run(binary: config.binaryPath, arguments: args)
            stderrText = String(decoding: output.stderr, as: UTF8.self)
            guard output.exitCode != 0, output.stdout.isEmpty else { break }
            let lower = stderrText.lowercased()
            guard lower.contains("unrecognized arguments") else { break }
            var retried = false
            if useLocalLabels && lower.contains("--local-labels") {
                Self.markFlagUnsupported(
                    Self.unsupportedLocalLabelsBinaries, binaryPath: config.binaryPath, cachedKey: &cacheKey
                )
                useLocalLabels = false
                retried = true
            }
            if useCompact && lower.contains("--compact") {
                Self.markFlagUnsupported(
                    Self.unsupportedCompactBinaries, binaryPath: config.binaryPath, cachedKey: &cacheKey
                )
                useCompact = false
                retried = true
            }
            if useLimit != nil && lower.contains("--delegation-limit") {
                Self.markFlagUnsupported(
                    Self.unsupportedDelegationLimitBinaries, binaryPath: config.binaryPath, cachedKey: &cacheKey
                )
                useLimit = nil
                retried = true
            }
            if !retried { break }
        }
        if output.exitCode != 0 && output.stdout.isEmpty {
            if Self.isMissingControlSubcommand(stderr: stderrText) {
                return try await fetchLegacyCompositeSnapshot(refreshProviders: refreshProviders)
            }
            throw ControlClientError.commandFailed(exitCode: output.exitCode, stderr: stderrText)
        }
        do {
            let snapshot = try JSONDecoder().decode(ControlSnapshot.self, from: output.stdout)
            return SnapshotFetchResult(snapshot: snapshot, mode: .full, cliVersion: nil)
        } catch {
            if output.exitCode != 0 {
                let detail = String(decoding: output.stdout, as: UTF8.self)
                if detail.lowercased().contains("state upgrade") {
                    throw ControlClientError.commandFailed(exitCode: output.exitCode, stderr: detail + "\n" + stderrText)
                }
                if Self.isMissingControlSubcommand(stderr: stderrText) {
                    return try await fetchLegacyCompositeSnapshot(refreshProviders: refreshProviders)
                }
                throw ControlClientError.commandFailed(exitCode: output.exitCode, stderr: stderrText)
            }
            throw ControlClientError.decodeFailed(error.localizedDescription)
        }
    }

    public static func isMissingControlSubcommand(stderr: String) -> Bool {
        let lower = stderr.lowercased()
        if lower.contains("invalid choice: 'control'") {
            return true
        }
        if lower.contains("usage: chancery") && !lower.contains("control") && lower.contains("policy") && lower.contains("ps") {
            return true
        }
        return false
    }

    public static func expandedProviders(_ providers: [String]) -> [String] {
        var seen = Set<String>()
        return providers.flatMap { $0 == "all" ? ExecutionProviders.quotaProbes : [$0] }
            .filter { ExecutionProviders.quotaProbes.contains($0) && seen.insert($0).inserted }
    }

    private func fetchLegacyCompositeSnapshot(refreshProviders: [String]) async throws -> SnapshotFetchResult {
        let cliVersion = await readVersionString(binary: config.binaryPath)

        async let policyOut = runner.run(
            binary: config.binaryPath,
            arguments: CommandBuilder.legacyPolicyShow(stateDir: config.stateDir)
        )
        async let psOut = runner.run(
            binary: config.binaryPath,
            arguments: CommandBuilder.legacyPs(stateDir: config.stateDir)
        )

        let (policyRes, psRes) = try await (policyOut, psOut)
        guard policyRes.exitCode == 0 else {
            throw ControlClientError.commandFailed(
                exitCode: policyRes.exitCode,
                stderr: String(decoding: policyRes.stderr, as: UTF8.self)
            )
        }
        guard psRes.exitCode == 0 else {
            throw ControlClientError.commandFailed(
                exitCode: psRes.exitCode,
                stderr: String(decoding: psRes.stderr, as: UTF8.self)
            )
        }

        let decoder = JSONDecoder()
        let policyPayload: LegacyPolicyShowPayload
        let psPayload: LegacyPsPayload
        do {
            policyPayload = try decoder.decode(LegacyPolicyShowPayload.self, from: policyRes.stdout)
            psPayload = try decoder.decode(LegacyPsPayload.self, from: psRes.stdout)
        } catch {
            throw ControlClientError.decodeFailed("只读模式解析失败：\(error.localizedDescription)")
        }

        var nativeQuota: [String: NativeQuotaProvider] = [:]
        var errors: [String: ControlErrorBody] = [:]
        // Route discovery normalizes each option to a flag/value pair.
        var legacyRouteArgs: [String] = []
        var route = config.routeArgs.makeIterator()
        while let flag = route.next(), let value = route.next() {
            if flag == "--grok-binary" || flag == "--grok-home" { continue }
            legacyRouteArgs.append(contentsOf: [flag, value])
        }
        for provider in Self.expandedProviders(refreshProviders) {
            let args = CommandBuilder.legacyQuota(stateDir: config.stateDir, providers: [provider]) + legacyRouteArgs
            do {
                let response = try await runner.run(binary: config.binaryPath, arguments: args)
                let parsed = try? decoder.decode(LegacyQuotaPayload.self, from: response.stdout)
                if let error = parsed?.errors?[provider] {
                    errors[provider] = error
                } else if response.exitCode == 0, let quota = parsed?.quotas?[provider] {
                    nativeQuota[provider] = quota
                } else {
                    let detail = String(decoding: response.stderr, as: UTF8.self)
                    errors[provider] = ControlErrorBody(code: "legacy_quota_failed",
                        message: detail.isEmpty ? "未取得 \(provider) 额度" : detail, reason: nil)
                }
            } catch ControlClientError.timedOut(let seconds) {
                errors[provider] = ControlErrorBody(code: "timeout", message: "探针超时（\(seconds) 秒）", reason: nil)
            }
        }
        let refreshErrors = errors.isEmpty ? nil : errors

        var recentUsage: [String: ProviderRecentUsage] = [:]
        if let costBudget = policyPayload.costBudget {
            recentUsage["dsh"] = ProviderRecentUsage(costBudget: costBudget)
        }

        let nowIso = CountdownFormatter.formatISO8601(Date())
        let waitingForApproval = psPayload.tasks.filter { $0.attention == "waiting_for_approval" }.count

        let snapshot = ControlSnapshot(
            contractVersion: nil,
            stateRootId: policyPayload.stateRoot ?? config.stateDir,
            asOf: nowIso,
            routeId: nil,
            health: ControlHealth(status: "ok", reason: "legacy_cli_compat"),
            policy: PolicySummary(
                revision: policyPayload.revision,
                source: policyPayload.source,
                activeOverrides: [],
                capabilities: nil,
                delegation: policyPayload.delegation
            ),
            slots: psPayload.slots,
            tasks: psPayload.tasks,
            waitingForApproval: waitingForApproval,
            recentUsage: recentUsage,
            programs: [:],
            nativeQuota: nativeQuota,
            quotaScope: refreshProviders.isEmpty ? "legacy_unobserved" : "legacy_quota_cli",
            refreshErrors: refreshErrors
        )
        return SnapshotFetchResult(
            snapshot: snapshot,
            mode: .legacyReadOnly(cliVersion: cliVersion),
            cliVersion: cliVersion
        )
    }

    public func probeBinary(at path: String, sourceLabel: String = "当前路径") async -> BinaryCandidate {
        let path = ControlClientConfiguration.normalizeUserPath(path)
        guard FileManager.default.isExecutableFile(atPath: path) else {
            return BinaryCandidate(path: path, sourceLabel: sourceLabel, version: nil, capability: .notFound)
        }
        let version = await readVersionString(binary: path)
        do {
            let helpOut = try await runner.run(binary: path, arguments: CommandBuilder.controlHelp())
            if helpOut.exitCode == 0 {
                return BinaryCandidate(path: path, sourceLabel: sourceLabel, version: version, capability: .fullControlPlane)
            }
            let stderr = String(decoding: helpOut.stderr, as: UTF8.self)
            if Self.isMissingControlSubcommand(stderr: stderr) || version != nil {
                return BinaryCandidate(path: path, sourceLabel: sourceLabel, version: version, capability: .legacyReadOnly)
            }
            return BinaryCandidate(path: path, sourceLabel: sourceLabel, version: version, capability: .invalid)
        } catch {
            return BinaryCandidate(path: path, sourceLabel: sourceLabel, version: version, capability: .invalid)
        }
    }

    public func discoverCandidateBinaries(
        currentPath: String?,
        homeDirectory: URL = FileManager.default.homeDirectoryForCurrentUser,
        pathEnv: String? = ProcessInfo.processInfo.environment["PATH"]
    ) async -> [BinaryCandidate] {
        var rawCandidates: [(String, String)] = []
        var seen = Set<String>()

        func appendCandidate(_ path: String, label: String) {
            let standardized = URL(fileURLWithPath: path).standardizedFileURL.path
            guard seen.insert(standardized).inserted else { return }
            rawCandidates.append((standardized, label))
        }

        let currentPath = currentPath.flatMap { raw -> String? in
            let path = ControlClientConfiguration.normalizeUserPath(raw, homeDirectory: homeDirectory)
            return path.isEmpty ? nil : URL(fileURLWithPath: path).standardizedFileURL.path
        }
        if let currentPath {
            appendCandidate(currentPath, label: "当前配置")
        }

        let managedStable = homeDirectory
            .appendingPathComponent(".local/share/agent-chancery/bin/chancery")
            .path
        appendCandidate(managedStable, label: "受管稳定入口 (bin/chancery)")

        let managedCurrent = homeDirectory
            .appendingPathComponent(".local/share/agent-chancery/current/bin/chancery")
            .path
        appendCandidate(managedCurrent, label: "受管线上版本 (current)")

        let releasesDir = homeDirectory.appendingPathComponent(".local/share/agent-chancery/releases")
        if let entries = try? FileManager.default.contentsOfDirectory(
            at: releasesDir,
            includingPropertiesForKeys: [.contentModificationDateKey],
            options: [.skipsHiddenFiles]
        ) {
            let sorted = entries.sorted { lhs, rhs in
                let lDate = (try? lhs.resourceValues(forKeys: [.contentModificationDateKey]).contentModificationDate) ?? .distantPast
                let rDate = (try? rhs.resourceValues(forKeys: [.contentModificationDateKey]).contentModificationDate) ?? .distantPast
                return lDate > rDate
            }
            for entry in sorted.prefix(6) {
                let bin = entry.appendingPathComponent("bin/chancery").path
                if FileManager.default.isExecutableFile(atPath: bin) {
                    appendCandidate(bin, label: "已暂存版本 (\(entry.lastPathComponent))")
                }
            }
        }

        if let pathEnv {
            for dir in pathEnv.split(separator: ":").map(String.init) where !dir.isEmpty {
                let bin = URL(fileURLWithPath: dir).appendingPathComponent("chancery").path
                if FileManager.default.isExecutableFile(atPath: bin) {
                    appendCandidate(bin, label: "PATH 中的 chancery")
                }
            }
        }

        var results: [BinaryCandidate] = []
        for (path, label) in rawCandidates {
            if Task.isCancelled { break }
            let probed = await probeBinary(at: path, sourceLabel: label)
            if probed.capability != .notFound || path == currentPath {
                results.append(probed)
            }
        }
        return results
    }

    private func readVersionString(binary: String) async -> String? {
        guard let out = try? await runner.run(binary: binary, arguments: CommandBuilder.version()),
              out.exitCode == 0 else {
            return nil
        }
        let raw = String(decoding: out.stdout, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines)
        return raw.isEmpty ? nil : raw
    }

    public func closeTask(taskId: String) async throws {
        struct Receipt: Decodable {
            let task_id: String
            let task_closed: Bool
            let native_session_closed: Bool
        }
        let args = try CommandBuilder.closeTask(stateDir: config.stateDir, taskId: taskId, localOnly: true)
        let receipt = try await decodeStrict(Receipt.self, args: args, featureHint: "关闭会话")
        guard receipt.task_id == taskId, receipt.task_closed, !receipt.native_session_closed else {
            throw ControlClientError.invalidRequest("未确认该任务已在本地关闭，请刷新后核对")
        }
    }

    public func addOverride(_ request: OverrideAddRequest, apply: Bool) async throws -> OverrideMutationResult {
        let args = try CommandBuilder.overrideAdd(stateDir: config.stateDir, request: request, apply: apply)
        return try await decodeStrict(OverrideMutationResult.self, args: args, featureHint: "临时覆盖规则")
    }

    public func revokeOverride(id: String, apply: Bool) async throws -> OverrideMutationResult {
        let args = CommandBuilder.overrideRevoke(stateDir: config.stateDir, ruleId: id, apply: apply)
        return try await decodeStrict(OverrideMutationResult.self, args: args, featureHint: "撤销临时规则")
    }

    public func listOverrides(includeHistory: Bool) async throws -> OverrideListResult {
        let args = CommandBuilder.overrideList(stateDir: config.stateDir, includeHistory: includeHistory)
        return try await decodeStrict(OverrideListResult.self, args: args, featureHint: "临时规则历史")
    }

    public func previewBudget(_ request: BudgetUpdateRequest) async throws -> PolicyPreviewResult {
        let args = CommandBuilder.budgetUpdate(stateDir: config.stateDir, request: request, apply: false)
        return try await decodeStrict(PolicyPreviewResult.self, args: args, featureHint: "预算预览")
    }

    public func applyBudget(_ request: BudgetUpdateRequest) async throws -> PolicyAppliedResult {
        let args = CommandBuilder.budgetUpdate(stateDir: config.stateDir, request: request, apply: true)
        return try await decodeStrict(PolicyAppliedResult.self, args: args, featureHint: "发布预算")
    }

    public func decideObservation(id: String, confirm: Bool, apply: Bool) async throws -> ObservationDecisionResult {
        let args = CommandBuilder.observationDecision(
            stateDir: config.stateDir,
            observationId: id,
            confirm: confirm,
            apply: apply
        )
        return try await decodeStrict(ObservationDecisionResult.self, args: args, featureHint: "体感偏差审核")
    }

    public func switchSubscriptionTag(
        provider: String,
        tag: String,
        routeId: String? = nil
    ) async throws -> SubscriptionTagMutationResult {
        let args = try CommandBuilder.subscriptionUse(
            stateDir: config.stateDir,
            provider: provider,
            tag: tag,
            routeId: routeId
        )
        return try await decodeStrict(SubscriptionTagMutationResult.self, args: args, featureHint: "切换订阅标签")
    }

    public func claimUntaggedBucket(
        provider: String,
        untaggedTag: String,
        targetTag: String
    ) async throws -> SubscriptionTagMutationResult {
        let args = try CommandBuilder.subscriptionClaim(
            stateDir: config.stateDir,
            provider: provider,
            untaggedTag: untaggedTag,
            targetTag: targetTag
        )
        return try await decodeStrict(SubscriptionTagMutationResult.self, args: args, featureHint: "认领未识别订阅数据")
    }

    public func bindApiChannel(
        provider: String,
        tag: String,
        expectedGeneration: Int? = nil,
        expectedCardShortId: String? = nil,
        expectedBindingGeneration: Int? = nil
    ) async throws -> ChannelBindResult {
        let args = try CommandBuilder.channelBind(
            stateDir: config.stateDir,
            provider: provider,
            tag: tag,
            expectedGeneration: expectedGeneration,
            expectedCardShortId: expectedCardShortId,
            expectedBindingGeneration: expectedBindingGeneration
        )
        return try await decodeStrict(ChannelBindResult.self, args: args, featureHint: "绑定 CC Switch 渠道")
    }

    public func claimApiChannel(
        provider: String,
        bucket: String,
        targetTag: String,
        multiplier: String? = nil,
        expectedGeneration: Int? = nil,
        apply: Bool
    ) async throws -> ChannelClaimResult {
        let args = try CommandBuilder.channelClaim(
            stateDir: config.stateDir,
            provider: provider,
            bucket: bucket,
            targetTag: targetTag,
            multiplier: multiplier,
            expectedGeneration: expectedGeneration,
            apply: apply
        )
        return try await decodeStrict(ChannelClaimResult.self, args: args, featureHint: "认领隔离渠道记录")
    }

    public func previewChannelMultiplier(
        provider: String,
        tag: String,
        kind: String,
        pricingMode: String,
        multiplier: String?,
        displayName: String? = nil,
        setDefault: Bool = false,
        expectedRevision: String? = nil
    ) async throws -> PolicyPreviewResult {
        let args = try CommandBuilder.policyChannelSet(
            stateDir: config.stateDir,
            provider: provider,
            tag: tag,
            kind: kind,
            pricingMode: pricingMode,
            multiplier: multiplier,
            displayName: displayName,
            setDefault: setDefault,
            expectedRevision: expectedRevision,
            apply: false
        )
        return try await decodeStrict(PolicyPreviewResult.self, args: args, featureHint: "预览渠道倍率")
    }

    public func updateChannelMultiplier(
        provider: String,
        tag: String,
        kind: String,
        pricingMode: String,
        multiplier: String?,
        displayName: String? = nil,
        setDefault: Bool = false,
        expectedRevision: String? = nil,
        apply: Bool
    ) async throws -> PolicyAppliedResult {
        let args = try CommandBuilder.policyChannelSet(
            stateDir: config.stateDir,
            provider: provider,
            tag: tag,
            kind: kind,
            pricingMode: pricingMode,
            multiplier: multiplier,
            displayName: displayName,
            setDefault: setDefault,
            expectedRevision: expectedRevision,
            apply: apply
        )
        return try await decodeStrict(PolicyAppliedResult.self, args: args, featureHint: "调整渠道倍率")
    }

    public func previewSubscriptionOverlay(
        _ request: SubscriptionPolicyUpdateRequest
    ) async throws -> PolicyPreviewResult {
        let args = try CommandBuilder.policySubscriptionSet(
            stateDir: config.stateDir,
            request: request,
            apply: false
        )
        return try await decodeStrict(PolicyPreviewResult.self, args: args, featureHint: "预览订阅套餐")
    }

    public func applySubscriptionOverlay(
        _ request: SubscriptionPolicyUpdateRequest
    ) async throws -> PolicyAppliedResult {
        let args = try CommandBuilder.policySubscriptionSet(
            stateDir: config.stateDir,
            request: request,
            apply: true
        )
        return try await decodeStrict(PolicyAppliedResult.self, args: args, featureHint: "保存订阅套餐")
    }

    private struct FailureEnvelope: Decodable {
        struct Detail: Decodable {
            let code: String?
            let message: String?
        }
        let error: Detail

        private enum CodingKeys: String, CodingKey { case error }

        init(from decoder: Decoder) throws {
            let container = try decoder.container(keyedBy: CodingKeys.self)
            if let message = try? container.decode(String.self, forKey: .error) {
                error = Detail(code: nil, message: message)
            } else {
                error = try container.decode(Detail.self, forKey: .error)
            }
        }
    }

    private func decodeStrict<T: Decodable>(_ type: T.Type, args: [String], featureHint: String) async throws -> T {
        let output = try await runner.run(binary: config.binaryPath, arguments: args)
        guard output.exitCode == 0 else {
            let stderr = String(decoding: output.stderr, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines)
            let decoder = JSONDecoder()
            let detail = (try? decoder.decode(FailureEnvelope.self, from: output.stdout).error)
                ?? (try? decoder.decode(FailureEnvelope.Detail.self, from: output.stdout))
            let message = detail?.message ?? detail?.code ?? String(decoding: output.stdout, as: UTF8.self)
            let stdoutText = detail == nil ? String(decoding: output.stdout, as: UTF8.self) : message
            let lower = (stderr + "\n" + stdoutText).lowercased()
            if detail?.code == "stale_revision" || lower.contains("revision mismatch") || lower.contains("stale revision") {
                throw ControlClientError.staleRevision
            }
            if detail?.code == "cc_switch_card_changed" || detail?.code == "stale_binding_generation" {
                let code = detail?.code ?? "binding_changed"
                let detailText = [code, detail?.message].compactMap { $0 }.joined(separator: ": ")
                throw ControlClientError.commandFailed(exitCode: output.exitCode, stderr: detailText)
            }
            if lower.contains("must name a valid iana timezone") {
                throw ControlClientError.invalidRequest(ControlClientError.invalidBudgetTimezone)
            }
            if lower.contains("requires a cost limit for usd or timezone") {
                throw ControlClientError.invalidRequest(ControlClientError.budgetTimezoneRequiresCostLimit)
            }
            if lower.contains("must contain at least one limit") {
                throw ControlClientError.invalidRequest(ControlClientError.budgetRequiresAtLeastOneLimit)
            }
            if lower.contains("invalid choice: 'override'")
                || lower.contains("invalid choice: 'observations'")
                || lower.contains("invalid choice: 'subscription'")
                || lower.contains("invalid choice: 'channel'")
                || lower.contains("unrecognized arguments: --max-cost-cny") {
                let ver = await readVersionString(binary: config.binaryPath)
                throw ControlClientError.legacyUnsupportedFeature(feature: featureHint, cliVersion: ver)
            }
            throw ControlClientError.commandFailed(exitCode: output.exitCode, stderr: stderr.isEmpty ? message : stderr)
        }
        do {
            return try JSONDecoder().decode(type, from: output.stdout)
        } catch {
            throw ControlClientError.decodeFailed(String(describing: error))
        }
    }
}
