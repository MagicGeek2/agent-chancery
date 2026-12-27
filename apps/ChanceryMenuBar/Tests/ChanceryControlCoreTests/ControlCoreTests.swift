import AppKit
import Foundation
import SwiftUI
import XCTest
@testable import ChanceryControlCore
@testable import ChanceryMenuBar

final class ControlCoreTests: XCTestCase {
    @MainActor func testCCSwitchBurstBackoffAndQuietReset() {
        var timing = CCSwitchWatcher.RefreshTiming()
        let start = ContinuousClock.now
        let debounce = Duration.milliseconds(350)
        XCTAssertEqual(timing.deadline(at: start, debounce: debounce), start + debounce)
        let first = start + debounce
        timing.fired(at: first)
        XCTAssertEqual(timing.deadline(at: first + .milliseconds(50), debounce: debounce), first + .seconds(2))
        timing.fired(at: first + .seconds(2))
        for seconds in [3, 4, 6] {
            XCTAssertEqual(timing.deadline(at: first + .seconds(seconds), debounce: debounce), first + .seconds(7))
        }
        timing.fired(at: first + .seconds(7))
        let quiet = first + .seconds(13)
        XCTAssertEqual(timing.deadline(at: quiet, debounce: debounce), quiet + debounce)
    }

    @MainActor func testCCSwitchWALCreationWakeAndCancellation() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let wal = directory.appendingPathComponent("cc-switch.db-wal")
        var calls = 0
        let watcher = CCSwitchWatcher(directoryURL: directory, debounceMilliseconds: 80) { calls += 1 }
        watcher.start()
        defer { watcher.stop() }
        try Data([1]).write(to: wal)
        for _ in 0..<100 where calls == 0 { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertEqual(calls, 1)
        NSWorkspace.shared.notificationCenter.post(name: NSWorkspace.didWakeNotification, object: nil)
        for _ in 0..<50 where calls == 1 { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertEqual(calls, 2)
        try Data([2, 3]).write(to: wal)
        for _ in 0..<100 where calls == 2 { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertEqual(calls, 3)
        watcher.stop()
        watcher.start()
        try Data([4]).write(to: wal)
        try await Task.sleep(for: .milliseconds(20))
        watcher.stop()
        try await Task.sleep(for: .milliseconds(140))
        XCTAssertEqual(calls, 3)
    }

    @MainActor func testCCSwitchDirectWriteWithUnchangedStamp() async throws {
        let manager = FileManager.default
        for name in ["cc-switch.db", "cc-switch.db-wal"] {
            let directory = manager.temporaryDirectory.appendingPathComponent(UUID().uuidString)
            try manager.createDirectory(at: directory, withIntermediateDirectories: true)
            defer { try? manager.removeItem(at: directory) }
            let file = directory.appendingPathComponent(name)
            let date = Date(timeIntervalSince1970: 1_700_000_000)
            try Data([1]).write(to: file)
            try manager.setAttributes([.modificationDate: date], ofItemAtPath: file.path)
            var calls = 0
            let watcher = CCSwitchWatcher(directoryURL: directory, debounceMilliseconds: 40) { calls += 1 }
            watcher.start()
            defer { watcher.stop() }
            // Restore the timestamp before yielding to the main-queue event handler.
            let handle = try FileHandle(forWritingTo: file)
            try handle.write(contentsOf: Data([2]))
            try handle.close()
            try manager.setAttributes([.modificationDate: date], ofItemAtPath: file.path)
            for _ in 0..<100 where calls == 0 { try await Task.sleep(for: .milliseconds(10)) }
            XCTAssertEqual(calls, 1, name)
        }
    }

    @MainActor func testCCSwitchWatcherIgnoresReaderMetadataAndCoalescesWALBursts() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let database = directory.appendingPathComponent("cc-switch.db")
        let wal = directory.appendingPathComponent("cc-switch.db-wal")
        let shm = directory.appendingPathComponent("cc-switch.db-shm")
        for file in [database, wal, shm] { try Data([1]).write(to: file) }
        var calls = 0
        let watcher = CCSwitchWatcher(directoryURL: directory, debounceMilliseconds: 40) { calls += 1 }
        watcher.start()
        defer { watcher.stop() }
        try Data([0]).write(to: directory.appendingPathComponent("unrelated"))
        try FileManager.default.setAttributes([.posixPermissions: 0o600], ofItemAtPath: shm.path)
        try Data([2]).write(to: shm)
        try await Task.sleep(for: .milliseconds(250))
        XCTAssertEqual(calls, 0)
        for byte in 1...6 { try Data([UInt8(byte)]).write(to: wal) }
        try await Task.sleep(for: .milliseconds(250))
        XCTAssertEqual(calls, 1)
        for byte in 1...4 {
            try Data([UInt8(byte)]).write(to: wal)
            try await Task.sleep(for: .milliseconds(100))
        }
        XCTAssertEqual(calls, 1)
        try await Task.sleep(for: .seconds(2))
        XCTAssertEqual(calls, 2)
    }

    @MainActor func testCCSwitchWatcherRearmsAfterReplacementAndStops() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let database = directory.appendingPathComponent("cc-switch.db")
        try Data([1]).write(to: database)
        var calls = 0
        let watcher = CCSwitchWatcher(directoryURL: directory, debounceMilliseconds: 40) { calls += 1 }
        watcher.start()
        defer { watcher.stop() }
        try Data([2]).write(to: database, options: .atomic)
        try await Task.sleep(for: .milliseconds(400))
        XCTAssertEqual(calls, 1)
        try Data([3, 4]).write(to: database)
        try await Task.sleep(for: .seconds(2.3))
        XCTAssertEqual(calls, 2)
        watcher.stop()
        try Data([5]).write(to: database)
        try await Task.sleep(for: .milliseconds(200))
        XCTAssertEqual(calls, 2)
    }

    func testLocalizedCardConflictsAndMonthlyQuotaLabels() throws {
        let reasons = [
            "subscription_identity_reconciliation_required": "CC Switch 当前订阅卡片尚未完成账号核对，请点击「待认领」或刷新额度完成关联。",
            "binding_transition_pending": "CC Switch 卡片正在切换中，请稍候刷新；若持续出现，请先重启旧版宿主，再点击「探测额度」尝试恢复。",
            "cc_switch_unclassified_card": "CC Switch 当前卡片未标注官方或第三方类型，已暂停自动派发，请核对卡片配置。",
            "cc_switch_card_classification_conflict": "CC Switch 卡片类型元数据存在冲突，请检查卡片配置。",
            "incompatible_channel_pricing_mode": "第三方 API 卡片必须配置明确倍率，不能使用官方直连价表。"
        ]
        for (reason, expected) in reasons {
            let binding = ProviderBindingSummary(provider: "agy", conflictReason: reason)
            XCTAssertEqual(binding.friendlyConflictLabel, expected)
        }
        let unknown = ProviderBindingSummary(provider: "agy", conflictReason: "future_reason")
        XCTAssertFalse(try XCTUnwrap(unknown.friendlyConflictLabel).contains("future_reason"))
        for (slot, label) in ["month_total": "月总额度", "month_code": "月编程额度", "5h": "5h", "7d": "7d"] {
            XCTAssertEqual(QuotaWindow(slot: slot).friendlySlotLabel, label)
        }
    }

    @MainActor func testCoveredBudgetSegmentsAndTooltip() throws {
        let gaps = CostBudgetWindow(
            period: "month", state: "ok", coverage: "estimated_gaps", budgetCurrency: "CNY",
            limitAmount: "100", accountedAmount: "7.57", groundedAmount: "7.04",
            estimatedUngroundedAmount: "0.53", ungroundedOpCount: 1, reservedAmount: "0.20"
        )
        let covered = CostBudgetWindow(
            period: "month", state: "ok", coverage: "pending_covered", budgetCurrency: "CNY",
            limitAmount: "100", groundedAmount: "7.04", reservedAmount: "0.73", unpricedOrUnsettled: 1
        )
        for win in [gaps, covered] {
            XCTAssertTrue(win.hasUncertainSpendSegment)
            XCTAssertFalse(win.isHardBudgetWarning)
            XCTAssertFalse(win.showsKnownCostPrefix)
            XCTAssertEqual(win.formattedPendingTotal(currency: .cny), "¥0.73")
            let tooltip = try XCTUnwrap(win.cashBarTooltip(currency: .cny))
            XCTAssertTrue(tooltip.contains("已确认 ¥7.04"))
            XCTAssertFalse(tooltip.contains("在途预留"))
            if win.hasUngroundedEstimate {
                XCTAssertEqual(tooltip, "已确认 ¥7.04 · 缺日志估算约 ¥0.53 · 待结算预留 ¥0.20")
            } else {
                XCTAssertTrue(tooltip.contains("待结算预留 ¥0.73"))
                XCTAssertEqual(tooltip.components(separatedBy: "¥0.73").count, 2)
                XCTAssertFalse(tooltip.contains("缺日志估算"))
            }
            XCTAssertEqual(win.formattedPendingTotal(currency: .usd, fallbackFXRate: "7.3"), "$0.10")
        }
        XCTAssertNotEqual(SegmentedCashGaugeBar.pendingTint(for: .blue), .blue)
        XCTAssertEqual(SegmentedCashGaugeBar.pendingTint(for: .red), Color.yellow.opacity(0.92))
        XCTAssertEqual(SegmentedCashGaugeBar.pendingTint(for: .orange), Color.yellow.opacity(0.92))
    }

    func testQuotaEmptyReasonsAreLocalized() {
        let reasons = [
            "policy_restricted": "策略", "binding_generation_changed": "绑定已更新",
            "native_account_mismatch": "登录账号", "cc_switch_card_changed": "切换了卡片",
            "cc_switch_binding_missing": "尚无", "cc_switch_payg_mode": "按量",
            "cc_switch_conflict": "多张", "binding_transition_pending": "切换中",
            "subscription_tag_changed": "标签已切换", "subscription_identity_reconciliation_required": "待认领",
            "auth_required": "登录", "cc_switch_unclassified_card": "未标注",
            "cc_switch_card_classification_conflict": "类型元数据", "timeout": "超时", "rpc_timeout": "超时",
            "no_windows": "额度窗口", "response_too_large": "过大", "cleanup_failed": "退出",
            "method_unsupported": "不支持", "transport_error": "连接失败", "invalid_response": "解析",
            "program_unavailable": "程序", "route_mismatch": "路由"
        ]
        for (reason, hint) in reasons {
            let text = NativeQuotaProvider(freshness: "unobserved", reason: reason).emptyQuotaMessage()
            XCTAssertTrue(text.contains(hint), reason)
            XCTAssertFalse(text.contains("_"))
        }
        let future = NativeQuotaProvider(freshness: "unobserved", reason: "future_private_reason")
        XCTAssertEqual(future.emptyQuotaMessage(), "当前无可用额度窗口数据。")
        XCTAssertTrue(future.emptyQuotaMessage(cardChanged: true, refreshing: true).contains("正在刷新"))
    }

    func testBudgetBlockersTakePrecedenceOverEstimatedSpend() throws {
        for (state, status, coverage, hint) in [
            ("unknown", "unknown", "conflict", "账目存在冲突"),
            ("unknown", "unknown", "uncovered_active", "缺少预算预留"),
            ("exhausted", "exhausted", "exhausted", "预算已耗尽"),
            ("ok", "exhausted", "estimated_gaps", "预算已耗尽"),
            ("exhausted", "ok", "estimated_gaps", "预算已耗尽")
        ] {
            for count in [0, 2] {
                let window = CostBudgetWindow(period: "month", status: status, state: state, coverage: coverage,
                                              budgetCurrency: "CNY", limitAmount: "50", ungroundedOpCount: count,
                                              reservedAmount: "2", unpricedOrUnsettled: 1)
                XCTAssertTrue(window.isHardBudgetWarning)
                XCTAssertTrue(window.showsKnownCostPrefix)
                XCTAssertTrue(try XCTUnwrap(window.pricingWarning).contains(hint))
            }
        }
    }

    func testUnknownBudgetBlocksEvenWithReservedSpend() throws {
        let data = Data("""
        {"period":"month","state":"ok","status":"unknown","limit_usd":"20","reserved_amount":"2","remaining_usd":"18"}
        """.utf8)
        let decoded = try JSONDecoder().decode(CostBudgetWindow.self, from: data)
        XCTAssertTrue(decoded.isHardBudgetWarning)
        XCTAssertTrue(decoded.showsKnownCostPrefix)
        XCTAssertNil(decoded.remainingUsd)
        for (state, status) in [("unknown", "ok"), ("ok", "unknown"), ("unknown", "unknown")] {
            let win = CostBudgetWindow(period: "month", status: status, state: state,
                                       coverage: "pending_covered", limitAmount: "10", reservedAmount: "2")
            XCTAssertTrue(win.hasUncertainSpendSegment)
            XCTAssertTrue(win.isHardBudgetWarning)
            XCTAssertTrue(win.showsKnownCostPrefix)
            XCTAssertNotNil(win.pricingWarning)
        }
        let low = CostBudgetWindow(period: "month", state: "low_remaining", coverage: "pending_covered",
                                   limitAmount: "50", reservedAmount: "0.144")
        XCTAssertFalse(low.isHardBudgetWarning)
        XCTAssertFalse(low.showsKnownCostPrefix)
    }

    @MainActor func testFullBudgetPreservesAllNonzeroSegmentsThroughGaugeLayout() {
        for (confirmed, pending, unresolved) in [("100", "0.01", "0.01"), ("99", "2", "1")] {
            let segments = CostBudgetWindow(
                period: "month", limitAmount: "100", groundedAmount: confirmed,
                reservedAmount: pending, unresolvedAmount: unresolved
            ).cashBarSegments
            XCTAssertEqual(segments.total, 1)
            XCTAssertEqual(segments.pending, confirmed == "100" ? 0.0001 : 0.02, accuracy: 1e-10)
            XCTAssertEqual(segments.unresolved, confirmed == "100" ? 0.0001 : 0.01, accuracy: 1e-10)
            let gauge = SegmentedCashGaugeBar(grounded: segments.grounded, pending: segments.pending,
                                              unresolved: segments.unresolved, tint: .red)
            for width in [100.0, 317.5] {
                let bar = CashBarLayout.segmentWidths(totalWidth: width, grounded: gauge.grounded,
                                                      pending: gauge.pending, unresolved: gauge.unresolved)
                XCTAssertGreaterThanOrEqual(min(bar.grounded, bar.pending, bar.unresolved), 3 - 1e-10)
                XCTAssertLessThanOrEqual(bar.grounded + bar.pending + bar.unresolved, width)
            }
        }
    }

    func testCashBarWidthsRespectBoundsAndRelativeSize() {
        let tiny = CashBarLayout.segmentWidths(totalWidth: 200, grounded: 0.005 / 50,
                                               pending: 0.144 / 50, unresolved: 0)
        XCTAssertGreaterThan(tiny.grounded, 0)
        XCTAssertLessThanOrEqual(tiny.grounded, tiny.pending)
        XCTAssertEqual(tiny.unresolved, 0)
        let full = CashBarLayout.segmentWidths(totalWidth: 200, grounded: 0.999, pending: 0.001, unresolved: 0)
        XCTAssertEqual(full.pending, 3, accuracy: 0.0001)
        XCTAssertEqual(full.grounded + full.pending, 200, accuracy: 0.0001)
        for width in [0.0, 0.25, 2, 4, 10, 200, 317.5] {
            for (g, p, u) in [(0.999, 0.001, 0.0), (0.95, 0.04, 0.01), (1, 1, 1), (-1, .nan, .infinity)] {
                let bar = CashBarLayout.segmentWidths(totalWidth: width, grounded: g, pending: p, unresolved: u)
                XCTAssertGreaterThanOrEqual(min(bar.grounded, bar.pending, bar.unresolved), 0)
                XCTAssertLessThanOrEqual(bar.grounded + bar.pending + bar.unresolved, width)
                if u == 0.01 && width > 0 { XCTAssertGreaterThan(bar.unresolved, 0) }
            }
        }
    }

    @MainActor func testEconomicsSlotLabelsAndSubscriptionPresets() {
        for (slot, expected) in ["primary": "主窗", "secondary": "次窗", "month_total": "月总额度",
                                 "month_code": "月编程额度", "5h": "5 小时窗", "7d": "7 天窗"] {
            let view = SlotEconomicsView(provider: "kimi", subscriptionTag: "test", slot: slot)
            XCTAssertEqual(view.friendlySlotLabel, expected)
        }
        let agy = SubscriptionOverlaySheet.presets(for: "agy")
        XCTAssertEqual(agy.map(\.label), ["Ultra 5x · $99.99/月", "Ultra 20x · $199.99/月", "Pro · $19.99/月"])
        XCTAssertEqual(agy.map(\.plan), ["ultra_5x", "ultra_20x", "pro"])
        XCTAssertEqual(agy.map(\.fee), ["99.99", "199.99", "19.99"])
        XCTAssertTrue(agy.allSatisfy { $0.currency == "USD" })
        let kimi = SubscriptionOverlaySheet.presets(for: "kimi")
        XCTAssertEqual(kimi.map(\.label), ["Allegretto · ¥199/月", "Pro · ¥199/月"])
        XCTAssertEqual(kimi.map(\.plan), ["allegretto", "pro"])
        XCTAssertTrue(kimi.allSatisfy { $0.fee == "199" && $0.currency == "CNY" })
    }

    func testHardBudgetWarningsAndUncappedEstimates() throws {
        for coverage in ["conflict", "uncovered_active"] {
            let conflict = CostBudgetWindow(period: "month", state: "ok", coverage: coverage, limitAmount: "50")
            XCTAssertTrue(conflict.isHardBudgetWarning)
            XCTAssertTrue(conflict.showsKnownCostPrefix)
            XCTAssertNotNil(conflict.pricingWarning)
            let win = CostBudgetWindow(period: "month", state: "unknown", coverage: coverage,
                                       limitAmount: "100", unresolvedAmount: "1.50")
            XCTAssertTrue(win.hasUncertainSpendSegment)
            XCTAssertTrue(win.isHardBudgetWarning)
            XCTAssertTrue(win.showsKnownCostPrefix)
            XCTAssertNil(win.formattedPendingTotal(currency: .usd))
            XCTAssertTrue(try XCTUnwrap(win.cashBarTooltip(currency: .usd)).contains("未决敞口 $1.50"))
        }
        let unknown = CostBudgetWindow(period: "month", state: "unknown")
        XCTAssertTrue(unknown.isHardBudgetWarning)
        XCTAssertFalse(unknown.hasUncertainSpendSegment)
        let estimate = CostBudgetWindow(period: "24h", state: "unknown", ungroundedOpCount: 1)
        XCTAssertFalse(estimate.isHardBudgetWarning)
        XCTAssertTrue(estimate.showsKnownCostPrefix)
        XCTAssertFalse(try XCTUnwrap(estimate.cashBarTooltip(currency: .usd)).contains("$0"))
        let empty = CostBudgetWindow(period: "month", state: "ok")
        XCTAssertNil(empty.cashBarTooltip(currency: .usd))
        XCTAssertFalse(empty.showsKnownCostPrefix)
    }

    func testDecodesCurrentLiveModeBControlJSON() throws {
        // Exact field shape emitted by today's `chancery control --json` (before control-plane/1 extensions).
        let json = """
        {
          "state_root_id": "root-legacy-01",
          "as_of": "2026-12-14T07:00:00+00:00",
          "route_id": null,
          "policy": {
            "revision": "rev123456",
            "source": "policy_file",
            "active_overrides": [
              {
                "id": "abcdef0123456789abcdef0123456789",
                "status": "active",
                "kind": "deny",
                "provider": "agy",
                "model": "claude-opus-5-5",
                "created_at": "2026-12-14T06:00:00Z",
                "expires_at": "2026-12-14T08:00:00Z",
                "remaining_seconds": 3600
              }
            ]
          },
          "slots": {
            "active": 1,
            "limit": 4,
            "uncertain": 0,
            "open": 1,
            "max_open": 8,
            "waiting": 0,
            "providers": {
              "codex": {
                "active": 1,
                "limit": 2,
                "waiting": 0,
                "burst": 1,
                "burst_available": 0,
                "blocked_by": []
              }
            }
          },
          "tasks": [
            {
              "task_id": "task-1",
              "operation_id": "op-1",
              "provider": "codex",
              "state": "running",
              "attention": null,
              "elapsed_seconds": 42,
              "slot_state": "active"
            }
          ],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {
            "codex": {
              "status": "ok",
              "version": "0.177.4",
              "observed_at": "2026-12-14T06:55:00Z",
              "source": "startup"
            }
          },
          "native_quota": {
            "codex": {
              "freshness": "unobserved",
              "reason": "not_refreshed"
            }
          },
          "quota_scope": "this_cli_process"
        }
        """

        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertNil(snap.contractVersion)
        XCTAssertEqual(snap.effectiveHealthStatus, "ok")
        XCTAssertEqual(snap.activeOverrides.count, 1)
        XCTAssertEqual(snap.activeOverrides[0].scopeSummary, "agy / claude-opus-5-5")
        XCTAssertEqual(snap.tasks.count, 1)
        XCTAssertEqual(snap.nativeQuota["codex"]?.groups, [])
        XCTAssertNil(snap.delegations)
        XCTAssertNil(snap.haltSnapshot)
    }

    func testDecodesControlPlaneHealthCapabilitiesAndDelegations() throws {
        let json = """
        {
          "contract_version": "control-plane/1",
          "state_root_id": "root-v1-01",
          "as_of": "2026-12-14T07:10:00Z",
          "health": { "status": "unreliable", "reason": "audit_backpressure_exhausted" },
          "policy": {
            "revision": "rev999",
            "source": "policy_file",
            "capabilities": {
              "tiers": [
                {
                  "id": "engineering_review",
                  "qualified": [{ "model": "gpt-6.3-astra", "effort": "high" }]
                }
              ],
              "hard_bans": [
                {
                  "selector": { "provider": "kimi" },
                  "disallowed_tiers": ["engineering_review"],
                  "reason": "banned for final review"
                }
              ]
            }
          },
          "slots": { "active": 1, "limit": 4, "uncertain": 1, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {},
          "native_quota": {},
          "observations_pending": {
            "count": 1,
            "items": [
              {
                "id": "obs-1",
                "date": "2026-12-14",
                "scenario": "engineering_review",
                "model_spec": "gpt-6.3-astra [high]",
                "summary": "Strong review quality"
              }
            ]
          },
          "delegations": [
            {
              "delegation_id": "del-1",
              "parent_delegation_id": null,
              "session_id": "sess-1",
              "provider": "codex",
              "model": "gpt-6.3-astra",
              "effort": "high",
              "depth": 1,
              "deliver_to": "lead",
              "state": "user_intervened",
              "origin": "chancery_created"
            }
          ],
          "halt_snapshot": {
            "confirmed_not_sent": [{ "task_id": "t3", "provider": "kimi" }],
            "send_unknown_frozen": [{ "task_id": "t2", "provider": "agy", "request_key": "rk-2" }],
            "confirmed_in_flight": [{ "task_id": "t1", "operation_id": "op-1", "provider": "codex" }]
          }
        }
        """

        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.contractVersion, "control-plane/1")
        XCTAssertEqual(snap.effectiveHealthStatus, "unreliable")
        XCTAssertEqual(snap.policy.capabilities?.tiers.first?.id, "engineering_review")
        XCTAssertEqual(snap.policy.capabilities?.hardBans.first?.selector.label, "kimi")
        XCTAssertEqual(snap.pendingObservationsCount, 1)
        XCTAssertEqual(snap.delegations?.first?.state, "user_intervened")
        XCTAssertEqual(snap.haltSnapshot?.confirmedNotSent.count, 1)
        XCTAssertEqual(snap.haltSnapshot?.sendUnknownFrozen.count, 1)
        XCTAssertEqual(snap.haltSnapshot?.confirmedInFlight.count, 1)
    }

    func testCountdownFormatterComputesLiveRemainingSeconds() {
        let rule = TemporaryRule(
            id: "1",
            status: "active",
            kind: "deny",
            provider: "agy",
            createdAt: "2026-12-14T06:00:00Z",
            expiresAt: "2026-12-14T08:00:00Z",
            remainingSeconds: 9999
        )
        let now = CountdownFormatter.parseISO8601("2026-12-14T07:30:00Z")!
        XCTAssertEqual(CountdownFormatter.remainingSeconds(for: rule, now: now), 1800)
        XCTAssertEqual(CountdownFormatter.format(seconds: 1800), "30分 00秒")
        XCTAssertEqual(CountdownFormatter.format(seconds: 7260), "2小时 01分")
        XCTAssertEqual(CountdownFormatter.format(seconds: 0), "已到期")
    }

    func testCommandBuilderProducesExactPreviewAndApplyCLIArguments() throws {
        let stateDir = "/tmp/fixture-state-root"
        XCTAssertEqual(
            CommandBuilder.controlSnapshot(stateDir: stateDir),
            ["control", "--state-dir", stateDir, "--json"]
        )
        XCTAssertEqual(
            CommandBuilder.controlSnapshot(stateDir: stateDir, refreshProviders: ["codex", "agy"]),
            ["control", "--state-dir", stateDir, "--json", "--refresh-quota", "codex", "--refresh-quota", "agy"]
        )

        let req = OverrideAddRequest(kind: .deny, provider: "agy", model: "claude-opus-5-5", duration: "2h")
        let previewArgs = try CommandBuilder.overrideAdd(stateDir: stateDir, request: req, apply: false)
        XCTAssertFalse(previewArgs.contains("--apply"))
        XCTAssertEqual(
            previewArgs,
            ["policy", "override", "add", "deny", "agy", "--state-dir", stateDir, "--duration", "2h", "--json", "--model", "claude-opus-5-5"]
        )

        let applyArgs = try CommandBuilder.overrideAdd(stateDir: stateDir, request: req, apply: true)
        XCTAssertTrue(applyArgs.contains("--apply"))

        XCTAssertEqual(
            CommandBuilder.overrideRevoke(stateDir: stateDir, ruleId: "deadbeef", apply: true),
            ["policy", "override", "revoke", "deadbeef", "--state-dir", stateDir, "--json", "--apply"]
        )

        XCTAssertEqual(
            CommandBuilder.overrideList(stateDir: stateDir, includeHistory: true),
            ["policy", "override", "list", "--state-dir", stateDir, "--json", "--all"]
        )

        let budgetReq = BudgetUpdateRequest(
            provider: "dsh",
            maxRuns24h: 20,
            maxCostUsd24h: "5.00",
            timezone: "Asia/Shanghai",
            note: "daily cap"
        )
        XCTAssertEqual(
            CommandBuilder.budgetUpdate(stateDir: stateDir, request: budgetReq, apply: false),
            ["policy", "budget", "dsh", "--state-dir", stateDir, "--json",
             "--max-runs-24h", "20", "--max-cost-usd-24h", "5.00", "--timezone", "Asia/Shanghai", "--note", "daily cap"]
        )
        XCTAssertEqual(
            CommandBuilder.budgetUpdate(stateDir: stateDir, request: BudgetUpdateRequest(provider: "dsh", clear: true), apply: true),
            ["policy", "budget", "dsh", "--state-dir", stateDir, "--json", "--clear", "--apply"]
        )
    }

    func testClientToleratesExitCode1WhenRefreshHasPartialErrors() async throws {
        struct MockRunner: CLIProcessRunner {
            let output: ProcessOutput
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput { output }
        }

        let payload = """
        {
          "state_root_id": "r1",
          "as_of": "2026-12-14T07:00:00Z",
          "policy": { "revision": "abc", "source": "policy_file" },
          "slots": { "active": 0, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {},
          "native_quota": {},
          "refresh_errors": {
            "kimi": { "code": "quota_unobserved", "message": "timeout" }
          }
        }
        """
        let client = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: "/tmp/chancery", stateDir: "/tmp/root"),
            runner: MockRunner(output: ProcessOutput(exitCode: 1, stdout: Data(payload.utf8), stderr: Data()))
        )
        let snap = try await client.fetchSnapshot(refreshProviders: ["kimi"])
        XCTAssertEqual(snap.refreshErrors?["kimi"]?.code, "quota_unobserved")
    }

    func testClientDegradesCleanlyWhenLegacyCLILacksControlSubcommand() async throws {
        struct LegacyMockRunner: CLIProcessRunner {
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                let first = arguments.first ?? ""
                if first == "control" {
                    let stderr = """
                    usage: chancery [-h] [--version]
                                    {serve,seal-source,config,agents,guide,release,setup,permission,policy,quota,hook,state,ps,usage,issue,review}
                    chancery: error: argument command: invalid choice: 'control'
                    """
                    return ProcessOutput(exitCode: 2, stdout: Data(), stderr: Data(stderr.utf8))
                }
                if first == "--version" {
                    return ProcessOutput(exitCode: 0, stdout: Data("chancery 0.4.0-rc4\n".utf8), stderr: Data())
                }
                if first == "policy" {
                    let payload = """
                    {
                      "state_root": "/tmp/live-root",
                      "revision": "revlegacy01",
                      "source": "policy_file",
                      "delegation": {
                        "posture": { "codex": { "tier": "conserve" } },
                        "budget": {}
                      },
                      "cost_budget": {
                        "timezone": "Asia/Shanghai",
                        "windows": {
                          "24h": {
                            "limit_usd": "5.00",
                            "accounted_usd": "1.25",
                            "remaining_upper_bound_usd": "3.75",
                            "state": "ok"
                          }
                        }
                      }
                    }
                    """
                    return ProcessOutput(exitCode: 0, stdout: Data(payload.utf8), stderr: Data())
                }
                if first == "ps" {
                    let payload = """
                    {
                      "slots": {
                        "active": 1,
                        "limit": 4,
                        "uncertain": 0,
                        "open": 1,
                        "max_open": 8,
                        "waiting": 0,
                        "providers": {
                          "codex": { "active": 1, "limit": 2, "waiting": 0, "burst": 1, "burst_available": 0, "blocked_by": [] }
                        }
                      },
                      "tasks": [
                        {
                          "task_id": "t-legacy-1",
                          "operation_id": "op-9",
                          "provider": "codex",
                          "state": "running",
                          "attention": "in_flight",
                          "model": "gpt-6.3-astra",
                          "reasoning_effort": "high",
                          "workspace": "/tmp/demo-project",
                          "label": "legacy real task",
                          "elapsed_seconds": 95
                        }
                      ]
                    }
                    """
                    return ProcessOutput(exitCode: 0, stdout: Data(payload.utf8), stderr: Data())
                }
                if first == "quota" {
                    let payload = """
                    {
                      "quotas": {
                        "codex": {
                          "freshness": "fresh",
                          "groups": [
                            {
                              "group": "codex",
                              "state": "healthy",
                              "windows": [
                                { "slot": "primary", "remaining_percent": 82.5, "resets_at": 1797260000 }
                              ]
                            }
                          ]
                        }
                      }
                    }
                    """
                    return ProcessOutput(exitCode: 0, stdout: Data(payload.utf8), stderr: Data())
                }
                return ProcessOutput(exitCode: 1, stdout: Data(), stderr: Data("unexpected".utf8))
            }
        }

        let client = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: "/tmp/legacy-chancery", stateDir: "/tmp/live-root"),
            runner: LegacyMockRunner()
        )
        let result = try await client.fetchSnapshotWithMode(refreshProviders: ["codex"])
        XCTAssertEqual(result.mode, .legacyReadOnly(cliVersion: "chancery 0.4.0-rc4"))
        XCTAssertEqual(result.snapshot.policy.revision, "revlegacy01")
        XCTAssertEqual(result.snapshot.slots.active, 1)
        XCTAssertEqual(result.snapshot.tasks.first?.model, "gpt-6.3-astra")
        XCTAssertEqual(result.snapshot.tasks.first?.label, "legacy real task")
        XCTAssertEqual(result.snapshot.recentUsage["dsh"]?.costBudget?.windows?.first?.spentUsd, "1.25")
        XCTAssertEqual(result.snapshot.recentUsage["dsh"]?.costBudget?.windows?.first?.remainingUsd, "3.75")
        XCTAssertEqual(result.snapshot.nativeQuota["codex"]?.groups.first?.windows.first?.remainingPercent, 82.5)
        XCTAssertNotNil(result.snapshot.nativeQuota["codex"]?.groups.first?.windows.first?.resetsAt)
    }

    func testFormatterHelpersAndDiagnostics() {
        let rule = TemporaryRule(
            id: "1",
            status: "active",
            kind: "deny",
            provider: "agy",
            createdAt: "2026-12-14T06:00:00Z",
            expiresAt: "2026-12-14T08:00:00Z",
            remainingSeconds: 3600
        )
        let mid = CountdownFormatter.parseISO8601("2026-12-14T07:00:00Z")!
        XCTAssertEqual(CountdownFormatter.remainingFraction(for: rule, now: mid) ?? -1, 0.5, accuracy: 0.001)
        XCTAssertEqual(CountdownFormatter.formatResetCountdown(isoString: "2026-12-14T08:15:00Z", now: mid), "1h 15m后重置")
        XCTAssertEqual(CountdownFormatter.formatTokenCount(48_200), "48.2K")
        XCTAssertEqual(CountdownFormatter.formatTokenCount(1_500_000), "1.50M")
        XCTAssertEqual(CountdownFormatter.formatElapsed(seconds: 192), "3m 12s")

        let diag = ControlClientError.commandFailed(
            exitCode: 2,
            stderr: "chancery: error: argument policy_command: invalid choice: 'override'"
        ).toDiagnostic(binaryPath: "/tmp/chancery", stateDir: "/tmp/root")
        XCTAssertEqual(diag.kind, .legacyUnsupportedWrite)
    }

    func testLiveCLIRoundTripWhenConfigured() async throws {
        guard let binary = ProcessInfo.processInfo.environment["CHANCERY_LIVE_SMOKE_BIN"],
              let stateDir = ProcessInfo.processInfo.environment["CHANCERY_LIVE_SMOKE_ROOT"] else {
            throw XCTSkip("Set CHANCERY_LIVE_SMOKE_BIN and CHANCERY_LIVE_SMOKE_ROOT to run live CLI round-trip")
        }
        let client = ChanceryControlClient(config: ControlClientConfiguration(binaryPath: binary, stateDir: stateDir))

        let before = try await client.fetchSnapshot()
        XCTAssertTrue(before.activeOverrides.isEmpty)

        let req = OverrideAddRequest(kind: .deny, provider: "agy", model: "claude-opus-5-5", duration: "2h")
        let preview = try await client.addOverride(req, apply: false)
        XCTAssertFalse(preview.applied)
        XCTAssertEqual(preview.overrideRule.status, "would_add")

        let applied = try await client.addOverride(req, apply: true)
        XCTAssertTrue(applied.applied)
        XCTAssertEqual(applied.overrideRule.status, "active")

        let during = try await client.fetchSnapshot()
        XCTAssertEqual(during.activeOverrides.count, 1)
        XCTAssertEqual(during.activeOverrides[0].id, applied.overrideRule.id)
        XCTAssertEqual(during.activeOverrides[0].scopeSummary, "agy / claude-opus-5-5")

        let revoked = try await client.revokeOverride(id: applied.overrideRule.id, apply: true)
        XCTAssertTrue(revoked.applied)
        XCTAssertEqual(revoked.overrideRule.status, "revoked")

        let after = try await client.fetchSnapshot()
        XCTAssertTrue(after.activeOverrides.isEmpty)

        // Verify cross-provider --model-origin + --note override round-trip against live CLI.
        let originReq = OverrideAddRequest(
            kind: .deny,
            provider: "*",
            modelOrigin: "deepseek",
            note: "live smoke origin ban",
            duration: "1h"
        )
        let originApplied = try await client.addOverride(originReq, apply: true)
        XCTAssertTrue(originApplied.applied)
        XCTAssertEqual(originApplied.overrideRule.modelOrigin, "deepseek")
        XCTAssertEqual(originApplied.overrideRule.note, "live smoke origin ban")
        _ = try await client.revokeOverride(id: originApplied.overrideRule.id, apply: true)

        let scoped = OverrideAddRequest(kind: .deny, provider: "agy", modelOrigin: "anthropic", duration: "2h")
        let scopedPreview = try await client.addOverride(scoped, apply: false)
        XCTAssertEqual(scopedPreview.overrideRule.provider, "agy")
        XCTAssertEqual(scopedPreview.overrideRule.modelOrigin, "anthropic")

        // Verify override history includes the revoked rules.
        let history = try await client.listOverrides(includeHistory: true)
        XCTAssertEqual(history.overrides.count, 2)
        XCTAssertEqual(history.overrides.first?.status, "revoked")

        // Verify live `policy budget` preview -> apply -> clear round-trip on DSH.
        var budgetReq = BudgetUpdateRequest(provider: "dsh", maxCostUsd24h: "6.50", timezone: "Asia/Shanghai")
        let budgetPreview = try await client.previewBudget(budgetReq)
        XCTAssertFalse(budgetPreview.applied)
        XCTAssertEqual(budgetPreview.changed, true)

        budgetReq.expectedRevision = try XCTUnwrap(budgetPreview.baseRevision)
        let budgetApplied = try await client.applyBudget(budgetReq)
        XCTAssertFalse(budgetApplied.revision.isEmpty)

        // Also verify real legacy-CLI fallback (`policy show` + `ps --json`) against the real
        // Python binary while a live DSH USD budget is active (dict-shaped `cost_budget.windows`).
        struct RealLegacyShimRunner: CLIProcessRunner {
            let real = FoundationProcessRunner()
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                if arguments.first == "control" {
                    return ProcessOutput(
                        exitCode: 2,
                        stdout: Data(),
                        stderr: Data("usage: chancery [-h] [--version] {serve,policy,quota,ps}\nchancery: error: argument command: invalid choice: 'control'\n".utf8)
                    )
                }
                return try await real.run(binary: binary, arguments: arguments)
            }
        }
        let legacyClient = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: binary, stateDir: stateDir),
            runner: RealLegacyShimRunner()
        )
        let legacyResult = try await legacyClient.fetchSnapshotWithMode()
        XCTAssertTrue(legacyResult.mode.isLegacy)
        XCTAssertEqual(legacyResult.snapshot.policy.revision, budgetApplied.revision)
        XCTAssertEqual(legacyResult.snapshot.recentUsage["dsh"]?.costBudget?.windows?.first?.limitUsd, "6.50")

        var clear = BudgetUpdateRequest(provider: "dsh", clear: true, expectedRevision: budgetReq.expectedRevision)
        do {
            _ = try await client.applyBudget(clear)
            XCTFail("Stale clear must be rejected")
        } catch ControlClientError.staleRevision { }
        let current = try await client.fetchSnapshot()
        XCTAssertEqual(current.policy.effectiveBudgets["dsh"]?.maxCostUsd24h, "6.50")
        let clearPreview = try await client.previewBudget(clear)
        clear.expectedRevision = try XCTUnwrap(clearPreview.baseRevision)
        let budgetCleared = try await client.applyBudget(clear)
        let cleared = try await client.fetchSnapshot()
        XCTAssertNil(cleared.policy.effectiveBudgets["dsh"])
        XCTAssertNotEqual(budgetCleared.revision, budgetApplied.revision)
    }

    func testDecodesReal040rc5QuotaSignalsTaskUsageAndOriginOverride() throws {
        let json = """
        {
          "contract_version": "control-plane/1",
          "state_root_id": "root-rc5",
          "as_of": "2026-12-14T12:48:20Z",
          "route_id": "agy-user-c287e0743d079a404ad28ef6",
          "health": { "status": "ok", "reason": null },
          "policy": {
            "revision": "revrc5",
            "source": "committed",
            "active_overrides": [
              {
                "id": "11112222333344445555666677778888",
                "status": "active",
                "kind": "deny",
                "provider": "*",
                "model_origin": "deepseek",
                "note": "line unstable",
                "created_at": "2026-12-14T12:00:00Z",
                "expires_at": "2026-12-14T14:00:00Z",
                "remaining_seconds": 3600
              }
            ]
          },
          "slots": { "active": 0, "uncertain": 0, "providers": {} },
          "tasks": [
            {
              "task_id": "t-live",
              "operation_id": "op-live",
              "provider": "codex",
              "state": "running",
              "attention": "in_flight",
              "elapsed_seconds": 79,
              "slot_state": "executing",
              "delegation": {
                "parent_task_id": null,
                "delegation_depth": 1,
                "same_family": false,
                "nested_delegation": "deny",
                "origin": "chancery_created",
                "state": "active",
                "deliver_to": "lead"
              }
            }
          ],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "task_usage": [
            {
              "provider": "codex",
              "model": "gpt-6.3-astra",
              "effort": "high",
              "sample_tasks": 24,
              "shared_subscription": true,
              "mean_tokens": 5824412.5,
              "p90_tokens": 9964415,
              "mean_operation_seconds_per_task": 786.7
            }
          ],
          "programs": {},
          "native_quota": {
            "kimi": {
              "freshness": "fresh",
              "quota_scope": "shared_modeb_cache",
              "advice": "unknown",
              "age_seconds": 6,
              "groups": [
                {
                  "group": "default",
                  "state": "ok",
                  "advice": "on_pace",
                  "complete": true,
                  "windows": [
                    {
                      "slot": "5h",
                      "duration_minutes": 300,
                      "reset_state": "rolling",
                      "resets_at": 1797255384,
                      "remaining_percent": 100.0
                    },
                    {
                      "slot": "7d",
                      "duration_minutes": 10080,
                      "reset_state": "scheduled",
                      "resets_at": 1797762984,
                      "remaining_percent": 81.73,
                      "elapsed_percent": 15.59,
                      "seconds_until_reset": 510485,
                      "pace_ratio": 1.1715,
                      "pace_state": "on_pace",
                      "will_exhaust_before_reset": false
                    }
                  ]
                }
              ]
            }
          },
          "quota_scope": "shared_modeb_cache"
        }
        """

        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.activeOverrides.first?.provider, "*")
        XCTAssertEqual(snap.activeOverrides.first?.modelOrigin, "deepseek")
        XCTAssertEqual(snap.activeOverrides.first?.note, "line unstable")
        XCTAssertEqual(snap.activeOverrides.first?.scopeSummary, "全部宿主 / origin=deepseek")

        XCTAssertEqual(snap.tasks.first?.delegation?.depth, 1)
        XCTAssertEqual(snap.tasks.first?.delegation?.origin, "chancery_created")
        XCTAssertEqual(snap.tasks.first?.delegation?.deliverTo, "lead")

        XCTAssertEqual(snap.taskUsage.count, 1)
        XCTAssertEqual(snap.taskUsage.first?.sampleTasks, 24)

        let kimiGroup = snap.nativeQuota["kimi"]?.groups.first
        XCTAssertEqual(kimiGroup?.advisory, "on_pace")
        XCTAssertEqual(kimiGroup?.windows.first?.isRollingWindow, true)
        XCTAssertEqual(kimiGroup?.constrainingWindow?.slot, "7d")
        XCTAssertEqual(kimiGroup?.constrainingWindow?.pacingRatio ?? 0, 1.1715, accuracy: 0.001)
        XCTAssertEqual(kimiGroup?.constrainingWindow?.paceState, "on_pace")
        XCTAssertEqual(kimiGroup?.constrainingWindow?.exhaustsBeforeReset, false)
    }

    func testRouteExtractionAndModelOriginOverrideCommandBuilder() throws {
        let serveArgs = [
            "serve",
            "--state-dir", "/tmp/root",
            "--caller-family", "agy",
            "--route-id", "agy-user-123",
            "--codex-binary", "/opt/codex",
            "--claude-binary", "/opt/claude",
            "--kimi-binary", "/opt/kimi",
            "--codex-home", "/tmp/.codex",
        ]
        let extracted = RouteDiscovery.extractControlArgs(from: serveArgs)
        XCTAssertEqual(extracted.routeId, "agy-user-123")
        XCTAssertEqual(extracted.stateDir, "/tmp/root")
        XCTAssertEqual(
            extracted.controlArgs,
            ["--route-id", "agy-user-123", "--codex-binary", "/opt/codex", "--kimi-binary", "/opt/kimi", "--codex-home", "/tmp/.codex"]
        )
        XCTAssertFalse(extracted.controlArgs.contains("--claude-binary"))
        XCTAssertFalse(extracted.controlArgs.contains("--caller-family"))

        let originReq = OverrideAddRequest(
            kind: .deny,
            provider: "*",
            modelOrigin: "deepseek",
            note: "unstable",
            duration: "2h"
        )
        XCTAssertEqual(
            try CommandBuilder.overrideAdd(stateDir: "/tmp/root", request: originReq, apply: true),
            ["policy", "override", "add", "deny", "--state-dir", "/tmp/root", "--duration", "2h", "--json", "--model-origin", "deepseek", "--note", "unstable", "--apply"]
        )
    }

    func testLiveReadOnlyStateRootWhenConfigured() async throws {
        guard let binary = ProcessInfo.processInfo.environment["CHANCERY_LIVE_READONLY_BIN"],
              let stateDir = ProcessInfo.processInfo.environment["CHANCERY_LIVE_READONLY_ROOT"] else {
            throw XCTSkip("Set CHANCERY_LIVE_READONLY_BIN and CHANCERY_LIVE_READONLY_ROOT to run read-only live root check")
        }
        let profile = RouteDiscovery.discoverRouteProfile(stateDir: stateDir)
        XCTAssertNotNil(profile, "Expected auto-discovered MCP route profile for live state root")
        let client = ChanceryControlClient(config: ControlClientConfiguration(
            binaryPath: binary,
            stateDir: stateDir,
            routeArgs: profile?.controlArgs ?? [],
            extraPath: profile?.extraPath
        ))
        let result = try await client.fetchSnapshotWithMode(refreshProviders: [])
        XCTAssertFalse(result.mode.isLegacy, "Live managed CLI must support full control plane")
        XCTAssertEqual(result.snapshot.quotaScope, "shared_modeb_cache")
        XCTAssertFalse(result.snapshot.policy.revision.isEmpty)
        XCTAssertEqual(result.snapshot.programs["codex"]?.status, "ok")
        XCTAssertFalse(result.snapshot.nativeQuota.isEmpty)
        for provider in ["codex", "kimi", "agy"] {
            let quota = result.snapshot.nativeQuota[provider]
            XCTAssertNotNil(quota, "Expected native_quota entry for \(provider)")
            XCTAssertNotEqual(quota?.reason, "policy_restricted", "Route binding must not be policy_restricted for \(provider)")
            XCTAssertFalse(quota?.groups.isEmpty ?? true, "Expected quota groups for \(provider)")
        }
    }
}

extension ControlCoreTests {
    func testPOSIXEscaping() async throws {
        let safe = "AZaz09_./:@%+=,-"
        let unsafe = ["", "a'b", "$(echo nope)", "a;b", "a|b", "#", "&", "*", "?", ">", "<", "~",
                      "\u{60}echo nope\u{60}", "a b", "\t", "\n", "$HOME", "\\", "\"", "中文", "!", "(x)", "[x]"]
        XCTAssertEqual(CommandBuilder.displayCommand(binary: "x'y", arguments: [safe, ""]),
                       "'x'\\''y' " + safe + " ''")
        for value in unsafe {
            XCTAssertTrue(CommandBuilder.displayCommand(binary: value, arguments: []).hasPrefix("'"))
        }
        let cmd = CommandBuilder.displayCommand(binary: "/usr/bin/printf", arguments: ["%s\\0", safe] + unsafe)
        let result = try await FoundationProcessRunner().run(binary: "/bin/sh", arguments: ["-c", cmd])
        XCTAssertEqual(result.exitCode, 0)
        XCTAssertEqual(String(decoding: result.stdout, as: UTF8.self), ([safe] + unsafe + [""]).joined(separator: "\0"))
    }

    func testScopedDenyAndExpectedRevision() throws {
        for provider in ["", "*", "  "] {
            let invalid = OverrideAddRequest(kind: .deny, provider: provider, modelOrigin: " ", duration: "1h")
            XCTAssertThrowsError(try CommandBuilder.overrideAdd(stateDir: "r", request: invalid, apply: false))
        }
        let deny = OverrideAddRequest(kind: .deny, provider: "agy", modelOrigin: "anthropic", duration: "1h")
        let flags = try CommandBuilder.overrideAdd(stateDir: "r", request: deny, apply: true)
        XCTAssertEqual(flags[4], "agy")
        XCTAssertEqual(flags.suffix(3), ["--model-origin", "anthropic", "--apply"])
        for clear in [true, false] {
            let request = BudgetUpdateRequest(provider: "dsh", clear: clear, expectedRevision: "rev")
            XCTAssertFalse(CommandBuilder.budgetUpdate(stateDir: "r", request: request, apply: false).contains("--expected-revision"))
            XCTAssertEqual(CommandBuilder.budgetUpdate(stateDir: "r", request: request, apply: true).suffix(3),
                           ["--expected-revision", "rev", "--apply"])
        }
    }

    func testRegistrationScopeAndStateAreBothMandatory() throws {
        let fm = FileManager.default
        let home = fm.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try fm.createDirectory(at: home.appendingPathComponent("root"), withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: home) }
        try fm.createSymbolicLink(atPath: home.appendingPathComponent("alias").path,
                                  withDestinationPath: home.appendingPathComponent("root").path)
        func discover(scope: String = "user", disabled: Bool = false, command: String = "chancery",
                      verb: String = "serve", state: [String] = ["--state-dir", "~/alias"]) throws -> ControlRouteProfile? {
            let rows = [["client": "agy", "scope": scope, "location": "~/user.json", "state_dir": "~/root"]]
            try JSONEncoder().encode(rows).write(to: home.appendingPathComponent("registrations.json"))
            let flags = ["--route-id=route", "--claude-binary", "ignored", "--kimi-permission-mode", "default",
                         "--codex-allow-permission=a", "--dsh-permission-policy=reject", "--codex-allow-permission", "b"]
            let args = [verb] + state + flags
            let entry: [String: Any] = ["command": command, "disabled": disabled, "args": args, "env": ["PATH": "/extra"]]
            let data = try JSONSerialization.data(withJSONObject: ["mcpServers": ["agent_chancery": entry]])
            try data.write(to: home.appendingPathComponent("user.json"))
            return RouteDiscovery.discoverRouteProfile(stateDir: home.appendingPathComponent("root").path,
                                                       homeDirectory: home, installDir: home)
        }
        XCTAssertNil(try discover(scope: "project"))
        XCTAssertNil(try discover(scope: "workspace"))
        XCTAssertNil(try discover(disabled: true))
        XCTAssertNil(try discover(verb: "control"))
        XCTAssertNil(try discover(command: " "))
        XCTAssertNil(try discover(state: []))
        XCTAssertNil(try discover(state: ["--state-dir=~/another"]))
        XCTAssertNil(try discover(state: ["--state-dir=~/another", "--state-dir=~/root"]))
        let profile = try XCTUnwrap(discover())
        XCTAssertEqual(profile.extraPath, "/extra")
        XCTAssertEqual(profile.controlArgs, ["--route-id", "route", "--kimi-permission-mode", "default",
                                             "--codex-allow-permission", "a", "--dsh-permission-policy", "reject",
                                             "--codex-allow-permission", "b"])
        let path = FoundationProcessRunner.mergedPath(existing: "/first:/usr/bin", extra: "/extra:.:/usr/bin")
        XCTAssertTrue(path.hasPrefix("/first:/usr/bin:"))
        XCTAssertTrue(path.hasSuffix("/sbin:/extra"))
    }

    func testCodexUserTOMLAndDisabledRegistration() throws {
        let fm = FileManager.default
        let home = fm.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try fm.createDirectory(at: home.appendingPathComponent(".codex"), withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: home) }
        let config = home.appendingPathComponent(".codex/config.toml")
        let source = #"""
        [mcp_servers.other]
        command = "ignored"
        args = ["serve", "--route-id=other"]
        [mcp_servers."agent_chancery"] # registered
        enabled = true
        command = '/opt/bin/chancery'
        args = [
            'serve', "--state-dir=~/root", # don't swallow subsequent flags
            "--route-id", 'route#1', "--codex-home", "a, \"quoted\" #folder",
            "--codex-allow-permission", 'read-only/never',
        ]
        [mcp_servers.agent_chancery.env]
        PATH = '/extra:#bin' # trailing comment
        [unrelated]
        enabled = false
        """#
        func discover(_ text: String) throws -> ControlRouteProfile? {
            try Data(text.utf8).write(to: config)
            return RouteDiscovery.discoverRouteProfile(stateDir: "~/root", homeDirectory: home)
        }
        let profile = try XCTUnwrap(discover(source))
        XCTAssertEqual(profile.routeId, "route#1")
        XCTAssertEqual(profile.extraPath, "/extra:#bin")
        XCTAssertEqual(profile.controlArgs, ["--route-id", "route#1", "--codex-home", "a, \"quoted\" #folder",
                                            "--codex-allow-permission", "read-only/never"])
        for (before, after) in [("enabled = true", "enabled = false"), ("--state-dir=~/root", "unused"),
                                ("'serve'", "'other'"), ("'/opt/bin/chancery'", "''")] {
            XCTAssertNil(try discover(source.replacingOccurrences(of: before, with: after)))
        }
    }

    func testRunnerTimeoutCancellationAndLargePipes() async throws {
        let runner = FoundationProcessRunner()
        do {
            _ = try await runner.run(binary: "/bin/sleep", arguments: ["10"], timeoutSeconds: 0.05)
            XCTFail("Expected timeout")
        } catch ControlClientError.timedOut(let seconds) { XCTAssertEqual(seconds, 0.05) }
        let task = Task { try await runner.run(binary: "/bin/sleep", arguments: ["10"]) }
        try await Task.sleep(for: .milliseconds(50))
        task.cancel()
        do {
            _ = try await task.value
            XCTFail("Expected cancellation")
        } catch ControlClientError.cancelled { }
        let output = try await runner.run(binary: "/bin/sh", arguments: ["-c",
            "head -c 250000 /dev/zero; head -c 180000 /dev/zero >&2"], timeoutSeconds: 5)
        XCTAssertEqual(output.stdout.count, 250000)
        XCTAssertEqual(output.stderr.count, 180000)
    }
}

private func fixture(_ text: String, exit: Int32 = 0) -> ProcessOutput {
    ProcessOutput(exitCode: exit, stdout: Data(text.utf8), stderr: Data())
}

private func snapshotFixture(_ revision: String, errors: String = "{}") -> ProcessOutput {
    fixture("""
    {"state_root_id":"fixture","as_of":"2026-01-01T00:00:00Z",
     "policy":{"revision":"\(revision)","source":"policy_file"},
     "slots":{"active":0,"uncertain":0,"providers":{}},"refresh_errors":\(errors)}
    """)
}

/// Hold the first response until the test has delivered a newer snapshot, changed context or edited a form.
private actor DelayedRunner: CLIProcessRunner {
    private var first: CheckedContinuation<ProcessOutput, Error>?
    private(set) var calls: [[String]] = []
    let next: ProcessOutput

    init(next: ProcessOutput = snapshotFixture("new")) { self.next = next }

    func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
        calls.append(arguments)
        if calls.count == 1 {
            return try await withCheckedThrowingContinuation { first = $0 }
        }
        return next
    }

    func waitUntilStarted() async throws {
        for _ in 0..<2000 {
            if first != nil { return }
            try await Task.sleep(for: .milliseconds(1))
        }
        throw ControlClientError.timedOut(2)
    }

    func finish(_ response: Result<ProcessOutput, Error>) {
        first?.resume(with: response)
        first = nil
    }
}

private actor LegacyRunner: CLIProcessRunner {
    private(set) var probes: [[String]] = []
    func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
        switch arguments.first {
        case "control":
            return ProcessOutput(exitCode: 2, stdout: Data(), stderr: Data("invalid choice: 'control'".utf8))
        case "--version": return fixture("chancery 0.4.0-rc4")
        case "policy": return fixture(#"{"revision":"rev","source":"policy_file"}"#)
        case "ps": return fixture(#"{"slots":{"active":0,"uncertain":0,"providers":{}},"tasks":[]}"#)
        case "quota":
            probes.append(arguments)
            let provider = arguments[arguments.firstIndex(of: "--provider")! + 1]
            if provider == "agy" { throw ControlClientError.timedOut(60) }
            return fixture("""
            {"quotas":{"\(provider)":{"freshness":"fresh","groups":[]}}}
            """)
        default: throw ControlClientError.cancelled
        }
    }
}

private actor PolicyRunner: CLIProcessRunner {
    private(set) var calls: [[String]] = []
    var fail = false
    func failNext() { fail = true }
    func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
        calls.append(arguments)
        if fail { fail = false; throw ControlClientError.cancelled }
        if arguments.first == "control" { return snapshotFixture("published") }
        if arguments.contains("budget") {
            return arguments.contains("--apply") ? fixture(#"{"revision":"published"}"#)
                : fixture(#"{"operation":"preview","applied":false,"base_revision":"base"}"#)
        }
        return fixture("""
        {"revision":"base","operation":"preview","applied":false,
         "override":{"id":"id","kind":"deny","provider":"agy","status":"would_add",
         "created_at":"2026-01-01T00:00:00Z","expires_at":"2026-01-01T01:00:00Z","remaining_seconds":3600}}
        """)
    }
}

extension ControlCoreTests {
    @MainActor private func dashboard(_ runner: any CLIProcessRunner, demo: Bool = false) -> DashboardStore {
        DashboardStore(configuration: .init(binaryPath: "/tmp/fake", stateDir: "/tmp/fixture"),
                       explicitDemoMode: demo, defaults: nil, runner: runner, startAutomatically: false)
    }

    func testCostWindowsKeepUnpricedSemanticsForBothWireShapes() throws {
        for entry in [("unknown", 0), ("low_remaining", 3)] {
            let body = """
            {"period":"24h","state":"\(entry.0)","accounted_usd":"1.23","remaining_upper_bound_usd":"2.77",
             "priced_records":4,"unpriced_or_unsettled":\(entry.1)}
            """
            for payload in ["[\(body)]", "{\"24h\":\(body)}"] {
                let data = Data("{\"windows\":\(payload)}".utf8)
                let decoded = try JSONDecoder().decode(CostBudgetStatus.self, from: data)
                let window = try XCTUnwrap(decoded.windows?.first)
                XCTAssertEqual(window.state, entry.0)
                XCTAssertEqual(window.accountedUsd, "1.23")
                XCTAssertEqual(window.remainingUpperBoundUsd, "2.77")
                XCTAssertEqual(window.pricedRecords, 4)
                XCTAssertEqual(window.unpricedOrUnsettled, entry.1)
                XCTAssertNil(window.remainingUsd)
                XCTAssertNotNil(window.pricingWarning)
            }
        }
    }

    func testBudgetFormPrefillValidationAndBlankFields() {
        let request = BudgetUpdateRequest(provider: "kimi", maxRuns5h: 2, maxRuns24h: 7, maxTokens5h: 100,
                                          maxTokens24h: 900, maxCostUsd7d: "5.50", timezone: "UTC", note: "A")
        var form = BudgetForm(provider: "kimi", existing: BudgetConfig(merging: request))
        XCTAssertEqual(form.request(clear: false), request)
        for bad in ["-1", "0", "1.5", "abc", "1e3", "999999999999999999999"] {
            form.maxRuns5h = bad
            XCTAssertNotNil(form.error)
        }
        form.maxRuns5h = " "
        XCTAssertNil(form.request(clear: false).maxRuns5h)
        for bad in ["1e2", "0.00", "2x", "1,2", "-9.1", "2.3.4"] {
            form.maxCost24h = bad
            XCTAssertNotNil(form.error)
        }
        form.maxCost24h = "0.01"
        XCTAssertNil(form.error)
        XCTAssertNil(BudgetForm(provider: "codex").request(clear: false).maxRuns24h)
    }

    @MainActor func testLegacyExpansionRouteRetentionAndBudgetGuard() async {
        let runner = LegacyRunner()
        let store = dashboard(runner)
        let args = ["--route-id", "auto", "--kimi-binary", "/opt/kimi", "--dsh-permission-policy", "reject"]
        store.detectedRouteProfile = .init(routeId: "auto", sourceClient: "agy", sourceLocation: "file",
                                           controlArgs: ["--grok-binary", "/opt/grok"] + args + ["--grok-home", "/tmp/grok home"],
                                           extraPath: "/extra")
        await store.refreshSnapshot(refreshQuota: true)
        let probes = await runner.probes
        XCTAssertEqual(probes.map { $0[5] }, ["codex", "kimi", "agy"])
        for probe in probes {
            XCTAssertEqual(Array(probe.dropFirst(6)), args)
        }
        XCTAssertTrue(store.statusNotice?.contains("部分失败") == true)
        let times = store.legacyProbeDates
        XCTAssertEqual(times.count, 2)
        await store.refreshSnapshot()
        XCTAssertEqual(store.legacyProbeDates, times)
        XCTAssertEqual(store.snapshot?.nativeQuota.count, 2)
        XCTAssertTrue(store.connectionState.isLegacyMode)
        store.openBudgetSheet()
        XCTAssertNil(store.activeSheet)
        await store.applyConnectionSettings(binaryPath: store.binaryPath, stateDir: store.stateDir,
                                            manualRouteId: "auto", demoMode: store.demoMode)
        XCTAssertEqual(store.client.config.extraPath, "/extra")
        await store.applyConnectionSettings(binaryPath: store.binaryPath, stateDir: store.stateDir,
                                            manualRouteId: " custom ", demoMode: store.demoMode)
        XCTAssertEqual(store.effectiveRouteArgs, ["--route-id", "custom"])
        XCTAssertNil(store.client.config.extraPath)
        XCTAssertTrue(store.legacyProbeDates.isEmpty)
    }

    @MainActor func testPollCannotOverwriteNewerQuotaOrDiagnostic() async throws {
        for first in [Result<ProcessOutput, Error>.success(snapshotFixture("old")), .failure(ControlClientError.cancelled)] {
            let runner = DelayedRunner(next: snapshotFixture("new", errors: #"{"kimi":{"code":"error","message":"timeout"}}"#))
            let store = dashboard(runner)
            let poll = Task { await store.refreshSnapshot() }
            try await runner.waitUntilStarted()
            XCTAssertTrue(store.isLoading)
            await store.refreshSnapshot()
            await store.refreshQuota(providers: ["kimi"])
            XCTAssertTrue(store.isLoading)
            XCTAssertFalse(store.isRefreshingQuota)
            XCTAssertTrue(store.statusNotice?.contains("全部失败") == true)
            await runner.finish(first)
            await poll.value
            XCTAssertEqual(store.snapshot?.policy.revision, "new")
            XCTAssertNil(store.activeDiagnostic)
            XCTAssertFalse(store.isLoading)
            XCTAssertTrue(store.connectionState.isLiveConnected)
            let calls = await runner.calls
            XCTAssertEqual(calls.count, 2)
        }
    }

    @MainActor func testChangingSourceDiscardsQuotaAndInspector() async throws {
        let runner = DelayedRunner()
        let store = dashboard(runner)
        let quota = Task { await store.refreshQuota(providers: ["agy"]) }
        try await runner.waitUntilStarted()
        XCTAssertTrue(store.isRefreshingQuota)
        store.inspect(.task("task", isDemo: false))
        store.switchToDemoMode()
        XCTAssertNil(store.inspectorSelection)
        XCTAssertFalse(store.isRefreshingQuota)
        await runner.finish(.failure(ControlClientError.timedOut(60)))
        await quota.value
        XCTAssertNil(store.activeDiagnostic)
        XCTAssertEqual(store.connectionState, .demo)
        store.inspect(.task("other", isDemo: true))
        await store.applyConnectionSettings(binaryPath: store.binaryPath, stateDir: "/tmp/another-fixture",
                                            manualRouteId: store.manualRouteId, demoMode: store.demoMode)
        XCTAssertNil(store.inspectorSelection)
        let epoch = store.contextEpoch
        await store.applyConnectionSettings(binaryPath: "/tmp/changed", stateDir: store.stateDir,
                                            manualRouteId: store.manualRouteId, demoMode: store.demoMode)
        XCTAssertGreaterThan(store.contextEpoch, epoch)
        store.inspect(.task("demo", isDemo: true))
        store.switchToLiveMode()
        XCTAssertNil(store.inspectorSelection)
        XCTAssertFalse(store.snapshotIsDemo)
    }

    @MainActor func testEditWhilePreviewIsInFlight() async throws {
        let runner = DelayedRunner()
        let store = dashboard(runner)
        let task = Task { await store.previewBudget(.init(provider: "dsh", clear: true)) }
        try await runner.waitUntilStarted()
        store.clearPendingBudget()
        await runner.finish(.success(fixture(#"{"operation":"preview","applied":false,"base_revision":"old"}"#)))
        await task.value
        XCTAssertNil(store.pendingBudgetPreview)
        XCTAssertNil(store.pendingBudgetRequest)
    }

    @MainActor func testFailedPreviewsAndMismatchesNeverPublish() async throws {
        let runner = PolicyRunner()
        let store = dashboard(runner)
        let deny = OverrideAddRequest(kind: .deny, provider: "agy", duration: "1h")
        let clear = BudgetUpdateRequest(provider: "dsh", clear: true)
        await store.previewAddOverride(deny)
        XCTAssertNotNil(store.pendingOverridePreview)
        await runner.failNext()
        await store.previewAddOverride(deny)
        XCTAssertNil(store.pendingOverridePreview)
        XCTAssertNil(store.pendingOverrideRequest)
        await store.previewAddOverride(deny)
        await store.applyPendingOverride(current: .init(kind: .deny, provider: "kimi", duration: "1h"))
        XCTAssertNotNil(store.previewError)
        await store.previewBudget(clear)
        XCTAssertNotNil(store.pendingBudgetPreview)
        await runner.failNext()
        await store.previewBudget(clear)
        XCTAssertNil(store.pendingBudgetPreview)
        XCTAssertNil(store.pendingBudgetRequest)
        await store.previewBudget(clear)
        await store.applyPendingBudget(current: .init(provider: "dsh", maxRuns5h: 2))
        XCTAssertNotNil(store.previewError)
        let calls = await runner.calls
        XCTAssertFalse(calls.contains(where: { $0.contains("--apply") }))
        await store.previewBudget(clear)
        let epoch = store.contextEpoch
        await store.applyPendingBudget(current: clear)
        XCTAssertGreaterThan(store.contextEpoch, epoch)
        let writes = await runner.calls.filter { $0.contains("--apply") }
        XCTAssertEqual(writes.count, 1)
        XCTAssertEqual(writes.first?.suffix(3), ["--expected-revision", "base", "--apply"])
    }
}

extension ControlCoreTests {
    @MainActor func testDemoEditsSurviveRefreshAndRevocationNeedsConfirmation() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let deny = OverrideAddRequest(kind: .deny, provider: "agy", modelOrigin: "anthropic", duration: "40s")
        await store.previewAddOverride(deny)
        await store.applyPendingOverride(current: deny)
        let rule = try XCTUnwrap(store.snapshot?.activeOverrides.first)
        XCTAssertEqual(rule.modelOrigin, "anthropic")
        XCTAssertEqual(rule.provider, "agy")
        XCTAssertEqual(rule.remainingSeconds, 40)
        let budget = BudgetUpdateRequest(provider: "dsh", maxRuns24h: 12, maxCostCny24h: "25.00")
        await store.previewBudget(budget)
        await store.applyPendingBudget(current: budget)
        await store.refreshSnapshot(refreshQuota: true)
        XCTAssertNotNil(store.activeRule(rule.id))
        XCTAssertEqual(store.snapshot?.policy.effectiveBudgets["dsh"]?.maxRuns24h, 12)
        XCTAssertEqual(store.snapshot?.policy.effectiveBudgets["dsh"]?.maxCostCnyMonth, "100.00")
        XCTAssertEqual(store.snapshot?.recentUsage["dsh"]?.costBudget?.windows?.first?.limitAmount, "25.00")
        store.requestRevoke(id: rule.id)
        XCTAssertNotNil(store.activeRule(rule.id))
        XCTAssertEqual(store.inspectorSelection, .rule(rule.id, isDemo: true))
        let confirmation = try XCTUnwrap(store.confirmation)
        await store.confirm(confirmation)
        XCTAssertNil(store.activeRule(rule.id))
        XCTAssertNil(store.inspectorSelection)
        XCTAssertFalse(store.isInspectorPresented)
        await store.confirm(confirmation)
        await store.refreshQuota(providers: ["codex"])
        await store.loadOverrideHistory()
        XCTAssertEqual(store.overrideHistory.filter { $0.id == rule.id }.count, 1)
        let clear = BudgetUpdateRequest(provider: "dsh", clear: true)
        await store.previewBudget(clear)
        await store.applyPendingBudget(current: clear)
        await store.refreshSnapshot(refreshQuota: true)
        XCTAssertNil(store.snapshot?.policy.effectiveBudgets["dsh"])
        XCTAssertNil(store.snapshot?.recentUsage["dsh"]?.costBudget)
        XCTAssertEqual(store.snapshot?.recentUsage["dsh"]?.runs24h, 5)
        XCTAssertNil(store.activeRule(rule.id))
    }

    @MainActor func testRevokeFailureKeepsInspectorAndSuppressesDoubleSubmit() async throws {
        let runner = DelayedRunner()
        let store = dashboard(runner)
        store.snapshot = SampleSnapshot.make(now: Date())
        let rule = try XCTUnwrap(store.snapshot?.activeOverrides.first)
        store.requestRevoke(id: rule.id)
        let confirmation = try XCTUnwrap(store.confirmation)
        let request = Task { await store.confirm(confirmation) }
        try await runner.waitUntilStarted()
        await store.confirm(confirmation)
        let writes = await runner.calls
        XCTAssertEqual(writes.count, 1)
        XCTAssertTrue(writes[0].contains("--apply"))
        await runner.finish(.failure(ControlClientError.cancelled))
        await request.value
        XCTAssertTrue(store.isInspectorPresented)
        XCTAssertNotNil(store.activeDiagnostic)
        XCTAssertNotNil(store.activeRule(rule.id))
        store.now = store.now.addingTimeInterval(86400)
        XCTAssertNil(store.activeRule(rule.id))
        XCTAssertNil(store.activeSheet)
        store.requestRevoke(id: rule.id)
        XCTAssertNil(store.confirmation)
    }

    @MainActor func testPaletteFocusAndAttentionLabels() {
        let input = CommandPaletteView.SelectionInput(query: "撤销", ids: ["revoke-b", "revoke-a"])
        XCTAssertEqual(input.selection(retaining: "revoke-a", queryChanged: false), "revoke-a")
        XCTAssertNil(input.selection(retaining: "revoke-c", queryChanged: false))
        XCTAssertEqual(input.selection(retaining: "new", queryChanged: true), "revoke-b")
        for (state, label) in [("waiting_for_user", "等待用户回应"), ("send_unconfirmed", "发送未确认"),
                               ("observation_unknown", "观测状态未知")] {
            XCTAssertEqual(ChanceryTheme.taskAttentionLabel(state), label)
            XCTAssertNotEqual(ChanceryTheme.stateColor(state), .secondary)
        }
        for (duration, seconds) in [("10s", 10), ("2m", 120), ("3h", 10800), ("1d", 86400)] {
            XCTAssertEqual(DashboardStore.estimateDemoDuration(duration), seconds)
        }
        for (slot, suffix) in [("primary", "主窗"), ("secondary", "次窗")] {
            XCTAssertEqual(QuotaWindow(slot: slot, durationMinutes: 10080).friendlySlotLabel, "7d \(suffix)")
            XCTAssertEqual(QuotaWindow(slot: slot, durationMinutes: 300).friendlySlotLabel, "5h \(suffix)")
        }
    }
}

extension ControlCoreTests {
    func testTimeoutReapsChildIgnoringTermination() async throws {
        let pidFile = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: pidFile) }
        do {
            _ = try await FoundationProcessRunner().run(binary: "/bin/sh", arguments: [
                "-c", "trap '' TERM; echo $$ > \"$1\"; exec /bin/sleep 6", "test", pidFile.path
            ], timeoutSeconds: 0.3)
            XCTFail("Expected timeout")
        } catch ControlClientError.timedOut { }
        let text = try String(contentsOf: pidFile, encoding: .utf8)
        let pid = try XCTUnwrap(Int32(text.trimmingCharacters(in: .whitespacesAndNewlines)))
        for _ in 0..<50 {
            if kill(pid, 0) == -1 && errno == ESRCH { return }
            try await Task.sleep(for: .milliseconds(25))
        }
        XCTFail("CLI still running after cancellation grace period")
    }

    func testTimeoutAllowsChildToCleanUpOnSIGTERM() async throws {
        let marker = FileManager.default.temporaryDirectory.appendingPathComponent("ch-term-\(UUID().uuidString)")
        try Data("active".utf8).write(to: marker)
        defer { try? FileManager.default.removeItem(at: marker) }
        do {
            _ = try await FoundationProcessRunner().run(binary: "/bin/sh", arguments: [
                "-c", "trap 'rm -f \"$1\"; exit 143' TERM; /bin/sleep 10 & wait $!", "test", marker.path
            ], timeoutSeconds: 0.5)
            XCTFail("Expected timeout")
        } catch ControlClientError.timedOut { }
        for _ in 0..<40 {
            if !FileManager.default.fileExists(atPath: marker.path) { return }
            try await Task.sleep(for: .milliseconds(25))
        }
        XCTFail("Child did not get a chance to remove marker on SIGTERM")
    }

    @MainActor func testSuccessfulWriteInvalidatesOlderPoll() async throws {
        let delayed = DelayedRunner()
        struct Multiplex: CLIProcessRunner {
            let delayed: DelayedRunner
            let policy = PolicyRunner()
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                if arguments.first == "control" {
                    return try await delayed.run(binary: binary, arguments: arguments)
                }
                return try await policy.run(binary: binary, arguments: arguments)
            }
        }
        let store = dashboard(Multiplex(delayed: delayed))
        let poll = Task { await store.refreshSnapshot() }
        try await delayed.waitUntilStarted()
        let request = BudgetUpdateRequest(provider: "codex", maxRuns24h: 3)
        await store.previewBudget(request)
        await store.applyPendingBudget(current: request)
        XCTAssertEqual(store.snapshot?.policy.revision, "new")
        let notice = store.statusNotice
        await delayed.finish(.success(snapshotFixture("stale")))
        await poll.value
        XCTAssertEqual(store.snapshot?.policy.revision, "new")
        XCTAssertEqual(store.statusNotice, notice)
        XCTAssertFalse(store.isLoading)
    }
}

extension ControlCoreTests {
    @MainActor func testDelegationFilterAndObservationConfirmation() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let nodes = try XCTUnwrap(store.snapshot?.delegations)
        let grok = DelegationNode(delegationId: "del-x", provider: "grok", depth: 1, deliverTo: "lead", state: "historical")
        for query in ["grok", "Grok Build"] {
            let results = TasksAndDelegationsTabView.filterHistory([grok], searchText: query, stateFilter: .all, providerFilter: "all")
            XCTAssertEqual(results.map(\.delegationId), ["del-x"])
        }
        let matches = TasksAndDelegationsTabView.filterHistory(nodes, searchText: "  AGY-CONV-02\n",
                                                               stateFilter: .attention, providerFilter: "agy")
        XCTAssertEqual(matches.map(\.delegationId), ["del-sub-2"])
        XCTAssertTrue(TasksAndDelegationsTabView.filterHistory(nodes, searchText: "agy", stateFilter: .active,
                                                              providerFilter: "all").isEmpty)
        let item = try XCTUnwrap(store.snapshot?.observationsPending?.items.first)
        store.requestObservation(item, confirm: false)
        let action = try XCTUnwrap(store.confirmation)
        XCTAssertEqual(store.snapshot?.pendingObservationsCount, 1)
        store.switchToDemoMode()
        await store.confirm(action)
        XCTAssertEqual(store.snapshot?.pendingObservationsCount, 1)
        store.requestObservation(item, confirm: true)
        await store.confirm(try XCTUnwrap(store.confirmation))
        await store.refreshSnapshot(refreshQuota: true)
        XCTAssertEqual(store.snapshot?.pendingObservationsCount, 0)
    }
}

private final class InMemoryDefaults: UserDefaults {
    private(set) var values: [String: Any] = [:]

    override func object(forKey key: String) -> Any? { values[key] }
    override func set(_ value: Any?, forKey key: String) { values[key] = value }
    override func set(_ value: Bool, forKey key: String) { values[key] = value }
}

private actor RuleRunner: CLIProcessRunner {
    private var active = false

    func removeExternally() { active = false }

    func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
        let apply = arguments.contains("--apply")
        if apply { active = arguments.contains("add") }
        let status = active ? "active" : (apply ? "revoked" : "would_add")
        let rule = """
        {"id":"test-rule","kind":"deny","provider":"agy","status":"\(status)",
         "created_at":"2026-01-01T00:00:00Z","expires_at":"2099-01-01T01:00:00Z","remaining_seconds":3600}
        """
        if arguments.first == "control" {
            return fixture("""
            {"state_root_id":"fixture","as_of":"2026-01-01T00:00:00Z",
             "policy":{"revision":"rev","source":"policy_file","active_overrides":[\(active ? rule : "")]},
             "slots":{"active":0,"uncertain":0,"providers":{}}}
            """)
        }
        return fixture("""
        {"revision":"rev","operation":"override","applied":\(apply),"override":\(rule)}
        """)
    }
}

extension ControlCoreTests {
    func testDurationSyntaxLimitAndCLIArguments() throws {
        for (input, normalized) in [("30s", "30s"), ("2h", "2h"), ("30d", "30d"), (" 30M\n", "30m"),
                                    ("720H", "720h"), ("2592000s", "2592000s"), ("43200m", "43200m")] {
            XCTAssertEqual(try CommandBuilder.validateDuration(input), normalized)
            let request = OverrideAddRequest(kind: .deny, provider: "agy", duration: input)
            let args = try CommandBuilder.overrideAdd(stateDir: "/fixture", request: request, apply: true)
            let index = try XCTUnwrap(args.firstIndex(of: "--duration"))
            XCTAssertEqual(args[index + 1], normalized)
        }
        let invalid = "有效时长格式不正确，请输入正整数加单位，例如 30m、2h、1d"
        let tooLong = "临时规则最长支持 30 天（30d），长期策略请直接修改 policy.toml"
        for (inputs, message) in [
            (["0s"], "有效时长必须大于 0"), (["-2h"], "有效时长不能为负数"),
            (["", " "], "请填写有效时长，例如 30m"),
            (["两小时", "02h", "1.5d", "2 h", "1w", "１２h"], invalid),
            (["1234567890123s", "31d", "99999d", "800h", "43201m", "2592001s", "999999999999d"], tooLong)
        ] {
            for input in inputs {
                let request = OverrideAddRequest(kind: .deny, provider: "agy", duration: input)
                XCTAssertThrowsError(try CommandBuilder.validateDuration(input)) {
                    XCTAssertEqual($0.localizedDescription, message, input)
                }
                XCTAssertThrowsError(try CommandBuilder.validateScope(request))
                XCTAssertThrowsError(try CommandBuilder.overrideAdd(stateDir: "/fixture", request: request, apply: false))
            }
        }
    }

    @MainActor func testBadDurationNeverReachesPreviewRunner() async {
        for demo in [false, true] {
            let runner = PolicyRunner()
            let store = dashboard(runner, demo: demo)
            await store.previewAddOverride(.init(kind: .deny, provider: "agy", duration: "31d"))
            XCTAssertNil(store.pendingOverridePreview)
            XCTAssertTrue(store.previewError?.contains("30 天") == true)
            let calls = await runner.calls
            XCTAssertTrue(calls.isEmpty)
            await store.previewAddOverride(.init(kind: .deny, provider: "agy", duration: " 2H "))
            XCTAssertNotNil(store.pendingOverridePreview)
            if demo { XCTAssertEqual(store.pendingOverridePreview?.overrideRule.remainingSeconds, 7200) }
        }
    }

    func testShortLocalTimeAndRollingReset() throws {
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = try XCTUnwrap(TimeZone(secondsFromGMT: 0))
        let now = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-12-31T23:00:00Z"))
        for (iso, label) in [("2026-12-31T23:30:00Z", "今天 23:30"), ("2026-11-15T03:20:00Z", "11/15 03:20"),
                             ("2027-01-01T00:05:00Z", "2027-01-01 00:05"), ("2025-02-02T09:00:00Z", "2025-02-02 09:00")] {
            XCTAssertEqual(CountdownFormatter.formatShortLocalTime(iso, now: now, calendar: calendar), label)
        }
        let expired = "2026-12-31T20:00:00Z"
        let missing = QuotaWindow(slot: "5h", remainingPercent: nil, resetsAt: expired, rolling: true)
        let known = QuotaWindow(slot: "5h", remainingPercent: 60, resetsAt: expired, rolling: true)
        XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: missing, now: now), "滚动窗待探测")
        XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: known, now: now), "即将重置")
        XCTAssertEqual(ChanceryTheme.quotaGroupStateLabel("unknown"), "待更新")
        XCTAssertEqual(ChanceryTheme.freshnessLabel("stale"), "较旧")
    }

    @MainActor func testCanvasUsesLightGrayAndPreservesDarkSystemBackground() throws {
        let canvas = NSColor(ChanceryTheme.canvasBackground)
        for name: NSAppearance.Name in [.aqua, .vibrantLight, .darkAqua, .vibrantDark] {
            let appearance = try XCTUnwrap(NSAppearance(named: name))
            appearance.performAsCurrentDrawingAppearance {
                let isDark = name == .darkAqua || name == .vibrantDark
                let expected = isDark ? NSColor.underPageBackgroundColor
                    : NSColor(srgbRed: 0.955, green: 0.96, blue: 0.97, alpha: 1)
                guard let actual = canvas.usingColorSpace(.sRGB),
                      let target = expected.usingColorSpace(.sRGB) else {
                    return XCTFail("无法解析画布颜色 \(name)")
                }
                XCTAssertEqual(actual.redComponent, target.redComponent, accuracy: 0.001, name.rawValue)
                XCTAssertEqual(actual.greenComponent, target.greenComponent, accuracy: 0.001, name.rawValue)
                XCTAssertEqual(actual.blueComponent, target.blueComponent, accuracy: 0.001, name.rawValue)
            }
        }
    }

    @MainActor func testAccentBarDoesNotStretchCardToProposedHeight() {
        let card = SurfaceCard(accentBarColor: .red, padding: 24) {
            Color.clear.frame(height: 80)
        }
        let renderer = ImageRenderer(content: card)
        renderer.proposedSize = ProposedViewSize(width: 460, height: 600)
        var measured = CGSize.zero
        renderer.render { size, _ in measured = size }
        XCTAssertEqual(measured, CGSize(width: 460, height: 128))
    }

    @MainActor func testLightStatusPillTextContrast() throws {
        for (label, tint) in [("1 条生效", Color.orange), ("演示快照", .indigo), ("演示快照", .blue)] {
            let pill = StatusPill(label, tint: tint)
                .background(ChanceryTheme.canvasBackground)
                .environment(\.colorScheme, .light)
            let renderer = ImageRenderer(content: pill)
            renderer.scale = 3
            let image = try XCTUnwrap(renderer.cgImage)
            let width = image.width, height = image.height
            let space = try XCTUnwrap(CGColorSpace(name: CGColorSpace.sRGB))
            let context = try XCTUnwrap(CGContext(data: nil, width: width, height: height,
                bitsPerComponent: 8, bytesPerRow: width * 4, space: space,
                bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue))
            context.draw(image, in: CGRect(x: 0, y: 0, width: width, height: height))
            let pixels = try XCTUnwrap(context.data).assumingMemoryBound(to: UInt8.self)
            func linear(_ byte: UInt8) -> Double {
                let c = Double(byte) / 255
                return c <= 0.04045 ? c / 12.92 : pow((c + 0.055) / 1.055, 2.4)
            }
            func luminance(_ index: Int) -> Double {
                let p = pixels.advanced(by: 4 * index)
                return 0.2126 * linear(p[0]) + 0.7152 * linear(p[1]) + 0.0722 * linear(p[2])
            }
            // Sample the left padding for the fill and the darkest glyph interior for the ink.
            let fill = luminance(height / 2 * width + Int(4 * renderer.scale))
            let ink = try XCTUnwrap((0..<(width * height)).lazy.map(luminance).min())
            XCTAssertGreaterThanOrEqual((fill + 0.05) / (ink + 0.05), 4.5, label)
            withExtendedLifetime(context) {}
        }
    }

    func testMissingQuotaAndResetTimeShareOneProbeHint() throws {
        let now = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-01-01T12:00:00Z"))
        for time in [nil, "", "invalid", "2026-01-01T11:59:59Z", "2026-01-01T12:00:00Z"] {
            let window = QuotaWindow(slot: "5h", remainingPercent: nil, resetsAt: time, rolling: false)
            XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: window, now: now), "待探测")
            XCTAssertFalse(CountdownFormatter.resetDisplay(for: window, now: now).showsUnknownBalance)
        }
        let future = "2026-01-01T12:01:00Z"
        let fixed = QuotaWindow(slot: "5h", resetsAt: future)
        XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: fixed, now: now), "1m 00s后重置")
        XCTAssertTrue(CountdownFormatter.resetDisplay(for: fixed, now: now).showsUnknownBalance)
        let rolling = QuotaWindow(slot: "5h", resetsAt: future, rolling: true)
        XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: rolling, now: now), "滚动窗待探测")
        XCTAssertFalse(CountdownFormatter.resetDisplay(for: rolling, now: now).showsUnknownBalance)
        let known = QuotaWindow(slot: "5h", remainingPercent: 0, resetsAt: "2026-01-01T11:59:59Z")
        XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: known, now: now), "即将重置")
    }

    func testBudgetTimezoneValidation() {
        var form = BudgetForm(provider: "dsh")
        for tz in ["Asia/Shanghai", "UTC", "America/New_York"] {
            form.timezone = " \(tz)\n"
            XCTAssertNil(form.error, tz)
            XCTAssertEqual(form.request(clear: false).timezone, tz)
        }
        form.timezone = "  "
        XCTAssertEqual(form.error, BudgetForm.emptyMessage)
        XCTAssertNil(form.request(clear: false).timezone)
        for tz in ["Mars/Olympus", "PST", "EST", "asia/shanghai", "UTC; echo 1",
                   "Asia/Shanghai\n--apply", "America/New_York\u{0}suffix"] {
            form.timezone = tz
            XCTAssertEqual(form.error, "月度结算时区无效，请输入标准 IANA 时区，例如 Asia/Shanghai 或 UTC", tz)
        }
    }

    func testBudgetPrecisionAndIntegerOverflow() {
        var form = BudgetForm(provider: "dsh")
        let range = "USD 金额最多支持 18 位整数和 12 位小数"
        for key in [\BudgetForm.maxCost24h, \.maxCost7d, \.maxCostMonth] {
            for text in ["5.00", "0.000000000001", "000123456789012345678.123456789012000"] {
                form[keyPath: key] = text
                XCTAssertNil(form.error, text)
            }
            for text in ["1234567890123456789", "0.1234567890123"] {
                form[keyPath: key] = text
                XCTAssertEqual(form.error, range, text)
            }
            for text in ["0", "0.00000", "-2"] {
                form[keyPath: key] = text
                XCTAssertEqual(form.error, text == "-2" ? "USD 金额不能为负数" : "USD 金额必须大于 0")
            }
            for text in ["10,000", "1e5", ".5", "5.", "５"] {
                form[keyPath: key] = text
                XCTAssertEqual(form.error, "USD 金额必须是正十进制数，例如 5.00", text)
            }
            form[keyPath: key] = ""
        }
        form.maxCost7d = "3.123456789012000"
        XCTAssertEqual(form.request(clear: false).maxCostUsd7d, "3.123456789012")
        for key in [\BudgetForm.maxRuns5h, \.maxRuns24h, \.maxTokens5h, \.maxTokens24h] {
            form[keyPath: key] = String(Int.max)
            XCTAssertNil(form.error)
            form[keyPath: key] += "0"
            XCTAssertEqual(form.error, "次数或 Token 上限数值超出支持范围")
            for bad in ["0", "000", "-2"] {
                form[keyPath: key] = bad
                XCTAssertEqual(form.error, bad == "-2" ? "次数和 Token 上限不能为负数" : "次数和 Token 上限必须大于 0")
            }
            for bad in ["2.4", "２", "10,000"] {
                form[keyPath: key] = bad
                XCTAssertEqual(form.error, "次数和 Token 上限必须是正整数")
            }
            form[keyPath: key] = ""
        }
    }

    @MainActor func testLocalizedBudgetPreviewFailuresAndRetiredPostureCompat() async throws {
        struct RejectedPreview: CLIProcessRunner {
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                return fixture(#"{"error":{"message":"timezone must name a valid IANA timezone"}}"#, exit: 1)
            }
        }
        XCTAssertEqual(OverrideKind.allCases, [.deny, .concurrencyCap])
        XCTAssertNil(OverrideKind(rawValue: "posture"))

        // Legacy stored posture overrides remain decodable for history inspection.
        let legacyRuleJSON = Data(#"{"id":"11112222333344445555666677778888","status":"expired","kind":"posture","provider":"codex","tier":"conserve","created_at":"2026-12-01T00:00:00Z","expires_at":"2026-12-01T04:00:00Z","remaining_seconds":0}"#.utf8)
        let decodedRule = try JSONDecoder().decode(TemporaryRule.self, from: legacyRuleJSON)
        XCTAssertEqual(decodedRule.kind, "posture")
        XCTAssertEqual(decodedRule.tier, "conserve")
        XCTAssertEqual(ChanceryTheme.overrideKindLabel(decodedRule.kind), "姿态（已下线）")

        let store = dashboard(RejectedPreview())
        await store.previewBudget(.init(provider: "dsh", timezone: "Mars/Olympus"))
        XCTAssertEqual(store.previewError, "月度结算时区无效，请输入标准 IANA 时区，例如 Asia/Shanghai 或 UTC")
        XCTAssertNil(store.pendingBudgetPreview)
    }

    @MainActor func testUnchangedBudgetNeverPublishes() async throws {
        actor UnchangedRunner: CLIProcessRunner {
            private(set) var calls = 0
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls += 1
                return fixture(#"{"operation":"preview","applied":false,"base_revision":"base","changed":false}"#)
            }
        }
        let runner = UnchangedRunner()
        let store = dashboard(runner)
        let demo = dashboard(runner, demo: true)
        let budget = try XCTUnwrap(demo.snapshot?.policy.effectiveBudgets["dsh"])
        let unchanged = BudgetForm(provider: "dsh", existing: budget).request(clear: false)
        for target in [store, demo] {
            for request in [unchanged, BudgetUpdateRequest(provider: "agy", clear: true)] {
                await target.previewBudget(request)
                XCTAssertEqual(target.pendingBudgetPreview?.changed, false)
                await target.applyPendingBudget(current: request)
                XCTAssertNil(target.statusNotice)
                XCTAssertNil(target.previewError)
            }
        }
        let calls = await runner.calls
        XCTAssertEqual(calls, 2)
    }

    @MainActor func testStructuredCLIWriteFailureAndSinglePreviewHint() async {
        struct FailureRunner: CLIProcessRunner {
            let failure: ProcessOutput
            let preview = PolicyRunner()
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                if arguments.contains("--apply") { return failure }
                return try await preview.run(binary: binary, arguments: arguments)
            }
        }
        let conflict = "策略已被其他会话修改（版本冲突），请重新预览加载最新基线后再发布"
        let stale = fixture(#"{"error":{"code":"stale_revision","message":"changed","expected_revision":"base"},"applied":false}"#, exit: 1)
        let request = BudgetUpdateRequest(provider: "agy", maxRuns5h: 2, expectedRevision: "base")
        for (output, message) in [
            (stale, conflict),
            (fixture(#"{"error":{"message":"Revision mismatch"}}"#, exit: 1), conflict),
            (ProcessOutput(exitCode: 1, stdout: Data(), stderr: Data("STALE REVISION".utf8)), conflict),
            (fixture(#"{"error":{"message":"额度配置错误"}}"#, exit: 1), "额度配置错误")
        ] {
            let client = dashboard(FailureRunner(failure: output)).client
            do {
                _ = try await client.applyBudget(request)
                XCTFail("发布失败时不应返回成功")
            } catch {
                XCTAssertEqual(error.localizedDescription, message)
            }
        }
        let store = dashboard(FailureRunner(failure: stale))
        await store.previewBudget(request)
        await store.applyPendingBudget(current: request)
        XCTAssertEqual(store.previewError, conflict)
        XCTAssertNil(store.pendingBudgetPreview)
        let rule = OverrideAddRequest(kind: .deny, provider: "agy", duration: "1h")
        await store.previewAddOverride(rule)
        await store.applyPendingOverride(current: rule)
        XCTAssertEqual(store.previewError, conflict)
        XCTAssertNil(store.pendingOverridePreview)
    }
}

extension ControlCoreTests {
    @MainActor func testSheetExclusionAndPaletteTransitions() async {
        let store = dashboard(PolicyRunner(), demo: true)
        let seed = OverrideAddRequest(kind: .deny, provider: "agy", duration: "2h")
        store.openNewOverrideSheet(seed: seed)
        await store.previewAddOverride(seed)
        store.presentSettings()
        store.openBudgetSheet()
        store.openNewOverrideSheet()
        store.presentCommandPalette()
        XCTAssertEqual(store.activeSheet, .newOverride(seed))
        XCTAssertEqual(store.pendingOverrideRequest, seed)
        store.activeSheet = nil
        store.sheetDidDismiss()

        for target in [DashboardStore.ActiveSheet.settings, .newOverride(seed), .budget("kimi")] {
            store.presentCommandPalette()
            store.openBudgetSheet()
            store.presentSettings()
            XCTAssertEqual(store.activeSheet, .commandPalette)
            store.transitionFromPalette(to: target)
            XCTAssertNil(store.activeSheet)
            store.presentCommandPalette()
            XCTAssertNil(store.activeSheet)
            store.sheetDidDismiss()
            XCTAssertEqual(store.activeSheet, target)
            XCTAssertNil(store.pendingSheetAfterDismiss)
            store.presentCommandPalette()
            XCTAssertEqual(store.activeSheet, target)
            store.activeSheet = nil
            store.sheetDidDismiss()
        }
    }

    func testNormalizeUserPathAndCandidateDiscovery() async {
        let home = URL(fileURLWithPath: "/fixture/home", isDirectory: true)
        for (raw, expected) in [("~", "/fixture/home"), ("~/", "/fixture/home"),
                                (" \t~/foo \n", "/fixture/home/foo"), (" /opt/bin ", "/opt/bin"),
                                ("a/~/b", "a/~/b"), ("~other", "~other"), (" \n", "")] {
            XCTAssertEqual(ControlClientConfiguration.normalizeUserPath(raw, homeDirectory: home), expected)
        }
        let config = ControlClientConfiguration(binaryPath: " ~/cli ", stateDir: " ~ ")
        let userHome = FileManager.default.homeDirectoryForCurrentUser
        XCTAssertEqual(config.binaryPath, userHome.appendingPathComponent("cli", isDirectory: false).path)
        XCTAssertEqual(config.stateDir, userHome.path)
        let client = ChanceryControlClient(config: config, runner: PolicyRunner())
        let candidates = await client.discoverCandidateBinaries(currentPath: " ~/missing ", homeDirectory: home, pathEnv: nil)
        XCTAssertEqual(candidates.first?.path, "/fixture/home/missing")
        XCTAssertEqual(candidates.first?.capability, .notFound)

        let missing = UUID().uuidString
        do {
            _ = try await FoundationProcessRunner().run(binary: " ~/\(missing) ", arguments: [])
            XCTFail("缺失的 CLI 不应执行成功")
        } catch ControlClientError.binaryNotFound(let path) {
            XCTAssertEqual(path, "\(userHome.path)/\(missing)")
        } catch {
            XCTFail("意外的 CLI 错误 \(error)")
        }
    }

    @MainActor func testConnectionSettingsNormalizeAndRejectBlankLivePathsAtomically() async {
        let defaults = InMemoryDefaults()
        let runner = PolicyRunner()
        let config = ControlClientConfiguration(binaryPath: "/fixture/cli", stateDir: "/fixture/root")
        let store = DashboardStore(configuration: config, defaults: defaults, runner: runner, startAutomatically: false)
        await store.applyConnectionSettings(binaryPath: " ~/cli ", stateDir: " ~/test-state\n",
                                            manualRouteId: "route", demoMode: false)
        let home = FileManager.default.homeDirectoryForCurrentUser.path
        XCTAssertEqual(store.binaryPath, "\(home)/cli")
        XCTAssertEqual(store.stateDir, "\(home)/test-state")
        let saved = store.connectionSettings
        let epoch = store.contextEpoch
        for (binary, root) in [(" \t", "/other"), ("/other", "\n"), ("", "")] {
            await store.applyConnectionSettings(binaryPath: binary, stateDir: root, manualRouteId: "other", demoMode: false)
            XCTAssertEqual(store.connectionSettings, saved)
            XCTAssertEqual(store.contextEpoch, epoch)
        }
        let restored = DashboardStore(configuration: config, defaults: defaults, runner: runner, startAutomatically: false)
        XCTAssertEqual(restored.connectionSettings, saved)
        let calls = await runner.calls
        XCTAssertEqual(calls, [CommandBuilder.controlSnapshot(
            stateDir: saved.stateDir,
            routeArgs: ["--route-id", "route"],
            localLabels: true,
            compact: true,
            delegationLimit: DashboardStore.defaultDelegationLimit
        )])
        await store.applyConnectionSettings(binaryPath: "", stateDir: " ", manualRouteId: "", demoMode: true)
        XCTAssertTrue(store.demoMode)
        XCTAssertEqual(store.binaryPath, saved.binaryPath)
        XCTAssertEqual(store.stateDir, saved.stateDir)
    }

    @MainActor func testSettingsCancelAndSingleContextCommit() async throws {
        let defaults = InMemoryDefaults()
        let runner = DelayedRunner()
        let config = ControlClientConfiguration(binaryPath: "/fixture/old", stateDir: "/fixture/a")
        let store = DashboardStore(configuration: config, explicitDemoMode: true, defaults: defaults,
                                   runner: runner, startAutomatically: false)
        let original = store.snapshot
        let epoch = store.contextEpoch
        store.presentSettings()
        var draft = store.connectionSettings
        draft.binaryPath = "/fixture/new"
        draft.stateDir = "/fixture/b"
        draft.manualRouteId = "manual"
        draft.demoMode = false
        store.activeSheet = nil
        store.sheetDidDismiss()
        XCTAssertEqual(store.client.config, config)
        XCTAssertTrue(store.demoMode)
        XCTAssertEqual(store.snapshot, original)
        XCTAssertEqual(store.contextEpoch, epoch)
        XCTAssertTrue(defaults.values.isEmpty)
        let before = await runner.calls
        XCTAssertTrue(before.isEmpty)

        store.presentSettings()
        let apply = Task {
            await store.applyConnectionSettings(binaryPath: draft.binaryPath, stateDir: draft.stateDir,
                                                manualRouteId: draft.manualRouteId, demoMode: draft.demoMode)
        }
        try await runner.waitUntilStarted()
        XCTAssertEqual(store.activeSheet, .settings)
        XCTAssertEqual(store.contextEpoch, epoch + 1)
        XCTAssertEqual(store.connectionSettings, draft)
        XCTAssertEqual(defaults.values.count, 1)
        XCTAssertFalse(store.snapshotIsDemo)
        XCTAssertNil(store.snapshot)
        let calls = await runner.calls
        XCTAssertEqual(calls, [CommandBuilder.controlSnapshot(
            stateDir: draft.stateDir,
            routeArgs: ["--route-id", "manual"],
            localLabels: true,
            compact: true,
            delegationLimit: DashboardStore.defaultDelegationLimit
        )])
        await runner.finish(.success(snapshotFixture("new")))
        await apply.value
        XCTAssertNil(store.activeSheet)
        XCTAssertEqual(store.snapshot?.policy.revision, "new")
        let restored = DashboardStore(configuration: config, defaults: defaults, runner: runner, startAutomatically: false)
        XCTAssertEqual(restored.connectionSettings, draft)
        XCTAssertFalse(restored.demoMode)
        await store.applyConnectionSettings(binaryPath: draft.binaryPath, stateDir: draft.stateDir,
                                            manualRouteId: "", demoMode: true)
        XCTAssertTrue(store.snapshotIsDemo)
        XCTAssertTrue(store.demoMode)
        let after = await runner.calls
        XCTAssertEqual(after.count, 1)
    }

    @MainActor func testModeShortcutPreservesLegacyPreferencesAndIgnoresLaunchPaths() {
        let defaults = InMemoryDefaults()
        defaults.set("/fixture/saved", forKey: "chancery.menubar.binaryPath")
        defaults.set("/fixture/saved-root", forKey: "chancery.menubar.stateDir")
        defaults.set("saved-route", forKey: "chancery.menubar.manualRouteId")
        let config = ControlClientConfiguration(binaryPath: "/fixture/fallback", stateDir: "/fixture/fallback")
        let store = DashboardStore(configuration: config, explicitBinary: "/fixture/launch",
                                   explicitStateDir: "/fixture/launch-root", defaults: defaults, startAutomatically: false)
        XCTAssertEqual(store.binaryPath, "/fixture/launch")
        store.switchToDemoMode()
        let restored = DashboardStore(configuration: config, defaults: defaults, startAutomatically: false)
        XCTAssertTrue(restored.demoMode)
        XCTAssertEqual(restored.binaryPath, "/fixture/saved")
        XCTAssertEqual(restored.stateDir, "/fixture/saved-root")
        XCTAssertEqual(restored.manualRouteId, "saved-route")
    }

    @MainActor func testActiveRevocationAndBackgroundRemovalClearOnlyRelatedState() async throws {
        let runner = RuleRunner()
        let store = dashboard(runner)
        let request = OverrideAddRequest(kind: .deny, provider: "agy", duration: "1h")
        await store.previewAddOverride(request)
        await store.applyPendingOverride(current: request)
        XCTAssertTrue(store.statusNotice?.contains("已生效临时规则") == true)
        await store.refreshSnapshot()
        XCTAssertNotNil(store.statusNotice)
        await runner.removeExternally()
        await store.refreshSnapshot()
        XCTAssertNil(store.statusNotice)
        XCTAssertNil(store.activeRule("test-rule"))

        await store.previewAddOverride(request)
        await store.applyPendingOverride(current: request)
        store.requestRevoke(id: "test-rule")
        let action = try XCTUnwrap(store.confirmation)
        XCTAssertTrue(store.isInspectorPresented)
        await store.confirm(action)
        XCTAssertFalse(store.isInspectorPresented)
        XCTAssertNil(store.inspectorSelection)
        XCTAssertTrue(store.statusNotice?.contains("已提前撤销") == true)
        await store.refreshSnapshot(manual: true)
        XCTAssertNil(store.statusNotice)
    }

    @MainActor func testInboxInspectorSurvivesRelatedNavigationOnly() {
        let store = dashboard(PolicyRunner(), demo: true)
        let selection = DashboardStore.InspectorSelection.task("t-demo-codex-01", isDemo: true)
        store.performAttentionAction(.inspect(selection))
        XCTAssertEqual(store.selectedTab, .overview)
        XCTAssertEqual(store.inspectorSelection, selection)
        store.selectedTab = .tasks
        XCTAssertTrue(store.isInspectorPresented)
        store.selectedTab = .quota
        XCTAssertFalse(store.isInspectorPresented)
        XCTAssertNil(store.inspectorSelection)
    }

    @MainActor func testInspectorExamplesNeverExposeLiveConnectionOrApply() {
        for action in [InspectorPanelView.PreviewAction.task("codex"), .rule("id"), .quota("agy")] {
            let preview = InspectorPanelView.cliPreview(action, isDemo: true, binary: "/private/bin",
                                                        stateDir: "/private/state", routeArgs: ["--route-id", "secret"])
            XCTAssertEqual(preview.title, "示例命令（演示模式，仅预览不写入）")
            XCTAssertTrue(preview.command.hasPrefix("chancery "))
            XCTAssertTrue(preview.command.contains("'<DEMO_STATE_ROOT>'"))
            for value in ["/private/bin", "/private/state", "secret", "--route-id", "--apply"] {
                XCTAssertFalse(preview.command.contains(value))
            }
        }
        let revoke = InspectorPanelView.cliPreview(.rule("id"), isDemo: false, binary: "/live/bin",
                                                   stateDir: "/live/state", routeArgs: [])
        XCTAssertTrue(revoke.command.contains("--apply"))
        XCTAssertTrue(revoke.command.contains("/live/state"))
        let probe = InspectorPanelView.cliPreview(.quota("agy"), isDemo: false, binary: "/live/bin",
                                                  stateDir: "/live/state", routeArgs: ["--route-id", "live"])
        XCTAssertTrue(probe.command.contains("--route-id live"))
    }

    @MainActor func testOverridePreviewCardLongModelDoesNotCollapseOrCycleAccessibility() throws {
        let now = Date(timeIntervalSince1970: 1_797_266_400)
        let longModel = "uat-01abcdefg-02abcdefg-03abcdefg-04abcdefg-05abcdefg-06abcdefg-07abcdefg-08abcdefg-09abcdefg-10abcdefg-11abcdefg-12abcdefg-13abcdefg-14abcdefg-15abcdefg-16abcdefg-17abcdefg-18abcdefg-19abcdefg-end999"
        let longRule = TemporaryRule(
            id: "preview-long-model",
            status: "active",
            kind: "deny",
            provider: "agy",
            model: longModel,
            effort: nil,
            tier: nil,
            maxActive: nil,
            modelOrigin: nil,
            note: nil,
            createdAt: "2026-12-14T16:45:00Z",
            expiresAt: "2026-12-14T18:45:00Z",
            remainingSeconds: 7200,
            revokedAt: nil
        )
        let longPreview = OverrideMutationResult(revision: "rev-long", operation: "preview", applied: false, overrideRule: longRule)
        let longCard = OverridePreviewCard(preview: longPreview, now: now)
        XCTAssertTrue(longCard.summaryText.contains("uat-01abcdefg"))
        XCTAssertTrue(longCard.summaryText.contains("end999"))
        XCTAssertGreaterThan(longCard.summaryText.count, OverridePreviewCard.scrollableThreshold)

        let renderer = ImageRenderer(content: longCard.frame(width: 460).environment(\.colorScheme, .light))
        renderer.proposedSize = ProposedViewSize(width: 460, height: nil)
        var measuredLong = CGSize.zero
        renderer.render { size, _ in measuredLong = size }
        XCTAssertGreaterThanOrEqual(measuredLong.height, 130, "长模型预览滚动区不应折叠为 0 高度")

        let hostingView = NSHostingView(rootView: longCard.frame(width: 460).environment(\.colorScheme, .light))
        hostingView.appearance = NSAppearance(named: .aqua)
        hostingView.frame = NSRect(x: 0, y: 0, width: 460, height: 220)
        let window = NSWindow(
            contentRect: NSRect(x: -10_000, y: -10_000, width: 500, height: 260),
            styleMask: [.titled],
            backing: .buffered,
            defer: false
        )
        window.appearance = NSAppearance(named: .aqua)
        window.contentView = hostingView
        hostingView.layoutSubtreeIfNeeded()
        hostingView.displayIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.05))
        let fittedHeight = hostingView.fittingSize.height
        XCTAssertGreaterThanOrEqual(fittedHeight, 130)

        // Render via AppKit's real display pipeline (NSScrollView is skipped by SwiftUI ImageRenderer).
        hostingView.frame = NSRect(x: 0, y: 0, width: 460, height: fittedHeight)
        hostingView.layoutSubtreeIfNeeded()
        let rep = try XCTUnwrap(hostingView.bitmapImageRepForCachingDisplay(in: hostingView.bounds))
        hostingView.cacheDisplay(in: hostingView.bounds, to: rep)
        var darkInkPixels = 0
        let yStart = Int(Double(rep.pixelsHigh) * 0.30)
        let yEnd = Int(Double(rep.pixelsHigh) * 0.72)
        let xStart = Int(Double(rep.pixelsWide) * 0.08)
        let xEnd = Int(Double(rep.pixelsWide) * 0.85)
        for y in stride(from: yStart, to: yEnd, by: 2) {
            for x in stride(from: xStart, to: xEnd, by: 2) {
                if let color = rep.colorAt(x: x, y: y)?.usingColorSpace(.sRGB),
                   (color.redComponent + color.greenComponent + color.blueComponent) / 3.0 < 0.65 {
                    darkInkPixels += 1
                }
            }
        }
        XCTAssertGreaterThan(darkInkPixels, 40, "长模型预览正文区域应真实绘制出可见文字像素")
        _ = hostingView.accessibilityChildren()

        let shortRule = TemporaryRule(
            id: "preview-short-model",
            status: "active",
            kind: "deny",
            provider: "agy",
            model: "claude-opus-5-5",
            effort: nil,
            tier: nil,
            maxActive: nil,
            modelOrigin: nil,
            note: nil,
            createdAt: "2026-12-14T16:45:00Z",
            expiresAt: "2026-12-14T18:45:00Z",
            remainingSeconds: 7200,
            revokedAt: nil
        )
        let shortCard = OverridePreviewCard(
            preview: OverrideMutationResult(revision: "rev-short", operation: "preview", applied: false, overrideRule: shortRule),
            now: now
        )
        XCTAssertLessThanOrEqual(shortCard.summaryText.count, OverridePreviewCard.scrollableThreshold)
        let shortRenderer = ImageRenderer(content: shortCard.frame(width: 460))
        shortRenderer.proposedSize = ProposedViewSize(width: 460, height: nil)
        var measuredShort = CGSize.zero
        shortRenderer.render { size, _ in measuredShort = size }
        XCTAssertGreaterThan(measuredShort.height, 55)
        XCTAssertLessThan(measuredShort.height, 125)
    }

    @MainActor func testCommandPaletteDefaultActionReturnExecutesOnceAndTransitions() throws {
        let store = dashboard(PolicyRunner(), demo: true)
        store.presentCommandPalette()
        XCTAssertEqual(store.activeSheet, .commandPalette)

        let hostingView = NSHostingView(rootView: CommandPaletteView(store: store, initialQuery: "连接与路由"))
        let window = NSWindow(
            contentRect: NSRect(x: -10_000, y: -10_000, width: 560, height: 440),
            styleMask: [.titled],
            backing: .buffered,
            defer: false
        )
        window.contentView = hostingView
        hostingView.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.05))

        let returnEvent = try XCTUnwrap(NSEvent.keyEvent(
            with: .keyDown,
            location: .zero,
            modifierFlags: [],
            timestamp: ProcessInfo.processInfo.systemUptime,
            windowNumber: window.windowNumber,
            context: nil,
            characters: "\r",
            charactersIgnoringModifiers: "\r",
            isARepeat: false,
            keyCode: 36
        ))
        XCTAssertTrue(window.performKeyEquivalent(with: returnEvent))
        XCTAssertNil(store.activeSheet)
        store.sheetDidDismiss()
        XCTAssertEqual(store.activeSheet, .settings)

        // Verify a toggle command executes at most once even if Return triggers again before dismissal completes.
        store.activeSheet = nil
        store.sheetDidDismiss()
        store.isInspectorPresented = false
        store.presentCommandPalette()
        let toggleHost = NSHostingView(rootView: CommandPaletteView(store: store, initialQuery: "详情检查器"))
        window.contentView = toggleHost
        toggleHost.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.05))
        XCTAssertTrue(window.performKeyEquivalent(with: returnEvent))
        _ = window.performKeyEquivalent(with: returnEvent)
        XCTAssertTrue(store.isInspectorPresented)
        XCTAssertNil(store.activeSheet)
    }

    @MainActor func testBrandIconCatalogLoadsAllMarksForLightAndDarkAndMenuBarTemplate() throws {
        XCTAssertNotNil(BrandIconCatalog.iconsDirectory, "Icons resource directory must resolve")
        for mark in BrandMark.allCases {
            for isDark in [false, true] {
                let image = try XCTUnwrap(
                    BrandIconCatalog.image(for: mark, isDark: isDark),
                    "Missing icon for \(mark.rawValue) (isDark=\(isDark))"
                )
                XCTAssertGreaterThan(image.size.width, 0)
                XCTAssertGreaterThan(image.size.height, 0)
            }
        }
        let template = try XCTUnwrap(BrandIconCatalog.menuBarAstrolabeTemplate())
        XCTAssertTrue(template.isTemplate)
        XCTAssertEqual(template.size.width, 18)
        XCTAssertEqual(template.size.height, 18)
        XCTAssertGreaterThanOrEqual(template.representations.count, 2)

        XCTAssertEqual(BrandMark.forProvider("codex"), .codex)
        XCTAssertEqual(BrandMark.forProvider("agy"), .agy)
        XCTAssertEqual(BrandMark.forProvider("kimi"), .kimi)
        XCTAssertEqual(BrandMark.forProvider("dsh"), .dsh)
        XCTAssertEqual(BrandMark.forProvider("claude-code"), .claude)
        XCTAssertEqual(BrandMark.forModelOrGroup("gemini", fallbackProvider: "agy"), .gemini)
        XCTAssertEqual(BrandMark.forModelOrGroup("codex/gpt-6.3-astra [xhigh]"), .codex)
        XCTAssertEqual(BrandMark.forModelOrGroup("agy/claude-opus-5-5 [high]"), .claude)
        XCTAssertEqual(BrandMark.forModelOrGroup("dsh/deepseek-flash [max]"), .dsh)
        XCTAssertEqual(BrandMark.forModelOrGroup("kimi/k3.1-pro [high]"), .kimi)
    }
}

extension ControlCoreTests {
    private func delegation(_ state: String = "active", origin: String = "chancery_created",
                            flight: Bool? = false, id: String? = "task-1") -> DelegationNode {
        DelegationNode(delegationId: "del-1", provider: "dsh", depth: 1, deliverTo: "lead",
                       state: state, origin: origin, taskId: id, inFlight: flight)
    }

    func testDelegationWireFieldsAndLifecycleBuckets() throws {
        let json = #"""
        {"contract_version":"control-plane/1","state_root_id":"root","as_of":"2026-12-15T12:00:00Z",
         "policy":{"revision":"r1","source":"policy_file"},"slots":{"active":0,"uncertain":0},
         "delegations":[
          {"delegation_id":"a","provider":"dsh","session_id":null,"origin":"chancery_created","depth":1,
           "deliver_to":"lead","state":"active","task_id":"task-1","in_flight":false,"task_state":"completed",
           "business_outcome":"succeeded","workspace":"/projects/control/","accepted_at":"2026-12-15T11:45:00.000123Z",
           "model":"[\"deepseek-account\",\"deepseek-flash\"]","grant_summary":{}},
          {"delegation_id":"b","provider":"kimi","depth":1,"deliver_to":"lead","state":"active",
           "task_id":"task-2","in_flight":true,"task_state":"answer_pending"},
          {"delegation_id":"c","provider":"agy","depth":1,"deliver_to":"lead","state":"historical","in_flight":false},
          {"delegation_id":"d","provider":"codex","depth":1,"deliver_to":"lead","state":"closed","in_flight":false},
          {"delegation_id":"e","provider":"agy","depth":1,"deliver_to":"lead","state":"taken_over","in_flight":false},
          {"delegation_id":"old","provider":"agy","depth":1,"deliver_to":"lead","state":"active"}
         ]}
        """#
        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        let nodes = try XCTUnwrap(snap.delegations)
        XCTAssertEqual(nodes.map(\.lifecycle), [.awaitingClose, .running, .historical, .closed, .takenOver, .unknown])
        XCTAssertEqual(snap.runningCount, 1)
        XCTAssertEqual(snap.awaitingCloseCount, 1)
        XCTAssertEqual(snap.count(.historical), 1)
        XCTAssertEqual(snap.count(.takenOver), 1)
        XCTAssertEqual(snap.closedDelegationsCount, 1)
        let first = try XCTUnwrap(nodes.first)
        XCTAssertEqual(first.taskId, "task-1")
        XCTAssertEqual(first.inFlight, false)
        XCTAssertEqual(first.businessOutcome, "succeeded")
        XCTAssertEqual(first.taskState, "completed")
        XCTAssertEqual(first.workspace, "/projects/control/")
        XCTAssertEqual(first.workspaceBasename, "control")
        XCTAssertEqual(first.acceptedAt, "2026-12-15T11:45:00.000123Z")
        XCTAssertTrue(first.canCloseLocally)
        XCTAssertNil(nodes.last?.inFlight)
        XCTAssertNil(nodes.last?.workspaceBasename)
        XCTAssertFalse(nodes.last?.canCloseLocally ?? true)
        XCTAssertEqual(try JSONDecoder().decode(DelegationNode.self, from: JSONEncoder().encode(first)), first)
    }

    func testCloseEligibilityRequiresExplicitEndAndChanceryOwnership() {
        XCTAssertTrue(delegation().canCloseLocally)
        XCTAssertTrue(delegation("historical").canCloseLocally)
        for node in [delegation(flight: true), delegation(flight: nil), delegation(origin: "user_owned"),
                     delegation(origin: "user_attached"), delegation(origin: "unknown"), delegation("taken_over"),
                     delegation("closed"), delegation(id: nil), delegation(id: " \n")] {
            XCTAssertFalse(node.canCloseLocally, "\(node)")
        }
    }

    func testCloseTaskArgumentsAndValidation() throws {
        XCTAssertEqual(try CommandBuilder.closeTask(stateDir: "test root", taskId: "task-1", localOnly: true),
                       ["close", "--state-dir", "test root", "task-1", "--local-only", "--json"])
        XCTAssertEqual(try CommandBuilder.closeTask(stateDir: "root", taskId: "task-1", localOnly: false),
                       ["close", "--state-dir", "root", "task-1", "--json"])
        for id in ["", " \t\n", "a\0b"] {
            XCTAssertThrowsError(try CommandBuilder.closeTask(stateDir: "root", taskId: id))
        }
    }

    @MainActor func testCloseTaskDeduplicatesAndRefreshesAfterMatchingReceipt() async throws {
        let runner = DelayedRunner(next: snapshotFixture("after-close"))
        let store = dashboard(runner)
        store.connectionState = .liveFull(cliVersion: nil)
        store.snapshot = SampleSnapshot.make(now: Date())
        store.snapshot?.delegations = [delegation()]
        let node = delegation()
        let epoch = store.contextEpoch
        let close = Task { await store.closeTask(node, epoch: epoch) }
        try await runner.waitUntilStarted()
        XCTAssertEqual(store.closingTaskIDs, ["task-1"])
        await store.closeTask(node, epoch: epoch)
        await runner.finish(.success(fixture(#"{"task_id":"task-1","task_closed":true,"replayed":false,"native_session_closed":false,"close_effect":{}}"#)))
        await close.value
        let calls = await runner.calls
        XCTAssertEqual(calls, [["close", "--state-dir", store.stateDir, "task-1", "--local-only", "--json"],
                               ["control", "--state-dir", store.stateDir, "--json", "--compact", "--delegation-limit", "\(DashboardStore.defaultDelegationLimit)", "--local-labels"]])
        XCTAssertEqual(store.snapshot?.policy.revision, "after-close")
        XCTAssertTrue(store.closingTaskIDs.isEmpty)
        XCTAssertNil(store.closeError)
    }

    @MainActor func testCloseRejectsStaleSelectionsAndKeepsDemoOffline() async throws {
        let runner = PolicyRunner()
        let store = dashboard(runner, demo: true)
        let node = try XCTUnwrap(store.snapshot?.delegations?.first { $0.lifecycle == .awaitingClose })
        let epoch = store.contextEpoch
        await store.closeTask(node, epoch: epoch)
        XCTAssertEqual(store.snapshot?.awaitingCloseCount, 0)
        XCTAssertEqual(store.snapshot?.closedDelegationsCount, 2)
        await store.closeTask(node, epoch: epoch)
        store.switchToLiveMode()
        store.snapshot = SampleSnapshot.make(now: Date())
        store.connectionState = .liveFull(cliVersion: nil)
        store.snapshot?.delegations = [node]
        await store.closeTask(node, epoch: epoch)
        store.snapshot?.delegations = [delegation(flight: true)]
        await store.closeTask(delegation(), epoch: store.contextEpoch)
        await store.closeTask(delegation(flight: true), epoch: store.contextEpoch)
        let calls = await runner.calls
        XCTAssertFalse(calls.contains { $0.first == "close" })
    }

    @MainActor func testCloseSurfacesDirectAndNestedErrorsAndRejectsMismatchedReceipt() async throws {
        for (output, expected) in [
            (fixture(#"{"code":"task_in_flight","message":"Wait for the active operation to finish."}"#, exit: 1), "Wait for"),
            (fixture(#"{"error":{"code":"owner_conflict","message":"Close through the original owner."}}"#, exit: 1), "original owner"),
            (fixture(#"{"error":"Cannot close this task"}"#, exit: 1), "Cannot close this task"),
            (fixture(#"{"task_id":"wrong","task_closed":true,"native_session_closed":false}"#), "未确认"),
            (fixture(#"{"task_id":"task-1","task_closed":false,"native_session_closed":false}"#), "未确认")
        ] {
            let runner = DelayedRunner()
            let store = dashboard(runner)
            store.connectionState = .liveFull(cliVersion: nil)
            store.snapshot = SampleSnapshot.make(now: Date())
            let node = delegation()
            store.snapshot?.delegations = [node]
            let close = Task { await store.closeTask(node, epoch: store.contextEpoch) }
            try await runner.waitUntilStarted()
            await runner.finish(.success(output))
            await close.value
            XCTAssertTrue(store.closeError?.contains(expected) == true)
            XCTAssertTrue(store.closingTaskIDs.isEmpty)
            XCTAssertEqual(store.snapshot?.awaitingCloseCount, 1)
            let calls = await runner.calls
            XCTAssertEqual(calls.count, 1)
        }
    }

    func testFreshAndStaleSevenDayPressureOutranksFullFiveHourWindow() throws {
        let now = Date(timeIntervalSince1970: 1_800_000_000)
        for stale in [false, true] {
            let json = """
            {"freshness":"\(stale ? "stale" : "fresh")","groups":[
              {"group":"shared","state":"\(stale ? "unknown" : "ok")","windows":[
               {"slot":"5h","duration_minutes":300,"remaining_percent":100,"reset_state":"rolling","resets_at":1800017400},
               {"slot":"7d","duration_minutes":10080,"remaining_percent":39.3,"resets_at":1800414000,"reset_state":"scheduled",
                "elapsed_percent":\(stale ? "null" : "31.55"),"pace_state":"\(stale ? "unknown" : "ahead")"}]}]}
            """
            let provider = try JSONDecoder().decode(NativeQuotaProvider.self, from: Data(json.utf8))
            let group = try XCTUnwrap(provider.groups.first)
            XCTAssertEqual(group.orderedWindows(now: now).map(\.slot), ["7d", "5h"])
            XCTAssertEqual(provider.severity(now: now), .warning)
            XCTAssertEqual(group.severity(now: now), .warning)
            let rolling = try XCTUnwrap(group.windows.first)
            XCTAssertNil(rolling.elapsed(now: now))
            XCTAssertEqual(rolling.severity(now: now), .normal)
            XCTAssertEqual(rolling.paceLabel(now: now), "滚动窗口")
            let week = try XCTUnwrap(group.windows.last)
            XCTAssertEqual(week.elapsed(now: now) ?? 0, 31.55, accuracy: 0.01)
            XCTAssertEqual(week.paceLabel(now: now), "消耗偏快")
            XCTAssertEqual(CountdownFormatter.formatResetCountdown(for: week, now: now), "4天19小时后重置")
        }
    }

    func testWorstQuotaUsesPaceAndBalanceAcrossGroups() {
        let now = Date()
        let normal = QuotaWindow(slot: "5h", remainingPercent: 45, elapsedPercent: 50)
        XCTAssertEqual(normal.paceLabel(now: now), "正常节奏")
        let ahead = QuotaWindow(slot: "7d", remainingPercent: 80, elapsedPercent: 10)
        XCTAssertEqual(ahead.severity(now: now), .warning)
        let explicit = QuotaWindow(slot: "7d", remainingPercent: 82, paceState: "ahead")
        XCTAssertEqual(explicit.severity(now: now), .warning)
        let critical = QuotaWindow(slot: "secondary", remainingPercent: 90, durationMinutes: 10080, paceState: "critical")
        XCTAssertEqual(critical.paceLabel(now: now), "临近耗尽")
        XCTAssertEqual(QuotaWindow(slot: "5h", remainingPercent: 8).severity(now: now), .critical)
        let first = QuotaGroup(group: "a", state: "ok", windows: [normal, ahead])
        let second = QuotaGroup(group: "b", state: "ok", windows: [normal, critical])
        let provider = NativeQuotaProvider(freshness: "fresh", groups: [first, second])
        XCTAssertEqual(first.constrainingWindow, ahead)
        XCTAssertEqual(second.constrainingWindow, critical)
        XCTAssertEqual(provider.severity(now: now), .critical)
        XCTAssertEqual(provider.orderedGroups(now: now).first?.group, "b")
    }

    func testCanonicalModelLabelsAndBundledBrands() {
        let flash = #"["deepseek-account","deepseek-flash"]"#
        let pro = #"["deepseek-account", "deepseek-v4-pro"]"#
        let kimi = "kimi-code/k3.1-pro-highspeed"
        for (wire, label, brand) in [
            (flash, "deepseek-flash", BrandMark.dsh), (pro, "deepseek-v4-pro", .dsh),
            (kimi, "k3.1-pro-highspeed", .kimi), ("gpt-6.3-astra", "gpt-6.3-astra", .openai),
            ("claude-opus-5-5", "claude-opus-5-5", .claude), ("gemini-4-neon", "gemini-4-neon", .gemini)
        ] {
            XCTAssertEqual(ModelDisplay.label(wire), label)
            XCTAssertEqual(BrandMark.forModelOrGroup(wire), brand)
            XCTAssertEqual(BrandMark.forModelOrGroup(label), brand)
        }
        XCTAssertEqual(ModelDisplay.label("dsh/" + flash + " [high]"), "deepseek-flash [high]")
        XCTAssertEqual(ModelSpecSummary(model: flash, effort: "high").label, "deepseek-flash [high]")
        XCTAssertEqual(SelectorSummary(provider: "kimi", model: kimi).label, "kimi k3.1-pro-highspeed")
        XCTAssertEqual(ModelDisplay.label(#"["broken""#), "未知模型")
    }
}

extension ControlCoreTests {
    @MainActor func testLateCloseReceiptCannotRefreshAnotherRoot() async throws {
        let runner = DelayedRunner(next: snapshotFixture("new-root"))
        let store = dashboard(runner)
        store.connectionState = .liveFull(cliVersion: nil)
        store.snapshot = SampleSnapshot.make(now: Date())
        let node = delegation()
        store.snapshot?.delegations = [node]
        let epoch = store.contextEpoch
        let pending = Task { await store.closeTask(node, epoch: epoch) }
        try await runner.waitUntilStarted()
        await store.applyConnectionSettings(binaryPath: store.binaryPath, stateDir: "/tmp/another-fixture",
                                            manualRouteId: "", demoMode: false)
        await runner.finish(.success(fixture(#"{"task_id":"task-1","task_closed":true,"native_session_closed":false}"#)))
        await pending.value
        let calls = await runner.calls
        XCTAssertEqual(calls.map { $0.first }, ["close", "control"])
        XCTAssertEqual(store.snapshot?.policy.revision, "new-root")
        XCTAssertNil(store.closeError)
        XCTAssertNil(store.statusNotice)
        XCTAssertTrue(store.closingTaskIDs.isEmpty)
    }

    @MainActor func testDemoQuotaAndLifecycleSummariesAtNarrowWidths() throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let snap = try XCTUnwrap(store.snapshot)
        XCTAssertEqual(snap.slots.active, snap.runningCount)
        XCTAssertEqual(snap.tasks.count, snap.runningCount)
        XCTAssertEqual(snap.awaitingCloseCount, 1)
        let group = try XCTUnwrap(snap.nativeQuota["kimi"]?.groups.first)
        let windows = group.orderedWindows(now: store.now)
        XCTAssertEqual(windows.map(\.slot), ["7d", "5h"])
        XCTAssertTrue(store.attentionItems.contains {
            $0.title.contains("7d") && $0.detail.contains("较旧") && $0.detail.contains("39.3%")
        })
        for width: CGFloat in [238, 340] {
            let summary = QuotaGroupSummary(provider: "kimi", group: group, now: store.now, stale: true)
            let renderer = ImageRenderer(content: summary)
            renderer.proposedSize = ProposedViewSize(width: width, height: nil)
            let size = try XCTUnwrap(renderer.nsImage?.size)
            XCTAssertLessThanOrEqual(size.width, width + 1)
            XCTAssertGreaterThan(size.height, 50)
            let counts = ImageRenderer(content: DelegationCounts(snapshot: snap))
            counts.proposedSize = renderer.proposedSize
            let countSize = try XCTUnwrap(counts.nsImage?.size)
            XCTAssertLessThanOrEqual(countSize.width, width + 1)
            XCTAssertGreaterThan(countSize.height, 24)
        }
    }
}

extension ControlCoreTests {
    @MainActor func testBackgroundLaunchAndConfirmationSheetExclusion() async throws {
        XCTAssertFalse(AppDelegate.shouldActivateOnLaunch(["app", "--demo", "--background"]))
        XCTAssertTrue(AppDelegate.shouldActivateOnLaunch(["app"]))
        let store = dashboard(PolicyRunner(), demo: true)
        let rule = try XCTUnwrap(store.snapshot?.activeOverrides.first)
        let observation = try XCTUnwrap(store.snapshot?.observationsPending?.items.first)
        store.presentCommandPalette()
        store.paletteRevokeID = rule.id
        store.activeSheet = nil
        store.openBudgetSheet()
        XCTAssertNil(store.activeSheet)
        store.sheetDidDismiss()
        let action = try XCTUnwrap(store.confirmation)
        store.presentSettings()
        store.openNewOverrideSheet()
        store.requestObservation(observation, confirm: true)
        XCTAssertEqual(store.activeSheet, .confirmation(action))
        store.activeSheet = nil
        store.sheetDidDismiss()
        await store.confirm(action)
        XCTAssertNotNil(store.activeRule(rule.id))
        store.presentSettings()
        store.requestRevoke(id: rule.id)
        XCTAssertNil(store.confirmation)
        store.activeSheet = nil
        store.requestObservation(observation, confirm: false)
        await store.confirm(try XCTUnwrap(store.confirmation))
        XCTAssertNil(store.activeSheet)
        XCTAssertEqual(store.snapshot?.pendingObservationsCount, 0)
    }

    @MainActor func testBudgetPreflightAndChineseFallback() async {
        let runner = PolicyRunner()
        let store = dashboard(runner)
        for request in [BudgetUpdateRequest(provider: "agy", note: "  "), .init(provider: "agy", maxRuns5h: 0),
                        .init(provider: "agy", maxTokens24h: -3), .init(provider: "agy", maxCostUsd7d: "x"),
                        .init(provider: "agy", maxCostUsdMonth: "1234567890123456789"),
                        .init(provider: "agy", maxRuns24h: 7, timezone: "Earth/Nowhere")] {
            await store.previewBudget(request)
            XCTAssertNil(store.pendingBudgetPreview)
            XCTAssertNotNil(store.previewError)
        }
        let calls = await runner.calls
        XCTAssertTrue(calls.isEmpty)
        let note = BudgetUpdateRequest(provider: "agy", note: "仅备注")
        await store.previewBudget(note)
        XCTAssertEqual(store.pendingBudgetRequest, note)
        struct Failed: CLIProcessRunner {
            let message: String
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                throw ControlClientError.commandFailed(exitCode: 2, stderr: message)
            }
        }
        for detail in ["chancery: Specify a budget limit, --note, or --clear.", "unexpected error"] {
            let failed = dashboard(Failed(message: detail))
            await failed.previewBudget(note)
            XCTAssertTrue(failed.previewError?.contains("请") == true)
            XCTAssertFalse(failed.previewError?.contains(detail) == true)
        }
    }

    @MainActor func testDurationPreflightAndPreviewEcho() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        for (raw, hint) in [("", "填写"), ("-1m", "负数"), ("0h", "大于"), ("30", "单位"),
                            ("999999999999999999999d", "30 天")] {
            await store.previewAddOverride(.init(kind: .deny, provider: "agy", duration: raw))
            XCTAssertNil(store.pendingOverridePreview)
            XCTAssertTrue(store.previewError?.contains(hint) == true)
        }
        for raw in ["30m", "2h"] {
            let request = OverrideAddRequest(kind: .deny, provider: "agy", note: "限流", duration: raw)
            await store.previewAddOverride(request)
            let preview = try XCTUnwrap(store.pendingOverridePreview)
            let card = OverridePreviewCard(preview: preview, now: store.now, request: store.pendingOverrideRequest)
            XCTAssertTrue(card.timingText.contains(raw))
            XCTAssertTrue(card.timingText.contains(CountdownFormatter.formatShortLocalTime(preview.overrideRule.expiresAt, now: store.now)))
            XCTAssertTrue(card.summaryText.contains("限流"))
        }
    }

    @MainActor func testLocalCloseCountsAndDistinctReceiptIDs() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let local = DelegationNode(delegationId: "delegation-uat-123456", sessionId: "session-uat-abcdef",
                                   provider: "kimi", depth: 1, deliverTo: "lead", state: "active",
                                   origin: "chancery_created", taskId: "task", inFlight: false)
        let other = [delegation(origin: "user_owned"), delegation(origin: "user_attached"),
                     delegation("taken_over"), delegation(id: nil)]
        store.snapshot?.delegations = [local] + other
        XCTAssertEqual(store.snapshot?.awaitingCloseCount, 1)
        XCTAssertEqual(store.snapshot?.count(.hostManaged), 2)
        XCTAssertEqual(TasksAndDelegationsTabView.filterHistory([local] + other, searchText: "",
                       stateFilter: .hostManaged, providerFilter: "all"), Array(other.prefix(3).reversed()))
        XCTAssertTrue(other.prefix(3).allSatisfy { $0.statusLabel.contains("原宿主管理") })
        XCTAssertEqual(TasksAndDelegationsTabView.filterHistory([local] + other, searchText: "",
                       stateFilter: .awaitingClose, providerFilter: "all"), [local])
        XCTAssertEqual(shortID("session-uat-abcdef"), "session-…abcdef")
        XCTAssertNotEqual(shortID("session-uat-abcdef"), shortID("session-uat-abcdeg"))
        XCTAssertEqual(shortID("short"), "short")
        await store.closeTask(local, epoch: store.contextEpoch)
        XCTAssertEqual(store.snapshot?.awaitingCloseCount, 0)
        let notice = try XCTUnwrap(store.statusNotice)
        for part in ["Kimi", "delegati…123456", "session-…abcdef"] { XCTAssertTrue(notice.contains(part)) }
    }

    @MainActor func testAccessibilityLabelsAndStableSidebarIDs() throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let ids = DashboardStore.Tab.allCases.map(\.accessibilityID)
        XCTAssertEqual(Set(ids).count, ids.count)
        XCTAssertTrue(ids.allSatisfy { $0.hasPrefix("chancery.sidebar.") })
        XCTAssertTrue(store.menuBarLabel.contains("机枢院控制中心，\(store.attentionItems.count) 项待关注"))
        let rule = try XCTUnwrap(store.snapshot?.activeOverrides.first)
        XCTAssertTrue(rule.revokeLabel.contains(rule.scopeSummary))
        XCTAssertTrue(rule.revokeLabel.contains(shortID(rule.id)))
        let week = QuotaWindow(slot: "7d", durationMinutes: 10080)
        XCTAssertEqual(DashboardStore.AttentionItem.quotaAction(provider: "kimi", group: "default", window: week), "查看 Kimi 7 天配额")
        XCTAssertEqual(DashboardStore.AttentionItem.quotaAction(provider: "agy", group: "claude_gpt", window: week),
                       "查看 AGY claude_gpt 7 天配额")
    }

    @MainActor func testWrappingModelTagsAndEstimatedQuotaAtDashboardWidths() throws {
        let model = "claude-sonnet-5-5 [medium]"
        let group = QuotaGroup(group: "claude_gpt", state: "unknown")
        for width: CGFloat in [960, 1080, 1111] {
            let content = width - 214 - 44
            let card = (content - 12) / 2 - 26
            let row = ImageRenderer(content: FlowTagRow(tags: [model, model + "2"]))
            row.proposedSize = .init(width: card, height: nil)
            let size = try XCTUnwrap(row.nsImage?.size)
            XCTAssertLessThanOrEqual(size.width, card + 1)
            let single = try XCTUnwrap(ImageRenderer(content: FlowTagRow(tags: [model])).nsImage?.size)
            XCTAssertLessThan(single.width, card)
            XCTAssertGreaterThanOrEqual(size.height, single.height * 2)
            let quota = ImageRenderer(content: QuotaGroupSummary(provider: "agy", group: group, now: Date(), stale: true))
            quota.proposedSize = .init(width: min(244, card), height: nil)
            let fitted = try XCTUnwrap(quota.nsImage?.size)
            XCTAssertLessThanOrEqual(fitted.width, 245)
            XCTAssertGreaterThan(fitted.height, 24)
        }
    }
}

extension ControlCoreTests {
    @MainActor private func formWindow<V: View>(_ view: V) -> NSWindow {
        let host = NSHostingView(rootView: view)
        let window = NSWindow(contentRect: NSRect(x: -10000, y: -10000, width: 540, height: 620),
                              styleMask: [.titled], backing: .buffered, defer: false)
        window.contentView = host
        host.layoutSubtreeIfNeeded()
        return window
    }

    @MainActor private func fields(_ view: NSView) -> [BoundTextField] {
        if let field = view as? BoundTextField { return [field] }
        return view.subviews.flatMap { fields($0) }
    }

    @MainActor private func previewShortcut(_ window: NSWindow) throws -> Bool {
        let event = try XCTUnwrap(NSEvent.keyEvent(with: .keyDown, location: .zero, modifierFlags: .command,
            timestamp: ProcessInfo.processInfo.systemUptime, windowNumber: window.windowNumber, context: nil,
            characters: "\r", charactersIgnoringModifiers: "\r", isARepeat: false, keyCode: 36))
        return window.performKeyEquivalent(with: event)
    }

    @MainActor func testAccessibleTextFieldAXAndKeyboardInvalidateOverridePreview() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let window = formWindow(NewOverrideSheet(store: store, seed: nil))
        defer { window.orderOut(nil) }
        try await Task.sleep(for: .milliseconds(60))
        let host = try XCTUnwrap(window.contentView)
        let inputs = fields(host)
        XCTAssertEqual(Set(inputs.map { $0.accessibilityIdentifier() }),
                       Set(["model", "effort", "note", "duration"].map { "chancery.override." + $0 }))
        let field = try XCTUnwrap(inputs.first { $0.accessibilityIdentifier() == "chancery.override.duration" })
        XCTAssertNil(field.currentEditor())
        XCTAssertEqual(field.accessibilityLabel(), "有效时长")
        XCTAssertEqual(field.stringValue, "2h")
        await store.previewAddOverride(.init(kind: .deny, provider: "agy", duration: "2h"))
        field.setAccessibilityValue("30m")
        XCTAssertNil(store.pendingOverridePreview)
        XCTAssertEqual(field.binding?.wrappedValue, "30m")
        XCTAssertEqual(field.stringValue, "30m")
        try await Task.sleep(for: .milliseconds(60))
        XCTAssertTrue(try previewShortcut(window))
        try await Task.sleep(for: .milliseconds(80))
        XCTAssertEqual(store.pendingOverrideRequest?.duration, "30m")
        XCTAssertEqual(store.pendingOverridePreview?.overrideRule.remainingSeconds, 1800)
        field.stringValue = "4h"
        field.controlTextDidChange(Notification(name: NSControl.textDidChangeNotification))
        XCTAssertNil(store.pendingOverridePreview)
        XCTAssertEqual(field.binding?.wrappedValue, "4h")
        field.stringValue = "6h"
        field.controlTextDidEndEditing(Notification(name: NSControl.textDidEndEditingNotification))
        XCTAssertEqual(field.binding?.wrappedValue, "6h")
    }

    @MainActor func testUnfocusedBudgetAXEditsInvalidatePreviewAndRejectTimezone() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let window = formWindow(BudgetEditorSheet(store: store, initialProvider: "kimi"))
        defer { window.orderOut(nil) }
        try await Task.sleep(for: .milliseconds(80))
        let host = try XCTUnwrap(window.contentView)
        let inputs = fields(host)
        XCTAssertEqual(Set(inputs.map { $0.accessibilityIdentifier() }),
                       Set(["maxCost24h", "maxCost7d", "maxCostMonth", "maxRuns5h", "maxTokens5h",
                            "maxRuns24h", "maxTokens24h", "timezone", "note"].map { "chancery.budget." + $0 }))
        let runs = try XCTUnwrap(inputs.first { $0.accessibilityIdentifier() == "chancery.budget.maxRuns24h" })
        let zone = try XCTUnwrap(inputs.first { $0.accessibilityIdentifier() == "chancery.budget.timezone" })
        runs.setAccessibilityValue("7")
        XCTAssertEqual(runs.binding?.wrappedValue, "7")
        try await Task.sleep(for: .milliseconds(60))
        XCTAssertTrue(try previewShortcut(window))
        try await Task.sleep(for: .milliseconds(80))
        XCTAssertEqual(store.pendingBudgetRequest?.maxRuns24h, 7)
        zone.setAccessibilityValue("Earth/Nowhere")
        XCTAssertEqual(zone.binding?.wrappedValue, "Earth/Nowhere")
        XCTAssertNil(store.pendingBudgetRequest)
        XCTAssertNil(store.pendingBudgetPreview)
        try await Task.sleep(for: .milliseconds(60))
        _ = try previewShortcut(window)
        try await Task.sleep(for: .milliseconds(60))
        XCTAssertNil(store.pendingBudgetPreview)
        XCTAssertNil(store.previewError, "时区非法时应在发起预览前拦截")
    }
}

extension ControlCoreTests {
    @MainActor func testMarkedTextSurvivesRefreshAndCommitsOnce() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let window = formWindow(NewOverrideSheet(store: store, seed: nil))
        defer { window.orderOut(nil) }
        let host = try XCTUnwrap(window.contentView)
        let field = try XCTUnwrap(fields(host).first { $0.accessibilityIdentifier() == "chancery.override.note" })
        XCTAssertTrue(window.makeFirstResponder(field))
        let editor = try XCTUnwrap(field.currentEditor() as? NSTextView)
        let change = Notification(name: NSControl.textDidChangeNotification, object: field)
        editor.setMarkedText("xianliu", selectedRange: NSRange(location: 7, length: 0),
                             replacementRange: NSRange(location: NSNotFound, length: 0))
        field.controlTextDidChange(change)
        XCTAssertEqual(field.binding?.wrappedValue, "")
        store.now = store.now.addingTimeInterval(1)
        try await Task.sleep(for: .milliseconds(60))
        XCTAssertTrue(editor.hasMarkedText())
        XCTAssertEqual(editor.string, "xianliu")
        editor.insertText("限流", replacementRange: editor.markedRange())
        field.controlTextDidChange(change)
        XCTAssertEqual(field.binding?.wrappedValue, "限流")
        field.setAccessibilityValue("恢复")
        XCTAssertEqual(editor.string, "恢复")
        XCTAssertEqual(field.binding?.wrappedValue, "恢复")
    }

    @MainActor func testConfirmationSheetEscapeCancelsWithoutWriting() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let rule = try XCTUnwrap(store.snapshot?.activeOverrides.first)
        store.requestRevoke(id: rule.id)
        let action = try XCTUnwrap(store.confirmation)
        let window = formWindow(ConfirmationSheet(store: store, action: action))
        defer { window.orderOut(nil) }
        try await Task.sleep(for: .milliseconds(60))
        let escape = try XCTUnwrap(NSEvent.keyEvent(with: .keyDown, location: .zero, modifierFlags: [],
            timestamp: ProcessInfo.processInfo.systemUptime, windowNumber: window.windowNumber, context: nil,
            characters: "\u{1b}", charactersIgnoringModifiers: "\u{1b}", isARepeat: false, keyCode: 53))
        XCTAssertTrue(window.performKeyEquivalent(with: escape))
        XCTAssertNil(store.activeSheet)
        XCTAssertNotNil(store.activeRule(rule.id))
    }

    @MainActor func testBudgetTimezoneRequiresCostLimitCombinationAndCLIFallback() async throws {
        var emptyForm = BudgetForm(provider: "dsh")
        emptyForm.maxRuns5h = "9"
        emptyForm.timezone = "Asia/Shanghai"
        XCTAssertEqual(emptyForm.error(against: nil), ControlClientError.budgetTimezoneRequiresCostLimit)

        emptyForm.maxCostMonth = "10"
        XCTAssertNil(emptyForm.error(against: nil))

        let existingWithCost = BudgetConfig(merging: BudgetUpdateRequest(provider: "dsh", maxCostUsd7d: "10"))
        var tzOnlyOnCost = BudgetForm(provider: "dsh")
        tzOnlyOnCost.timezone = "UTC"
        XCTAssertNil(tzOnlyOnCost.error(against: existingWithCost))

        let existingRunsOnly = BudgetConfig(merging: BudgetUpdateRequest(provider: "dsh", maxRuns5h: 9))
        XCTAssertEqual(tzOnlyOnCost.error(against: existingRunsOnly), ControlClientError.budgetTimezoneRequiresCostLimit)

        var noteOnly = BudgetForm(provider: "dsh")
        noteOnly.note = "测试备注"
        XCTAssertEqual(noteOnly.error(against: nil), ControlClientError.budgetRequiresAtLeastOneLimit)
        XCTAssertNil(noteOnly.error(against: existingRunsOnly))

        // Unfocused AX editing on provider without existing budget ("kimi" in demo mode)
        let store = dashboard(PolicyRunner(), demo: true)
        let window = formWindow(BudgetEditorSheet(store: store, initialProvider: "kimi"))
        defer { window.orderOut(nil) }
        try await Task.sleep(for: .milliseconds(80))
        let inputs = fields(try XCTUnwrap(window.contentView))
        let runs5h = try XCTUnwrap(inputs.first { $0.accessibilityIdentifier() == "chancery.budget.maxRuns5h" })
        let tz = try XCTUnwrap(inputs.first { $0.accessibilityIdentifier() == "chancery.budget.timezone" })
        let costMonth = try XCTUnwrap(inputs.first { $0.accessibilityIdentifier() == "chancery.budget.maxCostMonth" })
        runs5h.setAccessibilityValue("9")
        tz.setAccessibilityValue("Asia/Shanghai")
        try await Task.sleep(for: .milliseconds(60))
        _ = try previewShortcut(window)
        try await Task.sleep(for: .milliseconds(60))
        XCTAssertNil(store.pendingBudgetPreview, "无 USD 上限时单独设置时区应在预检前拦截")
        costMonth.setAccessibilityValue("10")
        try await Task.sleep(for: .milliseconds(60))
        XCTAssertTrue(try previewShortcut(window))
        try await Task.sleep(for: .milliseconds(80))
        XCTAssertEqual(store.pendingBudgetRequest?.maxRuns5h, 9)
        XCTAssertEqual(store.pendingBudgetRequest?.timezone, "Asia/Shanghai")
        XCTAssertEqual(store.pendingBudgetRequest?.maxCostCnyMonth, "10")

        // CLI fallback translation when state lacks snapshot or changes externally
        struct ConstraintRunner: CLIProcessRunner {
            let message: String
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                fixture(#"{"error":{"message":"\#(message)"}}"#, exit: 1)
            }
        }
        let tzFallback = dashboard(ConstraintRunner(message: "delegation.budget.dsh requires a cost limit for USD or timezone settings"))
        await tzFallback.previewBudget(.init(provider: "dsh", maxRuns5h: 9, timezone: "Asia/Shanghai"))
        XCTAssertEqual(tzFallback.previewError, ControlClientError.budgetTimezoneRequiresCostLimit)
        let limitFallback = dashboard(ConstraintRunner(message: "delegation.budget.dsh must contain at least one limit"))
        await limitFallback.previewBudget(.init(provider: "dsh", note: "仅备注"))
        XCTAssertEqual(limitFallback.previewError, ControlClientError.budgetRequiresAtLeastOneLimit)
    }

    @MainActor func testScopedAccessibilityLabelsAndIdentifiersAvoidDuplicates() throws {
        let store = dashboard(PolicyRunner(), demo: true)
        let node = DelegationNode(
            delegationId: "del-sub-2",
            sessionId: "agy-conv-02",
            provider: "agy",
            depth: 2,
            deliverTo: "del-root-1",
            state: "user_intervened",
            origin: "chancery_created",
            taskId: "task-sub-2",
            inFlight: false
        )
        let scopes: [DelegationRowScope] = [.overview, .attention, .history, .inspector]
        let copyLabels = scopes.map { node.copySessionAccessibilityLabel(scope: $0) }
        let copyIDs = scopes.map { node.copySessionAccessibilityID(scope: $0) }
        let closeLabels = scopes.map { node.closeAccessibilityLabel(scope: $0) }
        let closeIDs = scopes.map { node.closeAccessibilityID(scope: $0) }
        XCTAssertEqual(Set(copyLabels).count, scopes.count)
        XCTAssertEqual(Set(copyIDs).count, scopes.count)
        XCTAssertEqual(Set(closeLabels).count, scopes.count)
        XCTAssertEqual(Set(closeIDs).count, scopes.count)
        XCTAssertTrue(copyLabels.allSatisfy { $0.contains("agy-conv-02") })
        XCTAssertTrue(closeLabels.allSatisfy { $0.contains(node.receiptLabel) })

        let rule = try XCTUnwrap(store.snapshot?.activeOverrides.first)
        let listLabel = rule.revokeLabel(in: "规则列表")
        let inspectorLabel = rule.revokeLabel(in: "详情检查器")
        XCTAssertNotEqual(listLabel, inspectorLabel)
        XCTAssertTrue(listLabel.contains(rule.revokeLabel))
        XCTAssertTrue(inspectorLabel.contains(rule.revokeLabel))
    }
}

extension ControlCoreTests {
    @MainActor func testGrokBrandAndExecutionTargets() throws {
        for alias in ["grok", "GrokBuild", "grok-build", "xai"] {
            XCTAssertEqual(BrandMark.forProvider(alias), .grok)
        }
        for model in ["grok-4.6", "xai/custom"] {
            XCTAssertEqual(BrandMark.forModelOrGroup(model), .grok)
        }
        let icons = try XCTUnwrap(BrandIconCatalog.iconsDirectory)
        for (dark, name) in [(false, "brand-grok-light.png"), (true, "brand-grok-dark.png")] {
            XCTAssertEqual(BrandMark.grok.assetFilename(isDark: dark), name)
            XCTAssertTrue(FileManager.default.fileExists(atPath: icons.appendingPathComponent(name).path))
        }
        XCTAssertEqual(ChanceryTheme.providerDisplayName("grok"), "Grok Build")
        XCTAssertEqual(ExecutionProviders.ordered, ["codex", "agy", "kimi", "dsh", "grok"])
        XCTAssertEqual(ChanceryControlClient.expandedProviders(["grok", "all", "dsh"]), ["codex", "kimi", "agy"])
        let flags = ["--grok-binary", "/opt/grok", "--grok-home", "/tmp/home"]
        let route = RouteDiscovery.extractControlArgs(from: ["serve", "--route-id", "r", "--caller-family", "agy"] + flags)
        XCTAssertEqual(route.controlArgs, ["--route-id", "r"] + flags)
        XCTAssertEqual(CommandBuilder.controlSnapshot(stateDir: "root", refreshProviders: ["grok"], routeArgs: route.controlArgs),
                       ["control", "--state-dir", "root", "--json", "--route-id", "r"] + flags)
    }

    @MainActor func testGrokDemoBudgetSurvivesProbeRefresh() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        // Demo snapshot now showcases real CNY budgets (¥100/month, ¥50/7d) for Grok; updating it must survive probe refresh.
        XCTAssertEqual(store.snapshot?.policy.effectiveBudgets["grok"]?.maxCostCnyMonth, "100.00")
        let budget = BudgetUpdateRequest(provider: "grok", maxRuns24h: 5, maxCostCny24h: "20.00")
        await store.previewBudget(budget)
        XCTAssertEqual(store.pendingBudgetPreview?.changed, true)
        await store.applyPendingBudget(current: budget)
        await store.refreshSnapshot(refreshQuota: true)
        let snap = try XCTUnwrap(store.snapshot)
        XCTAssertEqual(snap.policy.effectiveBudgets["grok"]?.maxRuns24h, 5)
        XCTAssertEqual(snap.policy.effectiveBudgets["grok"]?.maxCostCny24h, "20.00")
        XCTAssertEqual(snap.recentUsage["grok"]?.costBudget?.windows?.first?.limitAmount, "20.00")
        XCTAssertNil(snap.nativeQuota["grok"])
    }

    func testGrokPolicyBudgetAndOverride() throws {
        let json = """
        {"revision":"rev","source":"policy_file","budgets":{"grok":{"max_runs_24h":5}},
         "capabilities":{"hard_bans":[{"selector":{"provider":"grok","model":"grok-4.6"},"reason":"test"}]}}
        """
        let policy = try JSONDecoder().decode(PolicySummary.self, from: Data(json.utf8))
        XCTAssertEqual(policy.effectiveBudgets["grok"]?.maxRuns24h, 5)
        let selector = try XCTUnwrap(policy.capabilities?.hardBans.first?.selector)
        XCTAssertEqual(selector.label, "Grok Build grok-4.6")
        let budget = BudgetUpdateRequest(provider: "grok", maxCostUsd7d: "10", expectedRevision: policy.revision)
        let preview = ["policy", "budget", "grok", "--state-dir", "root", "--json", "--max-cost-usd-7d", "10"]
        XCTAssertEqual(CommandBuilder.budgetUpdate(stateDir: "root", request: budget, apply: false), preview)
        XCTAssertEqual(CommandBuilder.budgetUpdate(stateDir: "root", request: budget, apply: true),
                       preview + ["--expected-revision", "rev", "--apply"])
        let rule = OverrideAddRequest(kind: .deny, provider: try XCTUnwrap(selector.provider), model: selector.model, duration: "2h")
        let args = ["policy", "override", "add", "deny", "grok", "--state-dir", "root", "--duration", "2h", "--json", "--model", "grok-4.6"]
        XCTAssertEqual(try CommandBuilder.overrideAdd(stateDir: "root", request: rule, apply: false), args)
        XCTAssertEqual(try CommandBuilder.overrideAdd(stateDir: "root", request: rule, apply: true), args + ["--apply"])
    }

    func testModeBUpgradeDiagnostic() async throws {
        struct UpgradeRunner: CLIProcessRunner {
            let stdout: Bool
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                let message = Data("Stop all services using this mode-b/1 root, then run chancery state upgrade --state-dir <root>.".utf8)
                return ProcessOutput(exitCode: 1, stdout: stdout ? message : Data(), stderr: stdout ? Data() : message)
            }
        }
        let config = ControlClientConfiguration(binaryPath: "/tmp/chancery", stateDir: "/tmp/old root")
        for stdout in [true, false] {
            do {
                _ = try await ChanceryControlClient(config: config, runner: UpgradeRunner(stdout: stdout)).fetchSnapshot()
                XCTFail("Expected upgrade diagnostic")
            } catch let error as ControlClientError {
                let diag = error.toDiagnostic(binaryPath: config.binaryPath, stateDir: config.stateDir)
                XCTAssertTrue(diag.title.contains("mode-b/1 升级到 mode-b/2"))
                XCTAssertTrue(diag.guidance.contains("先停止共用此目录的活跃会话"))
                XCTAssertTrue(diag.guidance.contains("chancery state upgrade --state-dir '/tmp/old root'"))
                XCTAssertTrue(diag.rawDetail?.contains("Stop all services using this mode-b/1 root") == true)
            }
        }
        let unsupported = ControlClientError.commandFailed(
            exitCode: 1, stderr: "Unsupported state schema 4. Expected mode-b/2. In-place migration is not supported."
        ).toDiagnostic(binaryPath: config.binaryPath, stateDir: config.stateDir)
        XCTAssertFalse(unsupported.guidance.contains("state upgrade"))
        XCTAssertFalse(unsupported.title.contains("mode-b/1"))
    }
}

extension ControlCoreTests {
    func testDecodesWave3Ato3CEconomicsAlertsAndResourcesJSON() throws {
        let json = """
        {
          "contract_version": "control-plane/1",
          "state_root_id": "root-w3d",
          "as_of": "2026-12-20T16:00:00Z",
          "policy": { "revision": "revw3d01", "source": "policy_file" },
          "slots": { "active": 0, "limit": 4, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "pricing": {
            "display_currency": "CNY",
            "multiplier": "1.25",
            "multiplier_source": "policy",
            "fx": { "usd_to_cny": "6.6808", "as_of": "2026-12-11", "source": "Federal Reserve H.10" },
            "providers": {
              "dsh": { "multiplier": "1.50", "models": { "deepseek-v4-pro": { "multiplier": "2.0" } } }
            },
            "policy_revision": "revw3d01"
          },
          "recent_usage": {
            "dsh": {
              "runs_5h": 2,
              "tokens_5h": 42000,
              "runs_24h": 4,
              "tokens_24h": 95000,
              "cost_budget": {
                "timezone": "Asia/Shanghai",
                "windows": {
                  "7d": {
                    "limit_usd": "10.00",
                    "accounted_usd": "2.00",
                    "remaining_upper_bound_usd": "8.00",
                    "base_accounted_usd": "2.00",
                    "adjusted_accounted_usd": "3.00",
                    "cost_basis": "base",
                    "display_currency": "CNY",
                    "display_basis": "fx_converted",
                    "fx_rate": "6.6808",
                    "display_limit": "66.81",
                    "display_accounted": "13.36",
                    "display_remaining_upper_bound": "53.45",
                    "state": "ok",
                    "priced_records": 4,
                    "unpriced_or_unsettled": 0
                  }
                }
              }
            },
            "grok": {
              "runs_24h": 2,
              "tokens_24h": 50000,
              "usage_cost": {
                "timezone": "Asia/Shanghai",
                "windows": {
                  "24h": {
                    "state": "ok",
                    "priced_records": 2,
                    "unpriced_or_unsettled": 0,
                    "base_accounted_usd": "0.50",
                    "adjusted_accounted_usd": "0.75",
                    "cost_usd": "0.50",
                    "reported_cost_usd": "0.50",
                    "adjusted_cost_usd": "0.75",
                    "reported_adjusted_cost_usd": "0.75",
                    "display_currency": "CNY",
                    "fx_rate": "6.6808",
                    "display_cost": "5.01",
                    "reported_display_cost": "5.01"
                  }
                }
              }
            }
          },
          "programs": {},
          "native_quota": {},
          "lead_quota_alert": {
            "provider": "agy",
            "quota_group": "gemini",
            "level": "pause",
            "action": "save_checkpoint_and_pause",
            "window": "5h",
            "left": 4.2,
            "coverage": "cached",
            "observed_at": "2026-12-20T16:00:00Z"
          },
          "quota_alerts": [
            {
              "provider": "codex",
              "quota_group": "default",
              "level": "warn",
              "action": "prepare_checkpoint",
              "window": "7d",
              "left": 8.5,
              "coverage": "cached"
            },
            {
              "provider": "kimi",
              "quota_group": "default",
              "level": "future_level",
              "action": "future_action",
              "reason": "future_reason"
            }
          ],
          "resources": {
            "subscriptions": [
              {
                "id": "codex_plus",
                "provider": "codex",
                "billing_model": "subscription",
                "account_scope": "acct-1",
                "quota_groups": ["default"],
                "binding_state": "matched",
                "plan": { "configured": "plus", "observed": "plus", "consistency": "confirmed" },
                "monthly_fee": {
                  "amount": "20",
                  "currency": "USD",
                  "display_amount": "133.62",
                  "display_currency": "CNY",
                  "fx_rate": "6.6808"
                }
              }
            ],
            "quota_pools": [
              {
                "provider": "codex",
                "account_scope": "acct-1",
                "quota_group": "default",
                "binding_state": "matched",
                "observation_count": 12,
                "subscription_ids": ["codex_plus"]
              }
            ],
            "binding_conflicts": [
              {
                "provider": "agy",
                "quota_group": "gemini",
                "subscription_ids": ["agy_pro", "agy_ultra"],
                "reason": "ambiguous_binding"
              }
            ]
          },
          "capacity_calibration": [
            {
              "provider": "codex",
              "quota_group": "default",
              "model": "gpt-6.3-astra",
              "effort": "high",
              "basis": "verified_exclusive",
              "observation_days": 28,
              "local_task_count": 15,
              "sample_count": 12,
              "uncertainty": "empirical",
              "estimated_remaining_tasks": { "typical_remaining_tasks": 18, "conservative_remaining_tasks": 12 }
            }
          ],
          "allocation_recommendations": [
            {
              "action": "prefer_for_eligible_work",
              "provider": "kimi",
              "quota_group": "default",
              "reason": "behind_pace_before_reset",
              "requires_live_admission": true,
              "calibration_basis": "shared_unattributed",
              "evidence": { "freshness": "fresh", "remaining_percent": 98.0, "pace": "behind" }
            }
          ]
        }
        """

        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.pricing?.displayCurrency, "CNY")
        XCTAssertEqual(snap.pricing?.fx?.usdToCny, "6.6808")
        XCTAssertEqual(snap.pricing?.providers["dsh"]?.models["deepseek-v4-pro"]?.multiplier, "2.0")

        let dshWin = try XCTUnwrap(snap.recentUsage["dsh"]?.costBudget?.windows?.first)
        XCTAssertTrue(dshWin.hasDistinctMultiplier)
        XCTAssertEqual(dshWin.formattedSpent(currency: .cny), "¥13.36")
        XCTAssertEqual(dshWin.formattedSpent(currency: .usd), "$2.00")
        XCTAssertEqual(dshWin.formattedLimit(currency: .cny), "¥66.81")
        XCTAssertEqual(dshWin.formattedLimit(currency: .usd), "$10.00")
        XCTAssertEqual(dshWin.formattedAdjusted(currency: .cny), "¥20.04")
        XCTAssertEqual(dshWin.formattedAdjusted(currency: .usd), "$3.00")

        let grokWin = try XCTUnwrap(snap.recentUsage["grok"]?.usageCost?.windows?.first)
        XCTAssertTrue(grokWin.hasDistinctMultiplier)
        XCTAssertEqual(grokWin.formattedSpent(currency: .cny), "¥5.01")
        XCTAssertEqual(grokWin.formattedSpent(currency: .usd), "$0.75")
        XCTAssertEqual(grokWin.formattedBase(currency: .usd), "$0.50")

        XCTAssertEqual(snap.leadQuotaAlert?.isPause, true)
        XCTAssertEqual(snap.quotaAlerts?.count, 2)
        XCTAssertEqual(snap.quotaAlerts?.last?.friendlyLevelLabel, "future_level")
        XCTAssertEqual(snap.quotaAlerts?.last?.friendlyActionLabel, "future_action")
        XCTAssertEqual(snap.quotaAlerts?.last?.friendlyReasonLabel, "future_reason")

        XCTAssertEqual(snap.resources?.subscriptions.count, 1)
        XCTAssertEqual(snap.resources?.subscriptions.first?.monthlyFee?.formatted(currency: .cny), "¥133.62")
        XCTAssertEqual(snap.resources?.subscriptions.first?.monthlyFee?.formatted(currency: .usd), "$20.00")
        XCTAssertEqual(snap.resources?.conflicts.count, 1)
        XCTAssertEqual(snap.capacityCalibration?.first?.friendlyStatusLabel, "约可再跑 12–18 轮")
        XCTAssertEqual(snap.allocationRecommendations?.first?.friendlyActionLabel, "优先分流")
    }

    func testMalformedOptionalWave3EnrichmentNeverBreaksSnapshotOrBudgetWindowDecode() throws {
        let json = """
        {
          "state_root_id": "root-malformed",
          "as_of": "2026-12-20T16:00:00Z",
          "policy": { "revision": "revbad01", "source": "policy_file" },
          "slots": { "active": 0, "limit": 4, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "pricing": "not-an-object",
          "quota_alerts": 42,
          "lead_quota_alert": ["bad"],
          "resources": 999,
          "capacity_calibration": "invalid",
          "allocation_recommendations": { "wrong": true },
          "recent_usage": {
            "dsh": {
              "runs_24h": 1,
              "tokens_24h": 1000,
              "usage_cost": "broken-usage-cost",
              "cost_budget": {
                "timezone": "Asia/Shanghai",
                "windows": {
                  "24h": {
                    "limit_usd": "5.00",
                    "accounted_usd": "1.25",
                    "remaining_upper_bound_usd": "3.75",
                    "state": "ok",
                    "fx_rate": 12345,
                    "display_limit": ["bad"],
                    "display_accounted": { "oops": 1 }
                  }
                }
              }
            }
          },
          "programs": {},
          "native_quota": {}
        }
        """

        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.stateRootId, "root-malformed")
        XCTAssertNil(snap.pricing)
        XCTAssertNil(snap.quotaAlerts)
        XCTAssertNil(snap.leadQuotaAlert)
        XCTAssertNil(snap.resources)
        XCTAssertNil(snap.capacityCalibration)
        XCTAssertNil(snap.allocationRecommendations)
        XCTAssertNil(snap.recentUsage["dsh"]?.usageCost)
        let win = try XCTUnwrap(snap.recentUsage["dsh"]?.costBudget?.windows?.first)
        XCTAssertEqual(win.limitUsd, "5.00")
        XCTAssertEqual(win.formattedSpent(currency: .cny), "$1.25")
        XCTAssertEqual(win.formattedLimit(currency: .cny), "$5.00")
    }

    @MainActor func testLocalCurrencyToggleZeroCLICallsAndOldServerUSDFallback() async throws {
        let suiteName = "chancery.test.currency.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removePersistentDomain(forName: suiteName) }

        let runner = PolicyRunner()
        let store = DashboardStore(
            explicitBinary: "/tmp/chancery",
            explicitStateDir: "/tmp/root",
            explicitDemoMode: false,
            defaults: defaults,
            runner: runner,
            startAutomatically: false
        )
        store.snapshot = SampleSnapshot.make(now: Date())
        store.snapshotIsDemo = true

        XCTAssertEqual(store.displayCurrency, .cny)
        XCTAssertEqual(store.effectiveDisplayCurrency, .cny)
        XCTAssertFalse(store.currencyDegradedToUSD)

        store.displayCurrency = .usd
        XCTAssertEqual(store.effectiveDisplayCurrency, .usd)
        XCTAssertEqual(defaults.string(forKey: "chancery.menubar.displayCurrency"), "USD")
        store.displayCurrency = .cny
        XCTAssertEqual(store.effectiveDisplayCurrency, .cny)
        let calls = await runner.calls
        XCTAssertTrue(calls.isEmpty, "Toggling local display currency must never spawn CLI or provider probes")

        // Old server snapshot without pricing / fx_rate must honestly degrade CNY selection to USD.
        store.snapshot = ControlSnapshot(
            stateRootId: "legacy-root",
            asOf: "2026-12-20T16:00:00Z",
            policy: PolicySummary(revision: "oldrev", source: "policy_file"),
            slots: SlotsSummary(active: 0, limit: 4),
            recentUsage: [
                "dsh": ProviderRecentUsage(
                    costBudget: CostBudgetStatus(
                        timezone: "Asia/Shanghai",
                        windows: [CostBudgetWindow(period: "24h", limitUsd: "5.00", spentUsd: "1.00", remainingUsd: "4.00", status: "ok")]
                    )
                ),
            ]
        )
        XCTAssertEqual(store.displayCurrency, .cny)
        XCTAssertEqual(store.effectiveDisplayCurrency, .usd)
        XCTAssertTrue(store.currencyDegradedToUSD)
        XCTAssertTrue(store.fxProvenanceText?.contains("暂按美元显示") == true)
    }

    @MainActor func testPauseAlertsSurfaceAndDeduplicateAndRenderCleanly() throws {
        let now = Date()
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime]
        let store = dashboard(PolicyRunner(), demo: true)
        var snap = SampleSnapshot.make(now: now)
        snap = ControlSnapshot(
            contractVersion: snap.contractVersion,
            stateRootId: snap.stateRootId,
            asOf: snap.asOf,
            health: snap.health,
            policy: snap.policy,
            slots: snap.slots,
            tasks: snap.tasks,
            waitingForApproval: 0,
            recentUsage: snap.recentUsage,
            taskUsage: snap.taskUsage,
            programs: snap.programs,
            nativeQuota: [
                "agy": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: iso.string(from: now),
                    quotaScope: "shared_modeb_cache",
                    groups: [
                        QuotaGroup(
                            group: "gemini",
                            state: "critical",
                            windows: [
                                QuotaWindow(slot: "5h", remainingPercent: 4.1, resetsAt: iso.string(from: now.addingTimeInterval(3600)), durationMinutes: 300),
                            ]
                        ),
                    ]
                ),
            ],
            quotaScope: snap.quotaScope,
            pricing: snap.pricing,
            quotaAlerts: [
                QuotaAlert(provider: "agy", quotaGroup: "gemini", level: "pause", action: "save_checkpoint_and_pause", window: "5h", left: 4.1),
                QuotaAlert(provider: "codex", quotaGroup: "default", level: "warn", action: "prepare_checkpoint", window: "7d", left: 8.8),
            ],
            leadQuotaAlert: QuotaAlert(provider: "agy", quotaGroup: "gemini", level: "pause", action: "save_checkpoint_and_pause", window: "5h", left: 4.1),
            resources: ResourcesInventory(
                subscriptions: snap.resources?.subscriptions ?? [],
                quotaPools: snap.resources?.quotaPools ?? [],
                conflicts: [ResourceConflictSummary(provider: "agy", quotaGroup: "gemini", subscriptionIds: ["agy_pro", "agy_ultra"], reason: "ambiguous_binding")]
            ),
            capacityCalibration: snap.capacityCalibration,
            allocationRecommendations: snap.allocationRecommendations
        )
        store.snapshot = snap
        store.snapshotIsDemo = true

        XCTAssertEqual(store.pauseAlerts.count, 1)
        XCTAssertEqual(store.warnAlerts.count, 1)
        XCTAssertEqual(store.badgeCount(for: .quota), 1)
        XCTAssertEqual(store.menuBarStatusOverlaySymbol, "pause.circle.fill")
        XCTAssertEqual(store.menuBarBadgeText, "限")

        let agyItems = store.attentionItems.filter { $0.id.contains("agy-gemini-5h") }
        XCTAssertEqual(agyItems.count, 1, "Pause alert and per-window alert for the same pool+window must deduplicate")
        XCTAssertEqual(agyItems.first?.severity, .critical)
        XCTAssertTrue(store.attentionItems.contains { $0.badge == "订阅冲突" })

        for width: CGFloat in [460, 880] {
            let overview = ImageRenderer(content: OverviewTabView(store: store).frame(width: width))
            XCTAssertGreaterThan(try XCTUnwrap(overview.nsImage?.size).height, 200)
            let quotaView = ImageRenderer(content: QuotaAndBudgetTabView(store: store).frame(width: width))
            XCTAssertGreaterThan(try XCTUnwrap(quotaView.nsImage?.size).height, 200)
        }
        store.inspect(.quota("agy", isDemo: true))
        let inspector = ImageRenderer(content: InspectorPanelView(store: store).frame(width: 296, height: 600))
        XCTAssertGreaterThan(try XCTUnwrap(inspector.nsImage?.size).height, 200)
        let popover = ImageRenderer(content: MenuBarPopoverView(store: store))
        XCTAssertGreaterThan(try XCTUnwrap(popover.nsImage?.size).height, 300)
    }

    @MainActor func testAccountBlockDedupPopoverApprovalPreservationAndEdgeFormatting() throws {
        let now = Date()
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime]

        // 1. Account block deduplicates across dual AGY pools and 0% window alerts, while preserving waiting_for_approval.
        let store = dashboard(PolicyRunner(), demo: true)
        store.snapshot = ControlSnapshot(
            contractVersion: "control-plane/1",
            stateRootId: "root-account-block",
            asOf: iso.string(from: now),
            policy: PolicySummary(revision: "rev1", source: "policy_file"),
            slots: SlotsSummary(active: 1, limit: 4),
            tasks: [TaskSummary(taskId: "t1", operationId: "op1", provider: "codex", state: "running", attention: "waiting_for_approval")],
            waitingForApproval: 1,
            nativeQuota: [
                "agy": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: iso.string(from: now),
                    ordinaryUsageAllowed: false,
                    groups: [
                        QuotaGroup(group: "gemini", state: "exhausted", windows: [QuotaWindow(slot: "5h", remainingPercent: 0.0)]),
                        QuotaGroup(group: "claude_gpt", state: "exhausted", windows: [QuotaWindow(slot: "5h", remainingPercent: 0.0)]),
                    ]
                ),
            ],
            quotaAlerts: [
                QuotaAlert(provider: "agy", quotaGroup: "gemini", level: "pause", action: "save_checkpoint_and_pause", window: "account", reason: "ordinary_usage_blocked"),
                QuotaAlert(provider: "agy", quotaGroup: "claude_gpt", level: "pause", action: "save_checkpoint_and_pause", window: "account", reason: "ordinary_usage_blocked"),
            ]
        )
        store.snapshotIsDemo = true

        XCTAssertEqual(store.pauseAlerts.count, 1, "Dual-pool account block for the same provider must collapse to one alert")
        let agyAttention = store.attentionItems.filter { $0.id.contains("agy") }
        XCTAssertEqual(agyAttention.count, 1, "Account block must deduplicate against 0% window alerts for the same provider")
        XCTAssertTrue(store.nonPauseAttentionItems.contains { $0.id == "waiting-approval" }, "Popover must still surface pending approvals alongside pause banner")

        // 2. Unbudgeted usage_cost with unpriced records uses non-budget wording; invalid fx_rate falls back to fallbackFXRate.
        let unbudgeted = CostBudgetWindow(
            period: "24h",
            state: "unknown",
            pricedRecords: 0,
            unpricedOrUnsettled: 2,
            fxRate: "0",
            reportedCostUsd: "1.00",
            reportedAdjustedCostUsd: "1.00"
        )
        XCTAssertTrue(unbudgeted.isEstimate)
        XCTAssertEqual(unbudgeted.pricingWarning, "含 2 条未计价或未结算记录，当前仅统计已知成本")
        XCTAssertEqual(unbudgeted.formattedSpent(currency: .cny, fallbackFXRate: "7.00"), "¥7.00")

        // 3. Unknown source currency (EUR) is never misinterpreted as USD; FXMetadata survives bad as_of; pay_as_you_go localized.
        XCTAssertEqual(MoneyFormatter.formatAmount(amountRaw: "19.99", sourceCurrency: "EUR", targetCurrency: .cny, fxRate: "7.00"), "EUR 19.99")
        let fx = try JSONDecoder().decode(FXMetadata.self, from: Data(#"{"usd_to_cny":"6.6808","as_of":123,"source":["bad"]}"#.utf8))
        XCTAssertEqual(fx.usdToCny, "6.6808")
        XCTAssertNil(fx.asOf)
        XCTAssertEqual(SubscriptionInventoryItem(id: "s1", provider: "dsh", billingModel: "pay_as_you_go").friendlyBillingLabel, "按量付费")
        XCTAssertEqual(AllocationRecommendation(action: "avoid", provider: "codex", reason: "exhausted").friendlyReasonLabel, "余量已耗尽")

        // 4. CapacityCalibrationRow & ResourceConflictSummary IDs are unique across task_tier / binding_generation / route_id.
        let cal1 = CapacityCalibrationRow(provider: "codex", routeId: "r1", quotaGroup: "default", model: "gpt-6.3-astra", effort: "high", taskTier: "review", bindingGeneration: 1)
        let cal2 = CapacityCalibrationRow(provider: "codex", routeId: "r1", quotaGroup: "default", model: "gpt-6.3-astra", effort: "high", taskTier: "implement", bindingGeneration: 2)
        XCTAssertNotEqual(cal1.id, cal2.id)
        let conf1 = ResourceConflictSummary(provider: "agy", routeId: "r1", quotaGroup: "gemini", subscriptionIds: ["a", "b"], reason: "ambiguous_binding")
        let conf2 = ResourceConflictSummary(provider: "agy", routeId: "r2", quotaGroup: "gemini", subscriptionIds: ["a", "b"], reason: "ambiguous_binding")
        XCTAssertNotEqual(conf1.id, conf2.id)
        XCTAssertEqual(conf1.friendlyReasonLabel, "多个订阅匹配同一额度池")

        // 5. All alert / currency SF Symbols used across Wave 3D-3H resolve on macOS 14+.
        for symbol in ["pause.circle.fill", "exclamationmark.triangle.fill", "arrow.triangle.2.circlepath", "exclamationmark.octagon.fill", "hand.raised.fill", "tray.and.arrow.down.fill", "tag.fill", "chevron.down", "info.circle.fill"] {
            XCTAssertNotNil(NSImage(systemSymbolName: symbol, accessibilityDescription: nil), "Missing SF Symbol: \(symbol)")
        }
    }

    func testWave3HSubscriptionTagsEconomicsPacingDecodeAndCommandBuilder() throws {
        // Exact JSON shape emitted by Python `quota_projections` + `evaluate_subscription_economics` + `evaluate_pacing_and_ranking`.
        let json = """
        {
          "contract_version": "control-plane/1",
          "state_root_id": "root-w3h",
          "as_of": "2026-12-20T18:30:00Z",
          "policy": { "revision": "revw3h01", "source": "policy_file" },
          "slots": { "active": 0, "limit": 4, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {},
          "native_quota": {},
          "pricing": {
            "display_currency": "CNY",
            "fx": { "usd_to_cny": "7.0000", "as_of": "2026-12-20" }
          },
          "subscription_tags": {
            "agy": {
              "active_tag": "agy-pro",
              "quarantined": false,
              "generation": 3,
              "route_tags": {},
              "tags": [
                {
                  "tag": "agy-pro",
                  "active": true,
                  "declared": true,
                  "plan": "pro",
                  "billing_model": "subscription",
                  "fingerprint_bound": true,
                  "sample_count": 42,
                  "page_count": 1,
                  "latest_observed_us": 1797800000000000
                },
                {
                  "tag": "agy-ultra-5x",
                  "active": false,
                  "declared": true,
                  "plan": "ultra",
                  "billing_model": "subscription",
                  "fingerprint_bound": false,
                  "sample_count": 0,
                  "page_count": 0,
                  "latest_observed_us": null
                }
              ],
              "untagged_buckets": [
                {
                  "bucket": "untagged-11223344",
                  "observed_plan": "ultra",
                  "has_fingerprint": true,
                  "first_us": 1797790000000000,
                  "last_us": 1797799000000000,
                  "sample_count": 7,
                  "active": false
                }
              ],
              "alias_count": 0
            }
          },
          "subscription_economics": {
            "schema": "agent-chancery-quota-economics/v1",
            "as_of": "2026-12-20T18:30:00Z",
            "display_currency": "CNY",
            "subscriptions": [
              {
                "provider": "agy",
                "subscription_tag": "agy-pro",
                "active": true,
                "plan": "pro",
                "billing_model": "subscription",
                "history_samples": 42,
                "slots": [
                  {
                    "provider": "agy",
                    "subscription_tag": "agy-pro",
                    "quota_group": "gemini",
                    "slot": "7d",
                    "duration_minutes": 10080,
                    "maturity": "calibrated_active",
                    "warmup_progress": {
                      "days_observed": 8.0,
                      "days_required_advisory": 3.0,
                      "days_required_active": 7.0,
                      "delta_pp_observed": 50.0,
                      "delta_pp_required": 10.0,
                      "tasks_observed": 25,
                      "tasks_required": 10
                    },
                    "display_currency": "CNY",
                    "fx_rate": "7.0000",
                    "external_usage_suspected": true,
                    "conversion": {
                      "usd_per_1pp": "0.500000",
                      "display_per_1pp": "3.5000",
                      "conservative_usd_per_1pp": "0.450000",
                      "conservative_display_per_1pp": "3.1500"
                    },
                    "capacity": {
                      "latest_remaining_pp": "80.0000",
                      "window_100pp_api_usd": "50.0000",
                      "window_100pp_display": "350.00",
                      "remaining_api_usd": "40.0000",
                      "remaining_display": "280.00",
                      "projected_30d_capacity_usd": "214.2857",
                      "projected_30d_capacity_display": "1500.00"
                    },
                    "monthly_value": {
                      "monthly_fee_usd": "20.00",
                      "monthly_fee_display": "140.00",
                      "capacity_30d_value_multiplier": "10.714"
                    }
                  }
                ]
              }
            ]
          },
          "pacing": [
            {
              "provider": "agy",
              "subscription_tag": "agy-pro",
              "quota_group": "gemini",
              "maturity": "calibrated_active",
              "pacing_state": "behind",
              "raw_deviation_pp": -14.2,
              "effective_remaining_5h_pp": 62.0,
              "effective_remaining_7d_pp": 80.0,
              "reserve_exhausted": false,
              "burst_5h_guard": false,
              "daily_cut": { "d": "2026-12-20", "tz": "Asia/Shanghai", "s": 1, "e": 2, "b": 16.5, "a": 80.0, "r": 3, "f": 4 },
              "daily_cut_exceeded": false,
              "overflow_locked": false,
              "acceleration_allowed": true,
              "exposure": {
                "live_hold_count": 1,
                "unresolved_count": 0,
                "total_usd": "1.20",
                "total_5h_pp": "2.1",
                "total_7d_pp": "1.4"
              }
            }
          ],
          "spillover_active": true
        }
        """

        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        let agyTags = try XCTUnwrap(snap.subscriptionTags?["agy"])
        XCTAssertEqual(agyTags.activeTag, "agy-pro")
        XCTAssertEqual(agyTags.tags.count, 2)
        XCTAssertEqual(agyTags.untaggedBuckets.count, 1)
        XCTAssertEqual(agyTags.untaggedBuckets[0].bucket, "untagged-11223344")
        XCTAssertEqual(agyTags.untaggedBuckets[0].sampleCount, 7)

        let slot = try XCTUnwrap(snap.subscriptionEconomics?.subscriptions.first?.slots.first)
        XCTAssertEqual(slot.friendlyMaturityLabel, "自动节奏已启用")
        XCTAssertTrue(slot.externalUsageSuspected)
        XCTAssertEqual(slot.conversion?.formattedPer1pp(currency: .cny, fxRate: "7.0000", serverCurrency: "CNY"), "¥3.50")
        XCTAssertEqual(slot.conversion?.formattedPer1pp(currency: .usd, fxRate: "7.0000", serverCurrency: "CNY"), "$0.50")
        XCTAssertEqual(slot.capacity?.formattedRemaining(currency: .cny, fxRate: "7.0000", serverCurrency: "CNY"), "¥280.00")
        XCTAssertEqual(slot.capacity?.formattedRemaining(currency: .usd, fxRate: "7.0000", serverCurrency: "CNY"), "$40.00")

        let pacing = try XCTUnwrap(snap.pacing?.first)
        XCTAssertEqual(pacing.friendlyPacingLabel, "有富余 · 可优先分流")
        XCTAssertEqual(pacing.dailyCut?.safeBudgetPp ?? 0, 16.5, accuracy: 0.01)
        XCTAssertEqual(pacing.exposure?.liveHoldCount, 1)
        XCTAssertEqual(snap.spilloverActive, true)

        // CommandBuilder tests for subscription use / claim
        XCTAssertEqual(
            try CommandBuilder.subscriptionUse(stateDir: "/tmp/root", provider: "agy", tag: "agy-ultra-5x", routeId: "r1"),
            ["subscription", "use", "agy", "agy-ultra-5x", "--state-dir", "/tmp/root", "--json", "--route-id", "r1"]
        )
        XCTAssertEqual(
            try CommandBuilder.subscriptionClaim(stateDir: "/tmp/root", provider: "agy", untaggedTag: "untagged-11223344", targetTag: "agy-ultra-5x"),
            ["subscription", "claim", "agy", "untagged-11223344", "agy-ultra-5x", "--state-dir", "/tmp/root", "--json"]
        )
        XCTAssertThrowsError(try CommandBuilder.subscriptionUse(stateDir: "/tmp/root", provider: "", tag: "agy-pro"))
        XCTAssertThrowsError(try CommandBuilder.subscriptionClaim(stateDir: "/tmp/root", provider: "agy", untaggedTag: " ", targetTag: "agy-pro"))

        // Malformed optional Wave 3E-3H payloads never break ControlSnapshot decoding.
        let malformed = """
        {
          "state_root_id": "root-w3h-bad",
          "as_of": "2026-12-20T18:30:00Z",
          "policy": { "revision": "revbad", "source": "policy_file" },
          "slots": { "active": 0, "limit": 4, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {},
          "native_quota": {},
          "subscription_tags": "bad",
          "subscription_economics": 42,
          "pacing": { "wrong": true },
          "spillover_active": "yes"
        }
        """
        let degraded = try JSONDecoder().decode(ControlSnapshot.self, from: Data(malformed.utf8))
        XCTAssertEqual(degraded.stateRootId, "root-w3h-bad")
        XCTAssertNil(degraded.subscriptionTags)
        XCTAssertNil(degraded.subscriptionEconomics)
        XCTAssertNil(degraded.pacing)
        XCTAssertNil(degraded.spilloverActive)
    }

    @MainActor func testWave3HSubscriptionTagSwitchClaimAndVisualRendering() async throws {
        // 1. Demo mode tag switch & quarantine claim mutations
        let demoStore = dashboard(PolicyRunner(), demo: true)
        XCTAssertEqual(demoStore.quarantinedBuckets.count, 1)
        XCTAssertEqual(demoStore.badgeCount(for: .quota), 1)
        XCTAssertTrue(demoStore.attentionItems.contains { $0.badge == "待认领" })

        await demoStore.switchSubscriptionTag(provider: "agy", tag: "agy-ultra-5x")
        XCTAssertEqual(demoStore.snapshot?.subscriptionTags?["agy"]?.activeTag, "agy-ultra-5x")
        XCTAssertTrue(demoStore.statusNotice?.contains("agy-ultra-5x") == true)

        await demoStore.claimUntaggedBucket(provider: "agy", untaggedTag: "untagged:agy:a1b2c3d4", targetTag: "agy-ultra-5x")
        XCTAssertTrue(demoStore.quarantinedBuckets.isEmpty)
        XCTAssertEqual(demoStore.snapshot?.subscriptionTags?["agy"]?.tags.filter(\.active).count, 1)
        XCTAssertEqual(demoStore.snapshot?.subscriptionTags?["agy"]?.tags.first(where: { $0.tag == "agy-ultra-5x" })?.sampleCount, 24)

        // 2. Live CLI mock client tests for switchSubscriptionTag & claimUntaggedBucket + legacy error
        struct SubMockRunner: CLIProcessRunner {
            let legacy: Bool
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                if legacy {
                    if arguments.first == "--version" {
                        return ProcessOutput(exitCode: 0, stdout: Data("chancery 0.4.0-rc4\n".utf8), stderr: Data())
                    }
                    return ProcessOutput(
                        exitCode: 2,
                        stdout: Data(),
                        stderr: Data("chancery: error: argument command: invalid choice: 'subscription'\n".utf8)
                    )
                }
                if arguments.prefix(2) == ["subscription", "use"] {
                    let body = #"{"provider":"agy","active_tag":"agy-ultra-5x","previous_tag":"agy-pro","generation":4}"#
                    return ProcessOutput(exitCode: 0, stdout: Data(body.utf8), stderr: Data())
                }
                if arguments.prefix(2) == ["subscription", "claim"] {
                    let body = #"{"provider":"agy","claimed_bucket":"untagged-1122","target_tag":"agy-ultra-5x","merged_samples":6,"fingerprint_bound":true}"#
                    return ProcessOutput(exitCode: 0, stdout: Data(body.utf8), stderr: Data())
                }
                return ProcessOutput(exitCode: 1, stdout: Data(), stderr: Data("unexpected".utf8))
            }
        }
        let liveClient = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: "/tmp/chancery", stateDir: "/tmp/root"),
            runner: SubMockRunner(legacy: false)
        )
        let useRes = try await liveClient.switchSubscriptionTag(provider: "agy", tag: "agy-ultra-5x")
        XCTAssertEqual(useRes.activeTag, "agy-ultra-5x")
        let claimRes = try await liveClient.claimUntaggedBucket(provider: "agy", untaggedTag: "untagged-1122", targetTag: "agy-ultra-5x")
        XCTAssertEqual(claimRes.mergedSamples, 6)

        let legacyClient = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: "/tmp/chancery", stateDir: "/tmp/root"),
            runner: SubMockRunner(legacy: true)
        )
        do {
            _ = try await legacyClient.switchSubscriptionTag(provider: "agy", tag: "agy-ultra-5x")
            XCTFail("Expected legacyUnsupportedFeature error")
        } catch ControlClientError.legacyUnsupportedFeature(let feature, _) {
            XCTAssertEqual(feature, "切换订阅标签")
        }

        // 3. Offscreen visual rendering (and optional PNG export for exploratory UI inspection).
        let freshDemo = dashboard(PolicyRunner(), demo: true)
        let exportDir = ProcessInfo.processInfo.environment["CHANCERY_RENDER_SCREENSHOTS_DIR"]

        func renderAndOptionallySave<V: View>(_ view: V, name: String, width: CGFloat? = nil, fixedHeight: CGFloat? = nil) throws {
            let content = Group {
                if let width {
                    view.frame(width: width).padding(16).background(Color(nsColor: .windowBackgroundColor))
                } else {
                    view
                }
            }
            let hosting = NSHostingView(rootView: content)
            hosting.appearance = NSAppearance(named: .aqua)
            let targetWidth = width.map { $0 + 32 } ?? 376
            let initialFitting = hosting.fittingSize
            // Assert layout does not blow out horizontally past requested width (+ tolerance for padding).
            if let width {
                XCTAssertLessThanOrEqual(
                    ceil(initialFitting.width),
                    width + 40,
                    "View \(name) overflowed horizontal width \(width): fittingSize=\(initialFitting)"
                )
            }
            let renderWidth = max(targetWidth, ceil(initialFitting.width))
            // Two-pass sizing so wrapped VStacks compute their full constrained-width height cleanly.
            hosting.frame = NSRect(x: 0, y: 0, width: renderWidth, height: fixedHeight ?? 12_000)
            hosting.layoutSubtreeIfNeeded()
            let constrainedFitting = hosting.fittingSize
            let renderHeight = fixedHeight ?? max(200, ceil(constrainedFitting.height))
            hosting.frame = NSRect(x: 0, y: 0, width: renderWidth, height: renderHeight)
            hosting.layoutSubtreeIfNeeded()
            XCTAssertGreaterThan(renderHeight, 150)

            if let exportDir, !exportDir.isEmpty {
                let window = NSWindow(
                    contentRect: hosting.frame,
                    styleMask: [.borderless],
                    backing: .buffered,
                    defer: false
                )
                window.appearance = NSAppearance(named: .aqua)
                window.contentView = hosting
                hosting.layoutSubtreeIfNeeded()
                let rep = try XCTUnwrap(hosting.bitmapImageRepForCachingDisplay(in: hosting.bounds))
                hosting.cacheDisplay(in: hosting.bounds, to: rep)
                let png = try XCTUnwrap(rep.representation(using: .png, properties: [:]))
                let url = URL(fileURLWithPath: exportDir).appendingPathComponent("\(name).png")
                try png.write(to: url)
                window.contentView = nil
            }
        }

        try renderAndOptionallySave(QuotaAndBudgetTabView(store: freshDemo), name: "w3h_quota_wide_cny", width: 920)
        try renderAndOptionallySave(QuotaAndBudgetTabView(store: freshDemo), name: "w3h_quota_narrow_cny", width: 460)
        freshDemo.displayCurrency = .usd
        try renderAndOptionallySave(QuotaAndBudgetTabView(store: freshDemo), name: "w3h_quota_wide_usd", width: 920)
        freshDemo.displayCurrency = .cny

        // Stress test: spillover active + pause alert + long tag/bucket names + unresolved exposure.
        let now = Date()
        let base = SampleSnapshot.make(now: now)
        let stressSnap = ControlSnapshot(
            contractVersion: base.contractVersion,
            stateRootId: base.stateRootId,
            asOf: base.asOf,
            health: base.health,
            policy: base.policy,
            slots: base.slots,
            tasks: base.tasks,
            waitingForApproval: 0,
            recentUsage: base.recentUsage,
            taskUsage: base.taskUsage,
            programs: base.programs,
            nativeQuota: base.nativeQuota,
            quotaScope: base.quotaScope,
            pricing: base.pricing,
            quotaAlerts: [
                QuotaAlert(provider: "codex", quotaGroup: "default", level: "pause", action: "save_checkpoint_and_pause", window: "7d", left: 4.2),
            ],
            resources: base.resources,
            capacityCalibration: base.capacityCalibration,
            allocationRecommendations: base.allocationRecommendations,
            subscriptionTags: [
                "agy": ProviderSubscriptionTags(
                    activeTag: "untagged-extreme-long-quarantine-bucket-9988776655",
                    quarantined: true,
                    generation: 5,
                    tags: [
                        SubscriptionTagItem(tag: "agy-enterprise-ultra-5x-primary", plan: "ultra", active: false, sampleCount: 120),
                        SubscriptionTagItem(tag: "agy-personal-pro-backup", plan: "pro", active: false, sampleCount: 45),
                        SubscriptionTagItem(tag: "agy-team-overflow-pool", plan: "pro", active: false, sampleCount: 12),
                    ],
                    untaggedBuckets: [
                        UntaggedBucketItem(bucket: "untagged-extreme-long-quarantine-bucket-9988776655", observedPlan: "ultra", hasFingerprint: true, sampleCount: 14, active: true),
                    ]
                ),
            ],
            subscriptionEconomics: base.subscriptionEconomics,
            pacing: [
                TagPacingView(
                    provider: "codex",
                    subscriptionTag: "codex-plus",
                    quotaGroup: "default",
                    maturity: "calibrated_active",
                    pacingState: "ahead",
                    rawDeviationPp: 18.5,
                    effectiveRemaining7dPp: 4.2,
                    reserveExhausted: true,
                    burst5hGuard: true,
                    dailyCut: PacingDailyCutView(localDate: "2026-12-20", safeBudgetPp: 0.0, anchorRemaining7dPp: 4.2),
                    dailyCutExceeded: true,
                    overflowLocked: false,
                    accelerationAllowed: false,
                    exposure: PacingExposureView(liveHoldCount: 2, unresolvedCount: 1, totalUsd: "3.45", total5hPp: "4.1", total7dPp: "3.8")
                ),
            ],
            spilloverActive: true
        )
        let stressStore = dashboard(PolicyRunner(), demo: true)
        stressStore.snapshot = stressSnap
        try renderAndOptionallySave(QuotaAndBudgetTabView(store: stressStore), name: "w3h_quota_stress_narrow", width: 460)
        try renderAndOptionallySave(MenuBarPopoverView(store: stressStore), name: "w3h_popover_stress")
    }

    @MainActor func testWave4NativeCnyBudgetChannelsDecimalBarsAndCommands() throws {
        // 1. Decode control_capabilities, api_channels, and native CNY CostBudgetWindow fields.
        let json = """
        {
          "contract_version": "control-plane/1",
          "state_root_id": "11111111-1111-1111-1111-111111111111",
          "as_of": "2026-12-21T08:00:00Z",
          "control_capabilities": {
            "cny_native_budget": true,
            "api_channels": true,
            "cc_switch_channel_tracking": true,
            "channel_claims": true,
            "ungrounded_gap_estimation": true
          },
          "health": { "status": "ok" },
          "policy": {
            "revision": "rev123",
            "source": "policy_file",
            "budgets": {
              "grok": {
                "max_cost_cny_7d": "50.00",
                "max_cost_cny_month": "100.00",
                "cost_basis": "adjusted",
                "timezone": "Asia/Shanghai"
              }
            }
          },
          "slots": { "active": 0, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {
            "grok": {
              "runs_24h": 4,
              "cost_budget": {
                "state": "ok",
                "coverage": "estimated_gaps",
                "windows": {
                  "month": {
                    "period": "month",
                    "state": "ok",
                    "coverage": "estimated_gaps",
                    "budget_currency": "CNY",
                    "limit_amount": "100.00",
                    "grounded_amount": "12.50",
                    "estimated_ungrounded_amount": "2.50",
                    "accounted_amount": "15.00",
                    "reserved_amount": "5.00",
                    "unresolved_amount": "1.00",
                    "available_amount": "79.00",
                    "ungrounded_op_count": 2,
                    "ungrounded_warning": true,
                    "ungrounded_estimation_basis": "historical_op_mean",
                    "channel_breakdown": [
                      { "tag": "primary", "kind": "third_party", "display_name": "Grok 主力渠道", "pricing_mode": "cny_per_official_usd", "multiplier": "0.03", "priced_records": 3, "base_usd": "333.33", "cash_cny": "10.00", "cash_usd": "1.50" },
                      { "tag": "primary", "kind": "third_party", "display_name": "Grok 主力渠道", "pricing_mode": "cny_per_official_usd", "multiplier": "0.05", "priced_records": 2, "base_usd": "50.00", "cash_cny": "2.50", "cash_usd": "0.37" },
                      { "tag": "backup", "kind": "third_party", "display_name": "Grok 备用渠道", "pricing_mode": "cny_per_official_usd", "multiplier": "0.10", "priced_records": 1, "base_usd": "25.00", "cash_cny": "2.50", "cash_usd": "0.37" }
                    ]
                  }
                }
              }
            }
          },
          "task_usage": [],
          "programs": {},
          "native_quota": {},
          "api_channels": {
            "grok": {
              "generation": 2,
              "active_tag": "primary",
              "active_kind": "third_party",
              "active_display_name": "Grok 主力渠道",
              "active_pricing_mode": "cny_per_official_usd",
              "active_multiplier": "0.03",
              "binding_state": "matched",
              "binding_source": "cc_switch",
              "profiles": [
                { "tag": "primary", "kind": "third_party", "display_name": "Grok 主力渠道", "pricing_mode": "cny_per_official_usd", "multiplier": "0.03", "bound": true, "is_default": true },
                { "tag": "backup", "kind": "third_party", "display_name": "Grok 备用渠道", "pricing_mode": "cny_per_official_usd", "multiplier": "0.10", "bound": false, "is_default": false }
              ],
              "quarantined": [
                { "bucket": "unchanneled:grok:aabbcc1122", "count": 1, "status": "quarantined", "source": "cc_switch" }
              ]
            }
          }
        }
        """
        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.controlCapabilities?.cnyNativeBudget, true)
        XCTAssertEqual(snap.apiChannels?["grok"]?.activeMultiplier, "0.03")
        XCTAssertEqual(snap.apiChannels?["grok"]?.quarantined.first?.bucket, "unchanneled:grok:aabbcc1122")

        // 2. Exact Decimal cashBarSegments & unique breakdown IDs across mid-window multiplier edits.
        let win = try XCTUnwrap(snap.recentUsage["grok"]?.costBudget?.windows?.first)
        XCTAssertEqual(win.effectiveBudgetCurrency, .cny)
        XCTAssertEqual(win.ungroundedOpCount, 2)
        let bd = try XCTUnwrap(win.channelBreakdown)
        XCTAssertEqual(bd.count, 3)
        XCTAssertEqual(bd[0].records, 3)
        XCTAssertEqual(bd[0].officialUsd, "333.33")
        XCTAssertEqual(Set(bd.map(\.id)).count, 3, "mid-window multiplier change must produce distinct ForEach IDs")
        XCTAssertEqual(win.formattedZero(currency: .usd, fallbackFXRate: nil), "¥0", "must never show $0 alongside ¥100 when FX is absent")
        let segs = win.cashBarSegments
        XCTAssertEqual(segs.grounded, 0.125, accuracy: 0.0001)
        XCTAssertEqual(segs.pending, 0.075, accuracy: 0.0001)
        XCTAssertEqual(segs.unresolved, 0.01, accuracy: 0.0001)

        // 2b. Unbudgeted window with ungrounded_op_count > 0 must NOT show false "$0.00", and anonymous gaps show warning.
        let unbudgetedWin = CostBudgetWindow(
            period: "24h", limitUsd: nil, spentUsd: nil, remainingUsd: nil, status: nil,
            state: "unknown", coverage: "estimated_gaps", ungroundedOpCount: 3, ungroundedWarning: true
        )
        XCTAssertFalse(unbudgetedWin.pricingWarning?.contains("$0") ?? true)
        let anonGapWin = CostBudgetWindow(
            period: "month", limitUsd: nil, spentUsd: nil, remainingUsd: nil, status: nil,
            state: "ok", coverage: "estimated_gaps", budgetCurrency: "CNY", limitAmount: "100.00",
            ungroundedOpCount: 0, ungroundedWarning: true
        )
        XCTAssertNotNil(anonGapWin.pricingWarning)

        // 3. BudgetForm CNY 2-decimal validation.
        var cnyForm = BudgetForm(provider: "grok", defaultCurrency: .cny)
        cnyForm.maxCostMonth = "100.00"
        cnyForm.maxCost7d = "50.00"
        XCTAssertNil(cnyForm.error)
        let cnyReq = cnyForm.request(clear: false)
        XCTAssertEqual(cnyReq.maxCostCnyMonth, "100.00")
        XCTAssertEqual(cnyReq.maxCostCny7d, "50.00")
        XCTAssertNil(cnyReq.maxCostUsdMonth)
        cnyForm.maxCost7d = "50.005"
        XCTAssertEqual(cnyForm.error, "人民币金额最多支持 18 位整数和 2 位小数")

        // 4. CommandBuilder flags for native CNY budget, per-period clear, channel bind/claim, and policy channel set.
        let budCmd = CommandBuilder.budgetUpdate(
            stateDir: "root",
            request: BudgetUpdateRequest(provider: "grok", maxCostCnyMonth: "100.00", clearCost7d: true, expectedRevision: "rev123"),
            apply: true
        )
        XCTAssertTrue(budCmd.contains("--max-cost-cny-month"))
        XCTAssertTrue(budCmd.contains("100.00"))
        XCTAssertTrue(budCmd.contains("--clear-cost-7d"))
        XCTAssertTrue(budCmd.contains("--apply"))

        XCTAssertEqual(
            try CommandBuilder.channelBind(stateDir: "root", provider: "grok", tag: "primary", expectedGeneration: 2),
            ["channel", "bind", "grok", "primary", "--state-dir", "root", "--json", "--expected-generation", "2"]
        )
        XCTAssertEqual(
            try CommandBuilder.channelClaim(stateDir: "root", provider: "grok", bucket: "unchanneled:grok:aabbcc1122", targetTag: "backup", expectedGeneration: 2, apply: false),
            ["channel", "claim", "grok", "unchanneled:grok:aabbcc1122", "backup", "--state-dir", "root", "--json", "--expected-generation", "2"]
        )
        XCTAssertEqual(
            try CommandBuilder.channelClaim(stateDir: "root", provider: "grok", bucket: "unchanneled:grok:aabbcc1122", targetTag: "backup", expectedGeneration: 2, apply: true),
            ["channel", "claim", "grok", "unchanneled:grok:aabbcc1122", "backup", "--state-dir", "root", "--json", "--expected-generation", "2", "--apply"]
        )
        let chSetCmd = try CommandBuilder.policyChannelSet(
            stateDir: "root", provider: "grok", tag: "primary", kind: "third_party",
            pricingMode: "cny_per_official_usd", multiplier: "0.05", displayName: "Grok 主力渠道",
            expectedRevision: "rev123", apply: true
        )
        XCTAssertEqual(Array(chSetCmd.prefix(5)), ["policy", "channel", "set", "grok", "primary"])
        XCTAssertTrue(chSetCmd.contains("--multiplier") && chSetCmd.contains("0.05") && chSetCmd.contains("--apply"))

        // 5. effectiveDisplayCurrency stays CNY for native CNY budgets even when FX rate is absent or user picks USD.
        let store = dashboard(PolicyRunner(), demo: false)
        store.snapshot = snap // Note: snap.pricing is nil (no FX rate)
        XCTAssertNil(store.activeFXRate)
        XCTAssertEqual(store.effectiveDisplayCurrency, .cny)
        store.displayCurrency = .usd
        XCTAssertEqual(store.effectiveDisplayCurrency, .cny)

        // 6. Demo snapshot showcases both Grok & DSH ¥100/¥50 CNY budgets and keeps PAYG out of nativeQuota.
        let demoSnap = SampleSnapshot.make(now: Date())
        XCTAssertEqual(demoSnap.policy.effectiveBudgets["grok"]?.maxCostCnyMonth, "100.00")
        XCTAssertEqual(demoSnap.policy.effectiveBudgets["grok"]?.maxCostCny7d, "50.00")
        XCTAssertEqual(demoSnap.policy.effectiveBudgets["dsh"]?.maxCostCnyMonth, "100.00")
        XCTAssertEqual(demoSnap.policy.effectiveBudgets["dsh"]?.maxCostCny7d, "50.00")
        XCTAssertNil(demoSnap.nativeQuota["grok"])
        XCTAssertNil(demoSnap.nativeQuota["dsh"])
        XCTAssertNotNil(demoSnap.apiChannels?["grok"])
        XCTAssertNotNil(demoSnap.apiChannels?["dsh"])
    }

    @MainActor func testWave5Phase1DisplayNamesTiersProviderBindingsFallbackAndAutoRefresh() async throws {
        // 1. SubscriptionTierDisplay distinguishes Pro 200 vs Pro 100 and formats monthly fee cleanly.
        XCTAssertEqual(SubscriptionTierDisplay.friendlyPlanLabel("pro_200"), "Pro 200")
        XCTAssertEqual(SubscriptionTierDisplay.friendlyPlanLabel("pro_100"), "Pro 100")
        XCTAssertEqual(SubscriptionTierDisplay.friendlyPlanLabel("ultra_5x"), "Ultra 5x")
        XCTAssertEqual(SubscriptionTierDisplay.compactMonthlyFeeLabel(amount: "200.00", currency: "USD"), "$200/月")
        XCTAssertEqual(SubscriptionTierDisplay.compactMonthlyFeeLabel(amount: "100.00", currency: "USD"), "$100/月")
        XCTAssertEqual(SubscriptionTierDisplay.compactMonthlyFeeLabel(amount: "20.50", currency: "USD"), "$20.50/月")
        XCTAssertEqual(
            SubscriptionTierDisplay.tierAndFeeSummary(plan: "pro_200", monthlyFee: "200.00", currency: "USD"),
            "Pro 200 · $200/月"
        )
        XCTAssertEqual(
            SubscriptionTierDisplay.compactHeaderBadge(plan: "pro_100", monthlyFee: "100.00", currency: "USD"),
            "Pro 100"
        )

        // 2. Decode display_name (preserving spaces & literal hyphens verbatim!) and provider_bindings.
        let json = """
        {
          "contract_version": "control-plane/1",
          "control_capabilities": {
            "dynamic_provider_bindings": true,
            "private_local_labels": true
          },
          "state_root_id": "root-w5",
          "as_of": "2026-12-22T09:00:00Z",
          "policy": {
            "revision": "rev-w5",
            "source": "committed"
          },
          "resources": {
            "subscriptions": [
              {
                "id": "bonde-james",
                "provider": "codex",
                "display_name": "Bonde James",
                "plan": { "configured": "pro_200", "observed": "pro", "status": "matched" },
                "billing_model": "subscription",
                "monthly_fee": { "amount": "200.00", "currency": "USD" }
              },
              {
                "id": "team-alpha",
                "provider": "codex",
                "display_name": "team-alpha",
                "plan": { "configured": "pro_100", "observed": "pro", "status": "matched" },
                "billing_model": "subscription",
                "monthly_fee": { "amount": "100.00", "currency": "USD" }
              }
            ]
          },
          "slots": { "active": 0, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {},
          "native_quota": {
            "codex": {
              "freshness": "unobserved",
              "reason": "cc_switch_card_changed",
              "groups": []
            }
          },
          "subscription_tags": {
            "codex": {
              "provider": "codex",
              "active_tag": "bonde-james",
              "active_display_name": "Bonde James",
              "quarantined": false,
              "tags": [
                {
                  "tag": "bonde-james",
                  "display_name": "Bonde James",
                  "declared": true,
                  "active": true,
                  "plan": "pro_200",
                  "monthly_fee": "200.00",
                  "currency": "USD",
                  "sample_count": 21
                },
                {
                  "tag": "team-alpha",
                  "display_name": "team-alpha",
                  "declared": true,
                  "active": false,
                  "plan": "pro_100",
                  "monthly_fee": "100.00",
                  "currency": "USD",
                  "sample_count": 5
                }
              ],
              "untagged_buckets": []
            }
          },
          "provider_bindings": {
            "codex": {
              "provider": "codex",
              "cc_status": "active_card",
              "cc_card_short_id": "abc1234567",
              "cc_category": "official",
              "cc_mode_hint": "subscription",
              "billing_model": "subscription",
              "subscription_tag": "bonde-james",
              "plan": "pro_200",
              "monthly_fee": "200.00",
              "currency": "USD",
              "binding_changed": true,
              "invalidation_reason": "cc_switch_card_changed",
              "display_name": "Bonde James",
              "display_source": "cc_switch"
            }
          }
        }
        """
        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.controlCapabilities?.dynamicProviderBindings, true)
        XCTAssertEqual(snap.controlCapabilities?.privateLocalLabels, true)
        XCTAssertEqual(snap.resources?.subscriptions.first?.effectiveDisplayName, "Bonde James")
        XCTAssertEqual(snap.resources?.subscriptions.first?.plan?.configured, "pro_200")
        XCTAssertEqual(snap.resources?.subscriptions.first?.monthlyFee?.amount, "200.00")
        XCTAssertEqual(snap.resources?.subscriptions.last?.effectiveDisplayName, "team-alpha")
        XCTAssertEqual(snap.resources?.subscriptions.last?.plan?.configured, "pro_100")
        XCTAssertEqual(snap.subscriptionTags?["codex"]?.activeDisplayName, "Bonde James")
        XCTAssertEqual(snap.subscriptionTags?["codex"]?.displayName(for: "team-alpha"), "team-alpha")
        XCTAssertEqual(snap.providerBindings?["codex"]?.displayName, "Bonde James")
        XCTAssertEqual(snap.providerBindings?["codex"]?.invalidationReason, "cc_switch_card_changed")

        // 3. CommandBuilder emits `--local-labels` when requested and client retries cleanly & caches older CLI binary.
        XCTAssertEqual(
            CommandBuilder.controlSnapshot(stateDir: "root", localLabels: true),
            ["control", "--state-dir", "root", "--json", "--local-labels"]
        )

        ChanceryControlClient.resetLocalLabelsCacheForTests()
        actor LocalLabelsFallbackRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                if arguments.contains("--local-labels") {
                    return ProcessOutput(
                        exitCode: 2,
                        stdout: Data(),
                        stderr: Data("chancery control: error: unrecognized arguments: --local-labels\n".utf8)
                    )
                }
                return snapshotFixture("older-cli-ok")
            }
        }
        let fallbackRunner = LocalLabelsFallbackRunner()
        let fallbackClient = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: "/tmp/chancery-older-local-labels", stateDir: "/tmp/root"),
            runner: fallbackRunner
        )
        let fallbackResult = try await fallbackClient.fetchSnapshotWithMode()
        XCTAssertFalse(fallbackResult.mode.isLegacy)
        XCTAssertEqual(fallbackResult.snapshot.policy.revision, "older-cli-ok")
        // Second call against the same older binary must skip --local-labels immediately (only 1 extra call).
        _ = try await fallbackClient.fetchSnapshotWithMode()
        let fallbackCalls = await fallbackRunner.calls
        XCTAssertEqual(fallbackCalls.count, 3)
        XCTAssertTrue(fallbackCalls[0].contains("--local-labels"))
        XCTAssertFalse(fallbackCalls[1].contains("--local-labels"))
        XCTAssertFalse(fallbackCalls[2].contains("--local-labels"))

        // 4. External CC Switch change triggers snapshot fetch AND one-shot auto quota refresh,
        //    and clears token on fresh refresh / PAYG detour so revisiting a card still auto-refreshes.
        let freshJson = json
            .replacingOccurrences(of: "\"freshness\": \"unobserved\"", with: "\"freshness\": \"fresh\"")
            .replacingOccurrences(of: "\"reason\": \"cc_switch_card_changed\"", with: "\"reason\": null")
            .replacingOccurrences(of: "\"invalidation_reason\": \"cc_switch_card_changed\"", with: "\"invalidation_reason\": null")
            .replacingOccurrences(of: "\"binding_changed\": true", with: "\"binding_changed\": false")
        actor AutoRefreshRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            let changedJSON: String
            let freshJSON: String
            init(changedJSON: String, freshJSON: String) {
                self.changedJSON = changedJSON
                self.freshJSON = freshJSON
            }
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                if arguments.contains("--refresh-quota") {
                    return fixture(freshJSON)
                }
                return fixture(changedJSON)
            }
        }
        let autoRunner = AutoRefreshRunner(changedJSON: json, freshJSON: freshJson)
        let store = dashboard(autoRunner, demo: false)
        await store.handleExternalCCSwitchChange()
        for _ in 0..<50 {
            let count = await autoRunner.calls.count
            if count >= 2 { break }
            try await Task.sleep(for: .milliseconds(20))
        }
        // Revisiting after fresh refresh must auto-refresh again (token cleared by fresh refresh).
        await store.handleExternalCCSwitchChange()
        for _ in 0..<50 {
            let count = await autoRunner.calls.count
            if count >= 4 { break }
            try await Task.sleep(for: .milliseconds(20))
        }
        let autoCalls = await autoRunner.calls
        XCTAssertEqual(autoCalls.count, 4)
        XCTAssertTrue(autoCalls[1].contains("--refresh-quota"))
        XCTAssertTrue(autoCalls[3].contains("--refresh-quota"))
    }

    @MainActor func testWave5Phase2ProviderBindingConflictMultiplierGateSubscriptionOverlayAndChannelSetup() async throws {
        // 1. Decode Phase 2 ProviderBindingSummary fields & ApiChannelSummary unconfigured state.
        let json = """
        {
          "contract_version": "control-plane/1",
          "control_capabilities": {
            "cny_native_budget": true,
            "api_channels": true,
            "cc_switch_channel_tracking": true,
            "dynamic_provider_bindings": true,
            "private_local_labels": true
          },
          "state_root_id": "root-w5p2",
          "as_of": "2026-12-22T12:00:00Z",
          "policy": { "revision": "rev-p2-001", "source": "policy_file" },
          "slots": { "active": 0, "uncertain": 0, "providers": {} },
          "tasks": [],
          "waiting_for_approval": 0,
          "recent_usage": {},
          "programs": {},
          "native_quota": {
            "codex": { "freshness": "unobserved", "reason": "cc_switch_payg_mode", "groups": [] },
            "agy": { "freshness": "unobserved", "reason": "cc_switch_card_changed", "groups": [] }
          },
          "api_channels": {
            "codex": {
              "generation": 0,
              "active_tag": "unconfigured",
              "binding_state": "unconfigured",
              "binding_source": "cc_switch",
              "profiles": [],
              "quarantined": []
            }
          },
          "provider_bindings": {
            "codex": {
              "provider": "codex",
              "cc_status": "active_card",
              "cc_card_short_id": "cist123456",
              "cc_category": "third_party",
              "cc_mode_hint": "payg",
              "cc_cost_multiplier_hint": "0.03",
              "billing_model": "payg",
              "billing_source": "cc_switch",
              "binding_generation": 3,
              "api_channel_tag": "unconfigured",
              "binding_changed": true,
              "invalidation_reason": "cc_switch_payg_mode",
              "conflict_reason": null,
              "multiplier_confirmed": false,
              "cash_budget_configured": false,
              "budget_reminder": false,
              "display_name": "CIST API",
              "display_source": "cc_switch"
            },
            "agy": {
              "provider": "agy",
              "cc_status": "active_card",
              "cc_card_short_id": "agy9999999",
              "cc_category": "official",
              "cc_mode_hint": "subscription",
              "billing_model": "unknown",
              "billing_source": "conflict",
              "binding_generation": 2,
              "binding_changed": true,
              "invalidation_reason": "cc_switch_card_changed",
              "conflict_reason": "native_mode_mismatch",
              "multiplier_confirmed": true,
              "cash_budget_configured": false,
              "budget_reminder": false,
              "display_name": "AGY Pro",
              "display_source": "cc_switch"
            }
          }
        }
        """
        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        let codexBinding = try XCTUnwrap(snap.providerBindings?["codex"])
        XCTAssertEqual(codexBinding.billingModel, "payg")
        XCTAssertEqual(codexBinding.billingSource, "cc_switch")
        XCTAssertEqual(codexBinding.bindingGeneration, 3)
        XCTAssertFalse(codexBinding.multiplierConfirmed)
        XCTAssertTrue(codexBinding.needsMultiplierConfirmation)
        XCTAssertFalse(codexBinding.hasBindingConflict)
        XCTAssertEqual(codexBinding.ccCostMultiplierHint, "0.03")

        let agyBinding = try XCTUnwrap(snap.providerBindings?["agy"])
        XCTAssertEqual(agyBinding.billingModel, "unknown")
        XCTAssertEqual(agyBinding.conflictReason, "native_mode_mismatch")
        XCTAssertTrue(agyBinding.hasBindingConflict)
        XCTAssertTrue(agyBinding.friendlyConflictLabel?.contains("原生登录态") == true)

        let codexChannel = try XCTUnwrap(snap.apiChannels?["codex"])
        XCTAssertTrue(codexChannel.isAlertState)
        XCTAssertTrue(codexChannel.friendlyLabel.contains("待确认倍率"))

        // 2. CommandBuilder.policySubscriptionSet preserves spaces and literal hyphens verbatim.
        let subReq = SubscriptionPolicyUpdateRequest(
            provider: "codex",
            tag: "bonde-james",
            plan: "pro_200",
            displayName: "Bonde James",
            monthlyFee: "200",
            currency: "USD",
            expectedRevision: "rev-p2-001"
        )
        let previewArgs = try CommandBuilder.policySubscriptionSet(stateDir: "root", request: subReq, apply: false)
        XCTAssertEqual(
            previewArgs,
            [
                "policy", "subscription", "set", "codex", "bonde-james",
                "--state-dir", "root", "--json",
                "--plan", "pro_200",
                "--display-name", "Bonde James",
                "--monthly-fee", "200",
                "--currency", "USD",
            ]
        )
        let applyArgs = try CommandBuilder.policySubscriptionSet(stateDir: "root", request: subReq, apply: true)
        XCTAssertEqual(applyArgs, previewArgs + ["--expected-revision", "rev-p2-001", "--apply"])

        let hyphenReq = SubscriptionPolicyUpdateRequest(
            provider: "codex", tag: "team-alpha", plan: "pro_100", displayName: "team-alpha",
            monthlyFee: "100", currency: "USD"
        )
        let hyphenArgs = try CommandBuilder.policySubscriptionSet(stateDir: "root", request: hyphenReq, apply: false)
        XCTAssertTrue(hyphenArgs.contains("team-alpha"))

        XCTAssertThrowsError(try CommandBuilder.policySubscriptionSet(
            stateDir: "root",
            request: SubscriptionPolicyUpdateRequest(provider: "codex", tag: "bonde-james", plan: "pro_200", monthlyFee: "0"),
            apply: false
        ))

        // 3. Attention items & quota badge surface both binding conflict (.critical) and multiplier gate (.warning).
        actor Phase2Runner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            let snapshotJSON: String
            init(snapshotJSON: String) { self.snapshotJSON = snapshotJSON }
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                if arguments.first == "control" {
                    return fixture(snapshotJSON)
                }
                if arguments.starts(with: ["policy", "subscription", "set"]) {
                    if arguments.contains("--apply") {
                        return fixture(#"{"state_root":"root","revision":"rev-p2-002","source":"policy_edit"}"#)
                    }
                    return fixture(#"{"schema":"policy-preview/1","operation":"subscription","applied":false,"base_revision":"rev-p2-001","changed":true}"#)
                }
                if arguments.starts(with: ["policy", "channel", "set"]) {
                    if arguments.contains("--apply") {
                        return fixture(#"{"state_root":"root","revision":"rev-p2-003","source":"policy_edit"}"#)
                    }
                    return fixture(#"{"schema":"policy-preview/1","operation":"channel","applied":false,"base_revision":"rev-p2-001","changed":true}"#)
                }
                if arguments.starts(with: ["channel", "bind"]) {
                    return fixture(#"{"provider":"codex","tag":"cist","source":"cc_switch","short_id":"cist123456","generation":1,"status":"bound"}"#)
                }
                return fixture("{}")
            }
        }

        let p2Runner = Phase2Runner(snapshotJSON: json)
        let store = dashboard(p2Runner, demo: false)
        await store.refreshSnapshot()
        // Conflict & PAYG modes must NOT trigger auto quota refresh probes.
        try await Task.sleep(for: .milliseconds(60))
        let afterLoadCalls = await p2Runner.calls
        XCTAssertEqual(afterLoadCalls.count, 1, "conflict and PAYG providers must not auto-probe native subscription quota")

        XCTAssertTrue(store.attentionItems.contains(where: { $0.id == "binding-conflict-agy" && $0.severity == .critical }))
        XCTAssertTrue(store.attentionItems.contains(where: { $0.id == "multiplier-gate-codex" && $0.severity == .warning }))
        XCTAssertGreaterThanOrEqual(store.badgeCount(for: .quota), 2)

        // 4. Subscription overlay preview -> CAS apply round-trip.
        store.openSubscriptionOverlaySheet(provider: "codex", tag: "bonde-james")
        XCTAssertEqual(store.activeSheet, .subscriptionOverlay(provider: "codex", tag: "bonde-james"))
        await store.previewSubscriptionOverlay(subReq)
        XCTAssertEqual(store.pendingSubscriptionPreview?.baseRevision, "rev-p2-001")
        XCTAssertEqual(store.pendingSubscriptionPreview?.changed, true)
        await store.applyPendingSubscriptionOverlay(current: subReq)
        XCTAssertNil(store.subscriptionOverlayError)
        XCTAssertNil(store.activeSheet)

        // 5. 1-click createAndBindApiChannel previews policy channel set --default, applies, then binds CC Switch card.
        await store.createAndBindApiChannel(
            provider: "codex",
            tag: "cist",
            kind: "third_party",
            pricingMode: "cny_per_official_usd",
            multiplier: "0.03",
            displayName: "CIST API",
            expectedCardShortId: "cist123456",
            expectedBindingGeneration: 3
        )
        XCTAssertNil(store.channelActionError)
        let allCalls = await p2Runner.calls
        XCTAssertTrue(allCalls.contains(where: { $0.starts(with: ["policy", "channel", "set", "codex", "cist"]) && $0.contains("--default") && !$0.contains("--apply") }))
        XCTAssertTrue(allCalls.contains(where: { $0.starts(with: ["policy", "channel", "set", "codex", "cist"]) && $0.contains("--apply") && $0.contains("--expected-revision") }))
        XCTAssertTrue(allCalls.contains(where: {
            $0.starts(with: ["channel", "bind", "codex", "cist"])
                && $0.contains("--expected-card-short-id")
                && $0.contains("cist123456")
                && $0.contains("--expected-binding-generation")
                && $0.contains("3")
        }))

        // 6. Render Phase 2 sheets & views cleanly without crash.
        let subWindow = formWindow(SubscriptionOverlaySheet(store: store, provider: "codex", initialTag: "bonde-james"))
        subWindow.orderOut(nil)
        let chWindow = formWindow(ApiChannelSheet(store: store, provider: "codex"))
        chWindow.orderOut(nil)
        let quotaImg = ImageRenderer(content: QuotaAndBudgetTabView(store: store).frame(width: 820))
        XCTAssertNotNil(quotaImg.nsImage)
        let popImg = ImageRenderer(content: MenuBarPopoverView(store: store))
        XCTAssertNotNil(popImg.nsImage)
    }
}

extension ControlCoreTests {
    func testWave5ReviewChannelBindPinsCardAndBindingGeneration() throws {
        let base = ["channel", "bind", "codex", "third-party", "--state-dir", "root", "--json"]
        XCTAssertEqual(
            try CommandBuilder.channelBind(stateDir: "root", provider: "codex", tag: "third-party"),
            base
        )
        XCTAssertEqual(
            try CommandBuilder.channelBind(
                stateDir: "root", provider: "codex", tag: "third-party",
                expectedCardShortId: "cist123456"
            ),
            base + ["--expected-card-short-id", "cist123456"]
        )
        XCTAssertEqual(
            try CommandBuilder.channelBind(
                stateDir: "root", provider: "codex", tag: "third-party",
                expectedBindingGeneration: 7
            ),
            base + ["--expected-binding-generation", "7"]
        )
        XCTAssertEqual(
            try CommandBuilder.channelBind(
                stateDir: "root", provider: "codex", tag: "third-party",
                expectedGeneration: 2,
                expectedCardShortId: "cist123456",
                expectedBindingGeneration: 7
            ),
            base + [
                "--expected-generation", "2",
                "--expected-card-short-id", "cist123456",
                "--expected-binding-generation", "7",
            ]
        )
        XCTAssertEqual(
            try CommandBuilder.channelBind(
                stateDir: "root", provider: "codex", tag: "third-party",
                expectedCardShortId: "  ", expectedBindingGeneration: 0
            ),
            base + ["--expected-binding-generation", "0"]
        )
    }

    func testWave5ReviewThirdPartyPricingRestrictions() {
        for (provider, category, billing) in [
            ("codex", nil, "payg"),
            ("agy", nil, "payg"),
            ("kimi", "custom", nil),
            ("codex", "third_party", "payg"),
            ("grok", "custom", "payg"),
            ("dsh", "custom", nil),
            ("grok", "third_party", "payg"),
            ("dsh", "third_party", nil),
            ("grok", "THIRD_PARTY", "payg"),
            ("dsh", "THIRD_PARTY", nil),
            ("codex", nil, "subscription"),
        ] {
            XCTAssertTrue(
                ChannelFormRules.isThirdPartyCard(
                    provider: provider, ccCategory: category, billingModel: billing
                ),
                "\(provider)/\(category ?? "nil")/\(String(describing: billing))"
            )
        }
        for (provider, category, billing) in [
            ("codex", "official", "payg"),
            ("agy", "official", "subscription"),
            ("kimi", "official", "payg"),
            ("dsh", nil, "payg"),
            ("grok", nil, "payg"),
            ("dsh", "official", "payg"),
            ("grok", "official", "payg"),
        ] {
            XCTAssertFalse(
                ChannelFormRules.isThirdPartyCard(
                    provider: provider, ccCategory: category, billingModel: billing
                ),
                "\(provider)/\(category ?? "nil")/\(String(describing: billing))"
            )
        }
        XCTAssertEqual(
            ChannelFormRules.pricingMode(requested: "official_usd", isThirdPartyCard: true),
            "cny_per_official_usd"
        )
        XCTAssertEqual(
            ChannelFormRules.pricingMode(requested: "official_usd", isThirdPartyCard: false),
            "official_usd"
        )
    }

    func testWave5ReviewPrivateCCSwitchNamesNeverPrefillPolicyDrafts() {
        let live = ChannelFormRules.createDraft(
            displayName: "Private Team Alpha",
            displaySource: "cc_switch"
        )
        XCTAssertEqual(live.tag, "third-party")
        XCTAssertEqual(live.displayName, "")
        XCTAssertEqual(live.readOnlyLocalName, "Private Team Alpha")
        XCTAssertFalse(live.tag.contains("private"))
        XCTAssertFalse(live.displayName.contains("Private"))

        let unknownSource = ChannelFormRules.createDraft(
            displayName: "Unclassified Private Name",
            displaySource: nil
        )
        XCTAssertEqual(unknownSource.tag, "third-party")
        XCTAssertEqual(unknownSource.displayName, "")

        let policy = ChannelFormRules.createDraft(
            displayName: "Bonde James",
            displaySource: "policy"
        )
        XCTAssertEqual(policy.tag, "bonde-james")
        XCTAssertEqual(policy.displayName, "Bonde James")
        XCTAssertNil(policy.readOnlyLocalName)

        XCTAssertEqual(
            ChannelFormRules.subscriptionDisplayNameDraft(
                declaredDisplayName: nil,
                bindingDisplayName: "Private Team Alpha",
                bindingDisplaySource: "cc_switch"
            ),
            ""
        )
        XCTAssertEqual(
            ChannelFormRules.subscriptionDisplayNameDraft(
                declaredDisplayName: nil,
                bindingDisplayName: "Bonde James",
                bindingDisplaySource: "policy"
            ),
            "Bonde James"
        )
        XCTAssertEqual(
            ChannelFormRules.subscriptionDisplayNameDraft(
                declaredDisplayName: "Existing Policy Name",
                bindingDisplayName: "Private Team Alpha",
                bindingDisplaySource: "cc_switch"
            ),
            "Existing Policy Name"
        )
        XCTAssertEqual(
            ChannelFormRules.subscriptionDisplayNameDraft(
                declaredDisplayName: "  ",
                bindingDisplayName: "plain-tag",
                bindingDisplaySource: "tag"
            ),
            ""
        )
    }

    func testWave5ReviewPopoverFiltersNativeRowsAndKeepsBudgetedAlerts() throws {
        let healthy = ProviderBindingSummary(
            provider: "codex", ccCategory: "official", billingModel: "subscription"
        )
        let payg = ProviderBindingSummary(
            provider: "codex", billingModel: "payg", multiplierConfirmed: true
        )
        let pending = ProviderBindingSummary(
            provider: "codex", billingModel: "payg", multiplierConfirmed: false
        )
        let conflict = ProviderBindingSummary(
            provider: "agy", billingModel: "unknown", conflictReason: "native_mode_mismatch"
        )
        let identity = ProviderBindingSummary(
            provider: "kimi", billingModel: "subscription", needsIdentityReconciliation: true
        )
        XCTAssertTrue(PopoverBindingRules.allowsNativeSubscriptionRow(binding: nil))
        XCTAssertTrue(PopoverBindingRules.allowsNativeSubscriptionRow(binding: healthy))
        for binding in [payg, pending, conflict, identity] {
            XCTAssertFalse(PopoverBindingRules.allowsNativeSubscriptionRow(binding: binding))
            XCTAssertTrue(PopoverBindingRules.includesLocalProvider(
                provider: binding.provider,
                binding: binding,
                hasRecentUsage: false,
                hasConfiguredBudget: false
            ))
        }
        XCTAssertFalse(PopoverBindingRules.includesLocalProvider(
            provider: "codex", binding: healthy, hasRecentUsage: true, hasConfiguredBudget: true
        ))
        XCTAssertTrue(PopoverBindingRules.includesLocalProvider(
            provider: "dsh", binding: nil, hasRecentUsage: false, hasConfiguredBudget: true
        ))

        let budgetedPending = PopoverBindingRules.localPresentation(
            binding: pending, hasBudgetWindows: true
        )
        XCTAssertEqual(budgetedPending.alert, .pendingMultiplier)
        XCTAssertEqual(budgetedPending.alert?.title, "API 按量 · 待确认倍率")
        XCTAssertFalse(budgetedPending.showsFallbackRow)

        let budgetedConflict = PopoverBindingRules.localPresentation(
            binding: conflict, hasBudgetWindows: true
        )
        guard case .conflict(let detail)? = budgetedConflict.alert else {
            return XCTFail("有预算窗口时仍必须显示绑定冲突")
        }
        XCTAssertTrue(detail.contains("原生登录态"))
        XCTAssertFalse(budgetedConflict.showsFallbackRow)

        let healthyBudget = PopoverBindingRules.localPresentation(
            binding: healthy, hasBudgetWindows: true
        )
        XCTAssertNil(healthyBudget.alert)
        XCTAssertFalse(healthyBudget.showsFallbackRow)

        let decoded = try JSONDecoder().decode(
            ProviderBindingSummary.self,
            from: Data(#"{"provider":"kimi","cc_card_short_id":"abc123","binding_generation":9,"needs_identity_reconciliation":true}"#.utf8)
        )
        XCTAssertEqual(decoded.ccCardShortId, "abc123")
        XCTAssertEqual(decoded.bindingGeneration, 9)
        XCTAssertTrue(decoded.needsIdentityReconciliation)
        XCTAssertEqual(PopoverBindingRules.localPresentation(
            binding: identity, hasBudgetWindows: true
        ).alert?.title, "绑定冲突")
    }
}

extension ControlCoreTests {
    @MainActor func testWave5ReviewSavedProfileReportsCASBindingFailureSeparately() async throws {
        actor StaleBindingRunner: CLIProcessRunner {
            let snapshotJSON = """
            {
              "state_root_id": "root-cas",
              "as_of": "2026-12-23T00:00:00Z",
              "policy": { "revision": "rev-cas", "source": "policy_file" },
              "slots": { "active": 0, "uncertain": 0, "providers": {} },
              "api_channels": {
                "codex": {
                  "generation": 4,
                  "active_tag": "unconfigured",
                  "binding_state": "unconfigured",
                  "profiles": [],
                  "quarantined": []
                }
              },
              "provider_bindings": {
                "codex": {
                  "provider": "codex",
                  "cc_status": "active_card",
                  "cc_card_short_id": "reviewed-card",
                  "billing_model": "payg",
                  "binding_generation": 8,
                  "multiplier_confirmed": false
                }
              }
            }
            """

            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                if arguments.first == "control" { return fixture(snapshotJSON) }
                if arguments.starts(with: ["policy", "channel", "set"]) {
                    if arguments.contains("--apply") {
                        return fixture(#"{"state_root":"root-cas","revision":"rev-saved","source":"policy_edit"}"#)
                    }
                    return fixture(#"{"schema":"policy-preview/1","operation":"channel","applied":false,"base_revision":"rev-cas","changed":true}"#)
                }
                if arguments.starts(with: ["channel", "bind"]) {
                    return fixture(
                        #"{"error":{"code":"cc_switch_card_changed","message":"active card changed"}}"#,
                        exit: 1
                    )
                }
                return fixture("{}")
            }
        }

        let runner = StaleBindingRunner()
        let store = dashboard(runner)
        await store.refreshSnapshot()
        await store.createAndBindApiChannel(
            provider: "codex",
            tag: "third-party",
            kind: "third_party",
            pricingMode: "cny_per_official_usd",
            multiplier: "0.03",
            displayName: "",
            expectedCardShortId: "reviewed-card",
            expectedBindingGeneration: 8
        )
        XCTAssertEqual(store.statusNotice, "已保存 Codex 渠道「third-party」配置，绑定未完成")
        XCTAssertTrue(store.channelActionError?.contains("渠道配置已保存到 policy.toml") == true)
        XCTAssertTrue(store.channelActionError?.contains("因此未绑定") == true)
        XCTAssertFalse(store.channelActionError?.contains("已确认并绑定") == true)
    }
}

extension ControlCoreTests {
    func testWave5ReauditCreateSubmitRequiresReviewedCard() {
        for shortId in [nil, "", "   ", " \n "] as [String?] {
            XCTAssertEqual(
                ChannelFormRules.createSubmitAction(capturedCardShortId: shortId),
                .saveProfileOnly
            )
            XCTAssertFalse(ChannelFormRules.hasReviewedCard(shortId))
        }
        XCTAssertEqual(ChannelBindDecision.saveProfileOnly.buttonTitle, "保存渠道配置")
        XCTAssertEqual(
            ChannelFormRules.createSubmitAction(capturedCardShortId: " reviewed-card "),
            .bindReviewedCard
        )
        XCTAssertTrue(ChannelFormRules.hasReviewedCard("reviewed-card"))
        XCTAssertEqual(ChannelBindDecision.bindReviewedCard.buttonTitle, "创建并绑定当前卡")
    }

    @MainActor func testWave5ReauditProfileOnlySaveAndDirectBindRejectUnreviewedCards() async throws {
        actor ProfileOnlyRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            let snapshotJSON = """
            {
              "state_root_id": "root-profile-only",
              "as_of": "2026-12-23T00:00:00Z",
              "policy": { "revision": "rev-profile", "source": "policy_file" },
              "slots": { "active": 0, "uncertain": 0, "providers": {} },
              "api_channels": {
                "codex": {
                  "generation": 2,
                  "active_tag": "unconfigured",
                  "binding_state": "unconfigured",
                  "profiles": [],
                  "quarantined": []
                }
              },
              "provider_bindings": {
                "codex": {
                  "provider": "codex",
                  "cc_status": "active_card",
                  "cc_card_short_id": "new-unreviewed-card",
                  "billing_model": "payg",
                  "binding_generation": 11,
                  "multiplier_confirmed": false
                }
              }
            }
            """

            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                if arguments.first == "control" { return fixture(snapshotJSON) }
                if arguments.starts(with: ["policy", "channel", "set"]) {
                    if arguments.contains("--apply") {
                        return fixture(#"{"state_root":"root-profile-only","revision":"rev-saved","source":"policy_edit"}"#)
                    }
                    return fixture(#"{"schema":"policy-preview/1","operation":"channel","applied":false,"base_revision":"rev-profile","changed":true}"#)
                }
                if arguments.starts(with: ["channel", "bind"]) {
                    return fixture(#"{"provider":"codex","tag":"third-party","source":"cc_switch","short_id":"new-unreviewed-card","generation":3,"status":"bound"}"#)
                }
                return fixture("{}")
            }
        }

        let runner = ProfileOnlyRunner()
        let store = dashboard(runner)
        await store.refreshSnapshot()
        XCTAssertEqual(store.snapshot?.providerBindings?["codex"]?.ccStatus, "active_card")

        await store.createAndBindApiChannel(
            provider: "codex",
            tag: "third-party",
            kind: "third_party",
            pricingMode: "cny_per_official_usd",
            multiplier: "0.03",
            displayName: "",
            expectedCardShortId: nil,
            expectedBindingGeneration: nil
        )
        XCTAssertNil(store.channelActionError)
        XCTAssertEqual(store.statusNotice, "已保存 Codex 渠道「third-party」配置（未绑定卡片）")
        var calls = await runner.calls
        XCTAssertTrue(calls.contains(where: { $0.starts(with: ["policy", "channel", "set"]) }))
        XCTAssertFalse(calls.contains(where: { $0.starts(with: ["channel", "bind"]) }))

        for shortId in [nil, "", "   "] as [String?] {
            await store.bindActiveApiChannel(
                provider: "codex",
                tag: "third-party",
                expectedCardShortId: shortId,
                expectedBindingGeneration: 11
            )
            XCTAssertEqual(
                store.channelActionError,
                "当前未捕获到可核对的 CC Switch 卡片，请刷新后重新打开渠道面板，确认当前卡片再绑定。"
            )
            XCTAssertFalse(store.isWriting)
        }
        calls = await runner.calls
        XCTAssertFalse(calls.contains(where: { $0.starts(with: ["channel", "bind"]) }))
    }

    func testWave5ReauditAutoRefreshAllowsRecoverableIdentityReconciliation() {
        for conflict in [nil, "subscription_identity_reconciliation_required"] as [String?] {
            let binding = ProviderBindingSummary(
                provider: "codex",
                billingModel: "subscription",
                conflictReason: conflict,
                needsIdentityReconciliation: true
            )
            XCTAssertTrue(BindingAutoRefreshRules.shouldAutoRefreshQuota(
                binding: binding,
                quotaReason: binding.invalidationReason
            ))
        }

        for reason in ["cc_switch_card_changed", "subscription_tag_changed", "cc_switch_binding_missing", "binding_generation_changed"] {
            let binding = ProviderBindingSummary(
                provider: "codex",
                billingModel: "subscription",
                invalidationReason: reason
            )
            XCTAssertTrue(BindingAutoRefreshRules.shouldAutoRefreshQuota(
                binding: binding,
                quotaReason: binding.invalidationReason
            ), reason)
        }

        for conflict in [
            "native_account_mismatch",
            "native_mode_mismatch",
            "cc_switch_card_classification_conflict",
            "cc_switch_unreadable",
            "channel_multiplier_required",
            "incompatible_channel_pricing_mode",
        ] {
            let binding = ProviderBindingSummary(
                provider: "codex",
                billingModel: "subscription",
                invalidationReason: "cc_switch_card_changed",
                conflictReason: conflict,
                needsIdentityReconciliation: true
            )
            XCTAssertFalse(BindingAutoRefreshRules.shouldAutoRefreshQuota(
                binding: binding,
                quotaReason: binding.invalidationReason
            ), conflict)
        }

        for billingModel in ["payg", "unknown"] {
            let binding = ProviderBindingSummary(
                provider: "codex",
                billingModel: billingModel,
                invalidationReason: "cc_switch_binding_missing",
                needsIdentityReconciliation: true
            )
            XCTAssertFalse(BindingAutoRefreshRules.shouldAutoRefreshQuota(
                binding: binding,
                quotaReason: binding.invalidationReason
            ), billingModel)
        }

        let generationOne = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-a",
            billingModel: "subscription",
            bindingGeneration: 1,
            subscriptionTag: "team-a"
        )
        let generationTwo = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-a",
            billingModel: "subscription",
            bindingGeneration: 2,
            subscriptionTag: "team-a"
        )
        let reconciling = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-a",
            billingModel: "subscription",
            bindingGeneration: 2,
            subscriptionTag: "team-a",
            needsIdentityReconciliation: true
        )
        let firstToken = BindingAutoRefreshRules.dedupToken(
            binding: generationOne, quotaReason: "cc_switch_card_changed"
        )
        let secondToken = BindingAutoRefreshRules.dedupToken(
            binding: generationTwo, quotaReason: "cc_switch_card_changed"
        )
        let reconciliationToken = BindingAutoRefreshRules.dedupToken(
            binding: reconciling, quotaReason: "cc_switch_card_changed"
        )
        XCTAssertNotEqual(firstToken, secondToken)
        XCTAssertNotEqual(secondToken, reconciliationToken)
        XCTAssertTrue(secondToken.contains("|2|resolved"))
        XCTAssertTrue(reconciliationToken.contains("|2|reconcile"))
    }
}

extension ControlCoreTests {
    func testR3FreshAnonymousObservationKeepsTokenAndSuppressesRepeatedTicks() throws {
        let unresolved = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-a",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            conflictReason: "subscription_identity_reconciliation_required",
            needsIdentityReconciliation: true
        )
        let firstAttempt = try XCTUnwrap(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
            binding: unresolved,
            quotaReason: "cc_switch_card_changed",
            quotaFreshness: "fresh",
            previousToken: nil
        ))

        var attemptedToken: String? = firstAttempt
        for _ in 0..<20 {
            attemptedToken = BindingAutoRefreshRules.retainedAutoRefreshToken(
                attemptedToken,
                binding: unresolved,
                quotaFreshness: "fresh"
            )
            XCTAssertEqual(attemptedToken, firstAttempt)
            XCTAssertNil(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
                binding: unresolved,
                quotaReason: "cc_switch_card_changed",
                quotaFreshness: "fresh",
                previousToken: attemptedToken
            ))
        }

        let resolved = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-a",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            invalidationReason: "cc_switch_card_changed",
            needsIdentityReconciliation: false
        )
        XCTAssertNil(BindingAutoRefreshRules.retainedAutoRefreshToken(
            attemptedToken,
            binding: resolved,
            quotaFreshness: "fresh"
        ))
        XCTAssertNil(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
            binding: resolved,
            quotaReason: resolved.invalidationReason,
            quotaFreshness: "fresh",
            previousToken: nil
        ))
    }

    func testR3BindingIdentityChangesEarnExactlyOneNewAutomaticAttempt() throws {
        let original = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-a",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            conflictReason: "subscription_identity_reconciliation_required",
            needsIdentityReconciliation: true
        )
        var attemptedToken = try XCTUnwrap(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
            binding: original,
            quotaReason: "cc_switch_card_changed",
            quotaFreshness: "fresh",
            previousToken: nil
        ))
        let changedBindings = [
            ProviderBindingSummary(
                provider: "codex",
                ccCardShortId: "card-a",
                billingModel: "subscription",
                bindingGeneration: 4,
                subscriptionTag: "team-a",
                needsIdentityReconciliation: true
            ),
            ProviderBindingSummary(
                provider: "codex",
                ccCardShortId: "card-b",
                billingModel: "subscription",
                bindingGeneration: 4,
                subscriptionTag: "team-a",
                needsIdentityReconciliation: true
            ),
            ProviderBindingSummary(
                provider: "codex",
                ccCardShortId: "card-b",
                billingModel: "subscription",
                bindingGeneration: 4,
                subscriptionTag: "team-b",
                needsIdentityReconciliation: true
            ),
        ]
        for binding in changedBindings {
            let nextToken = try XCTUnwrap(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
                binding: binding,
                quotaReason: "cc_switch_card_changed",
                quotaFreshness: "unobserved",
                previousToken: attemptedToken
            ))
            XCTAssertNotEqual(nextToken, attemptedToken)
            attemptedToken = nextToken
            XCTAssertNil(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
                binding: binding,
                quotaReason: "cc_switch_card_changed",
                quotaFreshness: "unobserved",
                previousToken: attemptedToken
            ))
        }

        let modeChanged = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "card-b",
            bindingGeneration: 4,
            subscriptionTag: "team-b",
            needsIdentityReconciliation: true
        )
        XCTAssertNotEqual(
            BindingAutoRefreshRules.dedupToken(binding: modeChanged, quotaReason: "cc_switch_card_changed"),
            attemptedToken
        )
    }
}

extension ControlCoreTests {
    func testR3ReasonDisappearingAfterAnonymousProbeKeepsExactSameToken() throws {
        let preProbe = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "cardA",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            invalidationReason: "cc_switch_card_changed",
            conflictReason: "subscription_identity_reconciliation_required",
            needsIdentityReconciliation: true
        )
        let preProbeToken = try XCTUnwrap(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
            binding: preProbe,
            quotaReason: preProbe.invalidationReason,
            quotaFreshness: "stale",
            previousToken: nil
        ))

        let postProbe = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "cardA",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            conflictReason: "subscription_identity_reconciliation_required",
            needsIdentityReconciliation: true
        )
        let retainedToken = BindingAutoRefreshRules.retainedAutoRefreshToken(
            preProbeToken,
            binding: postProbe,
            quotaFreshness: "fresh"
        )
        XCTAssertEqual(retainedToken, preProbeToken)
        XCTAssertEqual(
            BindingAutoRefreshRules.dedupToken(binding: postProbe, quotaReason: nil),
            preProbeToken
        )
        XCTAssertEqual(
            BindingAutoRefreshRules.completedRefreshToken(binding: postProbe, quotaReason: nil),
            preProbeToken
        )
        XCTAssertNil(BindingAutoRefreshRules.autoRefreshTokenIfNeeded(
            binding: postProbe,
            quotaReason: nil,
            quotaFreshness: "fresh",
            previousToken: retainedToken
        ))

        let resolved = ProviderBindingSummary(
            provider: "codex",
            ccCardShortId: "cardA",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            needsIdentityReconciliation: false
        )
        XCTAssertNil(BindingAutoRefreshRules.completedRefreshToken(
            binding: resolved,
            quotaReason: nil
        ))
    }
}

extension ControlCoreTests {
    @MainActor func testR3ExternalRefreshSkipsSchedulingWithoutConsumingAttempt() throws {
        let binding = ProviderBindingSummary(
            provider: "codex",
            ccStatus: "active_card",
            ccCardShortId: "cardA",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            invalidationReason: "cc_switch_card_changed",
            conflictReason: "subscription_identity_reconciliation_required",
            needsIdentityReconciliation: true
        )
        let snapshot = ControlSnapshot(
            stateRootId: "root-race",
            asOf: "2026-12-23T00:00:00Z",
            policy: PolicySummary(revision: "rev", source: "policy_file"),
            slots: SlotsSummary(active: 0, uncertain: 0),
            nativeQuota: [
                "codex": NativeQuotaProvider(
                    freshness: "stale",
                    reason: "cc_switch_card_changed",
                    groups: []
                ),
            ],
            providerBindings: ["codex": binding]
        )
        var tokens: [String: String] = [:]

        let pendingPlans = DashboardStore.plannedAutoQuotaRefreshes(
            snapshot: snapshot,
            alreadyAttempted: &tokens
        )
        XCTAssertEqual(pendingPlans.count, 1)
        XCTAssertTrue(tokens.isEmpty)
        XCTAssertEqual(DashboardStore.acceptAutoQuotaRefreshPlans(
            pendingPlans,
            schedulingAccepted: false,
            tokens: &tokens
        ), [])
        XCTAssertTrue(tokens.isEmpty)

        let acceptedPlans = DashboardStore.plannedAutoQuotaRefreshes(
            snapshot: snapshot,
            alreadyAttempted: &tokens
        )
        XCTAssertEqual(acceptedPlans.count, 1)
        let acceptedToken = try XCTUnwrap(acceptedPlans.first?.token)
        XCTAssertEqual(DashboardStore.acceptAutoQuotaRefreshPlans(
            acceptedPlans,
            schedulingAccepted: true,
            tokens: &tokens
        ), ["codex"])
        XCTAssertEqual(tokens["codex"], acceptedToken)

        let duplicatePlans = DashboardStore.plannedAutoQuotaRefreshes(
            snapshot: snapshot,
            alreadyAttempted: &tokens
        )
        XCTAssertTrue(duplicatePlans.isEmpty)
        XCTAssertEqual(DashboardStore.acceptAutoQuotaRefreshPlans(
            duplicatePlans,
            schedulingAccepted: true,
            tokens: &tokens
        ), [])
        XCTAssertEqual(tokens["codex"], acceptedToken)
    }

    @MainActor func testR4ManualQuotaRefreshOverlapDoesNotConsumeAutoRefreshAttempt() throws {
        let binding = ProviderBindingSummary(
            provider: "codex",
            ccStatus: "active_card",
            ccCardShortId: "cardA",
            billingModel: "subscription",
            bindingGeneration: 3,
            subscriptionTag: "team-a",
            invalidationReason: "cc_switch_card_changed",
            conflictReason: "subscription_identity_reconciliation_required",
            needsIdentityReconciliation: true
        )
        let snapshot = ControlSnapshot(
            stateRootId: "root-overlap",
            asOf: "2026-12-23T00:00:00Z",
            policy: PolicySummary(revision: "rev", source: "policy_file"),
            slots: SlotsSummary(active: 0, uncertain: 0),
            nativeQuota: [
                "codex": NativeQuotaProvider(
                    freshness: "stale",
                    reason: "cc_switch_card_changed",
                    groups: []
                ),
            ],
            providerBindings: ["codex": binding]
        )
        var tokens: [String: String] = [:]

        // While a manual Kimi quota probe is in flight (`isRefreshingQuota == true`),
        // scheduling is rejected and the Codex reconciliation token must NOT be consumed.
        let overlappedPlans = DashboardStore.plannedAutoQuotaRefreshes(
            snapshot: snapshot,
            alreadyAttempted: &tokens
        )
        XCTAssertEqual(overlappedPlans.count, 1)
        XCTAssertFalse(DashboardStore.canAcceptAutoQuotaRefresh(
            sameEpoch: true,
            pendingExternalRefresh: false,
            isRefreshingQuota: true
        ))
        XCTAssertFalse(DashboardStore.canAcceptAutoQuotaRefresh(
            sameEpoch: false,
            pendingExternalRefresh: false,
            isRefreshingQuota: false
        ))
        XCTAssertFalse(DashboardStore.canAcceptAutoQuotaRefresh(
            sameEpoch: true,
            pendingExternalRefresh: true,
            isRefreshingQuota: false
        ))
        XCTAssertFalse(DashboardStore.canAcceptAutoQuotaRefresh(
            sameEpoch: true,
            pendingExternalRefresh: false,
            isRefreshingQuota: false,
            demoMode: true
        ))
        XCTAssertEqual(DashboardStore.acceptAutoQuotaRefreshPlans(
            overlappedPlans,
            schedulingAccepted: DashboardStore.canAcceptAutoQuotaRefresh(
                sameEpoch: true,
                pendingExternalRefresh: false,
                isRefreshingQuota: true
            ),
            tokens: &tokens
        ), [])
        XCTAssertTrue(tokens.isEmpty)

        // Once the manual probe finishes (`isRefreshingQuota == false`), the next poll
        // commits and executes the Codex probe exactly once; stale duplicate plans are skipped.
        let retryPlans = DashboardStore.plannedAutoQuotaRefreshes(
            snapshot: snapshot,
            alreadyAttempted: &tokens
        )
        XCTAssertEqual(retryPlans.count, 1)
        let expectedToken = try XCTUnwrap(retryPlans.first?.token)
        XCTAssertEqual(DashboardStore.acceptAutoQuotaRefreshPlans(
            retryPlans,
            schedulingAccepted: DashboardStore.canAcceptAutoQuotaRefresh(
                sameEpoch: true,
                pendingExternalRefresh: false,
                isRefreshingQuota: false
            ),
            tokens: &tokens
        ), ["codex"])
        XCTAssertEqual(tokens["codex"], expectedToken)
        XCTAssertEqual(DashboardStore.acceptAutoQuotaRefreshPlans(
            retryPlans,
            schedulingAccepted: true,
            tokens: &tokens
        ), [])
    }

    func testFastISO8601ParserFormatterAndShortLocalTime() throws {
        let base = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-12-25T08:30:45Z"))
        XCTAssertEqual(CountdownFormatter.formatISO8601(base), "2026-12-25T08:30:45Z")

        let frac = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-12-25T08:30:45.250000Z"))
        XCTAssertEqual(frac.timeIntervalSince(base), 0.25, accuracy: 0.0005)

        let tenth = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-12-25T08:30:45.1Z"))
        XCTAssertEqual(tenth.timeIntervalSince(base), 0.1, accuracy: 1e-6)

        let preEpoch = try XCTUnwrap(CountdownFormatter.parseISO8601("1969-12-31T23:59:59Z"))
        XCTAssertEqual(preEpoch.timeIntervalSince1970, -1, accuracy: 1e-6)
        XCTAssertEqual(CountdownFormatter.formatISO8601(preEpoch), "1969-12-31T23:59:59Z")

        let plusEight = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-12-25T16:30:45+08:00"))
        XCTAssertEqual(plusEight.timeIntervalSince(base), 0, accuracy: 0.001)

        let minusFive = try XCTUnwrap(CountdownFormatter.parseISO8601("2026-12-25T03:30:45-05:00"))
        XCTAssertEqual(minusFive.timeIntervalSince(base), 0, accuracy: 0.001)

        let leap = try XCTUnwrap(CountdownFormatter.parseISO8601("2024-02-29T23:59:59Z"))
        XCTAssertEqual(CountdownFormatter.formatISO8601(leap), "2024-02-29T23:59:59Z")

        XCTAssertNil(CountdownFormatter.parseISO8601("not-a-timestamp"))
        XCTAssertNil(CountdownFormatter.parseISO8601("2026-13-01T00:00:00Z"))

        let sameDay = CountdownFormatter.formatShortLocalTime("2026-12-25T08:30:45Z", now: base)
        XCTAssertEqual(sameDay.count, 8)
        XCTAssertTrue(sameDay.contains(":"))

        let otherYear = CountdownFormatter.formatShortLocalTime("2025-01-02T03:04:05Z", now: base)
        XCTAssertTrue(otherYear.hasPrefix("2025-"))
    }

    func testControlClientFallsBackWhenCompactOrDelegationLimitUnsupported() async throws {
        actor CompatRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                if arguments.contains("--compact") {
                    return ProcessOutput(exitCode: 2, stdout: Data(), stderr: Data("unrecognized arguments: --compact".utf8))
                }
                if arguments.contains("--delegation-limit") {
                    return ProcessOutput(exitCode: 2, stdout: Data(), stderr: Data("unrecognized arguments: --delegation-limit 50".utf8))
                }
                return snapshotFixture("compat-ok")
            }
        }

        let runner = CompatRunner()
        let config = ControlClientConfiguration(
            binaryPath: "/tmp/compat-cli-\(UUID().uuidString)",
            stateDir: "/tmp/compat-root"
        )
        let client = ChanceryControlClient(config: config, runner: runner)

        let first = try await client.fetchSnapshotWithMode(refreshProviders: [], compact: true, delegationLimit: 50)
        XCTAssertEqual(first.snapshot.policy.revision, "compat-ok")

        let second = try await client.fetchSnapshotWithMode(refreshProviders: [], compact: true, delegationLimit: 50)
        XCTAssertEqual(second.snapshot.policy.revision, "compat-ok")

        let calls = await runner.calls
        XCTAssertEqual(calls.count, 4)
        XCTAssertTrue(calls[0].contains("--compact"))
        XCTAssertFalse(calls[1].contains("--compact"))
        XCTAssertTrue(calls[1].contains("--delegation-limit"))
        XCTAssertFalse(calls[2].contains("--compact"))
        XCTAssertFalse(calls[2].contains("--delegation-limit"))
        XCTAssertEqual(calls[3], calls[2])
    }

    func testBoundedControlSnapshotPreservesExactDelegationCountsAndSummary() throws {
        let json = """
        {
          "state_root_id": "root-bounded",
          "as_of": "2026-12-25T08:00:00Z",
          "policy": {"revision": "rev-1", "source": "policy_file"},
          "slots": {"active": 1, "uncertain": 0},
          "sessions_count": 42,
          "delegations_total": 180,
          "delegations_truncated": true,
          "delegation_counts": {
            "total": 180,
            "running": 2,
            "awaiting_close": 5,
            "closed": 173,
            "open": 7,
            "host_managed": 4,
            "taken_over": 3
          },
          "delegations": [
            {
              "delegation_id": "d-1",
              "task_id": "t-1",
              "provider": "codex",
              "depth": 1,
              "deliver_to": "caller",
              "state": "active",
              "in_flight": true
            }
          ]
        }
        """
        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snap.effectiveSessionsCount, 42)
        XCTAssertEqual(snap.effectiveDelegationsTotal, 180)
        XCTAssertTrue(snap.isDelegationsTruncated)
        XCTAssertEqual(snap.runningCount, 2)
        XCTAssertEqual(snap.awaitingCloseCount, 5)
        XCTAssertEqual(snap.closedDelegationsCount, 173)
        XCTAssertEqual(snap.openDelegationsCount, 7)
        XCTAssertEqual(snap.count(.running), 2)
        XCTAssertEqual(snap.count(.awaitingClose), 5)
        XCTAssertEqual(snap.count(.closed), 173)
    }

    @MainActor func testLoadAllDelegationsResetsOnWindowCloseAndCachesDerivedState() async throws {
        actor BoundedRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                let truncated = arguments.contains("--delegation-limit")
                let body = """
                {
                  "state_root_id": "root-load-all",
                  "as_of": "2026-12-25T08:00:00Z",
                  "policy": {"revision": "rev-bounded", "source": "policy_file"},
                  "slots": {"active": 0, "uncertain": 0},
                  "sessions_count": 10,
                  "delegations_total": 80,
                  "delegations_truncated": \(truncated ? "true" : "false"),
                  "delegation_counts": {"total": 80, "running": 1, "awaiting_close": 2, "closed": 77, "open": 3, "host_managed": 0, "taken_over": 0},
                  "delegations": [{"delegation_id": "d-1", "task_id": "t-1", "provider": "codex", "depth": 1, "deliver_to": "caller", "state": "active", "in_flight": true}]
                }
                """
                return fixture(body)
            }
        }

        let runner = BoundedRunner()
        let store = dashboard(runner)
        var observedMenuBarUpdates = 0
        store.onMenuBarStateChanged = { _ in observedMenuBarUpdates += 1 }

        await store.refreshSnapshot()
        XCTAssertEqual(store.snapshot?.isDelegationsTruncated, true)
        XCTAssertEqual(store.snapshot?.awaitingCloseCount, 2)
        XCTAssertEqual(store.badgeCount(for: .tasks), 1)
        XCTAssertEqual(observedMenuBarUpdates, 1)

        // Setting the same display state again must not fire redundant NSStatusItem updates.
        let beforeUpdates = observedMenuBarUpdates
        await store.refreshSnapshot()
        XCTAssertEqual(observedMenuBarUpdates, beforeUpdates)

        store.setDashboardVisible(true)
        await store.loadAllDelegationsIfNeeded()
        XCTAssertEqual(store.snapshot?.isDelegationsTruncated, false)
        XCTAssertTrue(store.fullDelegationsLoaded)

        let calls = await runner.calls
        XCTAssertTrue(calls[0].contains("--delegation-limit"))
        XCTAssertFalse(calls.last?.contains("--delegation-limit") ?? true)

        // Closing the dashboard resets fullDelegationsLoaded so subsequent fetches return to bounded mode.
        store.setDashboardVisible(false)
        XCTAssertFalse(store.fullDelegationsLoaded)
        await store.refreshSnapshot()
        let afterCloseCalls = await runner.calls
        XCTAssertTrue(afterCloseCalls.last?.contains("--delegation-limit") ?? false)
    }

    @MainActor func testStateRootWatcherDetectsMutationsAndIgnoresShm() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("ch-watcher-\(UUID().uuidString)")
        let storeDir = root.appendingPathComponent("store", isDirectory: true)
        let obsDir = root.appendingPathComponent("obs", isDirectory: true)
        let ccDir = root.appendingPathComponent("cc", isDirectory: true)
        for dir in [root, storeDir, obsDir, ccDir] {
            try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        }
        defer { try? FileManager.default.removeItem(at: root) }

        let dbFile = storeDir.appendingPathComponent("state.sqlite3")
        let walFile = storeDir.appendingPathComponent("state.sqlite3-wal")
        let shmFile = storeDir.appendingPathComponent("state.sqlite3-shm")
        try Data([1, 2, 3]).write(to: dbFile)
        try Data([4]).write(to: walFile)
        try Data([5]).write(to: shmFile)

        var changes = 0
        let watcher = StateRootWatcher(
            stateDir: root.path,
            ccSwitchDirURL: ccDir,
            observationsDirURL: obsDir,
            debounceMilliseconds: 40
        ) {
            changes += 1
        }
        watcher.start()
        defer { watcher.stop() }

        let initialStamp = watcher.currentStamp()
        // Touching -shm metadata/contents must NOT trigger watcher or alter StateStamp.
        try Data([6, 7]).write(to: shmFile)
        try FileManager.default.setAttributes([.posixPermissions: 0o600], ofItemAtPath: shmFile.path)
        try await Task.sleep(for: .milliseconds(160))
        XCTAssertEqual(changes, 0)
        XCTAssertEqual(watcher.currentStamp(), initialStamp)

        // Writing to state.sqlite3-wal MUST update StateStamp and notify onChange once.
        try Data([8, 9, 10]).write(to: walFile)
        for _ in 0..<100 where changes == 0 {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertEqual(changes, 1)
        XCTAssertNotEqual(watcher.currentStamp(), initialStamp)

        // Creating/updating pricing-override.json or calendar_override.json MUST also trigger refresh
        // (verified on fresh watcher instances so RefreshTiming's 2s/5s anti-storm cooldown doesn't mask it).
        for filename in ["pricing-override.json", "calendar_override.json"] {
            var overrideChanges = 0
            let overrideWatcher = StateRootWatcher(
                stateDir: root.path,
                ccSwitchDirURL: ccDir,
                observationsDirURL: obsDir,
                debounceMilliseconds: 30
            ) {
                overrideChanges += 1
            }
            overrideWatcher.start()
            defer { overrideWatcher.stop() }
            let before = overrideWatcher.currentStamp()
            let fileURL = root.appendingPathComponent(filename)
            try Data("{\"version\":\"v1\"}".utf8).write(to: fileURL)
            for _ in 0..<100 where overrideChanges == 0 {
                try await Task.sleep(for: .milliseconds(10))
            }
            XCTAssertEqual(overrideChanges, 1, "Expected StateRootWatcher to detect \(filename)")
            XCTAssertNotEqual(overrideWatcher.currentStamp(), before)
        }
    }

    func testControlClientCapabilityCacheInvalidatesOnInPlaceBinaryUpgrade() async throws {
        actor UpgradeableRunner: CLIProcessRunner {
            var supportsNewFlags = false
            private(set) var calls: [[String]] = []
            func setUpgraded() { supportsNewFlags = true }
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                if !supportsNewFlags && arguments.contains("--compact") {
                    return ProcessOutput(exitCode: 2, stdout: Data(), stderr: Data("unrecognized arguments: --compact".utf8))
                }
                return snapshotFixture(supportsNewFlags ? "upgraded" : "legacy")
            }
        }

        let dir = FileManager.default.temporaryDirectory.appendingPathComponent("ch-bin-upg-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }

        let binURL = dir.appendingPathComponent("chancery")
        try Data("v1".utf8).write(to: binURL)

        let runner = UpgradeableRunner()
        let client = ChanceryControlClient(
            config: ControlClientConfiguration(binaryPath: binURL.path, stateDir: "/tmp/upg-root"),
            runner: runner
        )

        _ = try await client.fetchSnapshotWithMode(refreshProviders: [], compact: true, delegationLimit: 50)
        _ = try await client.fetchSnapshotWithMode(refreshProviders: [], compact: true, delegationLimit: 50)
        let beforeCalls = await runner.calls
        XCTAssertFalse(beforeCalls.last?.contains("--compact") ?? true)

        // Replace binary in place (new size & inode via atomic write).
        await runner.setUpgraded()
        try Data("v2-upgraded-binary-payload".utf8).write(to: binURL, options: .atomic)

        let upgraded = try await client.fetchSnapshotWithMode(refreshProviders: [], compact: true, delegationLimit: 50)
        XCTAssertEqual(upgraded.snapshot.policy.revision, "upgraded")
        let afterCalls = await runner.calls
        XCTAssertTrue(afterCalls.last?.contains("--compact") ?? false)
    }

    @MainActor func testUIClockTaskRapidToggleDoesNotClearSuccessorReference() async throws {
        let store = dashboard(PolicyRunner(), demo: true)
        XCTAssertFalse(store.hasActiveUIClockForTests)

        // Rapid open -> close -> reopen: cancelled Task A must not clear Task B's reference.
        store.setPopoverVisible(true)
        XCTAssertTrue(store.hasActiveUIClockForTests)
        store.setPopoverVisible(false)
        XCTAssertFalse(store.hasActiveUIClockForTests)
        store.setPopoverVisible(true)
        XCTAssertTrue(store.hasActiveUIClockForTests)

        // Let cancelled Task A finish its exit path on the main actor.
        for _ in 0..<5 {
            await Task.yield()
        }
        try await Task.sleep(for: .milliseconds(30))
        XCTAssertTrue(store.hasActiveUIClockForTests, "Cancelled previous clock task must not nil out active successor task")

        // Closing again must cleanly cancel and clear Task B.
        store.setPopoverVisible(false)
        XCTAssertFalse(store.hasActiveUIClockForTests)
    }

    func testCompactControlPayloadWithPrunedEmptyCollectionsDecodesCleanly() throws {
        // Mirrors `chancery control --json --compact` output where empty lists/dicts are omitted.
        let compactJSON = """
        {
          "contract_version": "control-plane/1",
          "state_root_id": "root-compact-decode",
          "as_of": "2026-12-25T09:00:00Z",
          "policy": {
            "revision": "rev-compact",
            "source": "policy_file",
            "capabilities": {
              "tiers": [{"id": "deep_engineering"}]
            }
          },
          "slots": {
            "active": 0,
            "uncertain": 0,
            "providers": {
              "codex": {"active": 0, "waiting": 0}
            }
          },
          "tasks": [],
          "waiting_for_approval": 0,
          "observations_pending": {"count": 0},
          "native_quota": {
            "codex": {"freshness": "unobserved", "reason": "unobserved"}
          },
          "api_channels": {
            "dsh": {"active_tag": "official", "binding_state": "matched"}
          },
          "halt_snapshot": {}
        }
        """
        let snap = try JSONDecoder().decode(ControlSnapshot.self, from: Data(compactJSON.utf8))
        XCTAssertEqual(snap.observationsPending?.count, 0)
        XCTAssertEqual(snap.observationsPending?.items, [])
        XCTAssertEqual(snap.nativeQuota["codex"]?.groups, [])
        XCTAssertEqual(snap.slots.providers["codex"]?.blockedBy, [])
        XCTAssertEqual(snap.apiChannels?["dsh"]?.profiles, [])
        XCTAssertEqual(snap.apiChannels?["dsh"]?.quarantined, [])
        XCTAssertEqual(snap.policy.capabilities?.tiers.first?.qualified, [])
        XCTAssertEqual(snap.haltSnapshot?.confirmedNotSent, [])
        XCTAssertEqual(snap.haltSnapshot?.sendUnknownFrozen, [])
        XCTAssertEqual(snap.haltSnapshot?.confirmedInFlight, [])
    }
}

extension ControlCoreTests {
    private func subscriptionBinding(
        _ provider: String,
        billing: String = "subscription",
        ccStatus: String? = "active_card",
        card: String? = "card-a",
        invalidation: String? = nil,
        conflict: String? = nil,
        reconciling: Bool = false
    ) -> ProviderBindingSummary {
        ProviderBindingSummary(
            provider: provider,
            ccStatus: ccStatus,
            ccCardShortId: card,
            billingModel: billing,
            invalidationReason: invalidation,
            conflictReason: conflict,
            needsIdentityReconciliation: reconciling
        )
    }

    private func quotaSnapshot(
        quotas: [String: NativeQuotaProvider],
        bindings: [String: ProviderBindingSummary]? = nil
    ) -> ControlSnapshot {
        ControlSnapshot(
            stateRootId: "root-stale-quota",
            asOf: "2026-12-27T00:00:00Z",
            policy: PolicySummary(revision: "rev", source: "policy_file"),
            slots: SlotsSummary(active: 0, uncertain: 0),
            nativeQuota: quotas,
            providerBindings: bindings
        )
    }

    private func dueProviders(
        _ snapshot: ControlSnapshot,
        visible: Bool,
        now: Date,
        attempts: [String: Date] = [:],
        excluding: Set<String> = []
    ) -> [String] {
        StaleQuotaAutoRefreshRules.dueProviders(
            snapshot: snapshot,
            isUIVisible: visible,
            now: now,
            lastAttemptDates: attempts,
            excluding: excluding
        )
    }

    private func staleSubscriptionSnapshot(now: Date) -> ControlSnapshot {
        let stale = NativeQuotaProvider(
            freshness: "stale",
            observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-600)),
            groups: []
        )
        return quotaSnapshot(
            quotas: [
                "codex": stale,
                "kimi": stale,
                "agy": stale,
            ],
            bindings: [
                "codex": subscriptionBinding("codex", card: "card-c"),
                "kimi": subscriptionBinding("kimi", card: "card-k"),
                "agy": subscriptionBinding("agy", card: "card-g"),
            ]
        )
    }

    func testStaleQuotaAutoRefreshHiddenUIReturnsEmpty() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let snapshot = staleSubscriptionSnapshot(now: now)
        XCTAssertEqual(dueProviders(snapshot, visible: false, now: now), [])
    }

    func testStaleQuotaAutoRefreshVisibleCoalescesDeterministicOrder() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let snapshot = staleSubscriptionSnapshot(now: now)
        XCTAssertEqual(
            dueProviders(snapshot, visible: true, now: now),
            ["codex", "kimi", "agy"]
        )
    }

    func testStaleQuotaAutoRefreshUnobservedAgedAndExpiredWindows() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let unobserved = NativeQuotaProvider(freshness: "unobserved", groups: [])
        let agedFresh = NativeQuotaProvider(
            freshness: "fresh",
            observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-300)),
            groups: []
        )
        let expiredWindow = NativeQuotaProvider(
            freshness: "fresh",
            observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-10)),
            groups: [
                QuotaGroup(
                    group: "default",
                    state: "ok",
                    windows: [
                        QuotaWindow(
                            slot: "5h",
                            remainingPercent: 40,
                            resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-1))
                        ),
                    ]
                ),
            ]
        )
        let snapshot = quotaSnapshot(
            quotas: [
                "codex": unobserved,
                "kimi": agedFresh,
                "agy": expiredWindow,
            ],
            bindings: [
                "codex": subscriptionBinding("codex", card: "card-c"),
                "kimi": subscriptionBinding("kimi", card: "card-k"),
                "agy": subscriptionBinding("agy", card: "card-g"),
            ]
        )
        XCTAssertEqual(
            dueProviders(snapshot, visible: true, now: now),
            ["codex", "kimi", "agy"]
        )
        XCTAssertEqual(dueProviders(snapshot, visible: false, now: now), [])
    }

    func testStaleQuotaAutoRefreshPerProviderCooldown() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let snapshot = staleSubscriptionSnapshot(now: now)
        let attempts = [
            "codex": now.addingTimeInterval(-179),
            "kimi": now.addingTimeInterval(-180),
        ]
        XCTAssertEqual(
            dueProviders(snapshot, visible: true, now: now, attempts: attempts),
            ["kimi", "agy"]
        )
        XCTAssertEqual(
            dueProviders(
                snapshot,
                visible: true,
                now: now.addingTimeInterval(1),
                attempts: ["codex": now.addingTimeInterval(-179)]
            ),
            ["codex", "kimi", "agy"]
        )
    }

    func testStaleQuotaAutoRefreshSkipsRestrictedAndConflictedProviders() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let stale = NativeQuotaProvider(freshness: "stale", groups: [])
        let unobserved = NativeQuotaProvider(freshness: "unobserved", groups: [])
        let snapshot = quotaSnapshot(
            quotas: [
                "codex": NativeQuotaProvider(
                    freshness: "stale",
                    reason: "policy_restricted",
                    groups: []
                ),
                "kimi": NativeQuotaProvider(
                    freshness: "unobserved",
                    reason: "cc_switch_payg_mode",
                    groups: []
                ),
                "agy": stale,
            ],
            bindings: [
                "codex": subscriptionBinding("codex"),
                "kimi": subscriptionBinding(
                    "kimi",
                    invalidation: "cc_switch_payg_mode"
                ),
                "agy": subscriptionBinding(
                    "agy",
                    ccStatus: "conflict",
                    conflict: "native_account_mismatch"
                ),
            ]
        )
        XCTAssertEqual(dueProviders(snapshot, visible: true, now: now), [])

        let payg = quotaSnapshot(
            quotas: ["codex": stale, "kimi": unobserved, "agy": stale],
            bindings: [
                "codex": subscriptionBinding("codex", billing: "payg"),
                "kimi": subscriptionBinding("kimi", billing: "unknown"),
                "agy": subscriptionBinding(
                    "agy",
                    conflict: "native_mode_mismatch"
                ),
            ]
        )
        XCTAssertEqual(dueProviders(payg, visible: true, now: now), [])

        let missingQuota = quotaSnapshot(
            quotas: ["kimi": stale],
            bindings: [
                "codex": subscriptionBinding("codex"),
                "kimi": subscriptionBinding("kimi"),
                "agy": subscriptionBinding("agy"),
            ]
        )
        XCTAssertEqual(dueProviders(missingQuota, visible: true, now: now), ["kimi"])

        let reconciling = quotaSnapshot(
            quotas: ["codex": stale],
            bindings: [
                "codex": subscriptionBinding("codex", reconciling: true),
            ]
        )
        XCTAssertEqual(dueProviders(reconciling, visible: true, now: now), [])
    }

    func testStaleQuotaAutoRefreshSkipsFreshNonExpiredProviders() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let fresh = NativeQuotaProvider(
            freshness: "fresh",
            observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-299)),
            groups: [
                QuotaGroup(
                    group: "default",
                    state: "ok",
                    windows: [
                        QuotaWindow(
                            slot: "5h",
                            remainingPercent: 80,
                            resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(3_600))
                        ),
                    ]
                ),
            ]
        )
        let snapshot = quotaSnapshot(
            quotas: [
                "codex": fresh,
                "kimi": fresh,
                "agy": fresh,
            ],
            bindings: [
                "codex": subscriptionBinding("codex"),
                "kimi": subscriptionBinding("kimi"),
                "agy": subscriptionBinding("agy"),
            ]
        )
        XCTAssertEqual(dueProviders(snapshot, visible: true, now: now), [])
    }

    @MainActor func testCoalescedFollowUpExcludesBindingPlansAndRecordsCooldownOnlyWhenAccepted() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let snapshot = quotaSnapshot(
            quotas: [
                "codex": NativeQuotaProvider(
                    freshness: "stale",
                    reason: "cc_switch_card_changed",
                    groups: []
                ),
                "kimi": NativeQuotaProvider(freshness: "stale", groups: []),
                "agy": NativeQuotaProvider(freshness: "stale", groups: []),
            ],
            bindings: [
                "codex": subscriptionBinding(
                    "codex",
                    invalidation: "cc_switch_card_changed"
                ),
                "kimi": subscriptionBinding("kimi"),
                "agy": subscriptionBinding("agy"),
            ]
        )
        var tokens: [String: String] = [:]
        let followUp = DashboardStore.coalescedAutoQuotaFollowUp(
            snapshot: snapshot,
            isUIVisible: true,
            now: now,
            lastAttemptDates: [:],
            alreadyAttempted: &tokens
        )
        XCTAssertEqual(followUp.bindingPlans.map(\.provider), ["codex"])
        XCTAssertEqual(followUp.staleProviders, ["kimi", "agy"])

        var hiddenTokens: [String: String] = [:]
        let hidden = DashboardStore.coalescedAutoQuotaFollowUp(
            snapshot: snapshot,
            isUIVisible: false,
            now: now,
            lastAttemptDates: [:],
            alreadyAttempted: &hiddenTokens
        )
        XCTAssertEqual(hidden.bindingPlans.map(\.provider), ["codex"])
        XCTAssertEqual(hidden.staleProviders, [])

        var dates: [String: Date] = [:]
        DashboardStore.acceptStaleQuotaAttempts(
            providers: followUp.staleProviders,
            schedulingAccepted: false,
            now: now,
            dates: &dates
        )
        XCTAssertTrue(dates.isEmpty)
        DashboardStore.acceptStaleQuotaAttempts(
            providers: followUp.staleProviders,
            schedulingAccepted: true,
            now: now,
            dates: &dates
        )
        XCTAssertEqual(dates["kimi"], now)
        XCTAssertEqual(dates["agy"], now)
        XCTAssertNil(dates["codex"])
    }

    @MainActor func testReconcileStaleQuotaAttemptDatesClearsFreshObservationAndCardChange() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        var dates = ["codex": now, "kimi": now, "agy": now]
        var cards = ["codex": "card-old", "kimi": "card-k", "agy": "card-g"]
        let snapshot = quotaSnapshot(
            quotas: [
                "codex": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: CountdownFormatter.formatISO8601(now),
                    groups: []
                ),
                "kimi": NativeQuotaProvider(freshness: "stale", groups: []),
                "agy": NativeQuotaProvider(freshness: "stale", groups: []),
            ],
            bindings: [
                "codex": subscriptionBinding("codex", card: "card-old"),
                "kimi": subscriptionBinding("kimi", card: "card-k-new"),
                "agy": subscriptionBinding("agy", card: "card-g"),
            ]
        )
        DashboardStore.reconcileStaleQuotaAttemptDates(
            snapshot: snapshot,
            now: now,
            previousCardIDs: &cards,
            dates: &dates
        )
        XCTAssertNil(dates["codex"])
        XCTAssertNil(dates["kimi"])
        XCTAssertEqual(dates["agy"], now)
        XCTAssertEqual(cards["kimi"], "card-k-new")
    }

    @MainActor func testReconcileStaleQuotaAttemptDatesRetainsCooldownOnExpiredWindowSkewAndNilCardFlap() {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        var dates = ["codex": now, "kimi": now, "agy": now]
        var cards = ["codex": "card-c", "kimi": "card-k", "agy": "card-g"]
        let expiredWindow = QuotaWindow(
            slot: "5h",
            remainingPercent: 80,
            resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-30)),
            rolling: false,
            resetState: "scheduled"
        )
        let snapshot = quotaSnapshot(
            quotas: [
                // Freshness says "fresh" with recent observed_at, but a scheduled window is expired.
                "codex": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-10)),
                    groups: [QuotaGroup(group: "default", state: "ok", windows: [expiredWindow])]
                ),
                // Freshness says "fresh", but observed_at is >= 300s old (clock skew).
                "kimi": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-360)),
                    groups: []
                ),
                // Still stale and binding card temporarily nil: must not clear cooldown or forget card-g.
                "agy": NativeQuotaProvider(freshness: "stale", groups: []),
            ],
            bindings: [
                "codex": subscriptionBinding("codex", card: "card-c"),
                "kimi": subscriptionBinding("kimi", card: "card-k"),
                "agy": subscriptionBinding("agy", card: nil),
            ]
        )
        DashboardStore.reconcileStaleQuotaAttemptDates(
            snapshot: snapshot,
            now: now,
            previousCardIDs: &cards,
            dates: &dates
        )
        XCTAssertEqual(dates["codex"], now)
        XCTAssertEqual(dates["kimi"], now)
        XCTAssertEqual(dates["agy"], now)
        XCTAssertEqual(cards["agy"], "card-g")

        // When card-g reappears, cooldown must still stay intact.
        let flapBack = quotaSnapshot(
            quotas: ["agy": NativeQuotaProvider(freshness: "stale", groups: [])],
            bindings: ["agy": subscriptionBinding("agy", card: "card-g")]
        )
        DashboardStore.reconcileStaleQuotaAttemptDates(
            snapshot: flapBack,
            now: now,
            previousCardIDs: &cards,
            dates: &dates
        )
        XCTAssertEqual(dates["agy"], now)
    }

    func testStaleQuotaAutoRefreshSkipsNonRetryableLastAttemptAndNilBindingConflicts() throws {
        let now = Date(timeIntervalSince1970: 1_766_880_000)
        let json = """
        {
          "state_root_id": "fixture",
          "as_of": "2026-12-27T00:00:00Z",
          "policy": {"revision": "r1", "source": "policy_file"},
          "slots": {"active": 0, "uncertain": 0, "providers": {}},
          "native_quota": {
            "codex": {
              "freshness": "unobserved",
              "last_attempt": {"at": "2026-12-27T00:00:00Z", "outcome": "error", "reason": "program_unavailable"},
              "groups": []
            },
            "kimi": {
              "freshness": "unobserved",
              "last_attempt": {"at": "2026-12-27T00:00:00Z", "outcome": "error", "reason": "auth_required"},
              "groups": []
            },
            "agy": {
              "freshness": "stale",
              "reason": "binding_transition_pending",
              "groups": []
            }
          }
        }
        """
        let snapshot = try JSONDecoder().decode(ControlSnapshot.self, from: Data(json.utf8))
        XCTAssertEqual(snapshot.nativeQuota["codex"]?.lastAttempt?.reason, "program_unavailable")
        XCTAssertEqual(dueProviders(snapshot, visible: true, now: now), [])

        // Transient timeout last_attempt should still be retried once cooldown allows.
        let transient = quotaSnapshot(
            quotas: [
                "codex": NativeQuotaProvider(
                    freshness: "stale",
                    lastAttempt: QuotaAttemptSummary(at: "2026-12-27T00:00:00Z", outcome: "error", reason: "rpc_timeout"),
                    groups: []
                ),
                // Window with reset_state = not_started must not be treated as expired.
                "kimi": NativeQuotaProvider(
                    freshness: "fresh",
                    observedAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-30)),
                    groups: [
                        QuotaGroup(
                            group: "default",
                            state: "ok",
                            windows: [
                                QuotaWindow(
                                    slot: "5h",
                                    remainingPercent: 100,
                                    resetsAt: CountdownFormatter.formatISO8601(now.addingTimeInterval(-60)),
                                    rolling: false,
                                    resetState: "not_started"
                                )
                            ]
                        )
                    ]
                ),
            ],
            bindings: [
                "codex": subscriptionBinding("codex", card: "card-c"),
                "kimi": subscriptionBinding("kimi", card: "card-k"),
            ]
        )
        XCTAssertEqual(dueProviders(transient, visible: true, now: now), ["codex"])
    }

    @MainActor func testVisibleIdleRefreshActionSkipsStaleQuotaInLegacyMode() {
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: false,
                isRefreshingQuota: false,
                isLegacyMode: true,
                diskChangedOrNeedsRetry: false,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .none
        )
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: false,
                isRefreshingQuota: false,
                isLegacyMode: true,
                diskChangedOrNeedsRetry: true,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .passiveSnapshot
        )
    }

    @MainActor func testAutoStaleQuotaRefreshPreservesExistingStatusNoticeAndManualFailureBacksOff() async throws {
        let staleJSON = """
        {
          "state_root_id": "fixture",
          "as_of": "2026-12-27T00:00:00Z",
          "policy": {"revision": "stale-notice", "source": "policy_file"},
          "slots": {"active": 0, "uncertain": 0, "providers": {}},
          "native_quota": {
            "codex": {"freshness": "stale", "observed_at": "2026-12-26T23:50:00Z", "groups": []}
          },
          "provider_bindings": {
            "codex": {"provider": "codex", "cc_status": "active_card", "cc_card_short_id": "card-c", "billing_model": "subscription"}
          }
        }
        """
        actor NoticeRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            let payload: String
            init(payload: String) { self.payload = payload }
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                return fixture(payload)
            }
        }
        let runner = NoticeRunner(payload: staleJSON)
        let store = dashboard(runner, demo: false)
        await store.refreshSnapshot()
        store.statusNotice = "已新增临时规则"

        store.setPopoverVisible(true)
        for _ in 0..<80 {
            let calls = await runner.calls
            if calls.contains(where: { $0.contains("--refresh-quota") }) { break }
            try await Task.sleep(for: .milliseconds(20))
        }
        XCTAssertEqual(store.statusNotice, "已新增临时规则")

        // Fresh store where manual refresh runs first while hidden and still returns stale:
        // opening popover immediately afterward must honor the 180s backoff recorded by manual refresh.
        let manualRunner = NoticeRunner(payload: staleJSON)
        let manualStore = dashboard(manualRunner, demo: false)
        await manualStore.refreshQuota(providers: ["codex"])
        let manualCallsBefore = await manualRunner.calls
        XCTAssertEqual(manualCallsBefore.filter { $0.contains("--refresh-quota") }.count, 1)
        manualStore.setPopoverVisible(true)
        try await Task.sleep(for: .milliseconds(150))
        let manualCallsAfter = await manualRunner.calls
        XCTAssertEqual(manualCallsAfter.filter { $0.contains("--refresh-quota") }.count, 1)
    }

    @MainActor func testVisibleIdleRefreshActionPrefersDiskThenStale() {
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: true,
                isLoading: false,
                isRefreshingQuota: false,
                diskChangedOrNeedsRetry: true,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .none
        )
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: true,
                isRefreshingQuota: false,
                diskChangedOrNeedsRetry: true,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .none
        )
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: false,
                isRefreshingQuota: true,
                diskChangedOrNeedsRetry: false,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .none
        )
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: false,
                isRefreshingQuota: false,
                diskChangedOrNeedsRetry: true,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .passiveSnapshot
        )
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: false,
                isRefreshingQuota: false,
                diskChangedOrNeedsRetry: false,
                snapshotAvailable: true,
                staleProvidersDue: true
            ),
            .staleQuota
        )
        XCTAssertEqual(
            DashboardStore.visibleIdleRefreshAction(
                demoMode: false,
                isLoading: false,
                isRefreshingQuota: false,
                diskChangedOrNeedsRetry: false,
                snapshotAvailable: true,
                staleProvidersDue: false
            ),
            .none
        )
    }

    @MainActor func testVisibleUIStaleQuotaAutoRefreshAndManualBypassesCooldown() async throws {
        let staleJSON = """
        {
          "state_root_id": "fixture",
          "as_of": "2026-12-27T00:00:00Z",
          "policy": {"revision": "stale-auto", "source": "policy_file"},
          "slots": {"active": 0, "uncertain": 0, "providers": {}},
          "native_quota": {
            "codex": {"freshness": "stale", "observed_at": "2026-12-26T23:50:00Z", "groups": []},
            "kimi": {"freshness": "stale", "observed_at": "2026-12-26T23:50:00Z", "groups": []},
            "agy": {"freshness": "stale", "observed_at": "2026-12-26T23:50:00Z", "groups": []}
          },
          "provider_bindings": {
            "codex": {"provider": "codex", "cc_status": "active_card", "cc_card_short_id": "card-c", "billing_model": "subscription"},
            "kimi": {"provider": "kimi", "cc_status": "active_card", "cc_card_short_id": "card-k", "billing_model": "subscription"},
            "agy": {"provider": "agy", "cc_status": "active_card", "cc_card_short_id": "card-g", "billing_model": "subscription"}
          }
        }
        """
        actor StaleRunner: CLIProcessRunner {
            private(set) var calls: [[String]] = []
            let payload: String
            init(payload: String) { self.payload = payload }
            func run(binary: String, arguments: [String]) async throws -> ProcessOutput {
                calls.append(arguments)
                return fixture(payload)
            }
        }
        let runner = StaleRunner(payload: staleJSON)
        let store = dashboard(runner, demo: false)

        await store.refreshSnapshot()
        for _ in 0..<20 {
            let count = await runner.calls.count
            if count > 1 { break }
            try await Task.sleep(for: .milliseconds(20))
        }
        var calls = await runner.calls
        XCTAssertEqual(calls.count, 1)
        XCTAssertFalse(calls[0].contains("--refresh-quota"))

        store.setPopoverVisible(true)
        for _ in 0..<80 {
            calls = await runner.calls
            if calls.contains(where: { $0.contains("--refresh-quota") }) { break }
            try await Task.sleep(for: .milliseconds(20))
        }
        calls = await runner.calls
        let quotaCalls = calls.filter { $0.contains("--refresh-quota") }
        XCTAssertEqual(quotaCalls.count, 1)
        XCTAssertTrue(quotaCalls[0].contains("--refresh-quota"))
        XCTAssertTrue(quotaCalls[0].contains("codex"))
        XCTAssertTrue(quotaCalls[0].contains("kimi"))
        XCTAssertTrue(quotaCalls[0].contains("agy"))
        XCTAssertNotNil(store.statusNotice)

        await store.refreshSnapshot()
        for _ in 0..<20 {
            let next = await runner.calls
            if next.filter({ $0.contains("--refresh-quota") }).count > 1 { break }
            try await Task.sleep(for: .milliseconds(20))
        }
        let afterPassive = await runner.calls
        XCTAssertEqual(afterPassive.filter { $0.contains("--refresh-quota") }.count, 1)

        await store.refreshQuota(providers: ["codex"])
        let afterManual = await runner.calls
        XCTAssertEqual(afterManual.filter { $0.contains("--refresh-quota") }.count, 2)
        XCTAssertTrue(afterManual.last?.contains("--refresh-quota") == true)
        XCTAssertTrue(afterManual.last?.contains("codex") == true)
        XCTAssertNotNil(store.statusNotice)
    }
}
