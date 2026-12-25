---
name: agent-chancery
description: 点名、需要另一位独立复核或多份材料逐项核对时先用 list_delegates 查本连接。只改写单句且项目未安排独立核对时自己完成。指定宿主内复核时用原生子代理。
metadata:
  version: "0.4.0"
---

# 委派给原生 Agent

按整项交付、用户指定、项目约定、分享权限和协调成本分工。逐位写可接范围、可验收的工件和限制，说明推荐和核收者，写明待核人选的采用条件。用户要求先确认时，等确认再派。

1. **查策略和任务**。先用 `info(section="policy", view="summary")` 核对默认权限、能力档位、预算和近期用量。用 `tasks(view="summary")` 查任务，按需用 `info(section="agents", provider=..., refresh=false)` 核对组合。旧服务不支持 `view` 或 `refresh` 时，只省略该参数，保留原 `section` 或 `provider`。
2. **选人**。用 `list_delegates` 查本连接。旧服务未公布 list_delegates 时用 info(section="agents")。启用并发池时，在 list_delegates 看目标 Provider 的 capacity.eligible_now 和 blocked_by。常规池满时，当前调用方在该池没有执行占用且仍有突发名额，就能派首单。已确认的阻塞交互只占未结束名额，满池时仍可按原请求 respond。先看目标模型所属额度组。额度会影响分工且观测缺失或过期时，按 quota.read 定向刷新一家。configured_budget 使用机枢院记录的近 5 小时或 24 小时用量核算。结合任务所需能力、实时额度节奏、预算和近期用量选人。额度状态供分工参考。主力池有余量时，将可独立验收的编码、多文件改动、调试、测试和调研交给执行者。
3. **派发**。用 `dispatch` 写清目标、分工和工件。同类默认用原生子代理，策略开放后仍受深度与共享池限制；Claude Code 只作调用方。需要能力硬门禁或独立复核时传 `task_tier`、`purpose="review"`（严禁静默降级或静默退回同厂商，除非显式传 `allow_same_vendor_fallback=true`）。默认权限够用时省略 `permissions`。预计超过 5 分钟时设置 `progress_interval_seconds`，最小 300 秒。用稳定的 `request_key`，同键重试沿用原参数。保存 `task_id`、`operation_id` 和已有的 `turn_id`。
4. **等提醒与验收**。按回执启动后台通道，看到 `can_end_turn=true` 时可结束调用轮。收到提醒或确认漏收时沿回执的读取入口查原轮，用 `result` 核收原轮正文和工件。
5. **处理拒绝或干预**。派发被拒时按原因核对容量、能力硬门禁（`qualified_pool_exhausted` / `cross_vendor_review_unavailable`）、路由、权限或组合，再按用户授权调整。满额时看 capacity_reached 的 limit_scope，并按 read 查对应的原操作。open 表示未结束操作积压，global_execution 表示全根执行满额，provider_execution 表示目标池满额。若回执标注 `reliability.halt_required=true`，说明机枢院自身不可靠，须立即停止新派发、禁止绕开接手或盲目取消在途任务，并按 `halt_snapshot` 向用户汇报。发送未知时保留原引用并查证。待批或待答用 `respond`，先核对原请求和授权。用户直接向执行者补充要求会标记 `user_intervened`，仅显式接管（`taken_over`）才解除委托。Codex 活动轮用 `steer` 纠偏，原轮终结后用 `followup` 追问或换模型。需要停止时用 `cancel`，并核对原生终态；`close` 仅对机枢院自建会话允许归档，绝不归档用户会话。
6. **交接**。按原引用记录结论、变化、证据路径和下一步。压缩上下文或新会话接手时，先用 `tasks(scope="mine", state_filter="active")` 找回在途任务。阶段性开发收尾时，用 `chancery-review` 复盘本阶段的机枢院使用，经用户确认后提报问题。

终端用 `chancery ps --state-dir <STATE_ROOT> --json --compact` 巡检任务和槽位，`chancery control --state-dir <STATE_ROOT> --json` 读控制面快照，用 `chancery guide` 查当前安装的工具说明。

- [派发与交接](references/orchestration.md)提供派发清单、上下游交接格式和恢复在途任务的步骤。
- [编排模式与经验](references/orchestration-patterns.md)提供协作模式选型、DAG 拆分、隔离交接、独立复核、防卡死与反模式参考。
- [操作细节](references/operation-details.md)涵盖提醒、原轮归属、续页和实际配置。
- [权限原件](references/permission-transport.md)说明如何核对原请求和答复证据。
- [用量报告](references/usage-reports.md)说明怎样统计原轮用量。
- 安装、配置和迁移见[安装与升级](references/setup-and-upgrade.md)。
