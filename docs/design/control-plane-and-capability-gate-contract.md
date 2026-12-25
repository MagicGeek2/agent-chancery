# 控制面与能力硬门禁契约规格（`control-plane/1`）

本文档冻结主线 A（能力硬门禁、禁静默降级、一等独立复核与控制面读写接口）与主线 D（原生 macOS 菜单栏应用，SwiftUI）之间的稳定边界契约，确保波次 0 合入后两条主线可以无阻塞并行开发，并从第一天起对齐 [GLOSSARY.md](../../GLOSSARY.md) 与 [ADR 0001–0008](../adr/)。

## 1. 架构定位与消费者分工

机枢院将**面向 Agent 的调用入口**与**面向用户的管理入口**彻底分离（见 [ADR-0006](../adr/0006-native-menubar-ui-and-agent-only-cli.md)）：

- **Agent 入口（MCP 与 `chancery CLI`）**：纯机器消费基础设施，优先最大化 token 效率与确定性，不兼顾人工终端排版。
- **用户入口（原生 macOS 菜单栏应用）**：**严禁直接打开 SQLite 状态库或解析人类文本排版**；所有读状态与写配置均通过受管 `chancery` 二进制的版本化 `--json` 子命令完成，写入一律遵循“预览（preview）→ 带 `expected_revision` 的显式提交（`--apply`）”流程，避免并发覆盖。

## 2. 策略、能力目录与体感偏差的三层分工

为落实 [ADR-0004](../adr/0004-capability-gate-and-no-silent-downgrade.md)，把目前混在自然语言文档里的规则拆清三份职责：

| 载体 | 定位 | 运行时是否解析 | 变更方式 |
|---|---|---|---|
| `policy.toml`（扩展可选 `[capabilities]` 节）+ Mode B 临时覆盖表 | **机器可读的权威策略**：权限、路由、并发池、手工预算、临时规则、能力档位、硬禁令与缺陷提示 | 是（原子发布、受 `revision` 摘要与发布锁保护） | `chancery policy ... --apply` 或菜单栏应用提交 |
| `~/.config/agent-chancery/model-profiles.md` | **人类可读的评测与理由档案**：记录模型评测来源、背景分析与取舍说明 | 否 | 人工或经确认的文档维护 |
| `~/.config/agent-chancery/model-observations.md`（辅以结构化待确认队列） | **个性化体感偏差记录**：承接 `chancery-review` 收集的实际体感偏差，不写入 `issue inbox` | 仅队列状态供菜单栏/复盘读取 | 用户逐条确认后追加，并按需生成 `policy.toml` 预览补丁 |

将机器可读的能力规则以可选 `[capabilities]` 节并入 `policy.toml`（保持向后兼容，不拆成第二个易撕裂的配置文件），可直接复用现有 `policy preview`、`policy impact`、`revision` 校验与 `state backup/verify` 闭环。该节已于 v0.4.0 落地并通过 `chancery policy capability` 管理与校验；旧的 `delegation.roles` 仅保留兼容读取，过渡期 `[delegation.posture]` 已随动态额度、节奏与预算调度上线后退场。

### 2.1 模型配置与能力规则结构（与宿主外壳解耦）

模型能力绑定到 **`model + effort`**（`model_spec`），不绑定到运行它的宿主外壳；同一底层模型在任意宿主上共享相同能力属性，宿主仅决定可达路由与额度池归属：

```toml
# 示例：policy.toml 中的可选 [capabilities] 节

[[capabilities.tiers]]
id = "engineering_review"
# 同级合格模型配置集合；仅集合内允许按额度与成本自动择优
qualified = [
  { model = "gpt-6.3-astra", effort = "high" },
  { model = "claude-opus-5-5", effort = "high" },
  { model = "gemini-4-neon", effort = "high" },
]

[[capabilities.hard_bans]]
# 硬禁令：触发即拒派，不允许以任何额度理由绕过
selector = { provider = "kimi" }
disallowed_tiers = ["engineering_review", "final_acceptance"]
reason = "不用于大型工程验收或最终独立复核"

[[capabilities.hard_bans]]
selector = { model = "claude-haiku-*" }
max_context_tokens = 100000
reason = "超过 100K 上下文时质量显著退化"

[[capabilities.caveats]]
# 非硬阻断的已知缺陷提示，在候选清单与派发回执中透出紧凑告警
selector = { model = "gpt-6.3-astra" }
conditions = ["screenshot_visual_inspection"]
code = "screenshot_accuracy_caveat"
note = "截图细节核查存在已知缺陷，需人工或替代模型复核"
```

## 3. 两阶段路由与“零静默降级”硬门禁契约

派发与路由选择严格执行两阶段漏斗，彻底取代单轴加权综合打分：

### 3.1 第一阶段：硬门禁过滤

1. **策略与临时规则**：先套用 `policy.allow` / `policy.deny` 与当前有效 `active_overrides`（临时规则）。
2. **能力硬禁令**：匹配 `capabilities.hard_bans`（任务档位或上下文规模超限）的候选直接剔除并记录 `capability_banned`。
3. **合格集合锁定**：
   - 若调用方指定 `task_tier`，候选必须落在 `capabilities.tiers[id].qualified` 内；
   - 若调用方显式指定 `model` / `effort`，则目标配置本身构成唯一合格集合，不得擅自替换成其他模型或更低 `effort`。
4. **一等独立复核门禁（`purpose = "review"`）**：
   - **模型胜任度**：强制要求候选满足对应复核档位且无硬禁令；
   - **独立原生会话与谱系隔离**：强制要求新建独立原生会话，且按波次 0 血缘模型排除被审实现会话及其污染谱系；
   - **跨厂商判定**：严格按底层 **`model_origin`**（如 `openai`、`anthropic`、`google`）而非宿主外壳（`harness`）判定，因此同一宿主内的 `agy(gemini) → agy(claude)` 满足跨厂商。

### 3.2 第二阶段：合格集合内细粒度额度与成本择优

仅在通过第一阶段的合格候选集合内，消费波次 0 `quota-signals/1`（固定窗节奏比、有效耗尽预测、滚动窗余量、原生阻断标志）与本地手工预算余量排序择优。额度信号绝不把不合格模型抬进候选集。

### 3.3 三类强制阻塞回执（严禁静默降级）

| 错误码 / 状态 | 触发条件 | 强制行为与最小返回字段 |
|---|---|---|
| `qualified_pool_exhausted` | 合格集合内所有候选均不可用、被临时禁用、满池或触及额度/预算红线 | **严禁自动降到更弱模型或更低 `effort`**。返回 `requested_tier`（或请求配置）及 `candidates[]`（每项含 `provider`/`model`/`effort`/`blocker`/`remaining_percent`/`resets_at`），交由主控决定等待、换方案或请示用户 |
| `cross_vendor_review_unavailable` | `purpose="review"` 下所有不同 `model_origin` 的合格候选均不可用 | 即使在默认 `cross_vendor="prefer"` 下也**严禁静默退回同厂商**。返回该码与 `same_vendor_candidates[]`；仅当 `cross_vendor != "required"` 且主控显式传 `allow_same_vendor_fallback=true` 时才放行，并在回执与结果配置中写入 `review_gap: "same_vendor_fallback"` 供验收留痕 |
| `native_selection_mismatch` | 原生会话回读到的实际 `model` 或 `effort` 与获准请求不一致（如宿主暗中改道或降档） | 立即标注配置失配与降级告警，禁止把降档结果静默伪装为原请求档位通过 |

## 4. 控制面稳定 JSON 契约（`control-plane/1`）

本节在现役 `chancery control --state-dir <ROOT> --json` 与 `chancery policy` 子命令基础上做向后兼容演进，作为 SwiftUI 菜单栏应用的唯一数据源。

### 4.1 只读总快照：`chancery control --state-dir <ROOT> --json`

继承波次 0 的**冷态零写入承诺**：不传 `--refresh-quota` 时，不写 SQLite、不产生 WAL/SHM、不启动任何原生子进程。仅当用户在菜单栏显式触发“刷新额度”时，才调用 `--refresh-quota all`（或指定 provider）。

```json
{
  "contract_version": "control-plane/1",
  "state_root_id": "<root-id>",
  "as_of": "2026-12-14T07:20:00Z",
  "route_id": null,
  "health": {
    "status": "ok",
    "reason": null
  },
  "policy": {
    "revision": "<sha256-prefix>",
    "source": "policy_file",
    "active_overrides": [
      {
        "id": "<32-hex>",
        "status": "active",
        "kind": "deny",
        "provider": "agy",
        "model": "claude-opus-5-5",
        "created_at": "2026-12-14T06:00:00Z",
        "expires_at": "2026-12-14T10:00:00Z",
        "remaining_seconds": 9600
      }
    ],
    "budgets": {},
    "capabilities": {
      "tiers": [],
      "hard_bans": [],
      "caveats": []
    }
  },
  "native_quota": {},
  "quota_scope": "shared_modeb_cache",
  "recent_usage": {},
  "task_usage": {},
  "slots": {},
  "tasks": [],
  "waiting_for_approval": 0,
  "programs": {},
  "observations_pending": {
    "count": 0,
    "items": []
  },
  "sessions": null,
  "delegations": null,
  "halt_snapshot": null
}
```

**V1 / V2 分阶段填充规则（解除前后端耦合）**：
- **V1（波次 0 + 主线 A 完成后即稳定）**：`health`、`policy`（含 `active_overrides`、`budgets`、`capabilities`）、`native_quota`、`recent_usage`、`task_usage`、`slots`、`tasks`、`waiting_for_approval`、`programs`、`observations_pending` 全部就绪。此时 `sessions`、`delegations`、`halt_snapshot` 允许为 `null`，SwiftUI 菜单栏应用即可上线 V1。
- **V2（主线 B 与主线 C 停机断点落地后增量填充）**：
  - `sessions[]`：原生会话清单，每项含 `session_id`、`provider`、`origin`（`chancery_created` / `user_attached` / `user_owned`）；
  - `delegations[]`：委托树节点，含 `delegation_id`、`parent_delegation_id`、`session_id`、`depth`、`deliver_to`、`state`（`active` / `user_intervened` / `taken_over` / `halted` / `closed`）与脱敏后的授权摘要；
  - `halt_snapshot`：当 `health.status == "unreliable"`（触发 [ADR-0007](../adr/0007-halt-without-bypass-or-blind-cancel.md)）时，返回三段式清单：`confirmed_not_sent[]`、`send_unknown_frozen[]`、`confirmed_in_flight[]`。

### 4.2 受控写入口（均支持 `--json`、预览与 `--apply`）

| 管理操作 | CLI 入口 | 相比现役的最小扩展 |
|---|---|---|
| **临时规则管理** | `chancery policy override {list,add,revoke} --state-dir <ROOT> --json [--apply]` | 现役支持 `deny` / `concurrency_cap` 与 `--duration` / `--until` / `remaining_seconds`（历史 `posture` 规则保留只读兼容）；支持按 `model_origin` 选择器批量临时禁用（如一键暂停某底层模型家族）以及 `--note` 备注 |
| **手工预算** | `chancery policy budget <provider> ... --state-dir <ROOT> --json [--apply]` | 已支持任意 Provider 的 USD 成本上限（`max_cost_usd_24h` / `7d` / `month`）与滚动 token/运行次数预算，以及 `--expected-revision` 乐观锁；非 DSH 费用按根内价表/覆写与已定价记录估算 |
| **能力规则调整** | `chancery policy capability {show,set-tier,ban,unban} --state-dir <ROOT> --json [--apply]` | 走与 `policy.toml` 相同的 `preview → impact → apply` 原子发布流，校验 `expected_revision` |
| **体感偏差确认** | `chancery observations {list,confirm,dismiss} --state-dir <ROOT> --json [--apply]` | 列出 `chancery-review` 产出的待确认条目；用户确认后按脱敏格式追加到 `~/.config/agent-chancery/model-observations.md`，不写入 `issue inbox`，可选输出对应的 `policy.toml` 变更预览 |

### 4.3 SwiftUI 菜单栏应用（主线 D）四卡片对接矩阵

1. **配置与临时规则卡**：读 `policy.active_overrides`（本地按 `expires_at` 渲染实时倒计时），写走 `policy override add/revoke --apply`。
2. **细粒度额度与手工预算卡**：读 `native_quota`（`quota-signals/1` 组窗口、节奏状态、提前耗尽告警）与 `recent_usage`/`policy.budgets`；手动点击刷新才调 `control --json --refresh-quota all`；写预算走 `policy budget ... --apply`。
3. **活跃任务与委托树卡**：V1 展示 `slots`、`tasks` 与 `waiting_for_approval`；V2 检测到 `delegations != null` 时自动切换为父子委托树，并高亮 `user_intervened` / `taken_over` 与 `health.status != "ok"` 时的三段式 `halt_snapshot`。
4. **模型能力与体感偏差卡**：读 `policy.capabilities` 与 `observations_pending`，用户在卡片内直接点“确认入档”或“忽略”，对应调用 `observations confirm/dismiss --apply`。

## 5. Agent 入口的 Token 效率硬规则（Day 1 生效）

为避免先写臃肿结构再到后期返工，主线 A/B/C 新增与改造的面向 Agent 的回执（MCP 工具与 CLI `--json`）统一遵守：

1. **省略默认与空值**：未激活的覆盖、空告警数组、`null` 可选字段在面向 Agent 的响应中默认省略（显式缺证字段仍以 `"unknown"` + `reason` 明确表达，不靠省略伪装正常）。
2. **机器短码替代长文提示**：阻塞、降级告警、权限拒绝均使用稳定短码（如 `qualified_pool_exhausted`、`cross_vendor_review_unavailable`、`capability_banned`），不在每次工具回执里重复灌输整段操作手册。
3. **默认摘要 + 按需下钻**：列表与巡检默认 `view="summary"` 并支持紧凑字段集，详细配置、原件正文与完整历史仅在主控按原引用下钻时返回。
4. **稳定键名优先于人类排版**：`chancery CLI` 在 `--json` 模式下输出单行紧凑 JSON（或提供 `--compact` 默认给 Agent 脚本调用），面向用户的视觉展示全部归口 SwiftUI 菜单栏应用。
