# 用量报告

Codex 被调用的用量按原生线程和轮分账，与调用方 rollout 分开；缺少可信基线或归属时保持未知，重复快照不重复计数。

`source_kind=codex-app-server` 对应被调用账目，`codex-rollout` 对应显式导入的调用方记录；仅按 `--provider codex` 会包括两类。误导入同一被调用线程的 rollout 会标记 `conflict`，不重复计数，但范围总量可能未知。缺少已确认的原轮终态或可信基线，或计数回退时，检查 `unknown_limits`。

对机枢院状态账本、已有显式原件或具名 Claude Code 会话运行 `chancery usage report`。使用已经配置的状态根或用户明确选定的证据。

```sh
chancery usage report --state-dir '<STATE_ROOT>'
chancery usage report --state-dir '<STATE_ROOT>' --provider codex --task-id '<TASK_ID>'
chancery usage report --evidence-root '<EVIDENCE_ROOT>' --manifest '<MANIFEST_REL>'
chancery usage report --claude-session '<SESSION_JSONL>' --include-subagents
```

- 账本模式可用 `--since`、`--until`、`--project`、`--provider` 和 `--task-id` 缩小范围。Provider 值为 `kimi`、`dsh`、`agy`、`grok`、`codex` 或 `claude-code`。单任务报告不会分摊整段宿主会话的用量。
- 账本行可关联原轮时，`turn_configuration` 与同轮 `result(section="configuration")` 共用三列。<!-- begin: configuration -->常规派发简报默认按所选配置直接写，无需为汇报专门回查。只在排查异常、审计取证或怀疑配置漂移时按首派和续轮分别核对。同轮提醒或用量已有字段证据或明确缺证原因时可直接引用。否则按原 task_id 与 turn_id 读 result(section="configuration", view="summary")。实际配置看 turn_configuration.effective.fields.<字段>，步骤值取 turn_configuration.effective.steps[] 中同一 step_ref 的 fields。逐字段核对原 task_id/operation_id/turn_id 及 level、value、source。缺证报 unknown 和原原因。请求值和线程设置各按原列报告。<!-- end: configuration -->历史缺证项带 `missing_legacy_evidence`。
- manifest 模式重算选定场次及阶段的证据。Claude 模式可重复指定 `--claude-session`，可用带时区的 `--since` / `--until`；`--include-subagents` 只增加具名父会话下的子代理日志。
- 报告默认输出到 stdout。用 `--output '<REPORT_REL>'` 写新文件，路径相对于显式证据根，否则相对于当前目录。需要复算指定价格版本时用 `--price-table`、`--calendar`。

需要把明确选择的原件写入账本时，用 `chancery usage import --state-dir '<STATE_ROOT>'`，每次选择一种来源。可传 `--evidence-root '<EVIDENCE_ROOT>' --manifest '<MANIFEST_REL>'`，或用可重复的 `--codex-rollout '<ROLLOUT>'` / `--claude-session '<SESSION_JSONL>'`。查看导入的新增、重复、补齐和失败／未知记录。

报告的 `reported_settled_tokens` 是已知结算小计，`total_tokens=null` 表示整个所选范围的总量仍有缺口。引用费用时一起检查 `unknown_limits` 和 `pricing_versions`。报告计算依所选原件和价表，账户扣款需要各自的账单原件；查询原生剩余额度或滚动预算状态请用 `chancery quota` 或 MCP `info(section="quota")`。

状态根内的 `<STATE_ROOT>/pricing-override.json`（须为 `0600` 私有常规文件）会自动作用于带 `--state-dir` 的离线报告、账本导入、本地费用预算与 `control`；可选 `<STATE_ROOT>/model-catalog.toml`（同样为 `0600`）用于状态根模型目录覆写。两者结构校验均 fail closed，任一缺陷不会部分生效。模型与定价按统一模型名归一（如 `deepseek-flash` 对应定价家族 `deepseek-v4-flash`），DSH 与 Kimi 原始协议名仅作兼容输入；引用金额时核对 `pricing_versions.price_table`（含覆写 `version` 与 `base`）及 `unknown_limits`。
