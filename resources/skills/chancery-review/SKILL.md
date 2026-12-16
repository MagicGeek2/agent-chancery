---
name: chancery-review
description: 阶段性开发、版本收尾或协作结束时，如果本阶段用过机枢院，结合对话与本地记录复盘应用问题和模型配置体感偏差，经用户确认后分别处理。
---

# 复盘本阶段的机枢院使用

1. 先用 `info(section="installation")` 查看 `installation_command.command`，将受管 `chancery` 的绝对路径代入 `<CHANCERY_BIN>`，后续 CLI 命令也使用这一路径。MCP 不可用时从宿主注册配置核对。若工作区沙箱限制访问状态目录，按宿主授权在沙箱外执行。沿用本阶段实际使用的状态根和项目目录，从阶段起始日取证。

   ```sh
   '<CHANCERY_BIN>' review --state-dir '<STATE_ROOT>' --workspace '<WORKSPACE>' --since '<YYYY-MM-DD>' --json
   ```

   `--since` 按 UTC 自然日筛选，包含起始日。日常先加 `--view summary` 控体量，需要细查时用 `--section` 按节下钻；工作区含多个平行副本时可重复传 `--workspace` 或改用 `--project`。核对发生次数、适用分母、`unscoped` 无归属调用数和缺证数，保留能回查的本地证据引用。复盘涉及多个状态根时，逐个读取。读不到一致的视图时，把这部分记为缺证。
2. 对照本阶段的对话，回想卡顿、报错重试、被迫取消、提示误导和结果返工。找出由机枢院引起或放大的共性问题，排除业务项目自身的缺陷。对取消动机、结果未采纳和派发前犹豫等主观体验，写明对话里实际发生了什么。
3. 核对模型配置与体感偏差。沿用原取证范围，用 `--section routes` 下钻并读取完整视图，查看各组 `model + effort` 的调用次数、P50/P95 耗时、续轮、取消与终态统计，留意耗时缺证。结合本阶段对话、现役 `policy.toml`（含可选 `[capabilities]` 能力档位、硬禁令与 `caveats`）和 `~/.config/agent-chancery/model-profiles.md`（若存在），判断同类场景中的实际体感是否明显高于或低于预期。

   复盘记录统一使用统一模型名（如 `deepseek-flash`、`k3.1-pro-highspeed`、`gpt-6.3-astra`）；原始 DSH／Kimi 协议名按统一模型名归一。涉及独立复核时一并核对 `review_gap`、`caveats` 与能力档位是否匹配当轮实际执行证据。
4. 把机枢院共性问题的多次表现归成一条草稿。每条写清 `title`、`category`、`severity`、`symptom` 和 `impact`，有帮助时附 `repro_hint` 和匿名 `evidence_refs`。去掉业务代码、项目名称、路径、账号和凭据。把草稿清单展示给用户，逐条确认提交范围。

   - `category` 可选 `ux`、`protocol`、`performance`、`notifications`、`permissions`、`routing`、`cli`、`docs` 或 `other`。
   - `severity` 可选 `blocker`、`high`、`medium` 或 `low`。

5. 将模型配置与体感的个性化偏差单独列一节，请用户逐条确认。确认后按脱敏格式追加到 `~/.config/agent-chancery/model-observations.md`，写清日期、场景、`model + effort`、预期与实际偏差和匿名证据引用。也可由用户决定直接微调 `model-profiles.md` 或 `policy.toml`。个性化偏差不写入 `issue inbox`。
6. 将用户确认的机枢院共性问题写入 `issue inbox`。用 MCP 的 `report_issue` 提报，无 MCP 时将 JSON 对象传给 `chancery issue add --stdin --json`。每份新提报都新增一条独立记录。为每份报告使用稳定、匿名的 `request_key`，重试沿用原键并通过 `replayed` 核对是否重放原回执。回报每条的 `#ID`，遇到失败时给出对应条目和原因。回到机枢院维护时，由维护者用 `chancery issue merge` 归并确认同根因的记录。
