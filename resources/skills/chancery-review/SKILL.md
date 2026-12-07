---
name: chancery-review
description: 阶段性开发、版本收尾或一段协作结束时，如果本阶段用过机枢院，结合对话与本地记录复盘，经用户确认后提报脱敏问题。
---

# 复盘本阶段的机枢院使用

1. 沿用本阶段实际使用的状态根和当前项目目录，从阶段起始日取证。

   ```sh
   chancery review --state-dir '<STATE_ROOT>' --workspace '<WORKSPACE>' --since '<YYYY-MM-DD>' --json
   ```

   `--since` 按 UTC 自然日筛选，包含起始日。核对发生次数、适用分母和缺证数，保留能回查的本地证据引用。复盘涉及多个状态根时，逐个读取。读不到一致的视图时，把这部分记为缺证。
2. 对照本阶段的对话，回想卡顿、报错重试、被迫取消、提示误导、结果返工和用户吐槽。只保留由机枢院引起或放大的问题，排除业务项目自身的缺陷。对取消动机、结果未采纳和派发前犹豫等主观体验，写明对话里实际发生了什么。
3. 把同一问题的多次表现归成一条草稿。每条写清 `title`、`category`、`severity`、`symptom` 和 `impact`，有帮助时附 `repro_hint` 和匿名 `evidence_refs`。去掉业务代码、项目名称、路径、账号和凭据。把草稿清单展示给用户，逐条确认提交范围。

   - `category` 可选 `ux`、`protocol`、`performance`、`notifications`、`permissions`、`routing`、`cli`、`docs` 或 `other`。
   - `severity` 可选 `blocker`、`high`、`medium` 或 `low`。

4. 只提交用户确认的条目。用 MCP 的 `report_issue` 提报，无 MCP 时将 JSON 对象传给 `chancery issue add --stdin --json`。每份新提报都新增一条独立记录。为每份报告使用稳定、匿名的 `request_key`，重试沿用原键并通过 `replayed` 核对是否重放原回执。回报每条的 `#ID`，遇到失败时给出对应条目和原因。回到机枢院维护时，由维护者用 `chancery issue merge` 归并确认同根因的记录。
