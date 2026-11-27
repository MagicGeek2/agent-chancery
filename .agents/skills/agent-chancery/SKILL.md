---
name: agent-chancery
description: 按整项交付判断。分工或点名涉及外部、需另一家独立意见或多份材料逐项对照时，委派 Kimi Code、DeepSeek Harness 或 Codex。点名优先，限获准分享。只改写单句且项目未安排独立核对时自办。宿主内复核用原生子代理。
---

# 委派给原生 Agent

用户请你安装或配置机枢院时，按仓库的 `docs/agent-setup.md` 操作。预检省略 `--cc-switch`。正式配置前，如果用户还没就“是否读取 CC Switch 卡片”这个问题本身作答，说明读取范围、SQLite 按页读取会经过含凭据的数据页，以及可跳过的选项，再问用户是否同意。如果用户给过的其他限制看起来隐含了答案，把你的推断写在问题里，请用户确认。只有用户就这个问题明确作答后，才传 `--cc-switch yes` 或 `--cc-switch no`。无法当场询问或等不到答复时，停在预检，把问题交给用户。

`setup` 默认以只读方式打开对应宿主的用户级设置，只用 `hooks` 段识别旧项，不输出其他设置内容。用户要求不读用户级设置时，在预检和正式配置命令中都加 `--skip-user-hook-scan`，不要为此修改代码或绕过扫描。项目级照常处理，报告会提示用户级未检查，可能与项目 hook 重复触发。

先看交付要求、项目分工和允许分享的材料。多份材料可独立核对且合稿须逐项给依据时，结合握手里的候选及其能力考虑分组。可以请合适的外部 Agent 核对一组获准分享的材料，自己处理其余部分，再按原轮读回并核对依据。按整项交付和项目约定判断分工。只需改写单句，且项目未安排独立核对时，自己完成。限本宿主的独立复核用原生子代理。

优先按用户指定的人选和范围处理。查 `info` 核实当前连接的候选。指定对象不可用时说明原因和可选人选，由用户授权决定是否替换。同类委派走原生子代理。使用宿主实际注册的机枢院工具，默认服务名是 `agent_chancery`。

1. 用 `dispatch(provider, workspace, instruction, request_key)` 派发。`provider` 选 `kimi`、`dsh` 或 `codex`，`workspace` 指向已有目录。省略模型和推理强度时沿用原生设置。保存 `task_id`、`operation_id` 和已取得的 `turn_id`。同一派发需要重试时沿用原键和原参数。
2. 用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>"}], seconds=25)` 固定原操作。分别处理运行中、待答、终态和未知；单项等待可能因进展提前返回。收到待答先处理，再继续观察原轮；超时后继续等。多任务、宿主提醒、找回任务及控制见[操作细节](references/operation-details.md)。
3. 核对原轮 `prompt_terminal`、`terminal_kind` 和 `stop_reason`，并用 `result(task_id=..., turn_id=..., offset=0)` 读正文。Codex 原轮已有原生终态、`final=false` 且正文待补证时，读该轮正文首页或用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>","turn_id":"<TURN>"}], seconds=0)` 可唤起后台只读补查。首次可能返回补查前的快照，随后回读同一轮。正文证据有冲突时，从首页的 `answer_attribution` 取 `reason` 和 `native_record_ref`，带上原轮引用去原生线程核对。续页固定首页的 `turn_id`，用 `next_offset` 和首页的 `snapshot_sha256` 连续读到 `eof=true`。回包截断时调小 `limit`，摘要变化时从该轮的 `offset=0` 重读。结合 `final`、正文归属和原生终态判断结果，证据不足就保留未知。

## 收到 Kimi 待答

权限看 `permission_review.status`。Claude hook 提醒可能直接附带 `permission`，按下列规则处理；没有附带时，用 `status(task_id=...)` 读待答。任何答复返回 `permission_changed` 时，回读原请求，重新核对授权。

- `ready`：核对 `scope` 的全部范围与用户授权。授权吻合时，立即用 `respond_args` 加选定的原 `option_id` 调用 `respond`，随后继续 `wait`。这一分支直接答复，跳过原件读取。如果需要新授权，就把 scope 和原选项交给用户决定。
- `full_read_required`：按[权限原件](references/permission-transport.md)读完固定原件。核准授权后，用 `respond_args`、原 `option_id` 和 `source_snapshot_sha256` 答复。
- `review_required`：按[权限原件](references/permission-transport.md)查看未决原因和可用原件。当前只可等待复核，或选择仍有效且绑定到这次请求的原拒绝项。

Kimi 表单只支持封闭对象中的文本、单选和字符串多选，不能处理任意 schema 或 URL；不适用时按用户决定拒绝或取消。提问按原参数答复。选项式问题传 `task_id`、`request_id` 和原 `option_id`，结构化问题按 `requestedSchema` 提供 `content`。DSH 的问题写在答案中，原轮结束后用 `followup(task_id, instruction, request_key)` 回答。每条新续聊使用新的稳定键。[提问与续聊细节](references/operation-details.md#提问与续聊)

需要统计已经发生的用量时，读[用量报告](references/usage-reports.md)。

Codex 待答先核对原请求、轮和授权，按[五类回调答复](references/operation-details.md#codex-回调答复)处理；它没有 Kimi 的 `respond_args`。非阻塞请求不代表轮已停止。写出未知时保留原引用，不要换键重发。
