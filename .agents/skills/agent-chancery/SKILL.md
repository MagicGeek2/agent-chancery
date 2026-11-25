---
name: agent-chancery
description: 通过机枢院 MCP 委派 Kimi Code、DeepSeek Harness 或 Codex，等待并读完结果，处理原生权限、提问和续聊。
---

# 委派给原生 Agent

使用宿主当前公开的机枢院工具。`agent_chancery` 是默认服务名；配置了其他名称时使用实际注册名。同类委派走宿主自己的子代理；机枢院拒绝已识别的同类派发和续聊。

1. 用 `dispatch(provider, workspace, instruction, request_key)` 派发。`provider` 选 `kimi`、`dsh` 或 `codex`，`workspace` 指向已有目录。省略模型和推理强度时沿用原生设置。保存 `task_id`、`operation_id` 和已取得的 `turn_id`。同一派发需要重试时沿用原键和原参数。
2. 用 `wait(tasks=[{"task_id":"<TASK>","operation_id":"<OP>"}], seconds=25)` 固定原操作。分别处理运行中、待答、终态和未知；单项等待可能因进展提前返回。收到待答先处理，再继续观察原轮；超时后继续等。多任务、宿主提醒、找回任务及控制见[操作细节](references/operation-details.md)。
3. 核对原轮 `prompt_terminal`、`terminal_kind` 和 `stop_reason`；终态不证明正文完整。`final=false` 或归属待证时沿原轮补读，证据不足保留未知。用 `result(task_id=..., turn_id=..., offset=0)` 读取答案。续页固定首页的 `turn_id`，传 `next_offset` 作为下一页 `offset`，并传首页的 `snapshot_sha256`，直到 `eof=true`。核对实际收到的页完整连续。遇到截断，调小 `limit` 重读缺页。遇到 `snapshot_changed` 或摘要变化，从 `offset=0` 重读同一轮。结合原轮终态和读到的答案判断任务结果。

## 收到 Kimi 待答

权限看 `permission_review.status`。Claude hook 提醒可能直接附带 `permission`，按下列规则处理；没有附带时，用 `status(task_id=...)` 读待答。任何答复返回 `permission_changed` 时，回读原请求，重新核对授权。

- `ready`：核对 `scope` 的全部范围与用户授权。授权吻合时，立即用 `respond_args` 加选定的原 `option_id` 调用 `respond`，随后继续 `wait`。这一分支直接答复，跳过原件读取。如果需要新授权，就把 scope 和原选项交给用户决定。
- `full_read_required`：按[权限原件](references/permission-transport.md)读完固定原件。核准授权后，用 `respond_args`、原 `option_id` 和 `source_snapshot_sha256` 答复。
- `review_required`：按[权限原件](references/permission-transport.md)查看未决原因和可用原件。当前只可等待复核，或选择仍有效且绑定到这次请求的原拒绝项。

Kimi 表单只支持封闭对象中的文本、单选和字符串多选，不能处理任意 schema 或 URL；不适用时按用户决定拒绝或取消。提问按原参数答复。选项式问题传 `task_id`、`request_id` 和原 `option_id`，结构化问题按 `requestedSchema` 提供 `content`。DSH 的问题写在答案中，原轮结束后用 `followup(task_id, instruction, request_key)` 回答。每条新续聊使用新的稳定键。[提问与续聊细节](references/operation-details.md#提问与续聊)

需要统计已经发生的用量时，读[用量报告](references/usage-reports.md)。

Codex 待答先核对原请求、轮和授权，按[五类回调答复](references/operation-details.md#codex-回调答复)处理；它没有 Kimi 的 `respond_args`。非阻塞请求不代表轮已停止。写出未知时保留原引用，不要换键重发。
