# v0.2.6 ACP 原生报文摘录

这些摘录沿用原生 ACP 夹具的帧格式。它们从会话记录选取相关帧，适合为配置、回调和终态判定编写测试。报文顺序、原始行号和相对时间均按录制保留。会话 ID、工具 ID、路径和思考正文已替换。来源见主检出执行目录里的 `实测-agy.md` 和 `实测-kimi-dsh.md`。

| 夹具 | 原件与用途 |
| --- | --- |
| agy-endpoint-error | `04-acp-api-key.ndjson` 第 10–12 行。默认模型被端点拒绝。错误作为一个完整的正文片段到达，原轮返回 `end_turn`，没有 `result.usage`。 |
| agy-success | `05-acp-select-seed.ndjson` 第 2–12、16–18 行。恢复后依序设置模型家族和强度，收到合成短答以及使用量。 |
| agy-cancel | `07-acp-cold-load-cancel.ndjson` 第 18、24–31 行。取消通知之后原轮返回 `cancelled` 和结算用量。 |
| agy-permission | `08b-acp-permission-modes.ndjson` 第 23、26–31、35–36 行。审批回调使用字符串 ID，按原选项回答后工具继续。 |
| agy-form | `18b-acp-elicitation-choice.ndjson` 第 11、17–25 行。表单使用 `oneOf.const` 作答，原生继续并给出可核对的短答。 |
| agy-auth-required | `16-acp-env-unset.ndjson` 第 3–6 行。`initialize` 成功，随后的 `session/new` 明确拒绝认证。 |
| kimi-late-context-usage | `kimi-acp/acp-redacted.jsonl` 第 13、42–45 行。成功短答的 `end_turn` 不带 `result.usage`。下一次设置操作时才收到 `usage_update.used/size`，其中没有 prompt ID。这是上下文占用，不能当作迟到的结算。 |

agy 的缺用量成功对照由 `agy-success` 移除终态中的 `usage` 字段。引用错误文本的对照用同一份端点错误原件生成。两项均为离线变体，原件保持实录。

`kimi-model-steps.wire.jsonl` 摘录 Kimi 原始 wire 中首轮的 `turn.prompt`、`turn.ended` 和 `prompt.completed`。`turn.ended` 的两个 step 各自带模型，两步均无强度字段。

`dsh-model-steps.session.jsonl` 摘录 DSH 原始会话首轮，保留原始 `seq`。第一个 step 的 `request/header` 有模型和强度，两个 `assistant/message` 都带各自的模型。第二个 step 缺少自己的强度回报。两份原件的绑定会话见 `实测-kimi-dsh.md` 的测试残留登记。
