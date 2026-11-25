# 原生 ACP 录制夹具

每个场景是一份 `agent-chancery-acp-recording/v1` JSON。两家的 `new`、`followup`、`read-old-turn`、`restart`、`long-output` 和 `cancel` 各有一份。Kimi 另有 `permission` 和 `question`，DSH 另有 `close`。版本、实际权限模式或客户端策略、脱敏工作区和 Provider 报告的用量在每份夹具的开头。

## 离线对端怎样读取

1. 按 `requires` 先运行依赖。相同的 `connection` 在同一个 stdio 对端进程里接续。走 `restart` 时先关闭旧进程，在新的连接里保留会话占位符。 `read-old-turn` 的 `frames` 为空，调用方直接用 `checks` 检查旧轮结果。
2. 按数组顺序处理 `frames`。每项的 `message` 是一条解析后的 JSON-RPC 2.0 原生消息。收到 `client_to_provider` 所列请求或回调答复后，再发送随后的 `provider_to_client` 消息。两端 stdio 都用 UTF-8，每行一个 JSON 对象。通知没有 `id`。
3. `after_ms` 从本场景第一帧起算，保留实录相对时序。功能测试可以只依照次序推进，控制竞态用可控时钟。 `source_seq` 是原始流的帧号，`recorded_stream` 指向本地原始录制中的文件。
4. 把 `<WORKSPACE:…>` 换成测试临时目录，按连接保留会话、消息和工具调用占位符的一致性。更换客户端 RPC ID 时，把相应响应绑定到新 ID。客户端请求和 Provider 回调各自关联发起方、ID 类型和 ID 值。Kimi 实录的回调 ID `0` 和 `1` 有效，可能和另一方向的 ID 重合。
5. `checks` 记录服务层的结果、旧轮、重启和关闭验收点。答案页使用字符偏移和同一 `snapshot_sha256`。长输出两套夹具保留完整正文，将 `agent_message_chunk` 的文本拼接即可复算长度和摘要。 `usage` 来自 Provider 自有持久日志，`not_reported` 表示原件缺结算。 `usage_update.used/size` 保留在 ACP 帧里，表示上下文占用。

权限样本里两个回调先后到达。客户端回复第一个后，对应的两条工具更新在第二个仍待答时到达。测试可在这份录制上调整事件顺序，构造一次性拒绝、旧答复和审批前更新的对照。结构化提问用 `elicitation/create` 回调，回包使用原生表单字段名。两家的取消都发送通知并等原 `session/prompt` 的终态。DSH 关闭单独走 `session/close`。

会话、工具和消息 ID 已替换，工具调用 ID 在同一链里保持一致。思考片段保留帧和类型，内容换成占位符。本机安装的命令和说明也换成占位符。客户端入参的 JSON-RPC 结构和数值 ID 保持实录。`recorded_stream` 是录制时的来源文件名。回放方法见[离线对端说明](../../peers/README.md)。
