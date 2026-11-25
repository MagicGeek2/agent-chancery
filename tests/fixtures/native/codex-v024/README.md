# Codex app-server 第 0 阶段片段

`frames.jsonl` 从 v0.2.4 第 0 阶段 `codex-app-server/frames/` 选取。每行的 `source` 保留文件、行号、连接名和方向。来源中的 `recv` 是 app-server 发给探针的帧，`send` 是探针实际发给 app-server 的帧。后者可用来核对客户端预期应答。探针的本地观察记录没有进入夹具。

选取保留外层 RPC ID 的类型、线程和关联轮的身份关系。应用了固定的替代原生 ID，示例用户输入和线程预览统一为 `OFFLINE_INPUT`，运行目录使用 `<WORKSPACE>`、`<SCRATCH>` 和 `<CODEX_HOME>`。正文标记和用量数字来自录帧。测试生成的分页、类型碰撞和重复匹配是可控故障样本。

| 来源 | 夹具中的行为 |
| --- | --- |
| `core.jsonl` | 能力握手、线程配置、轮开工、正文、取消、分页和多轮用量 |
| `recovery_same.jsonl` | 首条输入前历史不可用、历史中的 `clientId` 和活跃线程恢复 |
| `recovery_cross.jsonl` | 第二写者冲突、第二进程读取 `interrupted/completedAt=null` 及原写者结束后的历史 |
| `commands.jsonl`、`repeat_command.jsonl`、`file_changes.jsonl`、`permissions.jsonl` | 原生选项、同一命令条目的两个终端输入审批以及文件与权限范围 |
| `questions.jsonl`、`questions_default.jsonl`、`mcp_verification.jsonl` | 阻塞及非阻塞提问、MCP 准入后同轮表单 |
| `callback_first_late.jsonl`、`recovery_command_disconnect.jsonl`、`callback_lifecycles.jsonl` | 原生关闭后首答，以及同一 app-server 重接后重送尚待答的原请求 |
| `dynamic_tools.jsonl` | 需要由产品显式处理的动态工具回调样本 |

通过 `tests/peers/codex_frames.py` 使用帧，可在每次调用时替换工作区或主线程及轮 ID。对端通过 stdio 发回脚本安排的结果。跨进程锁、宿主和模型行为由相应的真机验收取证。
