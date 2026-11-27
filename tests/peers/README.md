# 原生离线对端

## Kimi 与 DSH

`kimi acp` 和 `dsh --profile acp` 通过 stdin/stdout 收发 UTF-8 JSON-RPC。把 `BINARIES[provider]` 传给 `chancery serve` 相应的 `--kimi-binary` 或 `--dsh-binary`，将 `PeerControl(tmp_path / "peers").env` 加入其环境。两个离线程序也接受版本和帮助探测，探测不会启动 ACP。

`control.plan(provider, steps, connection=1)` 给该 Provider 的第一个 ACP 进程准备脚本。Kimi 和 DSH 各自从 1 编号，客户端重启后沿用同一控制目录时，新对端取下一编号。计划应在启动对应进程前写好。并发测试若需把连接编号固定到指定任务，可以先等一个进程的 `start` 记录再启动下一任务。

实录在 [tests/fixtures/native](../fixtures/native/README.md)。`recorded_steps("kimi-new", "kimi-followup", workspace=workspace)` 按顺序返回可编辑的步骤，换入临时工作区。同一原生连接内的录制可以组合，重启另用一个计划。`strict=True` 核对除动态 RPC ID 外的完整客户帧，`timing=True` 可保留帧间录制延迟。功能测试可用 `negotiate=True` 按原生菜单处理可选配置请求。`startup_steps(provider, workspace, session_id="sample-a")` 只取握手和新建会话，接受可选配置，之后可接手写步骤。加 `resume=True` 时使用 Kimi `session/load` 或 DSH `session/resume`。

```python
from peers.control import PeerControl, startup_steps

control = PeerControl(tmp_path / "peers")
steps = startup_steps("dsh", workspace, session_id="sample-a")
steps += [
    {"recv": {"method": "session/prompt", "params": {"sessionId": "sample-a"}}, "capture_id": "prompt"},
    {"gate": "before-terminal"},
    {"send": {"result": {"stopReason": "end_turn"}}, "reply_to": "prompt"},
]
control.plan("dsh", steps)
# 经 MCP 发起 dispatch 后等待对端收到原生 prompt。
control.wait_gate("dsh", "before-terminal")
assert len(control.received("dsh", method="session/prompt")) == 1
control.release("dsh", "before-terminal")
```

`recv` 默认匹配所给字段，可用 `exact=True` 核对整个对象。`send` 和 `recv` 在未指定时补 `jsonrpc="2.0"`。`capture_id` 记录该请求的整数或字符串 ID，`reply_to` 把同一 ID 写入预期或待发答复。Provider 回调可在 `send` 中指定 ID 并用自己的标签绑定。录制会为两端各自生成标签，两个方向可使用相同 ID。

脚本可以在任意两个步骤之间加入控制。

| 步骤 | 含义 |
| --- | --- |
| `{"gate":"name"}` | 等 `control.release(provider, "name", connection=...)`，期间继续收件并记账。 |
| `{"mark":"name"}` | 写入标记，供测试端等待或核对先后。 |
| `{"hold_ms":25}` | 在真实计时内继续收件，之后执行下一步。 |
| `{"raw":"..."}` 或 `{"raw_hex":"ff0a"}` | 写指定的 stdout 字节，按需自行加换行。 |
| `{"stderr":"...\n"}` | 写指定的 stderr 文本。 |
| `{"close_stdout":true}` | 关闭 stdout，脚本可继续收件、停在门闩或退出。 |
| `{"exit":17}` | 立即退出，可放在首个 `recv` 前或收件未答时。 |

`control.events` 回读按连接编号保存的 `ledger.jsonl`。每条含 `event`、`seq` 和 `monotonic_ns`。`recv` 在完整消息入站时记录，即使还在等待门闩。`gate_open` 记录放行时已经读入但尚未消费的完整帧和尾字节数。`send` 在 stdout 写出并 flush 后记录。`done` 之后仍收件到 EOF，额外消息记 `unexpected`。用 `wait_for` 等待指定事件，用 `received` 核对实际入站动作。零收件依据应绑定到门闩、明确关闭或其他有序截点，账本只证明对端实际观察到的输入。

给注入故障的步骤加 `fault` 名称。对端在发出故障帧、到达指定门闩或执行断线后记录 `fault_hit`。响应规则写 `error` 时会自动要求命中。允许省略游标和显式空游标等同一故障的等价匹配可以共用一个名称。`lab` 结束时核查每条计划和对应连接的账本，找不到命中就让测试失败。

自检直接启动两个可执行程序，依赖公开夹具和 pytest。

```sh
.venv/bin/python -m pytest -q tests/contract/test_peers.py
```

## Codex app-server

`codex app-server --listen stdio://` 使用每行一个 UTF-8 JSON 对象，默认省略 `jsonrpc` 字段。测试通过 `BINARIES["codex"]` 指向离线程序。版本探测通过 `--version` 返回 `codex-cli 0.171.0`，可用 `CHANCERY_PEER_CODEX_VERSION` 给测试探针指定另一版本值，探测不领取连接编号。原生帧取自 [第 0 阶段片段](../fixtures/native/codex-v024/README.md)。

`PeerControl` 同样支持 `codex`。`initialize_steps` 和 `thread_steps` 准备握手及线程，`turn_steps` 可分别在回复和开工前停住，`completed_steps` 可在已写正文、尚未发送终态时停住。原生回复经 `capture_id/reply_to` 回显实际整数或字符串 ID。

```python
from peers.codex_frames import initialize_steps, thread_steps, turn_steps

start = turn_steps(before_reply="written")
control.plan("codex", [
    *initialize_steps(), *thread_steps(workspace),
    *start[:2], {"exit": 17},
])
# 经产品入口发起委派。
control.wait_gate("codex", "written")
(write,) = control.received("codex", method="turn/start")
client_id = write["params"]["clientUserMessageId"]
# 可以用实际 client_id 先准备第二连接的分页历史。
control.release("codex", "written")
```

`history_steps(workspace, turns=[[turn]], items={turn_id: [[user_item], [agent_item]]})` 配置历史页。客户端可在任意允许的时点请求线程、轮或条目，重复读取同一游标返回同一页。`item_page_errors={turn_id: {2: error}}` 用第一页实际发出的游标给该轮第二页注入错误。用 `terminal_turn(status="interrupted", completed_at=False)` 和 `resume_steps(conflict=True, optional=True)` 可以重现两个进程同时看到同一线程时的只读历史及写者冲突。连接计划各自由测试控制。

`respond_to` 可给计划登记一条随时应答的请求，例如 `{"respond_to": {"recv": {"method": "thread/read", "params": {"threadId": thread_id}}, "send": {"result": result}}}`。规则从登记时生效，能在等待门闩、执行后续步骤及脚本完成后应答，后登记的匹配规则优先。`params_absent` 可要求指定参数省略。只登记场景允许的查询。脚本仍按顺序匹配其他帧，并在 `done` 后把未匹配的帧记为 `unexpected`。

`callback_step` 可用录帧中的同条目多个命令回调和五类回调重送样本。用 `resolved_step` 注入原生关闭。第 0 阶段的重送来自同一个原生 app-server 的两个回环连接。对端自检用 `codex_reconnect.py` 在同一进程内更换本地管道，保留仍待答的原请求。产品 stdio 合同在原进程退出后核对原轮读回及旧请求拒答。

```sh
.venv/bin/python -m pytest -q tests/contract/test_v024_codex_peer.py
```

### v0.2.5 权限和插话夹具

- `thread_steps(params=…, params_absent=…, settings=…, omit_settings=…)` 可分别核请求与指定 `thread/start` 回包。`resume_steps` 也允许删改回包字段，`turn_steps` 可核沙箱对象与省略项。`settings_updated(workspace, **settings)` 给已有线程发设置变化。
- `steer_steps(instruction, turn_id=…, before_reply=…, rejection=…, disconnect=…)` 先收 `turn/steer`，然后按场景回原生轮 ID、原生错误，或断开。它捕获客户端消息 ID 为 `<label>-client-id`，默认 `label="steer"`。同一连接的 `user_message_step` 和 `history_steps` 可用 `captured_parameter("steer-client-id")` 填入实际 ID。跨连接从前一连接的 `received("codex", method="turn/steer")` 取 ID，再写入后续历史计划。
- 先后两段答复用不同的 `agent_message_steps(item_id=…)`，历史可跨页。把带客户端 ID 的 `user_item` 放在两段之间，或换成不匹配的 ID 验对照。`command_steps` 用同一个条目 ID 产生开始和完成。用 `frame("usage-first", turn_id=…)` 等实录帧模拟原轮与迟到用量。
- `model_rerouted(from_model=…, to_model=…, turn_id=…)` 按本机原生 schema 合成有轮归属的改路通知。

新增夹具自检运行 `.venv/bin/python -m pytest -q tests/contract/test_v025_codex_fixture.py`。
