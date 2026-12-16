# 派发与交接

<!-- begin: selection -->点名、需要另一位独立复核或多份材料逐项核对时先用 list_delegates 查本连接。只改写单句且项目未安排独立核对时自己完成。指定宿主内复核时用原生子代理。按整项交付、用户指定、项目约定、分享权限和协调成本分工。逐位写可接范围、可验收的工件和限制，说明推荐和核收者，写明待核人选的采用条件。用户要求先确认时，等确认再派。旧服务未公布 list_delegates 时用 info(section="agents")。<!-- end: selection -->获准委派后，给执行者明确范围、可见材料和交付工件。例如，请一位候选核对索引目标和标题，交逐条清单，由调用方核收。

派发前先理清各路之间的依赖。互不依赖的工作从一开始并行派发。下游可以先做准备，等上游交付文件出现后再开始依赖该结果的工作。几路工作要写同一个工作树、Git 暂存区或生成索引，或者要用同一把独占锁时，每路用独立的工作目录或副本，由调用方逐路合并。并行数遵守机枢院的上限；启用并发池时先看 `list_delegates` 的各池 `capacity`（含首单突发名额）与目标模型所属 `quota` 摘要，满额时按回执的 `limit_scope` 与 `read` 处理。

<!-- begin: dispatch -->省参清单只涵盖默认派发。缺模型或强度时用 info(section="agents", provider=...) 查获准组合。只缺档位时保留模型和强度，查该路由和策略。整路由阻断看 blocker，省参失败看 default_reason，程序或认证问题看 program_reason。目录证据 catalog_evidence 带观察时间和 stale 标记。no_success_on_this_route 表示观察范围内没有业务成功，success_scope_unknown 表示成功证据未扫描或超出有界范围，service_tier_unverified 表示已有业务成功但缺档位证据，available 表示该组合的执行维度已核实。<!-- end: dispatch -->定向目录中，`selectable` 表示当前可选，`availability` 给本路由的实跑证据。选人按 `info(section="policy")` 中的 `capabilities.tiers`、`capabilities.hard_bans` 与 `capabilities.caveats`；旧式 `delegation.roles` 只作兼容读取，`posture` 是模型画像与完整预算可见性完善前的过渡偏好。策略与文档统一使用统一模型名（如 `deepseek-flash`、`deepseek-v4-pro`、`k3.1-pro`、`k3.1-pro-highspeed`、`gpt-6.3-astra`），DSH `["deepseek-account","deepseek-flash"]`、Kimi `kimi-code/k3.1-pro` 等原始协议名仍被接受以兼容旧配置。任务明确、范围小或机械时用较低档，需要深入推理或在多种可能中作取舍时用较高档；派发前同时核对 7d 与 5h 额度窗口，不要因 5h 为 100% 而忽略紧张的 7d 余量或提前耗尽节奏。

独立复核派发：传 `purpose="review"`，并用 `reviewed_task_id` 指认被审任务或直接传 `author_model_origin`（`openai`、`anthropic`、`google`、`moonshot`、`deepseek`）；用 `task_tier` 锁定合格档位。系统按单作者排除并强制独立原会话与隔离上下文，默认跨厂商为强偏好、`cross_vendor="required"` 为硬门禁；跨厂商候选不可用时返回 `cross_vendor_review_unavailable`，严禁静默退回同厂商，只有非硬门禁且显式传 `allow_same_vendor_fallback=true` 才放行并在回执/配置留下 `review_gap="same_vendor_fallback"`。续轮契约只能收紧不能放宽，放宽 `purpose`、`cross_vendor`、`allow_same_vendor_fallback`、`estimated_context_tokens`、`conditions`、`author_model_origin`、`reviewed_task_id` 或 `task_tier` 会返回 `capability_contract_downgrade`；复核任务不能用同一 `task_id` 自审（`review_isolation_unavailable`）。

按业务完成标准核收工件。需要核实执行配置时，按[实际配置的取证条件](operation-details.md#实际配置)按轮核对。如需调整下次的模型或档位，结合本次质量考虑，实际用时和用量见[用量报告](usage-reports.md)。`dispatch` 的 `permissions` 必须是对象而非 JSON 字符串（Codex 用 `{"approval_policy": "never", "sandbox": "workspace-write"}` 等策略允许组合，Kimi/DSH/Antigravity 用 `{"mode": "<获准档位>"}`，如 DSH／Antigravity 的 `auto-approve`、Kimi 的 `auto`）；`dispatch` 与 `followup` 参数不要混用，`result` 读取保持同一 `operation_id` 与轮次引用。验收并确认无需续聊后，按 `result` 的 `close_hint` 调用 `close(task_id=...)` 或本地解绑 `chancery close --state-dir <STATE_ROOT> <TASK_ID> --local-only --json`；用户自有、外部纳管或已接管的会话只解除委托，不归档、不删除原生会话。

按风险安排验收和复核。每路在交付时验收一次，跨批次沿用相同用例的已有结果。已知失败先单独修通，再跑完整测试。重要交付另派一个任务做一次独立复核，按根因汇总发现后统一修复，修后核验受影响的范围。

## 标准派发要素

1. 写明目标、要交付的工件和验收条件。给出应运行的检查及预期结果。
2. 指定工作区、可读材料和准许修改的路径。共享工作区里写明文件归属及已有改动如何处理。
3. 写明依赖、可先做的准备和必须等到的上游交付。给出停止条件和需要调用方决定的事项。
4. 在派发参数中给出稳定的 `request_key` 和便于识别的 `label`。保存回执的任务和轮次引用。

## 上下游交接格式

```text
原引用  <task_id> / <operation_id> / <turn_id（已有时）>
结论    已完成、阻塞或仍在进行，以及当前可用的交付
变化    改了哪些文件或决策，影响哪些下游输入
证据    相对路径、检查命令和结果，或原轮读取引用
未决    尚缺的输入、证据或授权，以及下游需等待的条件
下一步  由谁在什么条件下接手，要做什么
```

下游先读交付引用和证据，再按约定范围继续。并行时只把获准的上游产物交给下游。

## 恢复在途任务

1. 压缩上下文前保存原引用、读取入口、最新进展和下一步。新会话接手时先读这些交接记录。
2. 用 `tasks(scope="mine", state_filter="active")` 找回本调用会话或连接的在途操作。工具支持时加 `view="summary"`，沿分页查全。新会话的调用归属可能不同，查不到时直接用交接记录中的原引用读 `status` 或回执的 `read`。
3. 对照原 `operation_id` 和已有的 `turn_id`。待批或待答时查原请求再用 `respond`，继续运行时按原回执等提醒，已终结时用 `result` 读原轮并验收。发送未知时继续沿原引用核实。
