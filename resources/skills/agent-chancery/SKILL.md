---
name: agent-chancery
description: 点名、需要另一位独立复核或多份材料逐项核对时先用 list_delegates 查本连接。只改写单句且项目未安排独立核对时自己完成。指定宿主内复核时用原生子代理。
metadata:
  version: "0.2.7"
---

# 委派给原生 Agent

点名、需要另一位独立复核或多份材料逐项核对时先用 list_delegates 查本连接。只改写单句且项目未安排独立核对时自己完成。指定宿主内复核时用原生子代理。按整项交付、用户指定、项目约定、分享权限和协调成本分工。逐位写可接范围、可验收的工件和限制，说明推荐和核收者，写明待核人选的采用条件。用户要求先确认时，等确认再派。

1. **选人**。旧服务未公布 list_delegates 时用 info(section="agents")。省参清单只涵盖默认派发。缺模型或强度时用 info(section="agents", provider=...) 查获准组合。只缺档位时保留模型和强度，查该路由和策略。整路由阻断看 blocker，省参失败看 default_reason，程序或认证问题看 program_reason。目录证据 catalog_evidence 带观察时间和 stale 标记。no_success_on_this_route 表示观察范围内没有业务成功，service_tier_unverified 表示已有业务成功但缺档位证据，available 表示该组合的执行维度已核实。拆分并行任务、按任务类型选组合和核收后调整见[拆分与选组合](references/orchestration.md)。
2. **核对权限**。有策略视图时用 info(section="policy") 核对默认权限及证据。满足任务时省略 permissions。
3. **派发**。用 dispatch 派发。同类走原生子代理，Claude Code 只作调用方。预计用时超过 5 分钟，设置 progress_interval_seconds，最小为 300 秒。保存 task_id、operation_id 和已有的 turn_id。同键重试沿用原参数。
4. **等提醒**。收到 event_wake 且 can_end_turn=true 后，简报已派发并结束当前调用轮，等提醒开启新一轮。完成提醒若已在本轮送达，沿原引用读取结果后交付。Kimi 和 DSH 的后台通道按回执启动。Antigravity 收到 pending_binding 后，在原对话按 host_action 启动后台命令。宿主确认命令已在后台运行后即可结束本轮，等命令退出唤醒。提醒通道受限或确认漏收时，按 notification.read 回读原操作。
5. **读原轮**。醒来沿提醒入口读取。待答或待批时先核原请求、允许的答复和用户授权，再按原请求 respond，处理后继续等。完成后用 result 读原轮正文和归属，按业务标准核收工件。正文待核时沿 read 补读并核对 final。
6. **调整或停止**。按工具支持情况用 steer 纠偏、followup 续聊换模型，或 cancel 后核对原生终态。
7. **核对实际配置**。只在要报告或依赖执行配置时核查，首派和续轮分别核对。同轮提醒或用量已有字段证据或明确缺证原因时可直接引用。否则按原 task_id 与 turn_id 读 result(section="configuration")。实际配置看 turn_configuration.effective.fields.<字段>，步骤值取 turn_configuration.effective.steps[] 中同一 step_ref 的 fields。逐字段核对原 task_id/operation_id/turn_id 及 level、value、source。缺证报 unknown 和原原因。请求值和线程设置各按原列报告。

用 `chancery guide` 查看当前安装的工具说明。选择替代人选时先核对用户授权。发送未知时保留原引用，沿原操作查证。旧服务没有提醒回执时按已公布的工具形状用 wait。DSH 定时回查只有回复允许续登时才登记下一次。Codex 通知分批返回时沿 next_read 继续。
满额时按回执的 read 查占用者。续聊或关闭遇到任务锁竞争时，按 reason 和 retirement 核对退役记录。程序停用或缺失时，沿原引用读取已有任务和结果。需要停止后续操作时显式 close，按 native_close 核对原生关闭是否确认。

- [操作细节](references/operation-details.md)涵盖提醒、多任务、原轮归属、续页、插话和答复。Claude Code 若把 asyncRewake 标在 Stop hook 下，根据随附的机枢院事件判断下一步。
- [权限原件](references/permission-transport.md)说明如何核对原请求及摘要。权限 ready 时核对授权，用 respond_args 和原 option_id。full_read_required 时先读完整原件，提交两个摘要和原选项。review_required 时等待复核或提交绑定的原拒绝项。权限变化时重新核对授权。
- [用量报告](references/usage-reports.md)说明怎样统计已发生的用量和查证原轮。

Codex 完成提醒保留 ref、read、prompt_terminal 和 final。正文待核时沿 read 回查原轮，正文核实后会补发同一原轮的后续修订。正文归属冲突时按最终提醒对照 final_reason。

Antigravity CLI 可作调用方和执行者。用 info(section="agents", provider="agy") 查首派前的认证与组合。CLI 和 ACP 菜单能唯一对应时用 combination_dispatch。Antigravity 收到 pending_binding 后，在原对话按 host_action 启动后台命令。宿主确认命令已在后台运行后即可结束本轮，等命令退出唤醒。后台命令使用原回执的状态根和票据，通过 ANTIGRAVITY_CONVERSATION_ID 绑定原对话。要核对监听是否存活，优先使用 status_read，回执未提供时用 read，看到 can_end_turn=true 即可结束本轮。到期后在原对话重挂原命令。醒来沿提醒的 read 读取，绑定待证时用派发回执的 read 查原轮。后台命令及读回参数请留在原对话。

agy 1.5.23 权限探针中，native/default 的区内外试写均触发审批，auto-approve/accept-edits 的区外试写触发审批，skip/--dangerously-skip-permissions 的两项试写均无审批回调。当前范围见 info(section="policy", provider="agy")。

用 `setup --scope user --client agy --dry-run` 预览 Antigravity CLI 的 MCP 和 skill。经用户批准后，对预检标为可备份的每个旧 skill 路径分别传 `--backup-legacy-skill <PATH>`。已有 schema 4 根用 `state upgrade-agy-subscriptions --state-dir <STATE_ROOT> --dry-run` 预检。需要升级时，先退出共用该根的服务和监听。用 state backup 创建归档、用 state verify 校验，再执行正式升级并用 --pre-upgrade-backup 关联归档。回退时用旧版 state restore 恢复到独立状态根。

用户请你安装或配置时，按机枢院安装说明先预览差异。使用项目 setup 时，只有用户明确同意读取 CC Switch 卡片才用 `--cc-switch yes`。确认前说明读取范围、SQLite 按页读取会经过含凭据的数据页，以及跳过读卡的选项。用户明确选跳过后用 `--cc-switch no`，等答复期间留在预览。用户要求跳过用户 hook 扫描时，项目预检和正式运行都加 `--skip-user-hook-scan`。
