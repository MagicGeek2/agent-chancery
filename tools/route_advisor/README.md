# 离线路由回放

这个原型在仓库内运行。它只给已有候选排序，不启动服务、调用执行者、读取状态根或预留槽位。打包范围仍是 `src/chancery`。分数是可调整的示例权重，未经真实流量校准。

## 复现

在仓库根目录运行以下测试。合同测试使用临时根与模拟执行者，覆盖实际 MCP 拒收、在途占位、额度隔离、目录观测和历史统计。

```sh
.venv/bin/python -m pytest -q tests/unit/test_route_evidence.py tests/unit/test_route_metrics.py tests/unit/test_route_replay.py tests/contract/test_route_advisor.py
```

调用方先准备同一状态根、同一注册、同一连接的观测。传入常驻 `PolicySnapshot`、`control --json` 和 `list_delegates` 的已解析对象。使用旧注册限制时，还要传入原有的 `RouteBinding`。以下示例假定连接来自 Claude，父级允许继续委派一次。

```python
from chancery.api.identity import CallerIdentity
from tools.route_advisor.evidence import Lineage
from tools.route_advisor.replay import advise

report = advise(
    snapshot=permanent_snapshot, control=control_json, delegates=delegates_json,
    caller=CallerIdentity.resolve(None, {"name": "claude-code"}),
    lineage=Lineage(("claude",), max_hops=1), scenario="proof",
    review=review_json, observations=observations, binding=binding,
)
for row in report["ranked"]:
    print(row["provider"], row["score"], row["factors"])
```

调用方须保证配对正确。当前 `list_delegates` 只说明数据来自当前连接，无法单独证明状态根、注册、时点或策略版本。原型核对可用字段，以 `control.as_of` 为准。策略版本不同、临时规则集合不同、已过期却仍标为生效或候选重复时抛出 `ValueError`，需重新取样。倒计时的秒数可以不同。

## 怎么读结果

- `excluded` 保留连接已经排除的执行者。其余候选先过同类委派、调用链、路由权限、常驻和临时策略、执行和未关闭任务上限检查。临时并发上限同时取消额外名额。
- `verify` 收纳需要补证的候选，例如省略参数无法解析、显式组合还没得到可用性证实、权限或占用读数不一致。默认派发的 `auth_unknown` 等限制会随候选返回，调用前仍需实时准入。
- `ranked` 每家至多一项，按总分从高到低排列，同分按 Provider 名称升序。每项 `factors` 的整数分值相加即为总分。临时规则、配额和用量都取自这次回放，没有持久化状态。

| 依据 | 本版取值 |
|---|---|
| 角色 | 精确匹配场景，按配置先后合并并去重，首个匹配的偏好按第 1、2、3、后续位分别加 24、16、8、4 分 |
| 姿态 | workhorse 加 6，balanced 或未指定为 0，conserve 减 12 |
| 槽位 | 最后一个常规名额减 3，仅能用当前调用者的额外名额减 10。多种限制只计一次 |
| 本地预算 | 取各窗口最保守的结果。充足加 4，未知为 0，余量不高于 15% 减 16，已用尽减 40。DSH 同报已核算金额、缺证条数与剩余上界 |
| 原生额度 | 仅看候选行中五分钟内的新鲜观测，沿用预算分值。Mode B 同一路由与程序的连接可复用共享读数，旧根只看本进程。普通用量受限减 40。agy 还须精确匹配目标额度组。本地预算回退不会再次计分 |
| 近期表现 | 样本数 n 至少为 3。减去 `(8 × 取消数) // n` 与 `(6 × 失败数) // n`，失败含启动失败。耗时完整时，全部成功且中位数不超过 30 秒加 2，P95 大于 120 秒减 4。续聊数只展示 |

预算和额度始终是软提示。举例说，首选 Kimi 得 24 分，临时改为 conserve 后减 12，仅余一个普通名额再减 3，其他项中性时得 9 分。若 DSH 是第二偏好并且其他项中性，DSH 以 16 分排在前面。分数不能代替实时许可，也不代表任务质量。

历史读取 `review` 完整 JSON 中的 `routes`。只提供 `review --section routes` 时缺少根标识、观测时间和范围，历史项记 0 分。需要同次采集的 `state_root_id`、`observed_at` 与 `scope` 才能评分。报告须在回放前 24 小时内产生，范围须落在最近 30 个 UTC 日期内。按调用方、执行者、路由、模型、推理强度与服务档位匹配，已指定的设置须有实际生效或确认记录。重复分组不会合并百分位数。历史表未提供账户维度，不能据此判断单个账户的表现。

## 证据与防递归边界

旧记录的 `provider` 对应执行程序 `harness`，可通过 `RouteKey.from_record` 导入。缺少的路由、模型来源和账户范围保留 `unknown`。每条 `Observation` 绑定完整的路由和选择，使用脱敏的本地证据编号与不透明标签。调用方只传已经核实来源的证据。模型名称不能证明模型来源，也不能证明计费账户。

同一维度按 `native_confirmed`、`catalog`、`declared` 排序。最高等级互相冲突时值为未知，同时保留冲突标记和引用。较弱证据不一致也会标记。维度之间不相互推断，来源或账户标签不参与权限判定。

防递归模拟使用由受信任父级维护的 `Lineage`。每次扩展校验调用者身份和同类限制，拒绝重复经过同一执行程序，并递减剩余深度。更换路由、模型或账户都不能重置深度。最后一跳为 Codex 时只返回 `nested_delegation_suggestion="deny"`。若将来接入线上，需由宿主管理不可自行重置的父级链，另行确定跨连接传递、可信验证和拒绝策略。当前原型未改动线上委派或旧根写入。

## 7 天因果回测门禁与一键回退

[backtest_gate.py](backtest_gate.py) 实现 [ADR-0009](../../docs/adr/0009-quota-economics-and-pacing.md) 定义的 7 天周期因果走步回测门禁，用于核验某一命名 `subscription_tag` 是否具备解锁 `calibrated_active` 自动节奏优先的资格：

- **严格无未来泄漏**：以 3 天建议期作为预热窗口，对其后每笔样本外已结算操作，仅使用在其受理时刻之前已完全结算的历史样本与按 `until_us` 截断的配额历史计算事前预测与换算率，不传入该笔操作的实测输入 token。
- **全部必过门槛**：周窗口连续观测跨度不少于 7 天且累计有效降幅达到 10%（高于量化误差带），样本外操作数不少于 10 笔，样本外 P90 覆盖率落在 `[85%, 95%]`，样本外 P50 平均相对误差不超过 `25%`；在模拟 `calibrated_active` 排位与反事实探针下，ADR-0004 能力门禁、暂停线与按量现金上限、跨 `subscription_tag` 隔离及禁止自动升档均保持零违规。
- **只读评估、达标解锁与一键回退**：默认命令严格只读（冷态零写入）；全部门禁通过后追加 `--apply` 才写入 `mode-b/2` `ns='inventory'` 下的 `probe/qebt-<provider>-<tag_digest>` 凭证，仅按已验证的 `quota_group`（`passed_groups`）解锁 `calibrated_active`，不连带放行未回测的同 Tag 其他配额组；随时执行 `--rollback` 删除该凭证（加 `--group` 可仅回退单个配额组），立即回退到 `calibrated_advisory`，不影响任何历史样本、账本或策略文件。

```sh
# 运行离线 10 天确定性仿真套件（通过、短周期、漂移误差、过度保守四项全检）
.venv/bin/python -m tools.route_advisor.backtest_gate --synthetic-suite

# 对状态根执行只读 7 天因果回测
.venv/bin/python -m tools.route_advisor.backtest_gate --state-dir '<STATE_ROOT>' --provider agy --tag agy-pro --json

# 全部门禁达标后解锁 calibrated_active，或一键回退至 calibrated_advisory
.venv/bin/python -m tools.route_advisor.backtest_gate --state-dir '<STATE_ROOT>' --provider agy --tag agy-pro --apply --json
.venv/bin/python -m tools.route_advisor.backtest_gate --state-dir '<STATE_ROOT>' --provider agy --tag agy-pro --rollback --json
```
