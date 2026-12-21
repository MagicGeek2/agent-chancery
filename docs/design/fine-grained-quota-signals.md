# 额度信号与离线路由回放

**建议先作为观察值。** 同样剩余 10%，还有 3 分钟重置且读数稳定，可以减轻低余额提示。还有两个半小时才重置且正快速消耗，则要提醒调用方提前换池。共享订阅的下降量包含外部使用，不能据此向本机某项任务记账。

[生产读取](../../src/chancery/agents/quota_service.py)和[离线回放](../../tools/quota_signals/replay.py)共用时序与单任务账本计算。生产入口给出原生分组、剩余量、节奏、耗尽预测和本地任务样本。离线回放额外接收池绑定、独占证据和容量锚点，用于试算排序。实际 `dispatch` 继续执行既有策略和容量检查，额度信号只供分工参考。

## 生产 JSON 与存储边界

`info(section="quota")` 的 `quotas`、`control --json` 的 `native_quota` 和候选的 `quota` 保留原字段。`groups[].windows[]` 增加 `elapsed_percent`、`seconds_until_reset`、`pace_ratio`、`pace_state`、`rate_status`、`sample_count`、`sample_span_seconds`、`burn_pp_per_hour`、`estimated_exhaustion_at` 和 `will_exhaust_before_reset`。耗尽时刻为 Unix 秒，速度单位是百分点每小时。缺少依据的数值为 `null`。`advice` 优先报告明确的 `native_block` 和 `critical`，保守处理不完整窗口，再考虑 `ahead`、`on_pace` 和 `behind`。AGY 候选只从目标组取建议。`age_seconds` 表示快照年龄，尚未观测或时钟倒退时为空。

- MCP `info(section="quota")` 在省略 `refresh` 时采用 5 分钟 TTL 共享保鲜策略：命中进程内或共享 SQLite 新鲜缓存直接返回，缺失、过期、窗口已重置或不完整的获准订阅源（`codex`、`kimi`、`agy`）自动非阻塞刷新；传 `refresh=false` 严格冷读不探测，传 `refresh=true` 阻塞合并刷新。各订阅源任务完工后也按冷却自然刷新共享缓存（Codex 复用在途 `app-server` 管道读 `account/rateLimits/read`，60 秒冷却；Kimi 与 AGY 后台按 5 分钟共享冷却刷新）。CLI 端 `chancery quota` 与 `control --json` 仍默认冷读，`--refresh` / `--refresh-quota all` 共用同一探测实现。每进程最多同时运行两个额度探针，单家失败保留其他结果，逐家检查 `last_attempt` 与 `freshness`。
- 只有定向、默认自动或任务完工后观测成功后，[共享缓存](../../src/chancery/agents/quota_cache.py)才在 Mode B 单独写入。原生调用期间不持写锁。接受结果前复核策略、临时限制、根代次和可执行文件身份。失败、权限撤销、目录附带探测和 `refresh=false` 冷读不会更新共享样本。目录附带的当次读数只在进程内与同范围的共享样本续算。`last_attempt` 记录本进程尝试，未跨进程保存。旧根与无根只使用 `process_local`，读取已共享的观测标成 `shared_modeb_cache`。
- `state_meta` 使用 `ns=inventory`，键为 `probe/quota-<provider>-<digest>`。旧版只接受一个路径段和封闭的元数据字段，因此复用 `v`、`observed_us`、`settings`。摘要按原生目录入口、注册限制、实际程序身份与配置环境隔离。每家最多八个范围，逐组逐槽存窗口事实和有界采样点。无原生响应、账户标识、路径或费用。晚到的旧样本不会覆盖较新的读数。提交时若本机时钟已早于缓存观测，保留最高观测时刻并撤销速率。同一时刻的矛盾样本也会在新旧会话中同时撤销预测。无后台服务。旧版可忽略这类记录并继续备份、验包和恢复。相同程序和原生目录内原地切换登录账户无法可靠识别，切换后应重新刷新，核实重置边界，不能据此证明独占。
- `info(section="quota")` 与 `control --json` 在 Mode B 另给 `task_usage`。按入库顺序取最近 256 个任务，命名注册仅统计其路由，过滤当前不允许的来源。检查任务的全部操作，证据不足则整项排除。账本连接结果超过 4,096 行时返回空列表和 `task_usage_reason="row_limit"`。按 `provider`、`model`、`effort` 分组输出 `sample_tasks`、`mean_tokens`、`p90_tokens`、`mean_operation_seconds_per_task` 及 `shared_subscription=true`，不把订阅降幅归到单项任务。

- 冷态 `control --json`、`policy show` 保持整个状态目录不变。MCP 的 `info(section="quota", refresh=false)` 和 `list_delegates` 不触发额度刷新、写事务或新增 SQLite 辅助文件。单独启动 `serve` 会按原有契约登记程序和探测审计。核对 MCP 读操作时，从握手完成、首次工具调用之前取基线，并核对既有 WAL 和 SHM 的内容。

## 能取得哪些事实

2026-12-14 补做本机登录态只读探测。Codex 返回的 `rateLimitsByLimitId` 仅含 `codex`，`primary` 有整数 `usedPercent`、`windowDurationMins`、`resetsAt`，没有 `remainingPercent`。`secondary` 为空。`ordinaryUsageAllowed` 与 `spendControlReached` 均为布尔值。旧 `rateLimits` 视图的字段形态一致。Kimi 的本地接口返回 HTTP 200 和 `kind=error`，刷新锁需要写入登录目录。AGY 的 `usage`、`models` 在认证刷新时遇到 TLS 证书验证错误。两者没有登录态正样本。下列协议盘点保留 2026-12-13 在独立空凭据目录中的探测结果，与本次观测分列。

### Codex 0.177.4

`app-server` 握手可用，`account/rateLimits/read` 返回认证错误 -32600。分别执行 `codex app-server generate-json-schema --out <dir>` 及加 `--experimental` 的版本。两份 `v2/GetAccountRateLimitsResponse.json` 的 SHA-256 均为 `ac815e50a5ab09bf60a8821a080d46eca479ceb76cf25aaf404777cb2d946a3d`。

| 证据 | 可用性与取舍 |
|---|---|
| `rateLimits`、`rateLimitsByLimitId` | 前者是必需的历史单桶视图，后者可为空，键是计量 ID。现行解析优先取 `codex` 再回落。原型在非空字典里只取精确、已绑定的一项，核对内外 ID。无字典或空字典才考虑旧视图，不重复加总。官方[多桶示例](https://learn.chatgpt.com/docs/app-server)有 `codex_other`，本次登录态样本未见该键。 |
| `primary`、`secondary` | 两者可缺。每个有效窗口的 `usedPercent` 为必填整数，`windowDurationMins` 和 `resetsAt` 可空。按 Unix 秒处理重置。现行兼容输入还接受 `remainingPercent`，不据此宣称新版窗口有该字段。两种百分比矛盾时原型放弃该读数。 |
| `limitId`、`limitName`、`normalModelSlug`、`planType` | 计量键可在进程内参与匹配。名称、套餐和别名展示用的普通模型均不能证明模型对应哪一池。禁止回显原始 ID。 |
| `ordinaryUsageAllowed`、`spendControlReached`、`rateLimitReachedType` | 前两个已有归一化，明确受限时回放只加风险。前者为空时，不能从百分比恢复推定原生许可。后者可区分频限及成员或工作区额度问题，未进投影。 |
| `individualLimit`、`credits` | 前者有 `limit`、`used`、`remainingPercent`、`resetsAt` 和可省略的 `unit`（credit 或 usd）。`unlimited` 的 100 仅为兼容占位。后者有 `hasCredits`、`unlimited`、`balance`。金额、点数和频限互不相加，本轮不输出。 |
| `accountId`、`rateLimitResetCredits`、`rateLimitUpsell` | 不保存账户、横幅和重置权益。权益摘要含 `availableCount` 和 `credits`，每条含 ID、标题、描述、授予与失效时间、重置类型和状态。原型不调用消费权益的方法。 |

### Kimi 2.10.0

独立启动 `kimi web`，无会话访问本地 OpenAPI 得到 401。用该临时进程自己的握手读取同一服务的协议文档得到 200，不借用任何已有登录态。`/api/v1/oauth/usage` 实际 HTTP 200、`code=0`、`data.kind=error`，没有可用额度。仅凭传输成功不能计入观测。

- 外层列出 `code`、`msg`、`data`、`request_id` 和可选 `details`。错误体有 `kind`、`message` 及可选 `status`、`errorCode`。只消费 HTTP 200、整数 0 与 `kind=ok` 同时成立的成功分支。
- `data.quota.usages` 下的 `limit5h`、`limit7d`、`monthTotal` 和 `monthCode` 各自可缺。四者同用必填 `usedRatio` 和可选 `resetAt`。生产解析保留前两者并提取两个独立月窗，不把它们相加，也不假定自然月、时区或固定 30 天。
- `extraUsage` 可为空。其余额、总额、月度收费开关与上限、当月消费和币种字段分别为 `balanceCents`、`totalCents`、`monthlyChargeLimitEnabled`、`monthlyChargeLimitCents`、`monthlyUsedCents`、`currency`。这些字段及消息和请求 ID 均不进入快照。
- [会员说明](https://www.kimi.com/en/help/kimi-code/benefits)明确新方案取消周限制，五小时为滚动窗口。[错误说明](https://www.kimi.com/code/docs/en/kimi-code/error-reference)还区分旧周窗、共享月额与代码月额。对五小时只保留读数和已给出的重置倒计时，固定起点和耗尽预测未知。缺少周窗不能自动补成满额或推断套餐。

### AGY 1.5.30

`agy usage --help` 确认 `--json`。实跑退出 1 并提示认证，没有返回组。官方[额度说明](https://antigravity.google/docs/cli/commands/usage/)给出 Gemini、Claude/GPT 分组和五小时、周窗口示例，也允许按数量展示。没有依据把示例当作登录账户的完整组表。

| 现有归一化依据 | 原型允许提取 |
|---|---|
| 退出 0、`status=SUCCESS`、`command.name=usage` | 仅读 `command.data.groups[].name` 和 `buckets[]`，不解析终端文本。 |
| `Gemini Models` | `gemini-5h` 或 `gemini-weekly`，窗口名分别为 `5h`、`weekly`。 |
| `Claude and GPT models` | `3p-5h` 或 `3p-weekly`，窗口名同上。 |
| `remaining_fraction` 和 `reset_at` 或 `reset_time` | 比例须在 0 到 1。两种重置时间冲突则时间未知。满额且重置为 Unix 纪元表示尚未启动。同槽多条互相矛盾则不采纳。只有计数而缺分母时不计算百分比。 |

[原生目录样本](../../tests/unit/test_v027_agy_probe.py)确认 `claude-opus-5-5`、`claude-sonnet-5-5` 及其 low、medium、high 组合。[生产映射](../../src/chancery/agents/quota.py)将这些精确标识归入 `claude_gpt`，已知 Gemini 家族及菜单中的确认组合归入 `gemini`。没有取得可核实的 GPT 标识，未知模型、编排器和未确认的后缀保持未映射。此处依据菜单与已有组名，不能证明某次实际扣额归属。

**协议空白。** 上述 Codex 与 Kimi 窗口结构均未定义每次任务扣减额、每个模型的全量池成员表或通用的 token 分母。AGY 仅验证到帮助、错误路径与已有样本口径。速度、耗尽预测和跨池折算均由本地另算。原生金额字段不能填补这些缺口。

## 池与短时序

[绑定和采集](../../tools/quota_signals/pools.py)要求精确匹配宿主、路由、模型、推理强度、服务档位和不透明账户范围。绑定还包含原生组、预期槽位、有效期 `[since, until)`、局部池别名和代次。只有唯一有效的 `native_confirmed` 绑定能出读数。无匹配、低等级证据和冲突分别为 `unmapped`、`unconfirmed` 和 `conflict`。仅凭模型名前缀不得跨池。

原型信任提供绑定的离线夹具，不验证声明的真实性。线上需要由采集端证明同一账户与路由在整个区间内没有漂移。多个模型共享池时复用同一个池别名和时序，禁止按模型重复累加。账户、模型归组、套餐或版本证据改变时轮换代次并弃用旧样本。每份回放上下文单独分配 `pool-N`，不得跨上下文匹配或导出原始账户范围。

[时序](../../tools/quota_signals/series.py)按池、代次和窗口分开。采集时先按十进制精确核对 Codex 同时给出的已用和剩余百分比之和是否为 100。Kimi 月窗按十进制比例换算余量。各宿主的余量百分比在写入采样点前统一保留至多六位小数，避免原生比例缩放时的浮点尾差改变阈值判断。

时间按 UTC 整秒运算，带偏移输入先归一化并向下取整。拒绝无偏移日期和本地墙钟。各阈值是可评估的原型选择。

1. 每个五分钟桶保留最后一次观测，最多过去六小时和 73 个点，包含两端。相同读数重复投递幂等。同一秒冲突或时钟回退会保留最高时间并作废读数。新快照缺槽时不借旧数据填补。
2. 重置时间、窗口长度或类型发生变化，保留点的间隔超过 30 分钟（包括同桶更新后形成的缺口），余量回升，或与保留点相比十分钟内突降至少 20 个百分点时，分段重新积累。相邻点和跨点都按读数的十进制表示精确求差。例如每隔 300 秒依次读到 70.1%、60.0% 和 50.1%，首尾恰好达到 600 秒和 20 个百分点，记为 `abrupt_drop`。突降可能来自外部，也可能是本地大任务。不能用该段外推扣费归属。读数距今达到 300 秒即失效。
3. 已知固定窗口且未过期时，`seconds_until_reset = reset − as_of`，`elapsed_percent = 100 × (1 − seconds_until_reset / (60 × duration_minutes))`。节奏比是已用百分比除以时间进度。刚启动时分母为零，返回未知。已用减进度大于 5 个百分点为 `ahead`，小于 -5 为 `behind`，中间含两端为 `on_pace`。零余额或预计提前耗尽为 `critical`。缺时长、滚动、未启动、过期或倒退时不臆造进度。
4. 同一有效段至少 3 个点且跨度至少 600 秒，才用首末余量差除以小时数。平坦段速度为零，正差不足 1 个百分点时受取整影响不外推。其余按 `最后观测时刻 + ceil(剩余百分点 × 3600 / 每小时百分点)` 估计耗尽时刻，严格早于重置才为真。若估计时刻已过或超出时间范围，预测为空。速度是整段均值，短时突变和未来任务强度变化都会带来误差。
5. [生产时序](../../src/chancery/agents/quota_signals.py)还用于进程内目录观测。显式刷新从最新共享样本合并，不回写迟到的旧快照。读数可以保留，过期或陈旧时不输出有效速率和耗尽预测。冷根仅读取不建立 WAL 或 SHM。

## 把本机任务与容量锚点分开

[校准器](../../tools/quota_signals/calibration.py)仅接收调用方传入的 Mode B 只读快照。`ledger_batch` 按宿主取创建于区间内的最近 256 个任务，起止均包含，`sample_at_capacity` 指示达到上限。先取任务再检查全部操作，避免仅统计廉价的续聊。一个任务内首轮和续聊照实相加。持有快照时运行的是有界任务查询，每任务的操作数和账本行数仍由实际记录决定。

- 路由、原生生效的模型、推理强度和服务档位都要一致。兼容压缩的 v3 配置与带精确操作、连接引用的服务端记录。没有生效证据时不以请求值代替。只取已成功完成、有已结算单位、总量字段无冲突且时间在区间内的任务。缺失、部分结算、待扫描、失败、跨界或仍在途的整个任务计入排除数。
- 使用 `usage_ledger.parts` 的 `total_tokens` 或旧别名 `total`。累计计数已由存储层转成增量，不能再次相减。耗时是每次受理至终态时间之和的任务均值，包含排队或等待，排除两轮间空闲。按任务取升序第 `ceil(0.9 × n)` 个值作为 P90，小样本尾部不稳定。投影不包含任务标识、提示、答案或原始订阅信息。
- 账本不证明独占订阅。默认 `shared_subscription=true` 只给本地 token 和耗时，无法估算其他设备、别的应用或未入账任务。即使独占，少于 3 个合格任务或没有有效锚点也不给百分点。有效锚点指用户为同一绑定、代次及窗口提供的每 100 个百分点等价 token 数，带失效时刻。
- 估算 `每任务百分点 = 100 × 每任务 token / 锚点`，平均数和 P90 分列。举例，平均 200、P90 为 300，锚点 6,000，对应 3.333333 和 5 个百分点。剩余 10 个百分点约能容纳 2 个 P90 任务。比较跨池可承接任务数时要统一任务类型、时间尺度和口径，多窗取最紧一项。若各窗容量不齐，不报可执行总数。相对体量只可按同一参考任务展示相对倍数，不能换算为美元。缓存折扣、工具开销、路由变化和排除失败任务都会引入偏差，P90 也不是费用上界。
- 若把 DSH 金额预算扩展到 API 计费的 Claude Code，先以已核实路由、计费账户和币种拆账，按价格版本、有效期、模型、缓存读写和推理计价条目计算。优先使用可信实收，估价单独标明依据，避免与订阅重复。沿用 24 小时、7 天和指定时区自然月，未定价或未结算时只给已核算额、缺口数和剩余上界。没有账单权限则保持未知。该项只做设计。

### 谁能确认独占订阅

`Exclusivity` 把声明绑定到完整的 `Binding`，包括路由、订阅范围、计量组和池代次。声明还要指定责任方别名 `actor-N`、证据引用 `proof-N`、等级和有效区间 `[since, until)`。生效期需覆盖整批样本，且回放时刻仍在区间内。缺证、越界或绑定漂移时，合格样本只报告 `shared_unattributed`。旧参数 `shared=False` 单独传入没有证明效力，显式 `shared=True` 一律阻止归因。

- `caller_declared` 在锚点有效时可展示 `manual_estimate`，不得凭这个估算改分。
- `policy_verified` 还须由回放父级另行提供 `ExclusivityPolicy`。检查冲突时以宿主、账户范围和池别名 `(provider, scope, alias)` 识别物理池。`Binding.group` 只选择原生读数。换组、换路由或轮换代次都不能让同一池同时获得多份独占批准。核对单份证据时仍须精确匹配含代次的完整绑定，旧代证据不能用于新代样本。
- 有批次时从 `batch.since` 一直查到回放时刻 `now`，包括两端。没有批次时只查 `now`。同池批准中，凡是 `p.since <= now` 且 `p.until > since` 的都计入检查。必须恰好只有一份，且与传入证据完全相符并覆盖整个区间。旧代批准在新代开始前或开始时到期，不影响正常交接。另一份批准若覆盖了样本期、到回放时才到期，仍会阻止独占归因。
- 策略是离线夹具的信任起点。原型能核对记录一致性，无法独立核实其他设备或人工会话是否使用同一订阅。正式采用前需独立的签发、撤销和身份验证机制。报告中的别名只用于回查，不能反过来充当批准记录。

## JSON 契约与排序

[JSON Schema 草案](fine-grained-quota-signals.schema.json)使用 Draft 2020-12。`project(route, traces, as_of)` 输出单个已请求路由的投影，调用方保留请求与结果的配对关系。时间均为 UTC Unix 秒，`pp` 表示百分点。非整数最多保留六位小数。各版本字段均固定，未知数值为 `null`，没有观测时 `windows=[]`。`expected_slots` 表示该绑定期望的窗口，不能用缺失窗口证明充足。字段或枚举发生不兼容变化时另发版本。调用方不认识版本时保留既有排序。

默认共享路径沿用 `quota-signals/1` 的闭合字段。有效独占证据增加了 `calibration.exclusivity`，此时才使用 `quota-signals/2`。其中只输出等级、责任方别名、证据引用和起止秒，适用池和代次沿用顶层字段。旧的无证独占估算不得重放。排序结果的 `signals` 标记本次使用的最高版本。调用方须用可信输入重新计算有效期和绑定，不能直接采信他人提交的投影。

JSON Schema 负责封闭线格式和有限状态机约束。连续数值公式与跨字段不等式（如 `pace_ratio` 的精确计算和 `since <= through`）由 Python 契约测试核验，不在 Schema 中为这些计算增设查找表。

`project` 在匹配路由前就检查批次、锚点、独占声明、策略和共享标志的类型，未映射时也会拒绝非法参数。校准器要求绑定、批次和锚点的类型分别为 `Binding`、`Batch` 和 `Anchor`。构造批次、锚点或独占声明时会检查绑定类型，构造采样点时会检查池的类型是否为 `Pool`。这些检查均不接受子类。

投影还须满足以下跨字段约束，反例见[合同测试](../../tests/contract/test_quota_signal_schema.py)。

- 只有 `matched` 才有池别名、代次、非空预期槽和校准对象。其余映射返回空数组、空池与代次，建议为 `unknown`。
- 每个预期槽最多出现一次，禁止混入其他宿主或未绑定的槽。缺槽时允许保留已观察到的 `critical` 或明确的 `native_block`，其余只能报 `unknown`。普通节奏或单任务风险判断都要求覆盖全部预期槽。任一窗口的 `rate_status` 为 `abrupt_drop`、`replenished`、`clock_reversed` 或 `conflict` 时，即使能算出节奏，也不能给出 `ahead`、`on_pace`、`behind` 或 `task_may_exceed`。
- `tasks + excluded` 不得超过 256，且仅当和为 256 时 `sample_at_capacity` 才为真。标准 Schema 无法直接把两个字段相加，因此在 `sampleCounts` 按合格任务数列出恰好满额和未满额时的排除数边界。合同测试用公式逐条核对。
- 普通节奏建议取窗口中最紧的一项。有任一 `ahead` 就报 `ahead`。没有 `ahead` 且至少有一个 `on_pace` 时才报 `on_pace`，全部为 `behind` 才报 `behind`。窗口节奏为 `critical` 当且仅当余量为零或预计在重置前耗尽。
- 余量过期、冲突或无读数时，余量与速度、耗尽时刻和是否提前耗尽一并为空。此后恢复的首个余额是新段第一个样本。只有 `estimated` 同时输出正速率、耗尽时刻和提前耗尽布尔值。`outside_horizon` 保留正速率，`flat` 给出零速率，都不输出预测。`below_resolution` 与这三种状态一样，要求固定窗口有已知余量、时长和重置时刻，且至少 3 个点跨越至少 600 秒。
- `below_resolution` 和其余未测得速率的状态都不输出速率或预测。滚动窗、未启动或重置状态未知的窗口，以及缺重置时刻或时长的窗口，均不输出时间进度和节奏比。已知余量为零时仍报 `critical`，其余报 `unknown`。

校准对象中，`shared_subscription=true` 禁止附带 `exclusivity`，为 `false` 时必须附带。只要有合格任务，就必须给出样本起止时间、平均 token 数、P90 token 数和每任务平均操作秒数。

| 校准状态 | 合格任务数 | 其他要求 |
|---|---|---|
| `no_samples` | 0 | 三项统计值均为空。有批次时必须保留起止时间。无批次时两者均为空，排除数为零，`sample_at_capacity=false`。 |
| `insufficient_tasks` | 1 至 2 | 保留统计值，不估算百分点。 |
| `shared_unattributed` | 至少 3 | 按共享订阅处理。 |
| `no_anchor`、`anchor_mismatch` | 至少 3 | 已有独占证据，但锚点缺失或不适用。 |
| `zero_observed` | 至少 3 | 已有独占证据和有效锚点，平均与 P90 token 数均为零。 |
| `manual_estimate` | 至少 3 | 已有独占证据和有效锚点，平均 token 数大于零。只有此状态给出锚点槽与两项百分点估算。 |

这个[可执行样本](../../tests/contract/test_quota_signal_replay.py)在窗口过半时仍有一半额度，但十分钟已消耗 10 个百分点。预计再过 3,000 秒耗尽，早于 9,000 秒后的重置。

```json
{
  "schema": "quota-signals/1",
  "provider": "codex",
  "as_of": 1768179600,
  "mapping": "matched",
  "pool_id": "pool-1",
  "generation": 1,
  "windows": [
    {
      "slot": "primary",
      "observed_at": 1768179600,
      "duration_minutes": 300,
      "reset_state": "scheduled",
      "resets_at": 1768188600,
      "remaining_percent": 50.0,
      "elapsed_percent": 50.0,
      "seconds_until_reset": 9000,
      "pace_ratio": 1.0,
      "pace_state": "critical",
      "rate_status": "estimated",
      "sample_count": 3,
      "sample_span_seconds": 600,
      "burn_pp_per_hour": 60.0,
      "estimated_exhaustion_at": 1768182600,
      "will_exhaust_before_reset": true
    }
  ],
  "expected_slots": [
    "primary"
  ],
  "advice": "critical",
  "calibration": {
    "state": "no_samples",
    "since": null,
    "through": null,
    "tasks": 0,
    "excluded": 0,
    "sample_at_capacity": false,
    "mean_tokens": null,
    "p90_tokens": null,
    "mean_operation_seconds_per_task": null,
    "mean_pp_per_task": null,
    "p90_pp_per_task": null,
    "anchor_slot": null,
    "shared_subscription": true
  },
  "requires_live_admission": true
}
```

`rerank` 只接受一次原始 `offline_replay` 排名。除 `None` 外，`policy` 和 `calibrations` 的类型必须分别为 `ExclusivityPolicy` 和 `dict`，即使没有匹配候选也会拒绝错误类型。宿主名及路由和模型的证据等级必须是原生 `str`，等级只允许 `declared`、`catalog` 或 `native_confirmed`。账户范围须为 `native_confirmed` 且没有冲突或分歧，否则候选保持原分。

回放保留 `verify`、`excluded`、调用链和 `requires_live_admission=true`。只对匹配的已有候选替换一次 `quota` 因子，保留原生 `reason`，另给 `replay_reason` 与 `replay_delta`。未知、陈旧、不可核或原本已阻断的候选保持原分。多个窗口取最紧风险，不能层层扣分。

| 信号 | 回放分值与限制 |
|---|---|
| `native_block`、`critical` | -40、-24。前者指明确的原生限制，仅作排序。 |
| `task_may_exceed` | -18。只有当前策略认可的有效独占证据且 P90 超过目标槽余量才生效。普通声明不触发此扣分，窗口本身的节奏和原生风险仍照常计算。 |
| `ahead` | -8。已有低余额 -16 时不抬分。 |
| `on_pace`、`behind` | 0、+4。完整且可判断时才允许减轻固定 15% 提示。 |
| `unknown` | 保留基线。读取失败、证据不全或突降时不得据此增加分值。 |

与基线中的[离线路由顾问](../../tools/route_advisor/replay.py)对接时，夹具提供同一时刻和连接的真实排序结构。上述示例使 Codex 从 +4 变为 -24，其他因子与拒绝集不变。排序按总分降序、同分按宿主名。对接测试还核对了同一低余量慢速窗口下普通声明保留 +4、有效批准改为 -18。工作区内可直接运行以下离线验证。

```sh
.venv/bin/python -m pytest -q tests/unit/test_quota_signals.py tests/contract/test_quota_signal_replay.py tests/contract/test_quota_signal_schema.py
```

## 演进与多订阅额度经济学

在保持 `mode-b/2` 表结构与上述共享读数安全边界不变的基础上，机枢院已按 [ADR-0009](../adr/0009-quota-economics-and-pacing.md) 落地多订阅 Tag 隔离、大跨度累计 `USD/1%` 换算、事前经验贝叶斯预估、事务软预留、7d 稳步节奏与预算内按量付费自动溢流：

- **按 `subscription_tag` 分区存储（零表结构变更）**：全部增量状态存放于 `state_meta` 的 `ns='inventory'` 单段键下，包括订阅注册与隔离桶索引（`probe/subreg-<provider>`）、单 Tag 最新观测头（`probe/tqhead-<provider>-<digest>`）、28 天 6 KiB 紧凑二进制历史页（`probe/tqhist-<provider>-<digest>-<page>`）、软预留与固定日切点日志（`probe/qejournal-<provider>-<digest>`）及 7 天因果回测通过凭证（`probe/qebt-<provider>-<digest>`）。所有只读 CLI（`chancery subscription list`、`chancery usage profiles|economics|estimate|pacing`、`chancery control`）均经只读快照运行，冷态零写盘。
- **从 `warming_up` 到 `calibrated_active` 的渐进解锁**：按大跨度累计官方冻结 API 金额除以有效非重置降幅求取 `USD/1%`，不采用单次调用前后夹测或高频后台轮询。满 3 天进入 `calibrated_advisory` 输出建议与事前预估；满 7 天后需通过 [7 天因果回测门禁](../../tools/route_advisor/backtest_gate.py)（要求样本外 P90 覆盖率落在 `[85%, 95%]`、P50 误差不超过 `25%`，且能力门禁、预算止损、跨 Tag 隔离与禁止自动升档均为零违规）并写入 `probe/qebt-*` 后，才解锁 `calibrated_active` 自动节奏优先；删除该键即可一键回退至 `calibrated_advisory`。
- **能力优先与保守下界边界不变**：ADR-0004 能力硬门禁绝对先于额度与预算排序，富余额度仅调整同能力池分流排位、严禁自动升档；检测到外部共用消耗时继续诚实标注为保守下界参考，不虚夸真实产能。
