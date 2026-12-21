# 研发与发布

## 验证

日常开发与局部修改只跑受影响范围的单元和合同测试，不必跑全量；涉及宿主行为或关键路径时再从真实宿主入口用代表性负载验收，故障修复沿原入口和负载复测。仓库门禁见 [lint_repo.py](../tools/lint_repo.py)，离线并行入口见 [run_tests_parallel.py](../tools/bench/run_tests_parallel.py) 的 `--help`。

离线全量只在三类节点执行：版本冻结前、改动了依赖或底层共享代码与公共测试支撑代码时，以及多条分支合入主分支后的统一验收。多条分支准备一起合入时，只对合入后的结果跑一次全量，不在合入前逐支重复全量。执行后等待退出并核对摘要，出现失败时暂停冻结；若局部修复范围明确，且未改动依赖、底层共享代码或公共测试支撑代码，只需补测原失败项和受影响范围，汇报时分列上一轮全量与本次定向结果，不必重跑无关用例。

需要执行离线全量时，运行 `.venv/bin/python tools/bench/run_tests_parallel.py tests/contract tests/unit -j 3 --junitxml "$LAB/default.xml"`，核对收集节点与 JUnit 的差集、重复项和各类结果。默认套件已含 `full_only`，可用 `-m full_only` 单独复压。`v024` 分组契约默认全部收集；要单独跑其中一组，在 pytest 参数中用 `-m v024` 并指定 `--v024 a`、`--v024 b` 或 `--v024 integration`。各次运行分别留存 XML，持锁检查始终开启。

策略预览回归同时检查文件清单、修改时间和内容摘要。冷态从没有 WAL、SHM 的根开始，热态保留未检查点的 WAL。分别核对预览与发布的修订号，不能用进程返回码替代内容核对。

涉及额度经济学、多订阅 Tag 隔离、事前预估、7d 节奏或 `ChanceryMenuBar` 面板的改动，除定向 pytest（`tests/unit/test_w3e_*.py` 至 `tests/unit/test_w3i_backtest_gate.py`）外，另需核验以下离线仿真与原生应用测试：

```sh
.venv/bin/python -m tools.route_advisor.backtest_gate --synthetic-suite
.venv/bin/python -m pytest -q tests/unit/test_w3g_quota_economics.py tests/unit/test_w3h_estimator_pacing_and_routing.py tests/unit/test_w3i_backtest_gate.py
(cd apps/ChanceryMenuBar && swift test)
```

解锁真实状态根上某一订阅 Tag 的 `calibrated_active` 前，必须以只读模式跑通 `tools.route_advisor.backtest_gate` 的 7 天因果回测门禁，并确认 `--rollback` 可在不影响历史数据的前提下随时回退至 `calibrated_advisory`（参见 [ADR-0009](adr/0009-quota-economics-and-pacing.md)）。

## 切换与回滚

运行时只打开 `mode-b/2`。已有 `mode-b/1` 根请先停掉共用该根的服务和监听，再运行 `chancery state upgrade --state-dir <root>`。schema 4 等更早格式无法升级，请保留旧根和原版程序，为新安装另选空目录。先在隔离根演练实际安装和切换。切换前固定旧版、保存配置，停止共享状态根的写者，制作根外备份并用旧版验包。新工具在重连后验证。共享库或策略写入新版格式前，确认旧版进程已退出。验收失败时暂停新派发并留证，用旧版把切换前备份恢复到独立空根，核对连接与历史回读。

## 发布

在拟发版本的干净检出中执行：

```sh
rm -rf -- build/ dist/ &&
  uv build &&
  .venv/bin/python -m zipfile -l dist/*.whl &&
  shasum -a 256 dist/*.whl dist/*.tar.gz
```

核对版本、入口和随包资源，排查已移除模块和敏感内容。经明确授权后发布，回读目标分支和标签，核对下载产物摘要。
