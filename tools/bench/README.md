# 机枢院离线基准

工具使用同一份合成 ACP 负载和 MCP 调用，比较 v0.2.3 及以后采用当前接口与数据结构的两个源码快照。需要项目虚拟环境、`uv` 和可离线构建依赖的 uv 缓存；输入可以是 Git 提交或包含 `src/`、`pyproject.toml` 和 `LICENSE` 的源码目录。结果写入 JSON，包含源码指纹、安装包信息、逐次数据和汇总。

从仓库根目录运行下面的小规模对比，两个提交可以替换成需要比较的版本：

```sh
.venv/bin/python -B tools/bench/compare.py --baseline c43c4bae --candidate 85712160 --smoke --output benchmark-smoke.json
```

`--smoke` 每个版本只运行一轮小规模负载，不运行投影测试和串行测试，适合检查链路，不能用于性能结论。去掉 `--smoke` 后，默认交替测量每个版本两轮全尺寸负载，然后在候选版本上运行 `request_2` 投影测试和合同、单元测试；投影测试包含 CPU 与磁盘施压。串行测试的压缩夹具需要 `zstd`。在安静窗口运行全尺寸测试，并根据结果中的实际负载和环境判断可比性。

`--rounds` 设置全尺寸轮数，`--prepare-only` 只冻结源码并检查离线安装。候选快照缺少测试材料时，使用 `--tests-from` 指定补充来源，默认为当前仓库；结果会记录各项来源和摘要。

`memory.py` 在 macOS 上比较两份快照的启动、保留数据库和代表性负载的进程常驻内存，接受相同的 `--baseline`、`--candidate` 和 `--output` 参数。`--smoke --startups 1` 可用于小规模检查，默认参数用于正式测量。`run.py` 可通过 `--source` 单独测一份源码，`projection.py` 可单独测投影；各工具的 `--help` 列出参数。测量使用隔离临时目录，不调用真实 Provider。
