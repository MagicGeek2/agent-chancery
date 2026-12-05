# 机枢院项目约定

机枢院让调用方通过一个 MCP 入口委派其他原生 Agent，复用各家的程序、权限和配置。Antigravity CLI、Codex、Claude Code、Kimi Code 和 DeepSeek Harness 均可作为调用方；任何调用方的同类委派使用各自的原生 SubAgent，已识别的同类派发和续聊由机枢院拒绝。各 Provider 的能力不要求相同。

产品代码在 `src/chancery/`；合同与单元测试在 `tests/contract/` 和 `tests/unit/`，离线对端在 `tests/peers/`，原生夹具在 `tests/fixtures/native/`，基准与并行测试工具在 `tools/bench/`。运行测试（日常 `-m 'not full_only'` 筛选与离线全量并行运行见 [docs/development.md](docs/development.md)）：

```sh
uv sync --all-groups
.venv/bin/python -m pytest
```

研发由当前总控按工作流委派外部 Agent；开发、测试和复核使用不同会话。按派发文件确定范围与归属，保留其他会话的改动。研发方法见 [docs/development.md](docs/development.md)。

实现从用户能力和成功标准出发；新增限制或验收门槛要有需求或实测依据。真实用户入口和代表性负载决定实际通过与否；离线测试不能代替真实验收。失败、原因未知和未覆盖分别记录；修复按受影响的原入口和负载复测。未知发送不盲目重放，进程退出不等同原任务终态。实测使用用户安装的 Provider 程序与 home，不复制凭据，状态用独立目录隔离。

提交、推送、tag、发布、删除数据和外部写入须有明确授权。文档、代码、配置、示例和提交信息使用相对路径或占位符，不写本机绝对路径、用户名、凭据或个人内容。新文档放 `docs/temp/yyyy-mm-dd-主题.md`；`docs/*思路日志.md` 只由用户编辑。
