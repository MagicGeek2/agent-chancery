# v0.2.4 合同输入

`client-initialize.json` 保留了 Claude Code、Codex CLI、Kimi Code 和 DeepSeek Harness 实际 MCP 握手中的 `initialize.params`，也包含 Codex 再入场景的样本。Kimi 样本通过 ACP 注入 MCP。Codex 桌面的实际握手由候选版本验收核对。

`v023-state.tar.gz` 以发布提交 `a504e83067d444addbad3f50b0104dd1ae2e68fb` 对应版本的 `state backup` 产物为基础。原任务、权限和用量由隔离的 ACP 对端产生。归档使用确定性的合成路径、进程号和锁身份，SHA-256 为 `edd78204892d6fd01bcb6d81c2da10b80e17e4350685838013f239280ee1d440`。`v023-state-expected.json` 记录恢复后的预期结果。每项测试都将归档恢复到独立的新状态根。
