# v0.2.4 合同输入

`client-initialize.json` 来自第 0 阶段真机身份取证。Claude 取 `supp-claude-tmux-1`，Codex 取 `codex-exec`，Kimi 取 `supp-kimi-acp-1`，DSH 取 `dsh-identity`，再入取 `codex-reentry-redirect`。文件只保留 `initialize.params`。Kimi 的样本经 ACP 注入 MCP，Codex 桌面的实际握手由候选验收核对。

`v023-state.tar.gz` 是第 0 阶段 T 的原始 `state backup` 产物，来自发布提交 `a504e83067d444addbad3f50b0104dd1ae2e68fb`。原任务、权限和用量由隔离 ACP 对端产生。归档 SHA-256 为 `21f3a87def06ebf7b776bcca6512480067a85cf16bca80ca1e30f8fb7972c763`。`v023-state-expected.json` 从原 `verification.json` 选出读回期望。只在每个测试的新状态根恢复归档，归档里的临时工作区和 Provider home 是造包时的合成路径。
