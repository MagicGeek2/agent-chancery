# 权限原件

本页的本地 reader 步骤适用于带 `snapshot_ref.reader.argv` 的旧根 Kimi 权限快照；通过 MCP 读取原件与提交双摘要同样适用于 `mode-b/1` 权限请求和 Codex 工具权限表单。Codex 其他回调限制见[Codex 回调答复](operation-details.md#codex-回调答复)。

`full_read_required` 表示原件已经核对一致，完整范围超过紧凑回包的上限。`review_required` 表示当前证据不足以允许执行。可以读原件排查未决原因，等待新的审阅结果，或选仍有效且绑定到原请求的拒绝项。完整下载或持有摘要都不会使该代 `review_required` 可以批准。

## 使用本地 reader

1. 使用 `permission_review.snapshot_ref`。回包未给引用时，可用 `result(task_id=..., request_id=...)` 查可用原件。`request_id` 选当前权限请求，省略 `section`、`turn_id` 和分页参数。
2. 按 `snapshot_ref.reader.argv` 的参数列表启动已安装的 reader，追加 `reader.output_argument`（`--output`）和工作区内尚不存在的新输出文件名，避免原子替换已有文件。保留参数边界。reader 校验文件安全、任务与请求绑定及原始字节，校验通过才原子写出。已取得的引用固定到该代原件，可在待答改变后读回。
3. 核对任务、操作、原轮和请求绑定，检查原请求 `request.params` 和全量有序 `updates`。用 `update_count`、`first_ref` 和 `last_ref` 核对更新数量与首末原件。按原命令、工作目录、路径和控制参数核完整范围与用户授权。

规格中的 reader 命令与位置占位如下。已有 `reader.argv` 时沿用返回的命令。

```sh
chancery permission fetch --snapshot-file '<SNAPSHOT>' --task-id '<TASK>' \
  --request-id '<REQUEST>' --expected-source-sha256 '<SOURCE_SHA256>' \
  --output '<WORKSPACE_FILE>'
```

## 通过 MCP 读原件

从 `result(task_id=..., request_id=..., offset=0)` 起读 raw。逐页确认收到完整 `text`，按 `next_offset` 读到 `eof=true`，续页带首页的 `snapshot_sha256`，始终使用同一任务和请求。拼合后计算 UTF-8 原件摘要，与 `source_snapshot_sha256` 核对。raw 的页摘要与原件摘要相同。结合 `binding`、`snapshot_native_frontier` 和 `latest_native_frontier`，按上节检查原请求及全部有序更新。宿主裁剪回包时用更小的 `limit` 重读缺页，快照变代时从 0 重读。

本地 reader 不可用时走 raw。答复允许前须读完原字节及有序更新。若宿主裁剪使原件仍不完整，保持待审。

## 发送答复

对于需要原件核验的权限请求（含 `full_read_required` 与 `mode-b/1` 权限审批），核对已读的 `source_snapshot_sha256` 属于当前 `permission_review`，把它和 `respond_args` 里的 `review_sha256` 一并传给 `respond`：带选项请求补上授权覆盖的原 `option_id`，无选项权限表单传 `action`（`accept` 时附 `content`）且不传 `option_id`。原 `allow_always` 是持续允许选项，须有相应范围的授权。

服务会核对允许答复的审阅，并在写出首字节前复核已接收的原生前沿。任何答复都可能返回 `permission_changed`，包括拒绝项，此时本次答复确证未发。遇到 `permission_changed` 或 `updates_after_snapshot`，用 `status` 或 `wait` 读同一请求的当前审阅，重新核对授权后再答复。独立 hook 依据落盘日志，追加前的更新可能使提醒过时。原生协议按原回调的请求 ID 绑定答复，尚在管道中或还未发出的更新可能在复核后才到达。
