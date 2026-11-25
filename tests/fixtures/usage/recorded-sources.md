# Recorded settlement samples

The inputs come from the first two turns of the `kimi-base` and `dsh-base`
recordings. The retained token fields, model names, event order, and DSH `seq`
are from the recordings. Session and prompt IDs, prompt text, workspace, and
timestamps are fixture values. Tool data and reply text were removed. Kimi's
`state.json` sample supplies only the replacement ID.

- `kimi-new.wire.jsonl` contains the session header and first turn. Use
  `kimi-followup.wire.jsonl` as the complete wire of the same session. The
  former is an exact byte prefix of the latter. The two settlements are
  26,045 and 26,128 tokens. The source locations before redaction are
  `kimi-base` wire lines 24 and 35.
- `dsh-new.session.v4.jsonl` contains the header and first turn. The
  decompressed `dsh-followup.session.v4.jsonl.zstd` extends that same byte
  prefix. The two settlements are 5,621 and 5,662 tokens. The source locations
  before redaction are `dsh-base` session-v4 decoded lines 18 and 27.

For offline collection, follow the layout and filenames in the
[collector tests](../../unit/test_b_collector.py). Replace `<WORKSPACE>` with the
test workspace. Use the prompts from
`turn.prompt.input` or the `user/message` whose `source.kind` is `user`.
