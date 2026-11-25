# Usage contract inputs

[The usage contract tests](../../contract/test_usage.py) generate inputs with
synthetic identities and times in a private temporary directory. The tests
define the components for Kimi's 26,045-token sample and DSH's 5,621-token sample.
See [recorded settlement samples](recorded-sources.md) for the retained Kimi wire
and DSH session-v4 fixtures.

The same generator makes checked source copies, gzip Claude copies, a
conflicting same-reply copy, and Codex byte prefixes. Tests compute original
SHA-256 digests and baseline byte prefixes from the actual generated files.
The fixtures need no credentials, original private logs, or provider binaries.
