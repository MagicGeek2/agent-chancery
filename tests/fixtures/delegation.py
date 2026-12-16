"""Record the delegation grant actually passed to each offline peer at exec."""

import json

from chancery.api.identity import CLIENT_FAMILIES
from chancery.native.env import CALLEE_SUBPROCESS, DELEGATION_DEPTH, DELEGATION_GRANT, NESTED_DELEGATION, PARENT_TASK_ID
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from peers.control import BINARIES


_CLIENT = {family: name for name, family in CLIENT_FAMILIES.items()}
_NAMES = (CALLEE_SUBPROCESS, DELEGATION_DEPTH, PARENT_TASK_ID, NESTED_DELEGATION, DELEGATION_GRANT)


def _policy(lab, allow, *, depth=1, strict=False, extra=""):
    with open_state(lab.root) as state:
        raw = read_file(lab.root)
        section = (f"\n{extra}\n[delegation.same_family]\nallow={json.dumps(allow)}\nmax_depth={depth}\n"
                   f"require_distinct_model_origin={json.dumps(strict)}\n")
        publish_policy(state, raw.data + section.encode(), expected_revision=raw.revision, source="policy_edit")


def _server(lab, caller, *, env=None):
    # Observe exactly the issued variables at exec, including on a cold resume.
    args = []
    for provider in ("codex", "agy", "dsh", "kimi"):
        script = lab.directory / f"observe-{provider}"
        if not script.exists():
            script.write_text(
                "#!/usr/bin/env -S python3 -S\n"
                "import json, os, sys\n"
                f"fields = {{k: os.getenv(k) for k in {_NAMES!r}}}\n"
                f"if fields[{PARENT_TASK_ID!r}]:\n"
                f"    with open({str(script) + '.markers'!r}, 'a') as stream:\n"
                "        stream.write(json.dumps(fields) + '\\n')\n"
                f"peer = {str(BINARIES[provider])!r}\n"
                "menu = os.environ.get('TEST_AGY_MENU')\n"
                "if menu and sys.argv[1:] == ['models']:\n"
                "    print(menu)\n"
                "    sys.exit(0)\n"
                "os.execv(peer, [peer, *sys.argv[1:]])\n"
            )
            script.chmod(0o700)
        args.extend([f"--{provider}-binary", script])
    return lab.serve(*args, client_name=_CLIENT[caller], env=env)


def _markers(lab, provider, task, depth, permission, *, count=1):
    path = lab.directory / f"observe-{provider}.markers"
    lines = [json.loads(line) for line in path.read_text().splitlines()]
    assert len(lines) == count
    grant = json.loads(lines[-1][DELEGATION_GRANT])
    assert grant["re_delegate"] == permission and grant["depth"] == depth
    assert {k: v for k, v in lines[-1].items() if k != DELEGATION_GRANT} == {
        CALLEE_SUBPROCESS: "1", PARENT_TASK_ID: task, DELEGATION_DEPTH: str(depth), NESTED_DELEGATION: permission,
    }
    return lines[-1]
