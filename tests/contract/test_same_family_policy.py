"""An opt-in section and read-only JSON previews for the active policy."""

from hashlib import sha256
import json

import pytest

from chancery.policy.config import InvalidPolicy, SameFamily, parse_policy
from chancery.policy.selection import resolve_selection
from chancery.state.generation import open_state
from chancery.state.modeb_store import AdmissionKey, ReserveRequest, SchedulingCaller
from tests.contract.test_policy_impact import _impact, _manifest


SECTION = b"\n[delegation.same_family]\n"
DEFAULT = {"allow": [], "max_depth": 1, "require_distinct_model_origin": False}
OPT_IN = {"allow": ["agy", "codex"], "max_depth": 2, "require_distinct_model_origin": True}


def test_default_disabled_and_disabled_adapter_filter():
    assert parse_policy(b"schema=1").same_family == SameFamily()
    assert parse_policy(b"schema=1" + SECTION).same_family == SameFamily()
    raw = b"schema=1" + SECTION + b'allow=["agy","kimi","dsh","codex"]\nmax_depth=3'
    assert parse_policy(raw).same_family == SameFamily(("agy", "kimi", "dsh", "codex"), 3)
    limited = parse_policy(raw, include_agy=False)
    assert limited.same_family == SameFamily(("kimi", "dsh", "codex"), 3) and limited.diagnostics


@pytest.mark.parametrize("invalid", [
    'allow="agy"', 'allow=["claude"]', 'allow=["agy","agy"]', 'allow=["agy/model"]', 'allow=["fake"]',
    'allow=[true]', 'allow=[{provider="agy"}]', 'max_depth=0', 'max_depth=-1', 'max_depth=true', 'max_depth=4',
    'max_depth=1.0', 'require_distinct_model_origin=0', 'require_distinct_model_origin="no"', 'enabled=true',
])
def test_bad_same_family_options_are_rejected_at_the_field(invalid):
    with pytest.raises(InvalidPolicy, match=r"delegation\.same_family"):
        parse_policy(b"schema=1" + SECTION + invalid.encode())


def test_same_family_edit_preview_impact_control_and_remove(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    filename = lab.root / "policy.toml"
    original = filename.read_bytes()
    assert b"same_family" not in original
    candidate = lab.directory / "proposed.toml"
    candidate.write_bytes(original + SECTION + b'allow=["agy","codex"]\nmax_depth=2\nrequire_distinct_model_origin=true\n')

    def policy(*args):
        done = lab.cli("policy", *args, "--state-dir", lab.root)
        assert done.returncode == 0, done.stderr
        return json.loads(done.stdout)

    edit = ("edit", "--policy-file", candidate, "--json")
    cold = _manifest(lab.root)
    assert policy("show")["delegation"]["same_family"] == DEFAULT
    preview = policy(*edit)
    assert preview["applied"] is False and preview["proposed"]["delegation"]["same_family"] == OPT_IN
    assert _impact(lab, "--policy-file", candidate)["same_family"] == {
        "before": DEFAULT, "after": OPT_IN, "changed": True,
    }
    assert _manifest(lab.root) == cold and not any(p.suffix in (".sqlite3-wal", ".sqlite3-shm") for p in cold)
    assert policy(*edit, "--apply")["revision"] == preview["proposed"]["revision"]
    active = _manifest(lab.root)
    assert policy("show")["delegation"]["same_family"] == OPT_IN
    report = lab.cli("control", "--state-dir", lab.root, "--json")
    assert report.returncode == 0 and json.loads(report.stdout)["policy"]["delegation"]["same_family"] == OPT_IN
    assert _manifest(lab.root) == active
    client = lab.serve(client_name="claude-code")
    assert client.call("info", section="policy", view="summary")["delegation"]["same_family"] == OPT_IN
    assert client.close() == 0

    with open_state(lab.root) as state:
        key = AdmissionKey("codex", "dispatch", "key", sha256(b"intent").hexdigest(), 1)
        selection = resolve_selection(parse_policy(candidate.read_bytes()), "codex", model="gpt-5")
        state.admission_store.reserve(ReserveRequest(key, "workspace", "project", "PRIVATE", selection=selection,
                                                   caller=SchedulingCaller("codex", "caller", "session")))
    candidate.write_bytes(original)
    impact = _impact(lab, "--policy-file", candidate)
    assert impact["same_family"] == {"before": OPT_IN, "after": DEFAULT, "changed": True}
    sample, = impact["operations"]
    assert sample["classification"] == "newly_denied" and sample["after"]["status"] == "same_provider_delegation"
    assert policy(*edit, "--apply")["delegation"]["same_family"] == DEFAULT
    assert filename.read_bytes() == original
