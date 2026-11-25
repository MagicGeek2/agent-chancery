"""Translate the shared offline load to the installed 0.2.3 CLI and audit schema."""

from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

from build import install_wheel, run

PROBE = Path(__file__).with_name("v023_probe.py").resolve()
# The old 12,000-character audit page is about 16 KiB on the MCP wire.
CALLS_PER_PAGE = 16
WHEEL_FACTS = """
import hashlib
import json
import sys
from importlib.metadata import distribution
from pathlib import Path

import chancery

package = distribution('agent-chancery')
location = Path(chancery.__file__)
files = {path.relative_to(location.parent).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
         for path in sorted(location.parent.rglob('*.py'))}
print(json.dumps({'version': package.version, 'python': sys.version, 'requires': package.requires or [],
                  'wheel_site_packages': 'site-packages' in location.parts,
                  'module_under_venv': location.is_relative_to(sys.prefix), 'modules_sha256': files}))
"""


def module_digests(source):
    package = source / "src/chancery"
    return {path.relative_to(package).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(package.rglob("*.py"))}


def read_db(state):
    uri = (state / "store/state.sqlite3").as_uri() + "?mode=ro"
    return closing(sqlite3.connect(uri, uri=True))


class V023:
    def __init__(self, source, root, environment, wheel_python=None):
        self.root, self.env = root, environment
        self.wheel_python = wheel_python or install_wheel(source, root, environment, "src", Path(sys.executable))
        self.package = json.loads(run([str(self.wheel_python), "-I", "-B", "-c", WHEEL_FACTS], self.env, self.root))
        if (not self.package["wheel_site_packages"]
                or not self.package["module_under_venv"]):
            raise ValueError("the MCP must load from a wheel installed outside its source tree")
        if self.package["modules_sha256"] != module_digests(source):
            raise ValueError("the installed wheel differs from the requested source snapshot")

    def serve_args(self, state, peers):
        home = self.root / "dsh-home"
        home.mkdir(mode=0o700, exist_ok=True)
        return ["serve", "--state-dir", str(state), "--kimi-binary", str(peers["kimi"]),
                "--kimi-permission-mode", "default", "--dsh-binary", str(peers["dsh"]),
                "--dsh-home", str(home)]

    def command(self, state, peers, trace):
        return [str(self.wheel_python), "-I", "-B", str(PROBE), str(trace), *self.serve_args(state, peers)]

    @staticmethod
    def args(name, provider, args):
        if name in {"dispatch", "info", "tasks"}:
            return {"provider": provider, **args}
        return args

    @staticmethod
    def unwrap(name, provider, response):
        body = json.loads(response["content"][0]["text"])
        if response["isError"] or body.get("audit_errors") or body.get("latest_audit_failure"):
            raise RuntimeError(json.dumps(body, ensure_ascii=False))
        if name == "info" and "providers" in body:
            if set(body["providers"]) != {provider}:
                raise ValueError("info used a different provider filter")
            return body["providers"][provider]
        return body

    @staticmethod
    def calls_args(cursor):
        return {"section": "calls", "limit": CALLS_PER_PAGE,
                **({"cursor": cursor["value"]} if cursor is not None else {})}

    @staticmethod
    def calls_cursor(page, cursor, provider):
        records = page["records"]
        through = page["through_seq"]
        seqs = [record["published_seq"] for record in records]
        if (len(records) != CALLS_PER_PAGE or not page["next_cursor"] or seqs != sorted(set(seqs), reverse=True)
                or any(record["provider"] != provider for record in records)
                or (seqs[0] != through if cursor is None else
                    through != cursor["through"] or seqs[0] >= cursor["last"])):
            raise ValueError("call audit page has wrong size, provider, order or snapshot fence")
        return {"value": page["next_cursor"], "through": through, "last": seqs[-1]}, through, {
            "records": len(records), "published_sequences": seqs, "through_seq": through,
            "body_bytes": len(json.dumps(page, ensure_ascii=False, separators=(",", ":")).encode()),
        }

    def compact(self, state):
        backup = self.root / "backups"
        result = json.loads(run([str(self.wheel_python), "-I", "-B", "-m", "chancery.cli", "state", "compact",
                                 "--state-dir", str(state), "--backup-dir", str(backup)], self.env, self.root))
        if result["status"] != "compacted" or result["verified"]["sealed_native_tasks"] != 42:
            raise ValueError("the retained state was not compacted with all 42 native tasks")
        result["previous_state_backup"] = Path(result["previous_state_backup"]).relative_to(self.root).as_posix()
        return result

    @staticmethod
    def native_counts(state):
        with read_db(state) as db:
            return dict(db.execute("SELECT t.provider,sum(n.record_count) FROM native_member n "
                                   "JOIN task t USING(task_id) GROUP BY t.provider"))

    @staticmethod
    def audit_size(state, provider):
        with read_db(state) as db:
            count, last, size = db.execute("SELECT count(*),max(published_seq),"
                                           "coalesce(sum(length(timing_json)+length(output_json)),0) "
                                           "FROM call_audit WHERE provider=? AND published_seq IS NOT NULL",
                                           (provider,)).fetchone()
        return {"published_records": count, "last_sequence": last, "timing_and_output_characters": size}

    @staticmethod
    def trace_result(path, state, samples, connection, expected):
        trace = json.loads(path.read_text(encoding="utf-8"))
        if len(trace["modules"]) != 3:
            raise ValueError("tools/list had no module probe")
        with read_db(state) as db:
            rows = {json.loads(rpc): (tool, json.loads(timing), json.loads(output))
                    for rpc, tool, timing, output in db.execute(
                "SELECT rpc_id_json,tool,timing_json,output_json FROM call_audit "
                "WHERE connection_id=? AND published_seq IS NOT NULL", (trace["connection_id"],))}
        calls = {rpc: (ingress, queued, publish, updated) for rpc, ingress, queued, publish, updated in trace["calls"]}
        if not calls.keys() == rows.keys() == set(range(3, expected + 1)):
            raise ValueError(f"incomplete audit at {connection}: {len(rows)} persisted, {len(calls)} written, "
                             f"{expected - 2} tool calls")
        if any(publish is None or updated is None for _, _, publish, updated in calls.values()):
            raise ValueError(f"audit commit timing is incomplete at {connection}")
        if any(not out.get("flushed") or out.get("audit_errors") for _, _, out in rows.values()):
            raise ValueError(f"failed stdout or audit evidence at {connection}")
        for sample in samples:
            rpc = sample["rpc"]
            _, timing, output = rows[rpc]
            if output["frame_bytes"] != sample["response_bytes"]:
                raise ValueError(f"MCP output size differs from the audited frame at {connection}/{rpc}")
            ingress, queued, (begin, commit), updated = calls[rpc]
            duration = round(timing["handler_ms"] * 1e6)
            start = ingress + round((timing["ingress_ms"] + timing.get("queue_ms", 0)) * 1e6)
            intended = sample["intentional_wait_ns"]
            durable = max(commit, updated)
            sample.update({"server_ingress_ns": ingress, "handler_started_ns": start,
                           "handler_finished_ns": start + duration, "handler_ns": duration,
                           "handler_adjusted_ns": max(0, duration - intended),
                           "ingress_to_write_ns": queued - ingress, "ingress_to_durable_ns": durable - ingress,
                           "ingress_to_durable_adjusted_ns": max(0, durable - ingress - intended),
                           "audit_after_write_ns": durable - queued, "audit_enqueue_ns": queued,
                           "audit_publish_begin_ns": begin, "audit_publish_return_ns": commit,
                           "audit_final_commit_observed_ns": durable, "product_timing_ms": timing,
                           "audited_frame_bytes": output["frame_bytes"]})
        pending = peak = 0
        points = [(stamp, delta) for _, queued, (begin, _), _ in calls.values()
                  for stamp, delta in ((queued, 1), (begin, -1))]
        for _, delta in sorted(points):
            pending += delta
            peak = max(peak, pending)
        return {"audit_counts": dict(Counter(tool for tool, _, _ in rows.values())), "async_queue_peak": peak,
                "modules": trace["modules"], "last_audit_commit_ns": max(
                    (max(publish[1], updated) for _, _, publish, updated in calls.values()), default=0),
                "serve_return_ns": trace["serve_return_ns"]}
