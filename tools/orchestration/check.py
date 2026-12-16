"""Read an offline task manifest from stdin and report conflicts without dispatching anything."""

import argparse
from collections import defaultdict
from hashlib import sha256
import json
import re
import sys
import unicodedata


_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_SHA = re.compile(r"[0-9a-f]{64}")
_TASK = {"id", "owner", "reviewer", "request_key", "work_sha256", "depends_on", "writes"}
_RECEIPT = {"id", "request_key", "fingerprint", "state"}
_ACTION = {
    "send_unknown": "trace_original", "accepted": "observe_original", "completed": "verify_artifact",
    "not_sent": "review_not_sent", "failed": "review_terminal", "cancelled": "review_terminal",
    "verified": "verified",
}


class Invalid(ValueError):
    def __init__(self, code, *ids):
        super().__init__(code)
        self.finding = {"code": code, "tasks": sorted(set(ids))}


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _path(path, task):
    """Conservative lexical comparison for case-insensitive and Unicode-normalizing workspaces."""
    if (not isinstance(path, str) or not path or path.startswith("~")
            or any(c in "\\:*?[]" or unicodedata.category(c) in ("Cc", "Cf", "Cs") for c in path)):
        raise Invalid("invalid_write_path", task)
    parts = path.split("/")
    if any(part in ("", ".", "..") or part.strip() != part for part in parts):
        raise Invalid("invalid_write_path", task)
    return tuple(unicodedata.normalize("NFD", part.casefold()) for part in parts)


def _tasks(manifest):
    if (not isinstance(manifest, dict) or manifest.keys() != {"version", "scope", "tasks", "receipts"}
            or type(manifest["version"]) is not int or manifest["version"] != 1
            or not _matches(_ID, manifest["scope"]) or not isinstance(manifest["tasks"], list)
            or not manifest["tasks"] or not isinstance(manifest["receipts"], list)):
        raise Invalid("invalid_manifest")
    tasks, keys, claims = {}, {}, []
    for row in manifest["tasks"]:
        if not isinstance(row, dict) or not _matches(_ID, row.get("id")):
            raise Invalid("invalid_task_id")
        name = row["id"]
        if name in tasks:
            raise Invalid("duplicate_task", name)
        if row.keys() != _TASK or not _matches(_SHA, row.get("work_sha256")):
            raise Invalid("invalid_task", name)
        for field in ("owner", "reviewer", "request_key"):
            if not _matches(_ID, row[field]):
                raise Invalid("invalid_" + field, name)
        if row["owner"].casefold() == row["reviewer"].casefold():
            raise Invalid("self_review", name)
        key = row["request_key"]
        if key in keys:
            raise Invalid("reused_request_key", keys[key], name)
        keys[key] = name
        deps = row["depends_on"]
        if (not isinstance(deps, list) or not all(_matches(_ID, dep) for dep in deps)
                or len(set(deps)) != len(deps)):
            raise Invalid("invalid_dependencies", name)
        if not isinstance(row["writes"], list):
            raise Invalid("invalid_writes", name)
        paths = [_path(path, name) for path in row["writes"]]
        if len(paths) != len(set(paths)):
            raise Invalid("duplicate_write", name)
        claims.extend((path, name) for path in paths)
        tasks[name] = {**row, "depends_on": sorted(deps), "writes": sorted(row["writes"])}
    return tasks, claims


def _dependencies(tasks, claims):
    """Use topological layers and a bit per task for transitive ownership checks."""
    remaining, children = {}, defaultdict(list)
    bits = {name: 1 << i for i, name in enumerate(sorted(tasks))}
    for name, row in tasks.items():
        remaining[name] = len(row["depends_on"])
        for dep in row["depends_on"]:
            if dep not in tasks:
                raise Invalid("unknown_dependency", name, dep)
            children[dep].append(name)
    layers, ancestors = [], {}
    ready = [name for name in tasks if not remaining[name]]
    while ready:
        layer = sorted(ready)
        layers.append(layer)
        ready = []
        for name in layer:
            mask = 0
            for dep in tasks[name]["depends_on"]:
                mask |= bits[dep] | ancestors[dep]
            ancestors[name] = mask
            for child in children[name]:
                remaining[child] -= 1
                if not remaining[child]:
                    ready.append(child)
    if len(ancestors) != len(tasks):
        raise Invalid("blocked_by_cycle", *(tasks.keys() - ancestors.keys()))

    # Sorted component tuples put a directory before every descendant. Layer
    # numbers alone cannot establish that one writer must finish before another.
    stack = []
    for path, name in sorted(claims):
        while stack and path[:len(stack[-1][0])] != stack[-1][0]:
            stack.pop()
        for _, other in stack:
            ordered = ancestors[name] & bits[other] or ancestors[other] & bits[name]
            if name != other and not ordered:
                raise Invalid("parallel_write_conflict", name, other)
        stack.append((path, name))
    return layers


def _fingerprint(scope, task, receipts):
    inputs = {dep: {field: receipts[dep][field] for field in ("fingerprint", "artifact_sha256")}
              for dep in task["depends_on"]}
    record = {"version": 1, "scope": scope, "task": task, "inputs": inputs}
    data = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return sha256(data.encode("ascii")).hexdigest()


def _receipts(records, tasks):
    receipts = {}
    for row in records:
        if not isinstance(row, dict) or not _matches(_ID, row.get("id")) or row["id"] not in tasks:
            raise Invalid("unbound_receipt")
        name, state = row["id"], row.get("state")
        if name in receipts:
            raise Invalid("duplicate_receipt", name)
        if not isinstance(state, str) or state not in _ACTION:
            raise Invalid("invalid_receipt_state", name)
        expected = _RECEIPT | ({"reviewer", "artifact_sha256"} if state == "verified" else set())
        if row.keys() != expected:
            raise Invalid("invalid_receipt", name)
        task = tasks[name]
        if row["request_key"] != task["request_key"] or not _matches(_SHA, row["fingerprint"]):
            raise Invalid("receipt_mismatch", name)
        if state == "verified" and (row["reviewer"] != task["reviewer"]
                                    or not _matches(_SHA, row["artifact_sha256"])):
            raise Invalid("invalid_verification", name)
        receipts[name] = row
    return receipts


def _report(manifest):
    tasks, claims = _tasks(manifest)
    layers = _dependencies(tasks, claims)
    receipts = _receipts(manifest["receipts"], tasks)
    result = []
    for layer in layers:
        for name in layer:
            task, prior = tasks[name], receipts.get(name)
            waiting = [dep for dep in task["depends_on"] if receipts.get(dep, {}).get("state") != "verified"]
            if waiting and prior:
                raise Invalid("unverified_predecessors", name, *waiting)
            digest = None if waiting else _fingerprint(manifest["scope"], task, receipts)
            if prior and prior["fingerprint"] != digest:
                raise Invalid("receipt_mismatch", name)
            action = "wait_for_dependencies" if waiting else "candidate"
            if prior:
                action = _ACTION[prior["state"]]
            result.append({"id": name, "fingerprint": digest, "next": action, "waiting_on": waiting})
    return {"valid": True, "layers": layers, "tasks": result}


def check_plan(manifest):
    """Validate supplied evidence. Never treat a prior receipt as permission to replay."""
    try:
        return _report(manifest)
    except Invalid as exc:
        return {"valid": False, "error": exc.finding, "tasks": [], "layers": []}


def _object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Invalid("duplicate_json_key")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        manifest = json.loads(sys.stdin.buffer.read().decode("utf-8"), object_pairs_hook=_object)
        report = check_plan(manifest)
    except (ValueError, RecursionError) as exc:
        finding = exc.finding if isinstance(exc, Invalid) else {"code": "invalid_json", "tasks": []}
        report = {"valid": False, "error": finding, "tasks": [], "layers": []}
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
