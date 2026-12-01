"""Read the caller evidence explicitly selected by an offline usage phase."""

import ast
import shlex
from collections import Counter, defaultdict, namedtuple
from contextlib import contextmanager
from datetime import datetime
from itertools import combinations
from pathlib import Path

from .source import as_dict, canonical, count, decode_rows, load_json, require, sha


TOOLS = {"info", "list_delegates", "dispatch", "tasks", "status", "wait", "respond", "followup",
         "cancel", "close", "calls", "result", "artifact", "agent_wait"}
IDS = ("task_id", "operation_id", "turn_id")
PERMISSION_IDS = (*IDS, "request_id")
REQUEST_IDS = ("task_id", "request_id")
WAIT_TOOLS = ("wait", "agent_wait")
HUMAN_KINDS = ("manual_rescue", "business_decision", "business_takeover")
EVIDENCE_ERRORS = (OSError, EOFError, ValueError, TypeError, KeyError, AttributeError)
Observation = namedtuple("Observation", "origin result arguments provider tool", defaults=(None, None, None))


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def provider_name(value):
    if value == "deepseek-harness":
        return "dsh"
    return value if isinstance(value, str) and value in ("kimi", "dsh") else None


def _fields(record, keys):
    return {key: record.get(key) for key in keys}


def _match(record, **expected):
    return all(type(record.get(key)) is type(value) and record.get(key) == value for key, value in expected.items())


@contextmanager
def _record_issue(issues, scope, **location):
    try:
        yield
    except EVIDENCE_ERRORS as exc:
        issues.append({"scope": scope, **location, "issue": str(exc)})


def _rows(raw):
    rows, problem = decode_rows(raw)
    if problem:
        raise ValueError(f"{problem.reason} at line {problem.line}")
    return rows


def _time(value):
    require(_text(value), "missing capture timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(stamp.tzinfo is not None, "capture timestamp has no timezone")
    return stamp


def _timings(evidence, base, reference, rows, issues):
    if reference is None:
        return {}
    source, raw = evidence.open(reference, base)
    captured = _rows(raw)
    times = {}
    for line, record in zip(rows, captured):
        value = record.value
        with _record_issue(issues, "event_timing", event_line=line.number):
            require(_match(value, offset=line.offset, length=len(line.raw)),
                     "timing byte range differs from the selected original")
            _time(value.get("at"))
            times[line.number] = {"at": value["at"], "elapsed_seconds": value.get("elapsed_seconds"),
                                  "source_ref": record.reference(source),
                                  "basis": "caller event capture time"}
    if len(captured) != len(rows):
        issues.append({"scope": "event_timing", "issue": "timing/original record counts differ"})
    return times


def _reply(item):
    result = as_dict(item.get("result"))
    blocks = result.get("content")
    texts = [b.get("text") for b in blocks if as_dict(b).get("type") == "text"] if isinstance(blocks, list) else []
    require(len(texts) == 1 and isinstance(texts[0], str), "missing single MCP text envelope")
    envelope = load_json(texts[0])
    require(isinstance(envelope, dict), "MCP envelope must be an object")
    # v0.2.2 wraps the business result, while v0.2.3 puts it directly in the text block.
    value = envelope.get("result", envelope)
    require(isinstance(value, dict), "MCP business result must be an object")
    return value, envelope, bool(result.get("isError") or envelope.get("isError") or value.get("error"))


def _events(rows, source, owner, seen, known, times, issues):
    headers = [line.value.get("thread_id") for line in rows if line.value.get("type") == "thread.started"]
    require(headers and all(_text(t) and t == headers[0] for t in headers),
             "events must bind exactly one caller thread")
    thread = headers[0]
    calls, observations, bindings, tasks, started = [], [], set(), set(), {}
    fingerprints, keys = seen.setdefault(("retries", *owner), ({}, set()))
    summary = Counter(observed_errors=0, identical_argument_repeats=0, repeats_after_observed_error=0,
                      idempotency_key_replays=0, poll_calls=0)
    kinds = Counter()
    for line in rows:
        row = line.value
        kind, item = row.get("type"), row.get("item", {})
        if isinstance(kind, str):
            kinds[kind] += 1
        require(isinstance(item, dict), "event item must be an object")
        require(row.get("thread_id") in (None, thread), "event belongs to another caller thread")
        identifier, tool = item.get("id"), item.get("tool", "")
        item_type, args = item.get("type"), item.get("arguments")
        if kind == "item.started" and _text(identifier):
            started[identifier] = line.number
        if kind != "item.completed" or item_type not in ("mcp_tool_call", "command_execution"):
            continue
        require(_text(identifier), "completed item is missing its original identity")
        key, digest = (thread, identifier), sha(canonical(item).encode())
        previous = seen.get(key)
        require(previous is None or previous == digest, "same caller/item identity has conflicting retained calls")
        seen[key] = digest
        origin = {"byte_offset": line.offset, "byte_length": len(line.raw), "event_line": line.number,
                  "source_ref": line.reference(source)}
        if item_type == "command_execution":
            if _match(item, status="completed", exit_code=0):
                observations.append(Observation(origin, item))
            continue
        require(isinstance(tool, str), "MCP tool name must be a string")
        prefix, _, operation = tool.partition("_")
        provider = prefix if prefix in ("kimi", "dsh") and operation else None
        operation = operation if provider else tool
        arguments = as_dict(args)
        supplied, requested = provider_name(arguments.get("provider")), arguments.get("tasks")
        refs = [as_dict(ref) for ref in requested] if isinstance(requested, list) else []
        if provider is None and (operation not in TOOLS or not (
                supplied or operation == "agent_wait" or any(provider_name(ref.get("provider")) for ref in refs)
                or item.get("server") == "agent_chancery")):
            continue
        require(isinstance(args, dict), "MCP call arguments must be an object")
        provider = provider or supplied
        failed = item.get("status") not in (None, "completed") or item.get("error") is not None
        value, envelope = {}, {}
        try:
            value, envelope, error = _reply(item)
            failed |= error
            returned = provider_name(value.get("provider"))
            require(provider is None or supplied in (None, provider) and returned in (None, provider),
                     "requested/returned Provider conflict")
            provider = provider or returned
            require(all(args.get(field) is None or value.get(field) is None or args[field] == value[field]
                        for field in (*PERMISSION_IDS, "relative_path")), "requested/returned MCP identity conflict")
        except ValueError as exc:
            if not failed:
                issues.append({**origin, "scope": "calls", "issue": str(exc)})
            failed = True
        public = _fields(value if not failed else {}, IDS)
        identity = {key: identity or args.get(key) for key, identity in public.items()}
        task = identity["task_id"] if _text(identity["task_id"]) else None
        if provider and task:
            tasks.add((provider, task))
        if provider and all(map(_text, public.values())):
            bindings.add((provider, *public.values()))
        if operation in WAIT_TOOLS and not failed:
            bindings.update(_wait_bindings(value, refs))
        if previous is not None:
            continue
        arg_sha = sha(canonical(args).encode())
        fingerprint = (tool, arg_sha)
        request_key = args.get("request_key")
        replay = (provider, operation, task, request_key) if _text(request_key) else None
        prior_error = fingerprints.get(fingerprint)
        summary.update(identical_argument_repeats=prior_error is not None, repeats_after_observed_error=bool(prior_error),
                       idempotency_key_replays=replay in keys, observed_errors=failed, poll_calls=operation in ("status", *WAIT_TOOLS))
        fingerprints[fingerprint] = bool(prior_error or failed)
        if replay:
            keys.add(replay)
        calls.append({**origin, **identity, "caller_session_id": thread, "item_id": identifier, "tool": tool,
                      "provider": provider, "failed": failed, "arguments_sha256": arg_sha,
                      "request_key_sha256": sha(request_key.encode()) if replay else None,
                      "connection_id": envelope.get("connection_id"), "receipt_time": times.get(line.number),
                      "started_event_line": started.get(identifier)})
        if not failed and {"text", "snapshot_sha256", "sha256", "eof", "snapshot_ref"} & value.keys():
            observations.append(Observation(origin, value, args, provider, operation))
    known.update(bindings)
    tasks.update(binding[:2] for binding in bindings)
    unsettled = bool(kinds["turn.failed"] or kinds["error"] or kinds["turn.completed"] < max(1, kinds["turn.started"]))
    summary = dict(summary, observed_calls=len(calls), provider_transport_retries=None, explicit_retry_count=None)
    return calls, summary, observations, dict(thread=thread, unsettled=unsettled, tasks=tasks, bindings=bindings)


def _wait_bindings(result, requested):
    for bucket in ("completed", "in_flight", "needs_interaction"):
        entries = result.get(bucket)
        for value in entries if isinstance(entries, list) else ():
            row = as_dict(value)
            provider = provider_name(row.get("provider"))
            if provider and all(_text(row.get(k)) for k in IDS) and any(
                provider_name(ref.get("provider")) in (None, provider) and ref.get("task_id") == row["task_id"]
                and all(ref.get(k) in (None, row[k]) for k in IDS[1:]) for ref in requested
            ):
                yield (provider, *(row[k] for k in IDS))


def _permission_originals(evidence, base, references, issues):
    require(isinstance(references, list), "permission_snapshots must select a list of originals")
    originals = {}
    for index, reference in enumerate(references):
        with _record_issue(issues, "permission_snapshots", reference_index=index):
            source, raw = evidence.open(reference, base)
            text = raw.decode("utf-8")
            value = load_json(text)
            require(isinstance(value, dict) and all(isinstance(value.get(k), dict) for k in ("binding", "request"))
                     and isinstance(value.get("updates"), list), "invalid original permission snapshot")
            originals.setdefault(sha(raw), (source, len(raw), len(text), value))
    return originals


def _reader(value):
    argv, env = value.get("argv"), value.get("env")
    require(value.get("output_argument") == "--output" and isinstance(argv, list)
            and all(_text(word) for word in argv) and isinstance(env, dict), "invalid permission reader configuration")
    return argv, env


def _recorded_argv(command):
    """Recognize the retained fetch command without evaluating shell or Python code."""
    require(_text(command), "missing recorded permission fetch command")
    argv = shlex.split(command)
    for _ in range(2):
        if len(argv) != 3 or Path(argv[0]).name not in ("sh", "bash", "zsh") or argv[1] not in ("-c", "-lc"):
            break
        argv = shlex.split(argv[2])
    if argv and Path(argv[0]).name == "env":
        argv = argv[1:]
    environment = {}
    while argv and "=" in argv[0] and argv[0].split("=", 1)[0].isidentifier():
        name, value = argv.pop(0).split("=", 1)
        environment[name] = value
    if len(argv) == 4 and Path(argv[0]).name.startswith("python") and argv[1] == "-c":
        actual, imports = ast.parse(argv[2]).body, set()
        while actual and isinstance(actual[0], ast.Import):
            imports.update((name.name, name.asname) for name in actual.pop(0).names)
        require(imports == {(name, None) for name in ("json", "os", "subprocess", "sys")},
                 "unsupported permission fetch wrapper imports")
        try:
            output = actual[-2].value.args[0].right.elts[-1].value
            prepare = ""
            if len(actual) == 6:
                folder = actual[1].value.args[0].value
                require(isinstance(folder, str), "unsupported permission fetch wrapper preparation")
                prepare = f"os.makedirs({folder!r}, exist_ok=True)\n"
        except (AttributeError, IndexError):
            raise ValueError("missing permission fetch wrapper path") from None
        require(_text(output), "invalid permission fetch wrapper output")
        template = ast.parse(f"spec=json.loads(sys.argv[1])\n{prepare}env=os.environ.copy()\nenv.update(spec['env'])\n"
                             f"result=subprocess.run(spec['argv']+['--output',{output!r}],env=env,check=False)\n"
                             "sys.exit(result.returncode)")
        require([ast.dump(node) for node in actual] == [ast.dump(node) for node in template.body],
                 "unsupported permission fetch wrapper code")
        inner_argv, env = _reader(as_dict(load_json(argv[3])))
        argv = [*inner_argv, "--output", output]
        environment.update(env)
    return argv, environment


def _receipts(commands):
    receipts = defaultdict(list)
    for command in commands:
        try:
            argv, env = _recorded_argv(command.result.get("command"))
        except (ValueError, SyntaxError):
            continue
        if argv[-2:-1] == ["--output"] and _text(argv[-1]):
            receipts[tuple(argv[:-2])].append((command, env))
    return receipts


def _permission_read(pages, receipts, originals):
    require(len(pages) == 1, "permission reference has more than one page")
    origin, value, args, _, _ = pages[0]
    ref, detail = as_dict(value.get("snapshot_ref")), as_dict(value.get("readable_detail"))
    digest = value.get("snapshot_sha256")
    ids = _fields(value, PERMISSION_IDS)
    requested = _fields(ids, REQUEST_IDS)
    require(all(_text(v) for v in ids.values())
            and _match({"offset": 0, **args}, offset=0, permission_format="reference-v1", **requested)
            and _match(value, source="permission_operation_details", text="", eof=True,
                       history_read=False, next_offset=0, source_snapshot_sha256=digest)
            and _match(ref, format="permission-snapshot-reference-v1", source_snapshot_sha256=digest, **ids),
            "permission reference binding or digest conflict")
    require(_text(digest) and digest in originals, "no selected original permission snapshot matches the digest")
    source, size, characters, value = originals[digest]
    binding, request = value["binding"], value["request"]
    require(canonical(_fields(detail, ("binding", "request"))) == canonical({"binding": binding, "request": request})
            and binding.keys() <= ref.keys() and canonical(_fields(ref, binding)) == canonical(binding)
            and _match(binding, **requested, turn_id=ids["turn_id"])
            and _match(request, request_id=ids["request_id"], operation_id=ids["operation_id"]),
            "permission original request or binding conflict")
    for field, bound in (("task_id", "task_id"), ("session_id", "session_id"), ("turn_id", "turn_id"),
                         ("native_request_id", "native_request_id"), ("native_record_ref", "request_native_record_ref")):
        require(field not in request or canonical(request[field]) == canonical(ref.get(bound)),
                 "permission original request binding conflict")
    counts = {"bytes": size, "updates": len(value["updates"])}
    require(_match(ref, source_bytes=size, source_characters=characters) and _match(detail, update_count=counts["updates"]),
            "permission original file count conflict")
    argv, environment = _reader(as_dict(ref.get("reader")))
    require(argv[1:] == ["-m", "p1_runtime.permission_transport", "fetch", "--snapshot-file", ref.get("snapshot_file"),
                         "--task-id", ids["task_id"], "--request-id", ids["request_id"], "--expected-source-sha256", digest],
            "permission fetch reader binding conflict")
    recorded = None
    for fetch, env in receipts.get(tuple(argv), ()):
        if fetch.origin["event_line"] <= origin["event_line"] or any(env.get(k) != v for k, v in environment.items()):
            continue
        receipt = as_dict(load_json(fetch.result.get("aggregated_output", "")))
        require(_match(receipt, ok=True, source_snapshot_sha256=digest, **requested, **counts),
                "permission fetch receipt binding, digest or counts conflict")
        recorded = fetch
    require(recorded is not None, "no matching recorded successful permission fetch")
    return {**recorded.origin, **counts, "kind": "verified_permission_fetch", "item_id": recorded.result["id"],
            "source_snapshot_sha256": digest, "original_source_ref": source, "original_characters": characters,
            "binding_source_ref": f"{source}#/binding", "request_source_ref": f"{source}#/request"}


def _reads(observations, times, known, originals):
    groups, current, commands = [], {}, []
    names = ("provider", *IDS, "source", "snapshot_sha256", "relative_path")
    for sample in observations:
        _, value, args, provider, operation = sample
        if operation is None:
            commands.append(sample)
            continue
        section = value.get("source", "artifact" if operation == "artifact" else args.get("section", "answer"))
        digest = value.get("snapshot_sha256", value.get("sha256"))
        fields = (*[value.get(k) for k in IDS], section, digest, args.get("relative_path"), args.get("request_id"),
                  args.get("permission_format", value.get("permission_format", "raw")))
        key = (provider, *(v if _text(v) else None for v in fields), operation)
        if args.get("offset", 0) == 0 or key not in current:
            current[key] = []
            groups.append((key, current[key]))
        current[key].append(sample)

    reads, receipts = [], None
    for key, pages in groups:
        provider, task, operation_id, turn, section, digest, path, request, format_, tool = key
        position, text, proof, failure = 0, [], None, None
        try:
            if format_ == "reference-v1":
                if receipts is None:
                    receipts = _receipts(commands)
                proof = _permission_read(pages, receipts, originals)
            else:
                for index, (_, value, args, _, _) in enumerate(pages, 1):
                    first = args.get("offset", 0)
                    require(type(first) is int and first == position and isinstance(value.get("text"), str)
                             and ("offset" not in value or _match(value, offset=first)),
                             "invalid page text or offset gap")
                    position += len(value["text"])
                    text.append(value["text"])
                    eof = index == len(pages)
                    require(_match(value, next_offset=position, eof=eof) and (eof or position > first),
                             "page has an inconsistent next_offset or EOF")
                    require(args.get("snapshot_sha256") in (None, digest)
                             and (tool != "result" or args.get("section") in (None, section)),
                             "page does not match requested snapshot or section")
                require(all("total_characters" not in page.result or _match(page.result, total_characters=position)
                            for page in pages), "page total_characters differs from the assembled text")
                require(digest == sha("".join(text).encode()), "complete page text differs from digest")
                if section == "answer" or all((task, operation_id, turn)):
                    require((provider, task, operation_id, turn) in known, "read lacks task/operation/turn binding")
                if tool == "artifact":
                    require(path is not None and task is not None, "artifact read lacks task or relative path binding")
        except EVIDENCE_ERRORS as exc:
            failure = str(exc)
        origins = [page.origin for page in pages]
        sources = [origin["source_ref"] for origin in origins]
        if proof:
            origins.append({k: proof[k] for k in origins[0]})
            sources.extend([proof["source_ref"], proof["original_source_ref"]])
        row = {**dict(zip(names, key)), **_fields(pages[-1].result, ("state", "final")),
               "event_lines": [o["event_line"] for o in origins], "origins": origins, "source_refs": sources,
               "status": "complete_snapshot_received" if failure is None else "unknown_incomplete_or_conflicting_read",
               "receipt_time": times.get(origins[-1]["event_line"]), "characters": position, "limit": failure}
        if request is not None:
            row.update(request_id=request, permission_format=format_, read_evidence=proof)
        reads.append(row)
    return reads


def _disk(evidence, base, spec):
    require(isinstance(spec, dict), "disk specification must be an object")
    expected, roles = spec.get("expected_scopes", []), spec.get("scope_roles", {})
    require(isinstance(expected, list) and all(_text(name) for name in expected) and isinstance(roles, dict),
             "invalid disk scope specification")
    output = {"scopes": {}, "missing_scopes": expected or ["unspecified_scope"],
              "exclusive_physical_delta_bytes": None, "sum_delta_bytes": None,
              "accounting_status": "unknown_missing_disk_scope"}
    labels = ("before", "after")
    if not all(spec.get(label) for label in labels):
        return output
    metadata = ("at", "ended_at", "duration_seconds", "snapshot_kind")
    refs = {label: evidence.ref(spec[label], base) for label in labels}
    scans = {label: evidence.json(spec[label], base) for label in labels}
    output["scans"] = {label: {"source": refs[label], **{k: scan[k] for k in metadata if k in scan}}
                       for label, scan in scans.items()}
    before, after = [scans[label]["scopes"] for label in labels]
    require(isinstance(before, dict) and isinstance(after, dict), "disk scopes must be objects")
    roots, missing = [], []
    measures = {"logical_delta_bytes": "file_logical_bytes", "allocated_blocks_delta_bytes": "file_blocks_bytes"}
    for name in sorted(set(expected) | before.keys() | after.keys()):
        old, new = as_dict(before.get(name)), as_dict(after.get(name))
        root = old.get("root")
        errors = {"before_errors": old.get("errors", []), "after_errors": new.get("errors", [])}
        if (not _text(root) or root != new.get("root")
                or any(count(row.get(key)) is None for row in (old, new) for key in measures.values())
                or any(not isinstance(items, list) for items in errors.values())):
            missing.append(name)
            continue
        roots.append(Path(root))
        output["scopes"][name] = {
            **{label: new[key] - old[key] for label, key in measures.items()},
            **{label: len(items) for label, items in errors.items()},
            "root_identity": {"private_value_sha256": sha(canonical(root).encode())},
            "source_refs": {label: f"{ref}#/scopes/{name}" for label, ref in refs.items()},
            "role": roles.get(name, "unknown_not_classified"),
        }
    output["missing_scopes"] = missing
    output["overlapping_scope_roots"] = any(a.is_relative_to(b) or b.is_relative_to(a) for a, b in combinations(roots, 2))
    if not missing and roots:
        inventory_errors = any(s["before_errors"] or s["after_errors"] for s in output["scopes"].values())
        output["accounting_status"] = "unknown_inventory_errors" if inventory_errors else "same_scope_metadata_measured"
    return output


def _human_summary(coverage, events):
    counts = Counter(event["kind"] for event in events)
    result = {"coverage": coverage, "events": events}
    for kind in HUMAN_KINDS:
        result[f"observed_{kind}s"] = counts[kind]
        result[f"{kind}s"] = counts[kind] if coverage == "complete" else None
    return result


def _human(evidence, base, reference, seen, owner, issues):
    if reference is None:
        return _human_summary("unknown", [])
    selected, raw = evidence.open(reference, base)
    value = load_json(raw)
    require(isinstance(value, dict) and value.get("coverage") in ("complete", "partial", "unknown")
            and isinstance(value.get("events"), list), "invalid human-event coverage schema")
    events, phase, issue_count = [], set(), len(issues)
    for index, event in enumerate(value["events"]):
        with _record_issue(issues, "human_events", event_index=index):
            require(isinstance(event, dict) and _text(event.get("event_id")) and event.get("kind") in HUMAN_KINDS
                    and _text(event.get("source_ref")), "human event lacks identity, kind or original reference")
            path, marker, anchor = event["source_ref"].partition("#")
            source, raw = evidence.open(path, base)
            line = anchor.removeprefix("line=")
            numeric_line = line.isascii() and line.isdigit()
            if marker and (numeric_line or anchor.startswith("line=")):
                require(numeric_line and 0 < int(line) <= len(raw.splitlines()),
                        "human original line reference is outside the selected source")
            key, digest = (*owner, event["event_id"]), sha(raw)
            signature = sha(canonical([event, digest]).encode())
            require(key not in phase and seen.get(key, signature) == signature,
                    "human event identity has conflicting or duplicated phase records")
            phase.add(key)
            if key not in seen:
                seen[key] = signature
                events.append({**_fields(event, ("event_id", "kind", *IDS, "actor", "reason", "action")),
                               "source_ref": source + marker + anchor, "source_sha256": digest,
                               "provider": provider_name(event.get("provider")),
                               "event_ref": f"{selected}#/events/{index}"})
    return _human_summary(value["coverage"] if len(issues) == issue_count else "unknown_collection_error", events)


def _elapsed(evidence, base, reference):
    if reference is None:
        return None
    end = evidence.json(reference, base)
    elapsed = (_time(end.get("ended_at")) - _time(end.get("started_at"))).total_seconds()
    require(elapsed >= 0, "run end precedes start")
    return elapsed


def context(evidence, base, spec, seen_calls, seen_humans, known_bindings):
    """Return phase report context and task/turn facts supported by its caller events."""
    require(_text(spec.get("events")), "phase must select caller event evidence")
    source, raw = evidence.open(spec["events"], base)
    rows = _rows(raw)
    issues = []

    def optional(scope, fallback, reader, *args):
        with _record_issue(issues, scope):
            return reader(evidence, base, *args)
        return fallback

    times = optional("event_timing", {}, _timings, spec.get("event_timing"), rows, issues)
    owner = (spec["source_project"], spec["run_id"])
    calls, summary, observations, facts = _events(rows, source, owner, seen_calls, known_bindings, times, issues)
    originals = optional("permission_snapshots", {}, _permission_originals, spec.get("permission_snapshots", []), issues)
    fields = {
        "calls": calls, "call_summary": summary,
        "public_evidence": {"reads": _reads(observations, times, known_bindings, originals)},
        "elapsed_seconds": optional("elapsed_seconds", None, _elapsed, spec.get("end")),
        "elapsed_scope": "capture interval from selected start/end metadata",
        "disk": optional("disk", {"scopes": {}, "exclusive_physical_delta_bytes": None,
                                  "accounting_status": "unknown_collection_error"}, _disk, spec.get("disk", {})),
        "human_interventions": optional("human_events", _human_summary("unknown_collection_error", []), _human,
                                        spec.get("human_events"), seen_humans, owner, issues),
        "issues": issues,
    }
    return fields, facts
