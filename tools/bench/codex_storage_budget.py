"""Check the proposed budgets against the JSON emitted by the public MCP measurement."""

import argparse
import json
from pathlib import Path

KIB = 1024


def load_case(path):
    return json.loads(path.read_text())


def size(case, phase):
    at = case["phases"][phase]
    return at["db_pages_bytes"] + at["other_root_files_bytes"]


def growth(case):
    end = case["phases"]["closed"]
    if end["wal_file"] or end["db_file"] != end["db_pages_bytes"]:
        raise ValueError("closed root is not checkpointed")
    return size(case, "closed") - size(case, "base")


def main():
    parser = argparse.ArgumentParser()
    for name in ("two", "one_scan", "thirteen_scans", "late"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    two, one, many, late = (load_case(path) for path in vars(args).values())
    if not all(case.get("version") == "new" for case in (two, one, many, late)):
        raise ValueError("expected four candidate measurements")
    for case, repeats, chars in (
        (two, 12, 12288),
        (one, 1, 204800),
        (many, 13, 204800),
    ):
        if case["repeat_requests"] != repeats or case["history_text_chars"] != chars:
            raise ValueError("wrong workload")
        expected = {
            "two_original_turns",
            "steer_in_turn",
            "old_turn_answer_read_after_followup",
            "one_steer_write",
            "two_start_writes",
            "peer_no_unexpected",
        }
        if not expected <= set(case["verified"]):
            raise ValueError("public correctness evidence missing")
        growth(case)
    if (
        late["scenario"] != "terminal_missing_then_available"
        or not late["source_changed_once"]
        or "late_original_answer_read" not in late["verified"]
        or "one_business_write" not in late["verified"]
    ):
        raise ValueError("missing evidence for late recovery")
    if two["quiet_target_seconds"] != 60 or late["quiet_target_seconds"] != 60:
        raise ValueError("wrong quiet window")
    growth(late)

    def diff(case, start, end, key):
        return case["phases"][end][key] - case["phases"][start][key]

    checks = [
        (
            "quiet_history_replies",
            diff(two, "quiet_start", "quiet_end", "item_reply_count"),
            0,
        ),
        (
            "quiet_root_bytes_for_12_status",
            size(two, "quiet_end") - size(two, "quiet_start"),
            64 * KIB,
        ),
        (
            "first_round_root_growth_bytes",
            size(two, "end_first") - size(two, "base"),
            160 * KIB,
        ),
        (
            "second_round_root_growth_bytes",
            size(two, "closed") - size(two, "end_first"),
            448 * KIB,
        ),
        (
            "extra_12_two_page_lookups_root_bytes",
            growth(many) - growth(one),
            64 * KIB + 12 * 32 * KIB,
        ),
        (
            "late_two_page_replies_12_reads_in_30s",
            diff(late, "no_public_reads", "before_late", "item_reply_count"),
            14,
        ),
    ]
    failed = False
    for name, actual, limit in checks:
        ok = 0 <= actual <= limit
        print(f"{'PASS' if ok else 'FAIL'} {name} observed={actual} limit={limit}")
        failed |= not ok
    return int(failed)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"NOT_COVERED {error}")
        raise SystemExit(2)
