"""Commands for managing the user-level issue inbox."""

import argparse
import json
import sys

from chancery.common import dumps
from .issues import CATEGORIES, MAX_ID, SEVERITIES, STATUSES, TRIAGE_STATUSES, IssueError, IssueStore


def positive_integer(value):
    try:
        number = int(value)
    except ValueError:
        number = 0
    if not 1 <= number <= MAX_ID:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def _id(value):
    return positive_integer(value.removeprefix("#"))


def _json(source):
    def object_pairs(pairs):
        result = dict(pairs)
        if len(pairs) != len(result):
            raise ValueError
        return result

    try:
        return json.loads(source, object_pairs_hook=object_pairs)
    except (ValueError, RecursionError) as exc:
        raise IssueError("Invalid issue JSON. Check the syntax and use each field once.") from exc


def _add(args):
    body = _json(sys.stdin.read()) if args.stdin else {}
    if not isinstance(body, dict):
        raise IssueError("Submit a JSON object on stdin.")
    for key in ("title", "category", "severity", "symptom", "impact", "repro_hint", "fingerprint", "request_key",
                "evidence_refs"):
        value = getattr(args, key)
        if value is not None:
            if key in body:
                raise IssueError(f"Provide {key} through stdin or its flag once.")
            body[key] = _json(value) if key == "evidence_refs" else value
    result = IssueStore(args.issues_db).submit(body)
    if args.json:
        print(dumps(result))
        return
    action = "已重放" if result["replayed"] else "已提报"
    print(f"#{result['issue_id']}  {action}  {result['status']}  {result['occurrences']} 次")


def _list(args):
    issues = IssueStore(args.issues_db).list(status=args.status, severity=args.severity, category=args.category,
                                            include_closed=args.all, limit=args.limit)
    if args.json:
        print(dumps(issues))
    elif not issues:
        print("没有符合条件的问题。")
    else:
        print(f"{'ID':<8} {'严重度':<9} {'状态':<13} {'次数':<6} 标题")
        for issue in issues:
            title = " ".join(issue["title"].split())
            print(f"#{issue['id']:<7} {issue['severity']:<12} {issue['status']:<15} {issue['occurrences']:<8} {title}")


def _print_issue(issue):
    print(f"#{issue['id']}  {issue['title']}")
    print(f"{issue['status']}  {issue['severity']}  {issue['category']}  {issue['occurrences']} 次")
    print(f"创建 {issue['created_at']}  更新 {issue['updated_at']}")
    if issue["merged_into"] is not None:
        print(f"已合并到 #{issue['merged_into']}  {issue['merged_at']}  原状态 {issue['merged_from_status']}")
    for key, label in (("symptom", "现象"), ("impact", "影响"), ("repro_hint", "复现线索"),
                       ("resolved_in_version", "修复版本"), ("resolution_note", "处理说明"), ("merge_note", "合并备注")):
        if issue[key]:
            print(f"\n{label}\n{issue[key]}")
    if issue["evidence_refs"]:
        print("\n本地证据")
        for ref in issue["evidence_refs"]:
            print(dumps(ref))


def _show(args):
    issue = IssueStore(args.issues_db).show(args.id)
    if args.json:
        print(dumps(issue))
        return
    _print_issue(issue)
    if issue["merged_issues"]:
        print("\n合并来源")
        for source in issue["merged_issues"]:
            print()
            _print_issue(source)


def _update(args):
    issue = IssueStore(args.issues_db).update(args.id, status=args.status, severity=args.severity,
                                              fixed_in=args.fixed_in, note=args.note)
    if args.json:
        print(dumps({"issue_id": issue.pop("id"), "merged": False, **issue}))
        return
    print(f"#{issue['id']}  已更新  {issue['status']}  {issue['severity']}")


def _merge(args):
    result = IssueStore(args.issues_db).merge(args.source_ids, into=args.into, note=args.note)
    if args.json:
        print(dumps(result))
        return
    sources = "、".join(f"#{source_id}" for source_id in result["merged_ids"])
    print(f"{sources} 已合并到 #{result['issue_id']}  {result['status']}  {result['severity']}  {result['occurrences']} 次")


def register(subparsers):
    parser = subparsers.add_parser("issue", help="manage the user-level issue inbox")
    parser.add_argument("--issues-db", help="override the user-level issue database")
    commands = parser.add_subparsers(dest="issue_command", required=True)

    add = commands.add_parser("add", help="submit an issue")
    add.add_argument("--stdin", action="store_true", help="read a JSON object from standard input")
    for field in ("title", "symptom", "impact", "repro-hint", "fingerprint", "request-key"):
        add.add_argument("--" + field)
    add.add_argument("--category", choices=CATEGORIES)
    add.add_argument("--severity", choices=SEVERITIES)
    add.add_argument("--evidence-json", dest="evidence_refs", help="JSON array of anonymous evidence references")
    add.add_argument("--json", action="store_true")
    add.set_defaults(handler=_add)

    listing = commands.add_parser("list", help="list issues by severity and frequency")
    listing.add_argument("--status", choices=STATUSES)
    listing.add_argument("--severity", choices=SEVERITIES)
    listing.add_argument("--category", choices=CATEGORIES)
    listing.add_argument("--all", action="store_true", help="include closed issues")
    listing.add_argument("--limit", type=positive_integer, default=50)
    listing.add_argument("--json", action="store_true")
    listing.set_defaults(handler=_list)

    show = commands.add_parser("show", help="show a single issue")
    show.add_argument("id", type=_id)
    show.add_argument("--json", action="store_true")
    show.set_defaults(handler=_show)

    update = commands.add_parser("update", help="update triage or resolution fields")
    update.add_argument("id", type=_id)
    update.add_argument("--status", choices=TRIAGE_STATUSES)
    update.add_argument("--severity", choices=SEVERITIES)
    update.add_argument("--fixed-in")
    update.add_argument("--note")
    update.add_argument("--json", action="store_true")
    update.set_defaults(handler=_update)

    merge = commands.add_parser("merge", help="merge related issues into a chosen target")
    merge.add_argument("source_ids", metavar="source_id", type=_id, nargs="+")
    merge.add_argument("--into", type=_id, required=True, metavar="target_id")
    merge.add_argument("--note", help="record a note with the merge")
    merge.add_argument("--json", action="store_true")
    merge.set_defaults(handler=_merge)

    for command in (add, listing, show, update, merge):
        command.add_argument("--issues-db", default=argparse.SUPPRESS, help="override the user-level issue database")
