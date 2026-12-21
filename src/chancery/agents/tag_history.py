"""Compact 6 KiB binary Base64 quota history partitioned by subscription_tag.

All records live inside mode-b/2's existing ns='inventory' probe/* metadata
namespace without modifying modeb_schema.py:
  - probe/tqhead-<provider>-t<tag_digest>            (<= 8 KiB)
  - probe/tqhist-<provider>-t<tag_digest>-<pg:012d>  (<= 6 KiB, 113 pages = 28 days)
"""

from __future__ import annotations

import base64
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from hashlib import sha256
import struct

from chancery.common import utc_microseconds
from chancery.state.modeb_schema import dump_json, load_json, read_meta, validate_meta

from .quota_history import GROUPS, SLOTS
from .quota_signals import BUCKET, PAGE_SECONDS, PP_SCALE, US


PAGE = PAGE_SECONDS  # 21,600 s = 6 hours
MAX_SAMPLES_PER_PAGE = PAGE // BUCKET  # 72 samples per 6h page
RETENTION_DAYS = 28
RETENTION_SECONDS = RETENTION_DAYS * 86400
MAX_PAGES = RETENTION_SECONDS // PAGE + 1  # 113 pages max per tag
PAGE_MAX_BYTES = 6144  # 6 KiB hard ceiling per page JSON record
HEAD_MAX_BYTES = 8192  # 8 KiB hard ceiling per head JSON record
MAX_TAGS_PER_PROVIDER = 16

_HEADER_STRUCT = struct.Struct("<QIIHBB")  # 20 bytes: us, epoch, gen, flags, break_code, win_count
_WINDOW_STRUCT = struct.Struct("<BII")     # 9 bytes: meta, remaining_micro_pp, resets_at_sec
SAMPLE_BYTES = _HEADER_STRUCT.size + 4 * _WINDOW_STRUCT.size  # 20 + 36 = 56 bytes exact
_MISSING_PP = 0xFFFFFFFF

_RESET_STATES = ("unknown", "scheduled", "not_started", "rolling")
_RESET_TO_IDX = {name: i for i, name in enumerate(_RESET_STATES)}

_BREAK_REASONS = (
    None,
    "window_changed",
    "replenished",
    "abrupt_drop",
    "gap",
    "conflict",
    "clock_reversed",
    "missing_window",
    "binding_changed",
    "tag_switched",
)
_BREAK_TO_CODE = {reason: i for i, reason in enumerate(_BREAK_REASONS)}

_FLAG_ORDINARY_BLOCKED = 1 << 8
_FLAG_SPEND_CONTROL = 1 << 9


def tag_digest(tag: str) -> str:
    """Deterministic URL/segment-safe 25-char tag prefix ('t' + 24 hex) avoiding 64-hex route keys."""
    return "t" + sha256(tag.encode("utf-8")).hexdigest()[:24]


def qhead_key(provider: str, tag: str) -> str:
    return f"probe/tqhead-{provider}-{tag_digest(tag)}"


def qhist_prefix(provider: str, tag: str) -> str:
    return f"probe/tqhist-{provider}-{tag_digest(tag)}-"


def qhist_key(provider: str, tag: str, page_start: int) -> str:
    return f"{qhist_prefix(provider, tag)}{page_start:012d}"


@dataclass(frozen=True, slots=True)
class TagWindowPoint:
    group: str
    slot: str
    remaining_percent: float
    resets_at: int | None
    reset_state: str


@dataclass(frozen=True, slots=True)
class TagSample:
    us: int
    epoch: int
    generation: int
    complete_groups: tuple[str, ...]
    windows: tuple[TagWindowPoint, ...]
    break_reason: str | None = None
    ordinary_blocked: bool = False
    spend_control_reached: bool = False

    @property
    def bucket(self) -> int:
        return self.us // US // BUCKET

    @property
    def page_start(self) -> int:
        return self.us // US // PAGE * PAGE


@dataclass(frozen=True)
class TagHistory:
    provider: str
    tag: str
    latest: TagSample | None = None
    samples: tuple[TagSample, ...] = ()
    account_fingerprint: str | None = None
    observed_plan: str | None = None
    generation: int = 0
    page_count: int = 0
    diagnostic: str | None = None


def encode_sample(provider: str, sample: TagSample) -> bytes:
    groups = GROUPS[provider]
    slots = SLOTS[provider]
    group_to_idx = {g: i for i, g in enumerate(groups)}
    slot_to_idx = {s: i for i, s in enumerate(slots)}

    flags = 0
    for g in sample.complete_groups:
        if g in group_to_idx:
            flags |= 1 << group_to_idx[g]
    if sample.ordinary_blocked:
        flags |= _FLAG_ORDINARY_BLOCKED
    if sample.spend_control_reached:
        flags |= _FLAG_SPEND_CONTROL

    windows = sample.windows[:4]
    for i in range(len(windows)):
        flags |= 1 << (4 + i)

    break_code = _BREAK_TO_CODE.get(sample.break_reason, 0)
    parts = [
        _HEADER_STRUCT.pack(
            max(0, min(sample.us, (1 << 64) - 1)),
            max(0, min(sample.epoch, 0xFFFFFFFF)),
            max(0, min(sample.generation, 0xFFFFFFFF)),
            flags,
            break_code,
            len(windows),
        )
    ]
    for i in range(4):
        if i < len(windows):
            w = windows[i]
            g_idx = group_to_idx[w.group]
            s_idx = slot_to_idx[w.slot]
            r_idx = _RESET_TO_IDX.get(w.reset_state, 0)
            meta = ((g_idx & 0x3) << 6) | ((s_idx & 0x7) << 3) | (r_idx & 0x7)
            pp = max(0, min(round(w.remaining_percent * PP_SCALE), 100 * PP_SCALE))
            reset = max(0, min(w.resets_at or 0, 0xFFFFFFFF))
            parts.append(_WINDOW_STRUCT.pack(meta, pp, reset))
        else:
            parts.append(_WINDOW_STRUCT.pack(0, _MISSING_PP, 0))
    raw = b"".join(parts)
    if len(raw) != SAMPLE_BYTES:
        raise ValueError(f"Expected {SAMPLE_BYTES}-byte sample, got {len(raw)}")
    return raw


def decode_sample(provider: str, buf: bytes | memoryview) -> TagSample:
    if len(buf) != SAMPLE_BYTES:
        raise ValueError("Invalid sample byte length")
    groups = GROUPS[provider]
    slots = SLOTS[provider]
    us, epoch, generation, flags, break_code, win_count = _HEADER_STRUCT.unpack_from(buf, 0)
    if win_count > 4 or break_code >= len(_BREAK_REASONS):
        raise ValueError("Invalid sample header")
    complete = tuple(g for i, g in enumerate(groups) if flags & (1 << i))
    windows = []
    offset = _HEADER_STRUCT.size
    for i in range(win_count):
        meta, pp, reset = _WINDOW_STRUCT.unpack_from(buf, offset + i * _WINDOW_STRUCT.size)
        if pp == _MISSING_PP or pp > 100 * PP_SCALE:
            continue
        g_idx = (meta >> 6) & 0x3
        s_idx = (meta >> 3) & 0x7
        r_idx = meta & 0x7
        if g_idx >= len(groups) or s_idx >= len(slots) or r_idx >= len(_RESET_STATES):
            raise ValueError("Invalid sample window metadata")
        windows.append(TagWindowPoint(
            group=groups[g_idx],
            slot=slots[s_idx],
            remaining_percent=pp / PP_SCALE,
            resets_at=reset if reset > 0 else None,
            reset_state=_RESET_STATES[r_idx],
        ))
    return TagSample(
        us=us,
        epoch=epoch,
        generation=generation,
        complete_groups=complete,
        windows=tuple(windows),
        break_reason=_BREAK_REASONS[break_code],
        ordinary_blocked=bool(flags & _FLAG_ORDINARY_BLOCKED),
        spend_control_reached=bool(flags & _FLAG_SPEND_CONTROL),
    )


def encode_page(provider: str, tag: str, page_start: int, samples: tuple[TagSample, ...] | list[TagSample]) -> dict:
    if not samples or len(samples) > MAX_SAMPLES_PER_PAGE or page_start % PAGE != 0:
        raise ValueError("Invalid page sample count or alignment")
    ordered = sorted(samples, key=lambda s: s.us)
    payload = b"".join(encode_sample(provider, s) for s in ordered)
    encoded = base64.b64encode(payload).decode("ascii")
    record = {
        "v": 1,
        "observed_us": ordered[-1].us,
        "settings": {
            "format": "qhist-bin/1",
            "tag": tag,
            "page_start": page_start,
            "count": len(ordered),
            "data": encoded,
        },
    }
    serialized = dump_json(record, limit=PAGE_MAX_BYTES)
    if len(serialized.encode("utf-8")) > PAGE_MAX_BYTES:
        raise ValueError("Compact history page exceeded 6 KiB budget")
    return record


def decode_page(provider: str, page_start: int, record: dict) -> tuple[TagSample, ...]:
    if type(record) is not dict or record.get("v") != 1:
        raise ValueError("Invalid page envelope")
    data = record.get("settings")
    if (type(data) is not dict or data.get("format") != "qhist-bin/1"
            or data.get("page_start") != page_start or page_start % PAGE != 0):
        raise ValueError("Invalid page header")
    count = data.get("count")
    b64 = data.get("data")
    if type(count) is not int or not (1 <= count <= MAX_SAMPLES_PER_PAGE) or not isinstance(b64, str):
        raise ValueError("Invalid page payload metadata")
    raw = base64.b64decode(b64.encode("ascii"), validate=True)
    if len(raw) != count * SAMPLE_BYTES:
        raise ValueError("Corrupted binary page length")
    mv = memoryview(raw)
    samples = tuple(decode_sample(provider, mv[i * SAMPLE_BYTES:(i + 1) * SAMPLE_BYTES]) for i in range(count))
    if record.get("observed_us") != samples[-1].us:
        raise ValueError("Mismatched page observed_us")
    return samples


def _sample_from_snapshot(provider: str, snapshot, *, epoch: int, generation: int,
                          break_reason: str | None = None) -> TagSample:
    us = utc_microseconds(datetime.fromisoformat(snapshot.observed_at))
    complete = tuple(g.group for g in snapshot.groups if g.complete and g.group in GROUPS[provider])
    windows = []
    for g in snapshot.groups:
        if g.group not in GROUPS[provider]:
            continue
        for w in g.windows:
            if w.slot not in SLOTS[provider] or w.remaining_percent is None:
                continue
            windows.append(TagWindowPoint(
                group=g.group,
                slot=w.slot,
                remaining_percent=float(w.remaining_percent),
                resets_at=w.resets_at,
                reset_state=w.reset_state,
            ))
    return TagSample(
        us=us,
        epoch=epoch,
        generation=generation,
        complete_groups=complete,
        windows=tuple(windows[:4]),
        break_reason=break_reason,
        ordinary_blocked=snapshot.ordinary_usage_allowed is False,
        spend_control_reached=snapshot.spend_control_reached is True,
    )


def _encode_head(provider: str, tag: str, sample: TagSample, *, account_fp: str | None,
                 observed_plan: str | None, window_coverage: list[str] | None = None) -> dict:
    coverage = window_coverage if window_coverage is not None else sorted(
        {f"{w.group}/{w.slot}" for w in sample.windows}
    )
    record = {
        "v": 1,
        "observed_us": sample.us,
        "settings": {
            "format": "qhead-tag/1",
            "provider": provider,
            "tag": tag,
            "install_epoch": sample.epoch,
            "generation": sample.generation,
            "account_fingerprint": account_fp,
            "observed_plan": observed_plan,
            "window_coverage": coverage,
            "latest_b64": base64.b64encode(encode_sample(provider, sample)).decode("ascii"),
        },
    }
    serialized = dump_json(record, limit=HEAD_MAX_BYTES)
    if len(serialized.encode("utf-8")) > HEAD_MAX_BYTES:
        raise ValueError("Tag head record exceeded 8 KiB budget")
    return record


def _decode_head(provider: str, record: dict) -> tuple[TagSample, dict]:
    if type(record) is not dict or record.get("v") != 1:
        raise ValueError("Invalid tag head envelope")
    data = record.get("settings")
    if type(data) is not dict or data.get("format") != "qhead-tag/1" or data.get("provider") != provider:
        raise ValueError("Invalid tag head settings")
    raw = base64.b64decode(data["latest_b64"].encode("ascii"), validate=True)
    return decode_sample(provider, raw), data


def _merge_bucket_samples(existing: tuple[TagSample, ...], incoming: list[TagSample]) -> tuple[TagSample, ...]:
    """Keep at most one sample per 5-minute UTC bucket (preferring latest us while preserving break markers)."""
    by_bucket: dict[int, TagSample] = {s.bucket: s for s in existing}
    for item in incoming:
        prior = by_bucket.get(item.bucket)
        if prior is None or item.us >= prior.us:
            if prior is not None and item.break_reason is None and prior.break_reason is not None:
                item = replace(item, break_reason=prior.break_reason)
            by_bucket[item.bucket] = item
    return tuple(sorted(by_bucket.values(), key=lambda s: s.us))


def _rotate_tag_pages(tx, provider: str, tag: str, observed_us: int) -> None:
    prefix = qhist_prefix(provider, tag)
    cutoff = max(0, (observed_us - RETENTION_SECONDS * US) // (PAGE * US) * PAGE)
    old_keys = tx._db.execute(
        "SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ? AND k < ?",
        (prefix + "*", f"{prefix}{cutoff:012d}"),
    ).fetchall()
    for (old_key,) in old_keys:
        tx.delete_meta("inventory", old_key)
    # Enforce global cap on tag heads per provider; always evict untagged quarantine buckets
    # before touching declared/named subscription tags.
    raw_heads = tx._db.execute(
        "SELECT k, json_extract(value,'$.settings.tag'), json_extract(value,'$.observed_us') "
        "FROM state_meta WHERE ns='inventory' AND k GLOB ?",
        (f"probe/tqhead-{provider}-*",),
    ).fetchall()
    ordered_heads = sorted(
        raw_heads,
        key=lambda r: (
            1 if isinstance(r[1], str) and r[1].startswith("untagged:") else 0,
            -(r[2] if isinstance(r[2], int) else 0),
            r[0],
        ),
    )
    for head_k, _, _ in ordered_heads[MAX_TAGS_PER_PROVIDER:]:
        stale_prefix = head_k.replace("probe/tqhead-", "probe/tqhist-") + "-"
        tx.delete_meta("inventory", head_k)
        for (page_k,) in tx._db.execute(
            "SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ?",
            (stale_prefix + "*",),
        ).fetchall():
            tx.delete_meta("inventory", page_k)


def _safe_read_meta(db, key: str) -> dict | None:
    try:
        return read_meta(db, "inventory", key)
    except (ValueError, KeyError, TypeError):
        return None


def append_tag_observation(
    tx,
    provider: str,
    tag: str,
    snapshot,
    *,
    account_fp: str | None = None,
    observed_plan: str | None = None,
    epoch: int = 1,
    generation: int = 1,
    break_reason: str | None = None,
) -> TagSample | None:
    """Append one observation into the isolated 6 KiB binary timeline for (provider, tag)."""
    if provider not in GROUPS or not snapshot.observed_at:
        return None
    sample = _sample_from_snapshot(provider, snapshot, epoch=epoch, generation=generation, break_reason=break_reason)
    if not sample.windows and not sample.ordinary_blocked and not sample.spend_control_reached:
        return None

    head_k = qhead_key(provider, tag)
    prior_head = _safe_read_meta(tx._db, head_k)
    if prior_head is not None:
        try:
            prev_sample, _ = _decode_head(provider, prior_head)
            if sample.us < prev_sample.us:
                return prev_sample
        except (ValueError, KeyError, TypeError):
            pass

    page_start = sample.page_start
    page_k = qhist_key(provider, tag, page_start)
    existing: tuple[TagSample, ...] = ()
    prior_page = _safe_read_meta(tx._db, page_k)
    if prior_page is not None:
        try:
            existing = decode_page(provider, page_start, prior_page)
        except (ValueError, KeyError, TypeError):
            existing = ()
    merged = _merge_bucket_samples(existing, [sample])
    tx.put_meta("inventory", page_k, encode_page(provider, tag, page_start, merged))
    tx.put_meta(
        "inventory",
        head_k,
        _encode_head(provider, tag, sample, account_fp=account_fp, observed_plan=observed_plan),
    )
    _rotate_tag_pages(tx, provider, tag, sample.us)
    return sample


@dataclass(frozen=True)
class TagHistorySummary:
    observed_plan: str | None = None
    sample_count: int = 0
    page_count: int = 0
    latest_observed_us: int | None = None


def summarize_tag_history(db, provider: str, tag: str) -> TagHistorySummary:
    """O(1)-decode read-only summary for cold CLI/MCP projections (never decodes binary pages)."""
    if db is None or provider not in GROUPS:
        return TagHistorySummary()
    head_rec = _safe_read_meta(db, qhead_key(provider, tag))
    if head_rec is None:
        return TagHistorySummary()
    try:
        latest, head_data = _decode_head(provider, head_rec)
    except (ValueError, KeyError, TypeError):
        return TagHistorySummary()
    prefix = qhist_prefix(provider, tag)
    row = db.execute(
        "SELECT count(*), COALESCE(SUM(CASE WHEN json_valid(value) "
        "THEN CAST(json_extract(value, '$.settings.count') AS INTEGER) ELSE 0 END), 0) "
        "FROM state_meta WHERE ns='inventory' AND k GLOB ?",
        (prefix + "*",),
    ).fetchone()
    page_count = int(row[0]) if row and row[0] is not None else 0
    sample_count = int(row[1]) if row and row[1] is not None else 0
    return TagHistorySummary(
        observed_plan=head_data.get("observed_plan"),
        sample_count=sample_count,
        page_count=page_count,
        latest_observed_us=latest.us,
    )


def read_tag_history(db, provider: str, tag: str, *, now_us: int | None = None, days: int = RETENTION_DAYS) -> TagHistory:
    """Read-only decode of all retained binary pages for one (provider, tag)."""
    if provider not in GROUPS:
        return TagHistory(provider=provider, tag=tag, diagnostic="unsupported_provider")
    head_k = qhead_key(provider, tag)
    prefix = qhist_prefix(provider, tag)
    head_rec = _safe_read_meta(db, head_k)
    if head_rec is None:
        return TagHistory(provider=provider, tag=tag)
    try:
        latest, head_data = _decode_head(provider, head_rec)
    except (ValueError, KeyError, TypeError):
        return TagHistory(provider=provider, tag=tag, diagnostic="malformed_head")

    through = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    since = through - max(1, min(days, RETENTION_DAYS)) * 86400 * US
    rows = db.execute(
        "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB ? ORDER BY k DESC LIMIT ?",
        (prefix + "*", MAX_PAGES),
    ).fetchall()
    samples: list[TagSample] = []
    page_count = 0
    for key, raw_val in reversed(rows):
        try:
            start = int(key[len(prefix):])
            rec = validate_meta("inventory", key, load_json(raw_val))
            page_samples = decode_page(provider, start, rec)
        except (ValueError, KeyError, TypeError):
            continue
        page_count += 1
        for item in page_samples:
            if since <= item.us <= through:
                samples.append(item)
    return TagHistory(
        provider=provider,
        tag=tag,
        latest=latest,
        samples=tuple(samples),
        account_fingerprint=head_data.get("account_fingerprint"),
        observed_plan=head_data.get("observed_plan"),
        generation=int(head_data.get("generation", 0)),
        page_count=page_count,
    )


def merge_tag_history(tx, provider: str, src_tag: str, dst_tag: str, *,
                      account_fp: str | None = None, observed_plan: str | None = None) -> int:
    """Losslessly merge all compact binary pages from src_tag (untagged quarantine) into dst_tag."""
    if src_tag == dst_tag or provider not in GROUPS:
        return 0
    src_prefix = qhist_prefix(provider, src_tag)
    src_head_k = qhead_key(provider, src_tag)
    src_rows = tx._db.execute(
        "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB ? ORDER BY k ASC",
        (src_prefix + "*",),
    ).fetchall()

    src_samples: list[TagSample] = []
    for k, raw_val in src_rows:
        try:
            start = int(k[len(src_prefix):])
            rec = validate_meta("inventory", k, load_json(raw_val))
            src_samples.extend(decode_page(provider, start, rec))
        except (ValueError, KeyError, TypeError):
            continue

    # Group incoming samples by 6h page and merge cleanly with existing dst pages.
    by_page: dict[int, list[TagSample]] = {}
    for s in src_samples:
        by_page.setdefault(s.page_start, []).append(s)

    for page_start, batch in sorted(by_page.items()):
        dst_k = qhist_key(provider, dst_tag, page_start)
        existing: tuple[TagSample, ...] = ()
        prior = _safe_read_meta(tx._db, dst_k)
        if prior is not None:
            try:
                existing = decode_page(provider, page_start, prior)
            except (ValueError, KeyError, TypeError):
                existing = ()
        merged = _merge_bucket_samples(existing, batch)
        tx.put_meta("inventory", dst_k, encode_page(provider, dst_tag, page_start, merged))

    # Update dst_tag head if src had a fresher sample (or dst had no head yet).
    src_head_rec = _safe_read_meta(tx._db, src_head_k)
    dst_head_k = qhead_key(provider, dst_tag)
    dst_head_rec = _safe_read_meta(tx._db, dst_head_k)
    src_latest = None
    src_head_data: dict = {}
    if src_head_rec is not None:
        try:
            src_latest, src_head_data = _decode_head(provider, src_head_rec)
        except (ValueError, KeyError, TypeError):
            src_latest = None
    dst_latest = None
    dst_head_data: dict = {}
    if dst_head_rec is not None:
        try:
            dst_latest, dst_head_data = _decode_head(provider, dst_head_rec)
        except (ValueError, KeyError, TypeError):
            dst_latest = None

    newest = src_latest
    if dst_latest is not None and (newest is None or dst_latest.us >= newest.us):
        newest = dst_latest
    if newest is not None:
        eff_fp = account_fp or dst_head_data.get("account_fingerprint") or src_head_data.get("account_fingerprint")
        eff_plan = observed_plan or dst_head_data.get("observed_plan") or src_head_data.get("observed_plan")
        tx.put_meta("inventory", dst_head_k, _encode_head(provider, dst_tag, newest, account_fp=eff_fp, observed_plan=eff_plan))
        _rotate_tag_pages(tx, provider, dst_tag, newest.us)

    # Clean up temporary quarantine history keys.
    if src_head_rec is not None or tx._db.execute(
        "SELECT 1 FROM state_meta WHERE ns='inventory' AND k=?", (src_head_k,)
    ).fetchone():
        tx.delete_meta("inventory", src_head_k)
    for k, _ in src_rows:
        tx.delete_meta("inventory", k)
    return len(src_samples)
