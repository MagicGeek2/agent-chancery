"""Clean non-reset quota interval extraction from tag-partitioned 6 KiB binary history.

Implements Wave 3G interval segmentation (v5 Section 3.1.2):
  - Strictly scoped to a single (provider, subscription_tag, group, slot) timeline.
  - Never bridges across install_epoch changes, resets, replenishments, rolling recoveries,
    account vetoes, clock reversals, missing windows, or tag-switch boundaries.
  - Infers per-series quantization step (q_j) and computes conservative unknown-rounding
    multi-segment error bands (2 * q_j per segment).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from chancery.agents.quota_signals import US
from chancery.agents.tag_history import TagHistory, TagSample, TagWindowPoint


_RESET_SHIFT_TOLERANCE_SECONDS = 120
_BREAK_REASONS = frozenset({
    "window_changed",
    "replenished",
    "abrupt_drop",
    "gap",
    "conflict",
    "clock_reversed",
    "missing_window",
    "binding_changed",
    "tag_switched",
})


@dataclass(frozen=True, slots=True)
class QuotaSegment:
    provider: str
    subscription_tag: str
    group: str
    slot: str
    epoch: int
    start_us: int
    end_us: int
    start_remaining: Decimal
    end_remaining: Decimal
    delta_pp: Decimal
    sample_count: int
    quantization_step_pp: Decimal
    error_band_pp: Decimal
    resets_at: int | None
    reset_state: str
    break_reason_at_end: str | None = None

    @property
    def duration_seconds(self) -> float:
        return max(0.0, (self.end_us - self.start_us) / US)


def infer_quantization_step(provider: str, values: list[Decimal]) -> Decimal:
    """Infer upstream percentage quantization step q from observed decimals before provider defaults."""
    if not values:
        if provider == "codex":
            return Decimal("1")
        if provider == "kimi":
            return Decimal("0.01")
        if provider == "agy":
            return Decimal("0.0001")
        return Decimal("1")

    if all(v == v.to_integral_value() for v in values):
        distinct = {v for v in values}
        if provider == "agy" and len(distinct) >= 2 and all(v % Decimal("20") == 0 for v in distinct):
            return Decimal("20")
        return Decimal("1")
    if all((v * Decimal("100")) == (v * Decimal("100")).to_integral_value() for v in values):
        return Decimal("0.01")
    return Decimal("0.0001")


def _dec_percent(value: float) -> Decimal:
    return Decimal(f"{value:.6f}").normalize()


def _find_window(sample: TagSample, group: str, slot: str) -> TagWindowPoint | None:
    for w in sample.windows:
        if w.group == group and w.slot == slot:
            return w
    return None


def _collect_samples(
    history: TagHistory,
    *,
    since_us: int | None = None,
    until_us: int | None = None,
) -> list[TagSample]:
    by_us: dict[int, TagSample] = {}
    for s in history.samples:
        if since_us is not None and s.us < since_us:
            continue
        if until_us is not None and s.us > until_us:
            continue
        by_us[s.us] = s
    if history.latest is not None:
        lat = history.latest
        if (since_us is None or lat.us >= since_us) and (until_us is None or lat.us <= until_us):
            by_us.setdefault(lat.us, lat)
    return [by_us[k] for k in sorted(by_us)]


def infer_slot_duration_minutes(
    provider: str,
    slot: str,
    samples: list[TagSample],
    group: str,
) -> int | None:
    """Infer window duration (minutes) strictly; never classify monthly or 5h slots as 7d."""
    if slot == "5h":
        return 300
    if slot == "7d":
        return 10080
    # Only Codex primary/secondary carry unlabelled 5h-vs-7d semantics; monthly/other slots stay None.
    if provider != "codex" or slot not in ("primary", "secondary"):
        return None

    lead_seconds: list[int] = []
    resets: list[int] = []
    intra_reset_spans: dict[int, list[int]] = {}
    for s in samples:
        w = _find_window(s, group, slot)
        if w is None or w.resets_at is None:
            continue
        sec = s.us // US
        lead = w.resets_at - sec
        if lead <= 0:
            continue
        lead_seconds.append(lead)
        # Group samples sharing the same reset anchor (within tolerance) to measure intra-window span.
        anchor = next((a for a in intra_reset_spans if abs(w.resets_at - a) <= _RESET_SHIFT_TOLERANCE_SECONDS), None)
        if anchor is None:
            intra_reset_spans[w.resets_at] = [sec]
        else:
            intra_reset_spans[anchor].append(sec)
        if not resets or abs(w.resets_at - resets[-1]) > _RESET_SHIFT_TOLERANCE_SECONDS:
            resets.append(w.resets_at)

    # A lead strictly between 6h and 8d, or an intra-reset span > 6h (<= 8d), proves a 7d weekly window.
    if any(6 * 3600 < lead <= 8 * 86400 for lead in lead_seconds):
        return 10080
    if any(6 * 3600 < (max(ts) - min(ts)) <= 8 * 86400 for ts in intra_reset_spans.values() if len(ts) >= 2):
        return 10080

    # If all leads are <= 5.5h, check for 5h reset steps; NEVER infer 7d from weekly session spacing alone!
    if lead_seconds and max(lead_seconds) <= int(5.5 * 3600):
        jumps = [b - a for a, b in zip(resets, resets[1:]) if b > a]
        if jumps:
            jumps.sort()
            med = jumps[len(jumps) // 2]
            if 4 * 3600 <= med <= 6 * 3600:
                return 300
        if slot == "secondary":
            return 300
    return None


def _is_reset_or_replenished(
    seg_start_w: TagWindowPoint,
    prev_sample: TagSample,
    prev_w: TagWindowPoint,
    curr_sample: TagSample,
    curr_w: TagWindowPoint,
    *,
    duration_minutes: int | None = None,
) -> str | None:
    if curr_sample.us <= prev_sample.us:
        return "clock_reversed"
    if curr_sample.epoch != prev_sample.epoch:
        return "binding_changed"
    if curr_sample.ordinary_blocked or curr_sample.spend_control_reached:
        return "native_block"
    if curr_sample.break_reason in _BREAK_REASONS:
        return curr_sample.break_reason
    # Passed previous scheduled reset boundary.
    if prev_w.resets_at is not None and prev_w.resets_at * US <= curr_sample.us:
        return "window_reset_passed"
    # Scheduled window dropped its reset anchor (e.g. reset back to not_started/unknown).
    if prev_w.resets_at is not None and curr_w.resets_at is None:
        return "window_changed"
    # Unanchored -> scheduled transition: only valid from explicit not_started within a known window span.
    if prev_w.resets_at is None and curr_w.resets_at is not None:
        if (prev_w.reset_state != "not_started"
                or duration_minutes is None
                or curr_sample.us - prev_sample.us >= duration_minutes * 60 * US
                or curr_w.resets_at * US <= curr_sample.us):
            return "window_changed"
    # Unanchored -> unanchored: require known non-unknown reset state and elapsed < window duration.
    if prev_w.resets_at is None and curr_w.resets_at is None:
        if (prev_w.reset_state == "unknown" or curr_w.reset_state == "unknown"
                or duration_minutes is None):
            return "window_changed"
        if curr_sample.us - prev_sample.us >= duration_minutes * 60 * US:
            return "window_reset_passed"
    # Rolling windows whose reset timer slid forward (step or cumulative from segment start) mask replenishment.
    if curr_w.reset_state == "rolling" and curr_w.resets_at is not None:
        if (prev_w.reset_state == "rolling" and prev_w.resets_at is not None
                and curr_w.resets_at - prev_w.resets_at > _RESET_SHIFT_TOLERANCE_SECONDS):
            return "rolling_replenished"
        if (seg_start_w.reset_state == "rolling" and seg_start_w.resets_at is not None
                and curr_w.resets_at - seg_start_w.resets_at > _RESET_SHIFT_TOLERANCE_SECONDS):
            return "rolling_replenished"
    # Scheduled reset timestamp shifted materially (step or cumulative from segment start) -> new window boundary.
    if prev_w.resets_at is not None and curr_w.resets_at is not None:
        if abs(curr_w.resets_at - prev_w.resets_at) > _RESET_SHIFT_TOLERANCE_SECONDS:
            return "window_changed"
    if seg_start_w.resets_at is not None and curr_w.resets_at is not None:
        if abs(curr_w.resets_at - seg_start_w.resets_at) > _RESET_SHIFT_TOLERANCE_SECONDS:
            return "window_changed"
    # Remaining percentage rose -> replenishment or rolling recovery.
    if curr_w.remaining_percent > prev_w.remaining_percent + 1e-6:
        return "replenished"
    return None


def extract_clean_segments(
    history: TagHistory,
    *,
    group: str,
    slot: str,
    since_us: int | None = None,
    until_us: int | None = None,
    duration_minutes: int | None = None,
) -> list[QuotaSegment]:
    """Extract all clean, monotonic, non-reset consumption segments for (group, slot) from one TagHistory."""
    samples = _collect_samples(history, since_us=since_us, until_us=until_us)
    if len(samples) < 2:
        return []

    dur_mins = (
        duration_minutes if duration_minutes is not None
        else infer_slot_duration_minutes(history.provider, slot, samples, group)
    )
    observed_by_epoch: dict[int, list[Decimal]] = {}
    for s in samples:
        if s.ordinary_blocked or s.spend_control_reached or s.break_reason in ("conflict", "clock_reversed"):
            continue
        w = _find_window(s, group, slot)
        if w is not None:
            observed_by_epoch.setdefault(s.epoch, []).append(_dec_percent(w.remaining_percent))
    q_by_epoch = {ep: infer_quantization_step(history.provider, vals) for ep, vals in observed_by_epoch.items()}

    segments: list[QuotaSegment] = []
    seg_start_sample: TagSample | None = None
    seg_start_w: TagWindowPoint | None = None
    seg_last_sample: TagSample | None = None
    seg_last_w: TagWindowPoint | None = None
    seg_count = 0

    def flush(break_reason: str | None = None) -> None:
        nonlocal seg_start_sample, seg_start_w, seg_last_sample, seg_last_w, seg_count
        if (seg_start_sample is not None and seg_last_sample is not None
                and seg_start_w is not None and seg_last_w is not None
                and seg_count >= 2 and seg_last_sample.us > seg_start_sample.us):
            start_rem = _dec_percent(seg_start_w.remaining_percent)
            end_rem = _dec_percent(seg_last_w.remaining_percent)
            delta = start_rem - end_rem
            if delta >= 0:
                q_step = q_by_epoch.get(seg_start_sample.epoch, infer_quantization_step(history.provider, []))
                err_band = Decimal("2") * q_step
                segments.append(QuotaSegment(
                    provider=history.provider,
                    subscription_tag=history.tag,
                    group=group,
                    slot=slot,
                    epoch=seg_start_sample.epoch,
                    start_us=seg_start_sample.us,
                    end_us=seg_last_sample.us,
                    start_remaining=start_rem,
                    end_remaining=end_rem,
                    delta_pp=delta,
                    sample_count=seg_count,
                    quantization_step_pp=q_step,
                    error_band_pp=err_band,
                    resets_at=seg_last_w.resets_at,
                    reset_state=seg_last_w.reset_state,
                    break_reason_at_end=break_reason,
                ))
        seg_start_sample = seg_last_sample = None
        seg_start_w = seg_last_w = None
        seg_count = 0

    for sample in samples:
        w = _find_window(sample, group, slot)
        # Never allow blocked, missing-window, conflict, or clock_reversed samples to start or extend a segment.
        if (w is None or sample.ordinary_blocked or sample.spend_control_reached
                or sample.break_reason in ("conflict", "clock_reversed")):
            reason = (
                "missing_window" if w is None
                else ("native_block" if (sample.ordinary_blocked or sample.spend_control_reached)
                      else sample.break_reason)
            )
            flush(reason)
            continue
        if seg_last_sample is None or seg_last_w is None or seg_start_w is None:
            seg_start_sample = seg_last_sample = sample
            seg_start_w = seg_last_w = w
            seg_count = 1
            continue

        reason = _is_reset_or_replenished(
            seg_start_w, seg_last_sample, seg_last_w, sample, w, duration_minutes=dur_mins,
        )
        if reason is not None:
            flush(reason)
            # Start a fresh clean segment at the new post-break sample (conflict/clock_reversed already excluded).
            seg_start_sample = seg_last_sample = sample
            seg_start_w = seg_last_w = w
            seg_count = 1
            continue

        seg_last_sample = sample
        seg_last_w = w
        seg_count += 1

    flush(None)
    return segments
