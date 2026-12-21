"""A JSON-ready view and a soft, offline replacement for one existing route-advisor factor."""

from chancery.agents.quota_signals import US, instant_us

from .calibration import ExclusivityPolicy, calibrate, validate_calibration_inputs
from .pools import Route, resolve


SCHEMA = "quota-signals/1"
PROOF_SCHEMA = "quota-signals/2"
POINTS = {"native_block": -40, "critical": -24, "task_may_exceed": -18, "ahead": -8, "on_pace": 0, "behind": 4}
ORIGINAL = {"ok": 4, "low_remaining": -16, "quota_group_unknown": 0}
ROUTE_LEVELS = ("declared", "catalog", "native_confirmed")


def _advice(windows, complete, blocked, calibration):
    if blocked:
        return "native_block"
    if any(w["pace_state"] == "critical" for w in windows):
        return "critical"
    if not complete or any(w["pace_state"] == "unknown" or w["rate_status"] in (
            "abrupt_drop", "clock_reversed", "conflict", "replenished") for w in windows):
        return "unknown"
    if (calibration["state"] == "manual_estimate"
            and calibration["exclusivity"]["level"] == "policy_verified"):
        for window in windows:
            if (window["slot"] == calibration["anchor_slot"]
                    and calibration["p90_pp_per_task"] > window["remaining_percent"]):
                return "task_may_exceed"
    return min((w["pace_state"] for w in windows), key=POINTS.get)


def project(route, traces, as_of, *, batch=None, anchor=None, exclusivity=None, policy=None, shared=None):
    validate_calibration_inputs(batch, anchor, exclusivity, policy, shared)
    now_us = instant_us(as_of)
    traces = tuple(traces)
    binding, state = resolve(route, (item.binding for item in traces), as_of)
    report = {
        "schema": SCHEMA, "provider": route.provider, "as_of": now_us // US, "mapping": state,
        "pool_id": None, "generation": None, "windows": [], "expected_slots": [], "advice": "unknown",
        "calibration": None, "requires_live_admission": True,
    }
    if not binding:
        return report
    matches = [item for item in traces if item.binding == binding]
    if len(matches) != 1:
        return report | {"mapping": "conflict"}
    trace = matches[0]
    seen = set()
    windows = []
    for series in trace.series:
        if not series.points:
            raise ValueError("empty_series")
        last = series.points[-1]
        if last.pool != binding.pool or last.slot not in binding.slots or last.slot in seen:
            raise ValueError("unbound_window")
        seen.add(last.slot)
        windows.append(series.project_us(now_us))
    calibration = calibrate(binding, as_of, batch, anchor, exclusivity=exclusivity, policy=policy, shared=shared)
    if "exclusivity" in calibration:
        report["schema"] = PROOF_SCHEMA
    veto = trace.blocked and trace.observed_us <= now_us < trace.deadline_us
    report.update(pool_id=binding.pool.alias, generation=binding.pool.generation,
                  windows=windows, expected_slots=list(binding.slots), calibration=calibration,
                  advice=_advice(windows, seen == set(binding.slots), veto, calibration))
    return report


def _route(row):
    route = row["route"]
    account = route["account_scope"]
    if (type(row["provider"]) is not str or type(route["provider"]) is not str
            or route["provider"] != row["provider"] or account["level"] != "native_confirmed"
            or account.get("conflict") is not False or account.get("disagreement") is not False
            or any(type(route[key]["level"]) is not str or route[key]["level"] not in ROUTE_LEVELS
                   for key in ("route", "model"))):
        return None
    return Route(row["provider"], route["route"]["value"], route["model"]["value"],
                 route["reasoning_effort"], account["value"], route["service_tier"])


def rerank(capture, traces, *, calibrations=None, policy=None):
    """Only rerank existing candidates. Never reclassify a denial or invent a missing route."""
    if policy is not None and type(policy) is not ExclusivityPolicy:
        raise ValueError("invalid_exclusivity_policy")
    if calibrations is not None and type(calibrations) is not dict:
        raise ValueError("invalid_calibration_inputs")
    if ("signals" in capture or capture.get("mode") != "offline_replay"
            or capture.get("requires_live_admission") is not True):
        raise ValueError("not_an_offline_replay")
    as_of = capture["as_of"]
    instant_us(as_of)  # Validate even an empty ranking.
    traces = tuple(traces)
    blocked = {row["provider"] for key in ("verify", "excluded") for row in capture[key]}
    ranked = []
    schema = SCHEMA
    for row in capture["ranked"]:
        provider = row["provider"]
        if provider in blocked or type(row["score"]) is not int:
            raise ValueError("inconsistent_candidates")
        blocked.add(provider)
        factor = row["factors"]["quota"]
        if ("replay_delta" in factor or any(type(item.get("points")) is not int for item in row["factors"].values())
                or row["score"] != sum(item["points"] for item in row["factors"].values())):
            raise ValueError("inconsistent_factors")
        delta = 0
        reason = "unchanged"
        try:
            route = _route(row)
        except (TypeError, KeyError, ValueError):
            route = None
        if route is not None:
            inputs = (calibrations or {}).get(route, {})
            if type(inputs) is not dict or inputs.keys() - {"batch", "anchor", "exclusivity", "shared"}:
                raise ValueError("invalid_calibration_inputs")
            view = project(route, traces, as_of, policy=policy, **inputs)
            if view["schema"] == PROOF_SCHEMA:
                schema = PROOF_SCHEMA
            original = ORIGINAL.get(factor.get("reason"))
            if original is not None and factor["points"] == original and view["advice"] in POINTS:
                reason = view["advice"]
                delta = POINTS[reason] - original
                # Lift a 15% warning only with positive evidence of sustainable pacing.
                if reason not in ("on_pace", "behind"):
                    delta = min(0, delta)
        ranked.append({**row, "score": row["score"] + delta, "factors": {
            **row["factors"], "quota": {**factor, "points": factor["points"] + delta,
                                       "replay_delta": delta, "replay_reason": reason},
        }})
    return {**capture, "ranked": sorted(ranked, key=lambda r: (-r["score"], r["provider"])), "signals": schema}
