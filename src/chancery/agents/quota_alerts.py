"""Lead quota projections and per-window transitions. No probes or state mutations."""

from datetime import datetime
import re

from chancery.common import fingerprint
from .quota import NATIVE_SOURCES, UNTRUSTED_RATE_STATUSES, agy_quota_group
from .quota_history import GROUPS
from .quota_signals import QUOTA_TTL_SECONDS
from .subscriptions import alert_bindings

_ACTION = {"pause": "save_checkpoint_and_pause", "warn": "prepare_checkpoint",
           "ok": "none", "unknown": "refresh_quota"}
_DURATION = {300: "5h", 10080: "7d"}


def _level(left, config):
    if left <= config.pause_remaining_percent:
        return "pause"
    return "warn" if left <= config.warn_remaining_percent else "ok"


def _window(provider, slot, minutes):
    return _DURATION.get(minutes) if provider == "codex" else slot


def _thresholds(config):
    return [config.pause_remaining_percent, config.warn_remaining_percent, sorted(config.windows)]


def _valid_transition(row, config=None):
    if (not isinstance(row, dict) or row.keys() - {"thresholds", "level", "reset", "event_id"}
            or not isinstance(row.get("thresholds"), list)
            or config is not None and row["thresholds"] != _thresholds(config)
            or row.get("level") not in ("ok", "warn", "pause")
            or row.get("reset") is not None and type(row["reset"]) is not int):
        return False
    if "event_id" not in row:
        return row["level"] == "ok"
    return isinstance(row["event_id"], str) and bool(re.fullmatch("[0-9a-f]{64}", row["event_id"]))


def _points(provider, sample, group, window):
    return [p for p in sample.points if p.pool == group and _window(provider, p.slot, p.minutes) == window
            and p.remaining is not None and p.boundary(now_us=sample.us) not in
            ("expired", "before_start", "clock_reversed")]


def watch_status(provider, config, head, transitions, bindings, blocked, *, now_us):
    """Separate missing native evidence from missing or obsolete transition state."""
    complete = True
    for group in GROUPS[provider]:
        if bindings[group][1]:
            continue
        for window in ("account",) if blocked else config.windows:
            row = transitions.get(f"{group}/{window}")
            if blocked:
                if not _valid_transition(row, config) or row["level"] != "pause":
                    return "rebuild"
                continue
            points = _points(provider, head, group, window)
            if len(points) != 1:
                complete = False
                continue
            point, = points
            # A reset since observation is due immediately. Invalid on arrival
            # takes the partial-response retry path above.
            if point.boundary(now_us=now_us) == "expired":
                return "rebuild"
            if (not _valid_transition(row, config) or row.get("reset") != point.reset
                    or row["level"] != _level(point.remaining, config)):
                return "rebuild"
    return "complete" if complete else "partial"


def account_block(report):
    if report.get("ordinary_usage_allowed") is False:
        return "ordinary_usage_blocked"
    if report.get("spend_control_reached") is True:
        return "spend_control_reached"
    return None


def advance(provider, config, pool, sample, previous, *, bindings=None, blocked=False):
    """Keep one transition per physical window, including across partial samples."""
    if not config.enabled:
        return {}
    result = {}
    for group in GROUPS[provider]:
        if bindings and bindings[group][1]:
            continue
        if blocked:
            key = f"{group}/account"
            row = previous.get(key)
            if not _valid_transition(row) or row["level"] != "pause":
                row = {"level": "pause", "thresholds": _thresholds(config), "reset": None}
                row["event_id"] = fingerprint([pool, sample.epoch, sample.generation, key, sample.us, row])
            # Native controls remain in force independently of window thresholds.
            result[key] = {**row, "thresholds": _thresholds(config)}
            continue
        # Obsolete keys cannot be replayed, but their active levels still
        # establish a recovery when policy changes without a meter change.
        active = {name: prior for name in ("5h", "7d", "account", "pending")
                  if _valid_transition(prior := previous.get(f"{group}/{name}")) and prior["level"] != "ok"}
        healthy = []
        for window in config.windows:
            key = f"{group}/{window}"
            prior = previous.get(key)
            old = prior if _valid_transition(prior, config) else {}
            points = _points(provider, sample, group, window)
            if len(points) != 1:
                if old or window in active:
                    result[key] = prior
                continue
            point, = points
            level = _level(point.remaining, config)
            if level == "ok":
                healthy.append(key)
            if old.get("level") == level and old.get("reset") == point.reset:
                result[key] = old
                continue
            row = {"level": level, "thresholds": _thresholds(config), "reset": point.reset}
            if old or level != "ok" or window in active:
                row["event_id"] = fingerprint([pool, sample.epoch, sample.generation, key, sample.us, row])
            result[key] = row
        if active:
            # The group is still awaiting recovery even when the formerly low
            # window is healthy now. Never publish this private baseline.
            if len(healthy) < len(config.windows):
                if not any(result.get(f"{group}/{w}", {}).get("level") in ("warn", "pause") for w in config.windows):
                    result[f"{group}/pending"] = next(iter(active.values()))
            elif not any("event_id" in result[k] for k in healthy):
                key = healthy[0]
                row = result[key].copy()
                row["event_id"] = fingerprint([pool, sample.epoch, sample.generation, key, sample.us, row])
                result[key] = row
    return result


def _unknown(provider, reason, **scope):
    return {"provider": provider, "level": "unknown", "action": _ACTION["unknown"],
            "reason": reason, "coverage": "unobserved", **scope}


def project(provider, group, report, config, now, *, transitions=None, events=None, **scope):
    """A low window is sufficient evidence of danger. Safety requires all windows."""
    scope.update(quota_group=group)
    if not config.enabled:
        return {**_unknown(provider, "disabled", **scope), "action": "none"}
    if provider not in NATIVE_SOURCES:
        return _unknown(provider, "native_quota_unavailable", **scope)
    if group not in GROUPS[provider]:
        return _unknown(provider, "unknown_scope", **scope)
    if (report.get("basis") != "native_live" or report.get("source") != NATIVE_SOURCES[provider]
            or report.get("freshness") != "fresh" or report.get("diagnostic") or not report.get("observed_at")
            or not 0 <= (now - datetime.fromisoformat(report["observed_at"])).total_seconds() <= QUOTA_TTL_SECONDS):
        return _unknown(provider, report.get("diagnostic") or "quota_unobserved", **scope)
    if reason := account_block(report):
        alert = {**scope, "provider": provider, "level": "pause", "action": _ACTION["pause"],
                 "window": "account", "left": None, "reason": reason,
                 "coverage": "cached", "observed_at": report["observed_at"]}
        saved = (transitions or {}).get(f"{group}/account")
        if _valid_transition(saved, config) and saved["level"] == "pause":
            alert["event_id"] = saved["event_id"]
            if events is not None:
                events.append({**alert, "coverage": "monitoring"})
        return alert
    rows = next((g["windows"] for g in report["groups"] if g["group"] == group), ())
    valid = []
    for name in config.windows:
        matching = [w for w in rows if _window(provider, w["slot"], w["duration_minutes"]) == name]
        if len(matching) != 1:
            continue
        row, = matching
        left = row.get("remaining_percent")
        reset = row.get("resets_at")
        if (type(left) not in (float, int) or not 0 <= left <= 100
                or row.get("rate_status") in (*UNTRUSTED_RATE_STATUSES, "expired", "stale")
                or reset is not None and reset <= now.timestamp()):
            continue
        level = _level(left, config)
        alert = {**scope, "provider": provider, "level": level, "action": _ACTION[level], "window": name,
                 "left": left, "coverage": "cached", "observed_at": report["observed_at"]}
        saved = (transitions or {}).get(f"{group}/{name}")
        if (_valid_transition(saved, config) and saved["level"] == level and saved.get("reset") == reset
                and "event_id" in saved):
            alert["event_id"] = saved["event_id"]
        valid.append(alert)
    if valid:
        worst = min(valid, key=lambda a: a["left"])
        if worst["level"] != "ok" or len(valid) == len(config.windows):
            if events is not None:
                # A sibling recovery cannot clear a still-low or incomplete pool.
                events.extend({**a, "coverage": "monitoring"} for a in valid
                              if "event_id" in a and (a["level"] != "ok" or worst["level"] == "ok"))
            return worst
    return _unknown(provider, "missing_window", **scope)


def pools(service, policy, db, providers, *, events=None, groups=None):
    results = []
    route = service.binding.route_id
    for provider in providers:
        if not service.allowed(policy, provider):
            continue
        if provider not in NATIVE_SOURCES:
            results.append(_unknown(provider, "native_quota_unavailable", route_id=route))
            continue
        report, head, transitions = service.alert_evidence(provider, policy, db)
        from .subscription_tags import active_tag_map

        bindings = alert_bindings(policy, provider, route, report.get("binding_plan"),
                                  active_tags=active_tag_map(db, (provider,), include_quarantined=True, route_id=route))
        for group, (scope, reason) in bindings.items():
            if groups is not None and groups.get(provider) != group:
                continue
            if reason:
                results.append(_unknown(provider, reason, route_id=route, quota_group=group))
                continue
            results.append(project(provider, group, report, policy.quota_alert, service.utc_clock(),
                                   transitions=transitions, events=events, route_id=route,
                                   account_scope=scope,
                                   binding_generation=head.generation if head else None,
                                   install_epoch=head.epoch if head else None))
    return results


def lead_group(service, provider, model=None, catalog_path=None):
    if provider == "codex":
        from chancery.hosts.codex_wire import host_context

        route = service.routes.get(provider)
        if not route or route.home != host_context(service.env)["home"]:
            return None
    if provider == "agy":
        return agy_quota_group(model, override_path=catalog_path)
    return "default"


def lead(service, policy, db, caller, *, model=None, catalog_path=None):
    provider = caller.family
    if (provider == "unknown" or caller.source in ("conflict", "uninitialized", "missing_handshake",
                                                   "unknown_handshake") or policy is None):
        return _unknown(provider, "unknown_scope")
    if provider not in NATIVE_SOURCES:
        return _unknown(provider, "native_quota_unavailable")
    group = lead_group(service, provider, model, catalog_path)
    if group in GROUPS[provider]:
        for alert in pools(service, policy, db, (provider,), groups={provider: group}):
            if alert["quota_group"] == group:
                return alert
    return _unknown(provider, "unknown_scope")
