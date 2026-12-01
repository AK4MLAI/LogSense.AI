import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path

from .projection import format_utc
from .store import ResultStore, StorageError

_LOG = logging.getLogger(__name__)
FRESHNESS = 15_000_000
_COUNTS = ("received", "completed", "projected", "checkpointed", "invalid", "quarantined", "optional_invalid",
           "failures", "delivery_failures", "storage_failures", "consume_failures", "checkpoint_failures")
_STAGE_METRICS = (
    "received", "published", "failed", "invalid", "quarantined", "delivery_failed", "checkpoint_failed",
    "active_scopes", "active_groups", "retained_events", "retained_facts", "evicted_scopes", "evicted_groups",
    "scopes_evicted", "groups_evicted", "max_active_scopes", "max_active_groups",
)


@dataclass(frozen=True)
class Sample:
    time: int
    generation: str
    counts: dict[str, int]
    confirmed: dict[int, int]
    watermark: dict[int, int]
    last_success: int | None


def _metric(component: str, name: str, unit: str, at: int | None, availability: str,
            value: object = None, interval: float | None = None) -> dict[str, object]:
    result: dict[str, object] = {"component": component, "name": name, "unit": unit, "availability": availability}
    if at is not None:
        result["observed_at"] = format_utc(at)
    if availability == "current" and value is not None:
        result["value"] = value
    if interval is not None:
        result["interval_seconds"] = interval
    return result


def pipeline_status(current: Sample | None, previous: Sample | None, now: int, revision: str | None,
                    *, failure: tuple[str, str] | None = None, phase: str = "running",
                    coverage: list[dict[str, object]] | None = None) -> dict[str, object]:
    availability = "unavailable" if current is None else "stale" if now - current.time > FRESHNESS else "current"
    at = current.time if current else None
    counts = current.counts if current else {}
    lag = None
    rate = None
    period = None
    if current is not None and current.confirmed and current.confirmed.keys() == current.watermark.keys():
        lag = sum(max(0, current.watermark[p] - offset) for p, offset in current.confirmed.items())
    if (current is not None and previous is not None and current.generation == previous.generation
            and current.time > previous.time and counts.get("received", 0) >= previous.counts.get("received", 0)):
        period = (current.time - previous.time) / 1_000_000
        rate = (counts.get("received", 0) - previous.counts.get("received", 0)) / period
    ready = bool(revision and availability == "current" and failure is None and phase == "running" and lag is not None)
    if phase == "draining":
        activity = phase
    elif failure is not None:
        activity = "degraded"
    elif phase == "stopped":
        activity = phase
    elif current is None:
        activity = "starting"
    elif not ready:
        activity = "unavailable"
    else:
        activity = "backlogged" if lag else "idle"
    last_ok = current.last_success if current else None
    measurements = [
        *[_metric("operator", name, "events", at, availability, counts.get(name, 0)) for name in _COUNTS],
        _metric("operator", "offset_backlog", "offsets", at, availability if lag is not None else "unavailable", lag),
        _metric("operator", "processing_rate", "events_per_second", at, availability if rate is not None else "unavailable",
                rate, period),
        _metric("operator", "last_success", "instant", at, availability if last_ok is not None else "unavailable",
                format_utc(last_ok) if last_ok is not None else None),
    ]
    result: dict[str, object] = {
        "observed_at": format_utc(now), "live": True, "ready": ready, "activity": activity,
        "components": {"operator": {"live": True, "ready": ready, "configuration_valid": revision is not None}},
        "measurements": measurements, "active_revisions": {"operator": revision} if revision else {},
        "coverage_gaps": coverage or [],
    }
    if failure:
        result["failure"] = {"operation": failure[0], "category": failure[1]}
    return result


def read_stage_report(path: Path, now: int, component: str) -> tuple[dict[str, object], list[dict[str, object]]]:
    try:
        with path.open("rb") as stream:
            data = stream.read(16385)
        if len(data) > 16384:
            raise ValueError
        payload = json.loads(data)
        at = payload["observed"]
        counts = payload["counts"]
        if (type(at) is not int or not 0 <= at <= now + 30_000_000 or not isinstance(counts, dict)
                or payload["state"] not in ("running", "stopped")):
            raise ValueError
    except FileNotFoundError:
        return {"availability": "unavailable"}, []
    except (OSError, ValueError, UnicodeError, KeyError, TypeError, RecursionError):
        _LOG.warning("operator_failure stage=diagnostics category=stage_report_unavailable")
        return {"availability": "unavailable"}, []
    availability = "stale" if now - at > FRESHNESS else "current"
    metrics = [_metric(component, name, "count", at, availability, value)
               for name in _STAGE_METRICS if type(value := counts.get(name)) is int and value >= 0]
    component_info: dict[str, object] = {"availability": availability, "observed_at": format_utc(at)}
    if availability == "current":
        component_info["live"] = payload["state"] == "running"
        revision = payload.get("active_revision")
        if isinstance(revision, str) and re.fullmatch(r"[a-f0-9]{64}", revision):
            component_info["active_revision"] = revision
        last = payload.get("last_success")
        if type(last) is int and 0 <= last <= at:
            metrics.append(_metric(component, "last_success", "instant", at, "current", format_utc(last)))
    return component_info, metrics


def coverage_or_failure(store: ResultStore, now: int) -> tuple[list[dict[str, object]], tuple[str, str] | None]:
    try:
        return store.coverage(now), None
    except StorageError as error:
        _LOG.warning("operator_failure stage=storage category=%s", error.code)
        return [], ("storage", error.code)
