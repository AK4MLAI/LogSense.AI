from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TypedDict

from ..event_codec import JsonObject, parse_utc_timestamp
from ..records import utc_text
from .config import NoiseConfig
from .events import GROUP_KEY_VERSION, application_timestamp, evidence, group, message
from .normalization import NormalizationFailure, NormalizationLimit, normalize
from .policy import PolicyResult, evaluate
from .state import RepetitionState, WindowMetrics, select_time

_VERSION = "0.1.0"
_COUNTERS = ("new_group", "matched", "noise", "potential_noise", "not_noise", "noise_unknown",
             "expired_groups", "capacity_limit", "normalization_limit", "analysis_failed")


class NoiseResult(TypedDict):
    noise_analysis_version: str
    analyzer_version: str
    analyzed_at: str
    status: str
    repetition: JsonObject
    noise: PolicyResult


def _now() -> datetime:
    return datetime.now(UTC)


class NoiseAnalyzer:
    def __init__(self, config: NoiseConfig, *, clock: Callable[[], datetime] = _now) -> None:
        self._config = config
        self._clock = clock
        self._state = RepetitionState(config)
        self._counts: Counter[str] = Counter()

    def report(self) -> dict[str, int]:
        return {**{field: self._counts[field] for field in _COUNTERS}, "active_groups": self._state.active_groups}

    def analyze(self, event: JsonObject) -> NoiseResult:
        config = self._config
        repetition: JsonObject = {
            "status": "unknown", "group_key_version": GROUP_KEY_VERSION,
            "window_seconds": config.window_seconds, "threshold": config.repetition_threshold,
            "grouping_dimensions": [], "normalization_rule_ids": [],
        }
        if not config.enabled:
            repetition.update(status="not_evaluated", reason="disabled")
            return self._result("not_evaluated", repetition, {
                "status": "not_evaluated", "classification": "unknown", "reason": "disabled",
                "evidence": {"matched_fields": [], "missing_fields": []},
            })
        ingested = parse_utc_timestamp(event.get("ingested_at"))
        self._counts["expired_groups"] += self._state.advance(ingested)
        values = evidence(event)
        applied: list[str] = []
        message_issue = None
        try:
            normalized, applied = normalize(message(event), config.normalization)
        except NormalizationLimit:
            message_issue = "normalization_limit"
        except NormalizationFailure:
            message_issue = "analysis_failed"
        else:
            if normalized is not None:
                values["message"] = normalized
        if message_issue is not None:
            self._counts[message_issue] += 1
        group_id, dimensions, issue = group(config.dimensions, values, message_issue=message_issue)
        repetition.update(grouping_dimensions=dimensions, normalization_rule_ids=applied)
        metrics: WindowMetrics | None = None
        if group_id is not None:
            repetition["group_id"] = group_id
            time, source = select_time(application_timestamp(event), ingested, config)
            observed = self._state.observe(group_id, time) if time is not None else "invalid_time"
            if isinstance(observed, WindowMetrics):
                metrics = observed
                repetition_status = "new_group" if metrics.count == 1 else "matched"
                self._counts[repetition_status] += 1
                repetition.update(
                    status=repetition_status,
                    window_start=utc_text(metrics.start), window_end=utc_text(metrics.end),
                    first_seen=utc_text(metrics.first), last_seen=utc_text(metrics.last),
                    count=metrics.count, rate_per_second=metrics.displayed_rate(config.window_seconds),
                    time_source=source, threshold_met=metrics.threshold_met,
                )
            else:
                issue = observed
                if observed == "capacity_limit":
                    self._counts[observed] += 1
        if issue is not None:
            repetition["reason"] = issue
        noise = evaluate(config.policies, values, config.window_seconds, metrics)
        decided = noise["status"] in ("classified", "not_classified")
        if metrics is not None and decided:
            status = "analyzed"
        elif group_id is not None or decided:
            status = "partial"
        else:
            status = "unknown"
        return self._result(status, repetition, noise)

    def _result(self, status: str, repetition: JsonObject, noise: PolicyResult) -> NoiseResult:
        classification = noise["classification"]
        self._counts["noise_unknown" if classification == "unknown" else classification] += 1
        return {
            "noise_analysis_version": "1.0", "analyzer_version": _VERSION,
            "analyzed_at": utc_text(self._clock()), "status": status,
            "repetition": repetition, "noise": noise,
        }
