from fractions import Fraction
from typing import Literal, NotRequired, TypedDict

from ..event_codec import JsonObject
from .config import Policy, PolicyValue
from .state import WindowMetrics


class PolicyResult(TypedDict):
    status: Literal["classified", "not_classified", "unknown", "not_evaluated"]
    classification: Literal["noise", "potential_noise", "not_noise", "unknown"]
    reason: str
    policy_id: NotRequired[str]
    policy_version: NotRequired[str]
    evidence: JsonObject


def _evidence(matched: set[str], missing: set[str], window: int, metrics: WindowMetrics | None) -> JsonObject:
    result: JsonObject = {"matched_fields": sorted(matched), "missing_fields": sorted(missing)}
    numeric: JsonObject = {}
    if "window_seconds" in matched:
        numeric["window_seconds"] = window
    if metrics is not None:
        if "count" in matched:
            numeric["count"] = metrics.count
        if "rate_per_second" in matched:
            numeric["rate_per_second"] = metrics.displayed_rate(window)
    if numeric:
        result["metrics"] = numeric
    return result


def evaluate(
    policies: tuple[Policy, ...], values: dict[str, str], window: int, metrics: WindowMetrics | None,
) -> PolicyResult:
    actual: dict[str, PolicyValue | Fraction] = dict(values)
    actual["window_seconds"] = window
    if metrics is not None:
        actual["count"] = metrics.count
        actual["rate_per_second"] = metrics.rate(window)
    for policy in policies:
        if (policy.action == "noise" and values.get("semantic.outcome") == "failure"
                and ("semantic.outcome", "failure") not in policy.predicates):
            continue
        matched: set[str] = set()
        missing: set[str] = set()
        for field, expected in policy.predicates:
            observed = actual.get(field)
            if observed is None:
                missing.add(field)
            else:
                if field in ("count", "rate_per_second"):
                    passes = not isinstance(observed, str) and not isinstance(expected, str) and observed >= expected
                else:
                    passes = observed == expected
                if not passes:
                    break
                matched.add(field)
        else:
            if policy.action != "exclude":
                if metrics is None:
                    missing.add("count")
                elif not metrics.threshold_met:
                    continue
                else:
                    matched.add("count")
            evidence = _evidence(matched, missing, window, metrics)
            if missing:
                return {"status": "unknown", "classification": "unknown", "reason": "insufficient_evidence",
                        "evidence": evidence}
            return {
                "status": "classified", "classification": "not_noise" if policy.action == "exclude" else policy.action,
                "policy_id": policy.id, "policy_version": policy.version, "reason": policy.reason, "evidence": evidence,
            }
    return {
        "status": "not_classified", "classification": "not_noise", "reason": "no_policy_match",
        "evidence": {"matched_fields": [], "missing_fields": []},
    }
