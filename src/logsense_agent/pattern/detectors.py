from decimal import Decimal
from fractions import Fraction

from ..event_codec import JsonObject
from .config import CoOccurrenceRule, DistributionRule, FrequencyRule, Rolling
from .state import Basis, CoOccurrenceWindow, Count, DistributionWindow, timestamp

type AggregateDecision = tuple[JsonObject | None, str | None, frozenset[Basis]]


def shown(value: Fraction) -> int | Decimal:
    if value.denominator == 1:
        return value.numerator
    rounded = round(abs(value) * 10**12)
    integer, fraction = divmod(rounded, 10**12)
    return Decimal(f"{'-' if value < 0 and rounded else ''}{integer}.{fraction:012d}")


def frequency(rule: FrequencyRule, count: int, width: int, history: tuple[tuple[int, int], ...],
              rolling: Rolling | None, trained: bool) -> tuple[JsonObject | None, str | None]:
    threshold = rule.threshold
    limit = Fraction(threshold.value)
    observed = Fraction(count) if rule.measure == "count" else Fraction(count, width)
    up = rule.direction == "increase"
    check: JsonObject = {"kind": threshold.kind, "value": threshold.value}
    if rule.minimum is not None:
        check["min_observed_count"] = rule.minimum
    detail: JsonObject = {"measure": rule.measure, "count": count, "rate_per_second": shown(Fraction(count, width)),
                          "threshold": check}
    if rule.minimum is not None and count < rule.minimum:
        return None, None
    if threshold.kind == "fixed":
        matched = observed >= limit if up else observed <= limit
        return (detail if matched else None), None
    baseline = rule.baseline
    if baseline is None or threshold.min_absolute is None:
        return None, "baseline_invalid"
    reference: JsonObject = {"status": "available", "kind": baseline.kind}
    if baseline.kind == "rolling":
        if rolling is None:
            return None, "baseline_incompatible"
        if not history and trained:
            return None, "baseline_unavailable"
        if len(history) < rolling.minimum:
            return None, "warming_up"
        value = Fraction(sum(count for _, count in history), len(history))
        if rule.measure != "count":
            value /= width
        reference["samples"] = len(history)
    elif baseline.value is not None:
        value = Fraction(baseline.value)
    else:
        return None, "baseline_invalid"
    if not value:
        return None, "zero_baseline"
    delta = observed - value
    if (delta if up else -delta) < Fraction(threshold.min_absolute):
        return None, None
    if threshold.kind == "percent":
        percent = 100 * delta / value
        if (percent if up else -percent) < limit:
            return None, None
        detail["percent_change"] = shown(percent)
    elif (up and observed >= value * limit) or (not up and observed <= value / limit):
        if not observed:
            detail["zero_observed"] = True
        else:
            detail["ratio"] = shown(observed / value if up else value / observed)
    else:
        return None, None
    reference["value"] = shown(value)
    check["min_absolute"] = threshold.min_absolute
    detail.update(baseline=reference, absolute_delta=shown(abs(delta)))
    return detail, None


def novelty(first_event_id: str, seen: int, retention: int, *, repeated: bool,
            history_lost: bool) -> tuple[JsonObject | None, str | None]:
    if repeated:
        return None, None
    if history_lost:
        return None, "history_unavailable"
    return {"first_event_id": first_event_id, "first_seen": timestamp(seen),
            "retention_seconds": retention}, None


def distribution(rule: DistributionRule, row: DistributionWindow) -> AggregateDecision:
    sample = row.totals.get(rule.field, Count())
    if sample.count < rule.minimum:
        return None, "insufficient_samples", sample.sources
    if not rule.baseline_share.is_finite() or not 0 <= rule.baseline_share <= 1:
        return None, "baseline_invalid", sample.sources
    count = row.selected.get((rule.field, rule.value), 0)
    share = Fraction(count, sample.count)
    points = 100 * (share - Fraction(rule.baseline_share))
    if abs(points) < Fraction(rule.points):
        return None, None, sample.sources
    return {
        "field": rule.field, "value": rule.value, "count": count, "sample_count": sample.count,
        "observed_share": shown(share), "baseline": {"status": "available", "kind": "configured",
                                                     "value": rule.baseline_share},
        "change_points": shown(points), "min_sample_count": rule.minimum, "min_change_points": rule.points,
    }, None, sample.sources


def co_occurrence(rule: CoOccurrenceRule, row: CoOccurrenceWindow) -> AggregateDecision:
    counts = [(member, row.selected.get(member.match, Count())) for member in rule.members]
    unmet = [member for member, metric in counts if metric.count < member.minimum]
    if unmet:
        reason = "missing_evidence" if any(member.match in row.indeterminate for member in unmet) else None
        return None, reason, frozenset()
    members = [{"id": member.id, "count": metric.count, "min_count": member.minimum}
               for member, metric in counts]
    return {"members": members}, None, frozenset(source for _, metric in counts for source in metric.sources)
