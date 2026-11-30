from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest
import simplejson
import yaml
from jsonschema import Draft202012Validator

from logsense_agent.event_codec import InvalidInput, encode_enriched, output_key
from logsense_agent.pattern import detectors
from logsense_agent.pattern.analyzer import DetectorFailure, PatternAnalyzer
from logsense_agent.pattern.config import Dimension, load_pattern_config
from logsense_agent.pattern.events import ADDITION, decode_event, evidence, make_key

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "pattern"
SCHEMA = ROOT / "specs" / "005-pattern-anomaly-novelty" / "contracts" / "pattern-analysis.v1.schema.json"
VALIDATOR = Draft202012Validator(simplejson.loads(SCHEMA.read_bytes()),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)
ORIGIN = datetime(2026, 11, 30, 16, tzinfo=UTC)


def event(seconds=0, kind="request.failed", *, service="invoice", ingest=None, serial=1, **semantic):
    def at(offset):
        return (ORIGIN + timedelta(seconds=offset)).isoformat().replace("+00:00", "Z")

    return {
        "event_id": str(UUID(int=serial)), "schema_version": "1.0", "collected_at": at(seconds),
        "ingested_at": at(seconds if ingest is None else ingest), "source": {
            "source_id": "sample", "source_type": "file", "source_location": "sample.log",
        }, "raw": {"content": "synthetic raw\n"}, "parsed": {"event_timestamp": at(seconds)},
        "identity": {"identity_version": "1.0", "dimensions": {
            "service": {"status": "resolved", "value": service},
        }}, "semantic": {"semantic_version": "1.0", "event_type": kind, "outcome": "failure", **semantic},
        "attributes": {"precision": Decimal("0.123456789012345678901")},
    }


def config(tmp_path, detectors, **settings):
    path = tmp_path / "pattern.yaml"
    path.write_text(yaml.safe_dump({"pattern": {"detectors": detectors, **settings}}), encoding="utf-8")
    return load_pattern_config(path, preview=True)


def test_decode_preserves_versioned_and_unknown_extensions():
    original = event(category="operation", conflicts=[{"field": "event_type"}],
                     attributes={"operation": "invoice", "resource_type": "record"})
    original["noise_analysis"] = {"noise_analysis_version": "99.0", "arbitrary": 1}
    original["parsed"] = None
    wire = simplejson.dumps(original, use_decimal=True).encode()
    decoded = decode_event(wire)
    assert decoded == original
    assert evidence(decoded) == {"service": "invoice", "semantic.outcome": "failure",
                                 "semantic.category": "operation", "semantic.operation": "invoice",
                                 "semantic.resource": "record"}
    body = simplejson.loads(encode_enriched(decoded, ADDITION, {"findings": []}), use_decimal=True)
    assert body.pop(ADDITION) == {"findings": []} and body == original
    assert output_key(decoded, None) == original["event_id"].encode()
    assert output_key(decoded, b"") == b"" and output_key(decoded, b"\xff") == b"\xff"


@pytest.mark.parametrize(("field", "value", "reason"), [
    (ADDITION, None, "pattern_analysis_collision"), ("noise_analysis", [], "invalid_envelope"),
    ("semantic", False, "invalid_envelope"), ("schema_version", "99", "unsupported_schema"),
])
def test_invalid_event(field, value, reason):
    original = event()
    original[field] = value
    with pytest.raises(InvalidInput, match=reason):
        decode_event(simplejson.dumps(original, use_decimal=True).encode())


def test_keys_distinguish_missing_modes_and_use_versioned_scope_identity():
    assert make_key((Dimension("service"),), {}, "scope") is None
    actual = make_key((Dimension("service"),), {"service": "invoice"}, "scope")
    alternate = make_key((Dimension("service", "fallback", "invoice"),), {}, "scope")
    unknown = make_key((Dimension("service", "unknown"),), {}, "scope")
    assert actual.id == "ps-466c424fc18832dbe98e27d9ca103c17f8123b592757ab395fe76cafc628f09e"
    assert len({actual.id, alternate.id, unknown.id}) == 3


def frequency_rule(rule_id="burst", *, direction="increase", value=20, kind="fixed", absolute=1,
                   baseline=None, measure="count"):
    threshold = {"kind": kind, "value": value}
    if kind != "fixed":
        threshold["min_absolute"] = absolute
    rule = {"id": rule_id, "version": "1.0", "direction": direction, "measure": measure,
            "group_match": {"semantic.event_type": "request.failed"}, "threshold": threshold}
    if baseline is not None:
        rule["baseline"] = baseline
    return rule


def frequency(tmp_path, rules, rolling=None, **settings):
    opts = {"rules": rules}
    if rolling is not None:
        opts["rolling_baseline"] = rolling
    return PatternAnalyzer(config(tmp_path, {"frequency": opts, "novelty": {"enabled": False}}, **settings))


def test_19_20_threshold_and_scope_lateness_boundary(tmp_path):
    analyzer = frequency(tmp_path, [frequency_rule()])
    for i in range(19):
        sample = event(i, serial=i+1)
        sample["noise_analysis"] = {"noise_analysis_version": "1.0",
                                    "repetition": {"count": 1000}, "noise": {"classification": "noise"}}
        assert not analyzer.analyze(sample)["findings"]
    assert not analyzer.analyze(event(330, "heartbeat", service="other"))["findings"]
    assert not analyzer.analyze(event(329, "heartbeat"))["findings"]
    assert not analyzer.analyze(event(330, "heartbeat"))["findings"]
    assert analyzer.analyze(event(299, ingest=331))["detectors"]["frequency"]["reasons"] == ["late_input"]
    for i in range(19):
        analyzer.analyze(event(340+i, serial=i+25))
    assert not analyzer.analyze(event(629, "heartbeat"))["findings"]
    analyzer.analyze(event(599, ingest=629, serial=45))
    result = analyzer.analyze(event(630, "heartbeat"))
    VALIDATOR.validate(result)
    [finding] = result["findings"]
    assert finding["window"]["start"] == "2026-11-30T16:05:00Z"
    assert finding["detail"]["count"] == 20
    assert finding["detail"]["rate_per_second"] == Decimal("0.066666666667")
    assert not analyzer.analyze(event(631, "heartbeat"))["findings"]


def test_rate_comparison_is_exact_and_window_records_mixed_time_sources(tmp_path):
    analyzer = frequency(tmp_path, [
        frequency_rule("below", value=0.066666, measure="rate_per_second"),
        frequency_rule("above", value=0.066667, measure="rate_per_second"),
    ])
    analyzer.analyze(event())
    for i in range(1, 20):
        sample = event(i, serial=i+1)
        if i == 19:
            sample["parsed"]["event_timestamp"] = "2026-11-30T16:02:00Z"
        analyzer.analyze(sample)
    closed = analyzer.analyze(event(330, "heartbeat"))
    [rule] = closed["findings"]
    assert rule["rule_id"] == "below"
    assert rule["detail"]["count"] == 20 and rule["window"]["basis"] == "mixed"


def test_aged_out_rolling_baseline_is_reported_without_truncating_existing_count(tmp_path):
    analyzer = frequency(tmp_path, [
        frequency_rule(kind="percent", value=100, baseline={"kind": "rolling"}),
    ], rolling={"history_windows": 3, "min_windows": 1, "max_age_seconds": 300},
        state={"max_empty_windows_per_scope_step": 0})
    analyzer.analyze(event())
    assert analyzer.analyze(event(330, "heartbeat"))["detectors"]["frequency"]["reasons"] == ["warming_up"]
    analyzer.analyze(event(900, serial=2))
    result = analyzer.analyze(event(1230, "heartbeat"))
    assert result["findings"] == []
    assert result["detectors"]["frequency"]["reasons"] == ["baseline_unavailable", "coverage_gap"]


def test_absence_uses_known_coverage_and_never_computes_relative_zero_baseline(tmp_path):
    analyzer = frequency(tmp_path, [
        frequency_rule("absent", direction="decrease", kind="ratio", value=2,
                       baseline={"kind": "configured", "value": 10}),
        frequency_rule("zero-reference", kind="ratio", value=2,
                       baseline={"kind": "configured", "value": 0}),
    ])
    analyzer.analyze(event(1))
    uncovered = analyzer.analyze(event(330, "heartbeat"))
    assert not uncovered["findings"] and "incomplete_coverage" in uncovered["detectors"]["frequency"]["reasons"]
    result = analyzer.analyze(event(630, "heartbeat"))
    VALIDATOR.validate(result)
    assert result["status"] == "partial"
    [finding] = result["findings"]
    assert finding["rule_id"] == "absent" and finding["detail"]["zero_observed"] is True
    assert finding["detail"]["count"] == 0 and finding["window"]["provenance"] == "carrier"
    assert result["detectors"]["frequency"]["reasons"] == ["zero_baseline"]


def test_rolling_baseline_evaluates_before_training_and_excludes_anomaly(tmp_path):
    analyzer = frequency(tmp_path, [
        frequency_rule(kind="ratio", value=2, baseline={"kind": "rolling"}),
    ], rolling={"history_windows": 3, "min_windows": 3})
    for index, count in enumerate((8, 10, 12, 20, 20)):
        base = index * 300
        for i in range(count):
            analyzer.analyze(event(base+i, serial=100*index+i))
        result = analyzer.analyze(event(base+330, "heartbeat", serial=100*index+99))
        if index < 3:
            assert "warming_up" in result["detectors"]["frequency"]["reasons"] and not result["findings"]
        else:
            [finding] = result["findings"]
            assert finding["detail"]["baseline"] == {"status": "available", "kind": "rolling", "value": 10,
                                                      "samples": 3}


def test_bounded_catchup_uses_newest_complete_windows_and_explicit_omissions(tmp_path):
    analyzer = frequency(tmp_path, [frequency_rule(direction="decrease", value=0)],
                         state={"max_empty_windows_per_scope_step": 2}, max_findings_per_event=1)
    analyzer.analyze(event())
    result = analyzer.analyze(event(1530, "heartbeat"))
    VALIDATOR.validate(result)
    assert result["detectors"]["frequency"]["empty_windows_skipped"] == 2
    assert result["omitted_findings"] == 1
    assert result["findings"][0]["window"]["start"] == "2026-11-30T16:15:00Z"


def test_missing_group_coverage_is_not_a_zero_and_grace_does_not_reopen_after_expiry(tmp_path):
    analyzer = frequency(tmp_path, [frequency_rule(direction="decrease", value=0)],
                         state={"retention_seconds": 400})
    analyzer.analyze(event())
    analyzer.analyze(event(310, None))
    closed = analyzer.analyze(event(630, "heartbeat"))
    assert not closed["findings"] and "missing_evidence" in closed["detectors"]["frequency"]["reasons"]
    analyzer.analyze(event(1100, "heartbeat", service="other"))
    old = analyzer.analyze(event(100, ingest=1101))
    assert old["detectors"]["frequency"]["reasons"] == ["history_unavailable"]


def test_stale_group_does_not_block_another_scope_when_its_own_scope_is_still_active(tmp_path):
    observed_rule = frequency_rule(value=1)
    del observed_rule["group_match"]
    analyzer = frequency(tmp_path, [observed_rule], state={"retention_seconds": 400, "max_frequency_groups": 1})
    analyzer.analyze(event())
    assert "capacity_limit" in analyzer.analyze(event(350, "heartbeat"))["detectors"]["frequency"]["reasons"]
    accepted = analyzer.analyze(event(600, service="other"))
    assert "capacity_limit" not in accepted["detectors"]["frequency"]["reasons"]
    final = analyzer.analyze(event(930, service="other"))
    assert final["findings"][0]["detail"]["count"] == 1


def test_scoped_novelty_repeats_and_expiry_with_independent_severity(tmp_path):
    def analyzer(severity=()):
        return PatternAnalyzer(config(tmp_path, {"novelty": {"retention_seconds": 10}}, severity=list(severity)))

    plain = analyzer()
    initial = event()
    result = plain.analyze(initial)
    [first] = result["findings"]
    VALIDATOR.validate(result)
    assert first["detail"]["first_event_id"] == initial["event_id"] and "severity" not in first
    assert not plain.analyze(event(1, serial=2))["findings"]
    [other] = plain.analyze(event(2, service="other", serial=3))["findings"]
    assert other["scope_id"] != first["scope_id"]
    assert plain.analyze(event(3, service=None))["detectors"]["novelty"]["reasons"] == ["missing_scope"]
    [expired] = plain.analyze(event(11, serial=4))["findings"]
    assert expired["finding_id"] != first["finding_id"]
    explicit = analyzer([{"detector": "novelty", "rule_id": "first-seen", "level": "high"}])
    assert explicit.analyze(initial)["findings"] == [{**first, "severity": "high"}]


def test_novelty_lost_history_is_not_a_first_sighting_when_redetection_is_disabled(tmp_path):
    analyzer = PatternAnalyzer(config(tmp_path, {"novelty": {
        "redetect_after_expiry": False, "retention_seconds": 10,
    }}, state={"max_novelty_signatures": 1}))
    assert analyzer.analyze(event())["findings"]
    assert analyzer.analyze(event(1, "other"))["detectors"]["novelty"]["reasons"] == ["capacity_limit"]
    assert analyzer.analyze(event(2))["detectors"]["novelty"]["status"] == "analyzed"
    lost = analyzer.analyze(event(12, serial=2))
    assert lost["detectors"]["novelty"]["reasons"] == ["history_unavailable"] and not lost["findings"]
    assert analyzer.analyze(event(13, serial=3))["detectors"]["novelty"]["status"] == "analyzed"
    assert analyzer.analyze(event(1, "unknown-in-this-scope", ingest=14))["detectors"]["novelty"]["reasons"] == [
        "history_unavailable"]


def test_late_novelty_does_not_reopen_a_closed_window(tmp_path):
    analyzer = PatternAnalyzer(config(tmp_path, {"novelty": {}}))
    analyzer.analyze(event())
    analyzer.analyze(event(330))
    result = analyzer.analyze(event(299, "new-signature", ingest=331))
    assert not result["findings"] and result["detectors"]["novelty"]["reasons"] == ["late_input"]


def test_distribution_compares_exact_shares_and_ignores_unknown_samples(tmp_path):
    rule = {"id": "failure-share", "version": "1.0", "field": "semantic.outcome", "value": "failure",
            "baseline_share": 0.1, "min_sample_count": 100, "min_change_points": 20}
    settings = {"rules": [rule], "enabled": True}
    analyzer = PatternAnalyzer(config(tmp_path, {"distribution": settings, "novelty": {"enabled": False}}))
    for window, usable in enumerate((99, 100)):
        base = window * 300
        for i in range(usable):
            analyzer.analyze(event(base+i, outcome="failure" if i < 40 else "success"))
        analyzer.analyze(event(base+101, outcome="unknown"))
        result = analyzer.analyze(event(base+330, outcome="unknown"))
        VALIDATOR.validate(result)
        if usable == 99:
            assert not result["findings"] and result["detectors"]["distribution"]["reasons"] == ["insufficient_samples"]
        else:
            [finding] = result["findings"]
            detail = finding["detail"]
            assert (detail["count"], detail["sample_count"], detail["observed_share"], detail["change_points"]) == (
                40, 100, Decimal("0.4"), 30)
    disabled = PatternAnalyzer(config(tmp_path, {
        "distribution": {"rules": [rule]}, "novelty": {"enabled": False},
    })).analyze(event())
    assert disabled["status"] == "not_evaluated"
    VALIDATOR.validate(disabled)


def co_rules():
    return {"enabled": True, "rules": [{"id": "both", "version": "1.0", "members": [
        {"id": "timeout", "match": {"semantic.event_type": "timeout", "semantic.outcome": "failure"}, "min_count": 5},
        {"id": "connection", "match": {"semantic.event_type": "connection", "semantic.outcome": "failure"},
         "min_count": 5},
    ]}]}


def test_co_occurrence_requires_all_members_in_one_scope_and_closed_window(tmp_path):
    analyzer = PatternAnalyzer(config(tmp_path, {"co_occurrence": co_rules(), "novelty": {"enabled": False}}))
    for i in range(5):
        analyzer.analyze(event(i, "timeout"))
        analyzer.analyze(event(i, "connection", service="other"))
        analyzer.analyze(event(i, "unconfigured"))
    assert not analyzer.analyze(event(330, "heartbeat"))["findings"]
    for i in range(5):
        analyzer.analyze(event(340+i, "timeout"))
        analyzer.analyze(event(340+i, "connection"))
    result = analyzer.analyze(event(630, "heartbeat"))
    VALIDATOR.validate(result)
    [finding] = result["findings"]
    assert finding["detail"]["members"] == [
        {"id": "connection", "count": 5, "min_count": 5}, {"id": "timeout", "count": 5, "min_count": 5},
    ]


def test_co_occurrence_distinguishes_indeterminate_from_definite_mismatch(tmp_path):
    analyzer = PatternAnalyzer(config(tmp_path, {"co_occurrence": co_rules(), "novelty": {"enabled": False}}))
    analyzer.analyze(event(0, "heartbeat", outcome="unknown"))
    definite = analyzer.analyze(event(330, "heartbeat"))
    assert definite["detectors"]["co_occurrence"]["status"] == "analyzed"
    analyzer.analyze(event(400, "timeout", outcome="unknown"))
    result = analyzer.analyze(event(630, "heartbeat"))
    assert not result["findings"] and result["detectors"]["co_occurrence"]["reasons"] == ["missing_evidence"]


def test_recoverable_detector_failure_discards_its_own_findings_and_defers_closure(tmp_path, monkeypatch):
    analyzer = PatternAnalyzer(config(tmp_path, {"frequency": {"rules": [
        frequency_rule("first", value=1), frequency_rule("second", value=1),
    ]}}))
    analyzer.analyze(event())
    compare = detectors.frequency

    def fail_second(rule, *args):
        if rule.id == "second":
            raise DetectorFailure("synthetic-private-error")
        return compare(rule, *args)

    monkeypatch.setattr(detectors, "frequency", fail_second)
    failed = analyzer.analyze(event(330, "heartbeat", serial=2))
    assert failed["status"] == "partial"
    assert failed["detectors"]["frequency"]["reasons"] == ["detector_failed"]
    assert [finding["detector"] for finding in failed["findings"]] == ["novelty"]
    assert "synthetic-private-error" not in repr(failed)
    monkeypatch.setattr(detectors, "frequency", compare)
    recovered = analyzer.analyze(event(331, "heartbeat", serial=3))
    assert [finding["rule_id"] for finding in recovered["findings"]] == ["first", "second"]
    VALIDATOR.validate(recovered)
