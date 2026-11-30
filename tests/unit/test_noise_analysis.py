from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest
import re2
import simplejson
import yaml
from jsonschema import Draft202012Validator, FormatChecker

from logsense_agent.event_codec import InvalidInput
from logsense_agent.noise.analyzer import NoiseAnalyzer
from logsense_agent.noise.config import Dimension, load_noise_config
from logsense_agent.noise.events import decode_event, encode_enriched, output_key
from logsense_agent.noise.normalization import NormalizationRule, normalize

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "noise"
SCHEMA = FIXTURES.parents[2] / "specs" / "004-noise-repetition-analysis" / "contracts" / "noise-analysis.v1.schema.json"


def _wire(event):
    return simplejson.dumps(event, use_decimal=True).encode()


def _events():
    return [decode_event(line) for line in (FIXTURES / "samples.ndjson").read_bytes().splitlines()]


def test_event_decode_and_addition_preserve_optional_data_and_values():
    event = _events()[0]
    event["semantic"] = {"semantic_version": "99.0", "future": {"data": ["example"]}}
    event["identity"] = None
    event["extension"] = {"raw": "line\r\n"}
    del event["parsed"]
    before = deepcopy(event)
    decoded = decode_event(_wire(event))
    result = {"status": "partial"}
    output = simplejson.loads(encode_enriched(decoded, result), use_decimal=True)
    assert output.pop("noise_analysis") == result
    assert output == decoded == event == before
    assert output_key(decoded, None) == event["event_id"].encode()
    assert output_key(decoded, b"") == b""
    assert output_key(decoded, b"\xff") == b"\xff"
    event["semantic"] = None
    assert decode_event(_wire(event)) == event


@pytest.mark.parametrize(("field", "value", "reason"), [
    ("noise_analysis", None, "noise_analysis_collision"),
    ("semantic", [], "invalid_envelope"),
    ("schema_version", "99", "unsupported_schema"),
])
def test_invalid_noise_envelope(field, value, reason):
    event = _events()[0]
    event[field] = value
    with pytest.raises(InvalidInput, match=reason):
        decode_event(_wire(event))


def test_bad_event_encoding_is_not_a_valid_unknown_result():
    with pytest.raises(InvalidInput, match="invalid_encoding"):
        decode_event(b"\xff")


def _sample_config(tmp_path, *, with_policy=False):
    settings = yaml.safe_load((FIXTURES / "analysis.yaml").read_text(encoding="utf-8"))
    if not with_policy:
        del settings["noise"]["policies"]
    path = tmp_path / "noise.yaml"
    path.write_text(yaml.safe_dump(settings), encoding="utf-8")
    return load_noise_config(path, preview=True)


def _check_schema(result):
    schema = simplejson.loads(SCHEMA.read_bytes())
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(result)


def test_ordered_normalization_keys_window_edges_and_immutable_values(tmp_path):
    config = _sample_config(tmp_path)
    events = _events()
    before = deepcopy(events)
    analyzer = NoiseAnalyzer(config)
    results = [analyzer.analyze(event) for event in events]
    reps = [result["repetition"] for result in results]
    assert [rep.get("count") for rep in reps] == [1, 2, 3, 1, 1, 1, None, 1]
    assert [rep["status"] for rep in reps[:3]] == ["new_group", "matched", "matched"]
    assert reps[0]["threshold_met"] is False and reps[2]["threshold_met"] is True
    assert {reps[i]["group_id"] for i in (0, 1, 2, 5, 6)} == {reps[0]["group_id"]}
    assert len({reps[i]["group_id"] for i in (0, 3, 4)}) == 3
    assert reps[2]["first_seen"].startswith("2026-11-30T10:00:05")
    assert reps[2]["last_seen"].startswith("2026-11-30T10:00:25")
    assert reps[2]["rate_per_second"] == Decimal("0.05")
    assert reps[2]["normalization_rule_ids"] == ["request-id", "request-duration"]
    assert reps[6]["reason"] == "late_window" and results[6]["status"] == "partial"
    assert reps[7]["time_source"] == "ingestion"
    assert events == before
    for event, result in zip(events, results, strict=True):
        _check_schema(result)
        enriched = simplejson.loads(encode_enriched(event, dict(result)), use_decimal=True)
        del enriched["noise_analysis"]
        assert enriched == event
    exact = NoiseAnalyzer(replace(config, normalization=()))
    assert [exact.analyze(event)["repetition"]["count"] for event in events[:3]] == [1, 2, 1]


def test_missing_modes_and_unsupported_or_disputed_evidence(tmp_path):
    config = _sample_config(tmp_path)
    event = _events()[-1]
    event["semantic"] = {"semantic_version": "1.0", "outcome": "failure", "action": "retried",
                         "conflicts": [{"field": "outcome", "candidates": []}]}
    marker = NoiseAnalyzer(replace(config, dimensions=(Dimension("semantic.outcome"), Dimension("semantic.action"),
                                                      Dimension("host", "omit")))).analyze(event)["repetition"]
    assert marker["grouping_dimensions"] == [{"name": "semantic.outcome", "status": "missing_marker"},
                                             {"name": "semantic.action", "status": "value"},
                                             {"name": "host", "status": "omitted"}]
    required = NoiseAnalyzer(replace(config, dimensions=(Dimension("service", "require"), Dimension("message"))))
    assert required.analyze(event)["repetition"]["reason"] == "missing_dimensions"
    event["semantic"]["semantic_version"] = "2.0"
    unavailable = NoiseAnalyzer(replace(config, dimensions=(Dimension("semantic.action"),))).analyze(event)
    assert "group_id" not in unavailable["repetition"]


def test_time_skew_and_logical_inactivity_do_not_evict_active_groups(tmp_path):
    config = replace(_sample_config(tmp_path), max_groups=1, expiry_seconds=60)
    events = _events()
    analyzer = NoiseAnalyzer(config)
    assert analyzer.analyze(events[0])["repetition"]["count"] == 1
    capacity = analyzer.analyze(events[3])["repetition"]
    assert capacity["reason"] == "capacity_limit" and "count" not in capacity
    replacement = deepcopy(events[3])
    replacement["ingested_at"] = "2026-11-30T10:01:05Z"
    replacement["parsed"] = {"event_timestamp": "2026-11-30T10:01:36Z"}
    accepted = analyzer.analyze(replacement)["repetition"]
    assert accepted["count"] == 1 and accepted["time_source"] == "ingestion"
    no_fallback = NoiseAnalyzer(replace(config, fallback_to_ingested_at=False))
    assert no_fallback.analyze(replacement)["repetition"]["reason"] == "invalid_time"
    replacement["parsed"]["event_timestamp"] = "2026-11-30T10:01:35Z"
    assert no_fallback.analyze(replacement)["repetition"]["time_source"] == "event"
    replacement["parsed"]["event_timestamp"] = "not-a-time"
    assert no_fallback.analyze(replacement)["repetition"]["reason"] == "invalid_time"


@pytest.mark.parametrize("text", ["1" * 257, "x" * 16385, "1" * 100 + "x" * 16284])
def test_normalization_work_limits_are_not_exact_matches(tmp_path, text):
    path = tmp_path / "noise.yaml"
    path.write_text("noise: {normalization: [{id: digit, pattern: '1', replacement: 'XX'}]}",
                    encoding="utf-8")
    config = load_noise_config(path, preview=True)
    event = _events()[-1]
    event["raw"]["content"] = text
    result = NoiseAnalyzer(config).analyze(event)
    assert result["repetition"]["reason"] == "normalization_limit"
    assert "group_id" not in result["repetition"] and result["repetition"]["normalization_rule_ids"] == []
    _check_schema(result)


def test_normalization_replacements_are_literal_and_keep_unicode_characters(tmp_path):
    settings = tmp_path / "noise.yaml"
    settings.write_text(r"""noise: {normalization: [{id: digit, pattern: '[0-9]+', replacement: '\1'}]}""",
                        encoding="utf-8")
    rules = load_noise_config(settings, preview=True).normalization
    assert normalize("caf\u00e9 42 \U0001f680", rules) == ("caf\u00e9 \\1 \U0001f680", ["digit"])


def test_byte_pattern_cannot_split_a_utf8_character(tmp_path):
    settings = tmp_path / "noise.yaml"
    settings.write_text(r"""noise: {normalization: [{id: last, pattern: '\C$', replacement: '*'}]}""",
                        encoding="utf-8")
    config = load_noise_config(settings, preview=True)
    event = _events()[-1]
    event["raw"]["content"] = "caf\u00e9"
    result = NoiseAnalyzer(config).analyze(event)
    assert result["repetition"]["reason"] == "analysis_failed"
    assert "group_id" not in result["repetition"]


def test_recoverable_normalization_error_is_reported_without_payload(tmp_path):
    class FailedPattern:
        def finditer(self, text):
            raise re2.error("synthetic private pattern failure")

    config = replace(_sample_config(tmp_path), normalization=(NormalizationRule("unavailable", FailedPattern(), b""),))
    analyzer = NoiseAnalyzer(config)
    result = analyzer.analyze(_events()[0])
    assert result["repetition"]["reason"] == "analysis_failed"
    assert result["status"] == "partial" and analyzer.report()["analysis_failed"] == 1
    assert "synthetic private" not in repr(result)
    _check_schema(result)


def _policy_settings(tmp_path, policies, **noise):
    path = tmp_path / "noise.yaml"
    path.write_text(yaml.safe_dump({"noise": {"policies": policies, **noise}}), encoding="utf-8")
    return load_noise_config(path, preview=True)


def _rule(rule_id, action, priority, match):
    return {"id": rule_id, "version": "2.0", "priority": priority, "action": action,
            "reason": f"Explicit {rule_id} rule", "match": match}


def _health_event():
    event = _events()[-1]
    event["semantic"] = {"semantic_version": "1.0", "event_type": "health.check.completed", "outcome": "success"}
    event["raw"]["content"] = "Health check passed"
    return event


def test_health_policy_uses_exact_100th_observation_and_keeps_source_data(tmp_path):
    analyzer = NoiseAnalyzer(_sample_config(tmp_path, with_policy=True))
    event = _health_event()
    before = deepcopy(event)
    results = [analyzer.analyze(event) for _ in range(100)]
    assert all(result["noise"]["classification"] == "not_noise" for result in results[:99])
    assert results[-1]["repetition"]["count"] == 100
    noise = results[-1]["noise"]
    assert (noise["classification"], noise["policy_id"], noise["policy_version"]) == ("noise", "health-checks", "1.0")
    assert noise["evidence"]["metrics"] == {"count": 100, "window_seconds": 60}
    assert noise["evidence"]["matched_fields"] == ["count", "semantic.event_type", "semantic.outcome", "window_seconds"]
    assert event == before
    _check_schema(results[-1])


def test_policy_exclusions_missing_and_false_predicates_and_highest_priority(tmp_path):
    event = _health_event()
    low = _rule("review", "potential_noise", 0, {"count": {"gte": 2}})
    high = _rule("health", "noise", 10, {"message": {"eq": "Health check passed"}, "count": {"gte": 2}})
    exclusion = _rule("exempt", "exclude", -1, {"service": {"eq": "do-not-label"}})
    false_exclusion = _rule("irrelevant", "exclude", 20,
                            {"host": {"eq": "missing"}, "message": {"eq": "not a health check"}})
    analyzer = NoiseAnalyzer(_policy_settings(tmp_path, [low, high, false_exclusion]))
    analyzer.analyze(event)
    assert analyzer.analyze(event)["noise"]["policy_id"] == "health"
    analyzer = NoiseAnalyzer(_policy_settings(tmp_path, [high, exclusion]))
    analyzer.analyze(event)
    unknown = analyzer.analyze(event)
    assert unknown["status"] == "partial" and unknown["noise"]["classification"] == "unknown"
    assert unknown["noise"]["evidence"]["missing_fields"] == ["service"]
    event["identity"] = {"identity_version": "1.0",
                         "dimensions": {"service": {"status": "resolved", "value": "do-not-label"}}}
    excluded = analyzer.analyze(event)["noise"]
    assert (excluded["classification"], excluded["policy_id"]) == ("not_noise", "exempt")
    _check_schema(unknown)


def test_failure_needs_explicit_rule_and_review_uses_exact_rate(tmp_path):
    event = _events()[0]
    message = event["parsed"]["message"]
    broad = _rule("broad", "noise", 10, {"message": {"eq": message}, "count": {"gte": 2}})
    review = _rule("review", "potential_noise", 0, {"rate_per_second": {"gte": 0.033333}})
    analyzer = NoiseAnalyzer(_policy_settings(tmp_path, [broad, review]))
    assert analyzer.analyze(event)["noise"]["classification"] == "not_noise"
    assert analyzer.analyze(event)["noise"]["classification"] == "potential_noise"
    explicit = _rule("known", "noise", 20,
                     {"message": {"eq": message}, "count": {"gte": 2}, "semantic.outcome": {"eq": "failure"}})
    analyzer = NoiseAnalyzer(_policy_settings(tmp_path, [broad, explicit]))
    analyzer.analyze(event)
    assert analyzer.analyze(event)["noise"]["policy_id"] == "known"


def test_overall_unknown_and_disabled_results(tmp_path):
    config = _policy_settings(tmp_path, [_rule("check", "exclude", 5, {"host": {"eq": "hidden"}})],
                              grouping={"dimensions": [{"name": "host", "missing": "require"}]})
    event = _events()[-1]
    result = NoiseAnalyzer(config).analyze(event)
    assert result["status"] == "unknown"
    _check_schema(result)
    disabled = NoiseAnalyzer(replace(config, enabled=False)).analyze(event)
    assert disabled["status"] == "not_evaluated"
    assert disabled["noise"]["classification"] == "unknown"
    assert disabled["repetition"]["grouping_dimensions"] == []
    _check_schema(disabled)
