import pytest
import yaml

from logsense_agent.config import ConfigError, load_yaml
from logsense_agent.pattern.config import load_pattern_config


def load_config(tmp_path, settings, *, preview=True):
    path = tmp_path / "pattern.yaml"
    text = settings if isinstance(settings, str) else yaml.safe_dump(settings)
    path.write_text(text, encoding="utf-8")
    return load_pattern_config(path, preview=preview)


@pytest.mark.parametrize(("text", "reason"), [
    ("pattern: {time: {window_seconds: true}}", "window_seconds"),
    ("pattern: {time: {window_seconds: 1, allowed_lateness_seconds: 16}}", "allowed_lateness_seconds"),
    ("pattern: {time: {future_skew_seconds: 3601}}", "future_skew_seconds"),
    ("pattern: {state: {retention_seconds: 329}}", "retention_seconds"),
    ("pattern: {state: {max_frequency_groups: 1, max_frequency_groups_per_scope: 2}}", "max_frequency_groups_per_scope"),
    ("pattern: {max_findings_per_event: 65}", "max_findings_per_event"),
    ("pattern: {enabled: true, enabled: false}", "duplicate key"),
    ("kafka: {bootstrap_servers: ['localhost:9092'], output_topic: logs-noise-analyzed}", "distinct"),
])
def test_invalid_common_config(tmp_path, text, reason):
    with pytest.raises(ConfigError, match=reason):
        load_config(tmp_path, text)


def test_defaults_and_opt_in_precise_yaml(tmp_path):
    result = load_config(tmp_path, {"pattern": {"time": {"window_seconds": 1}}})
    assert (result.time.width, result.time.lateness, result.time.future_skew, result.time.fallback) == (1, 15, 30, True)
    live = load_config(tmp_path, {"kafka": {"bootstrap_servers": ["localhost:9092"]}}, preview=False).live
    assert (live.input_topic, live.output_topic, live.group) == (
        "logs-noise-analyzed", "logs-pattern-analyzed", "logsense-pattern")
    path = tmp_path / "pattern.yaml"
    path.write_text("value: 0.1234567890123456789", encoding="utf-8")
    assert type(load_yaml(path)["value"]) is float


def test_preview_validates_live_options_without_accessing_credentials(tmp_path, monkeypatch):
    monkeypatch.delenv("NEVER_AVAILABLE", raising=False)
    config = load_config(tmp_path, {"kafka": {
        "bootstrap_servers": ["localhost:9092"], "security": {
            "protocol": "SASL_SSL", "sasl_mechanism": "PLAIN", "ssl_ca_location": "missing.pem",
            "sasl_username_env": "NEVER_AVAILABLE", "sasl_password_env": "NEVER_AVAILABLE",
        },
    }})
    assert config.live.security.username is None


@pytest.mark.parametrize(("threshold", "baseline", "message"), [
    ({"kind": "fixed", "value": 2.5}, None, "threshold.value"),
    ({"kind": "fixed", "value": 2}, {"kind": "configured", "value": 1}, "baseline"),
    ({"kind": "ratio", "value": 1, "min_absolute": 1}, {"kind": "configured", "value": 1}, "threshold.value"),
    ({"kind": "percent", "value": 20, "min_absolute": 0}, {"kind": "configured", "value": 1}, "min_absolute"),
    ({"kind": "ratio", "value": 2, "min_absolute": 1}, {"kind": "rolling"}, "rolling_baseline"),
])
def test_invalid_frequency_thresholds(tmp_path, threshold, baseline, message):
    rule = {"id": "test", "version": "1.0", "direction": "increase", "measure": "count", "threshold": threshold}
    if baseline:
        rule["baseline"] = baseline
    with pytest.raises(ConfigError, match=message):
        load_config(tmp_path, {"pattern": {"detectors": {"frequency": {"rules": [rule]}}}})


def test_rate_yaml_does_not_round_invalid_precision(tmp_path):
    text = """
pattern:
  detectors:
    frequency:
      rules:
        - id: burst
          version: "1.0"
          direction: increase
          measure: rate_per_second
          threshold: {kind: fixed, value: 0.123456000000000000001}
"""
    with pytest.raises(ConfigError, match="threshold.value"):
        load_config(tmp_path, text)


def test_expected_group_cannot_match_an_unusable_semantic_sentinel(tmp_path):
    rule = {"id": "test", "version": "1.0", "direction": "decrease", "measure": "count",
            "threshold": {"kind": "fixed", "value": 0}, "group_match": {"semantic.event_type": "unknown"}}
    with pytest.raises(ConfigError, match="group_match"):
        load_config(tmp_path, {"pattern": {"detectors": {"frequency": {"rules": [rule]}}}})


@pytest.mark.parametrize(("changes", "reason"), [
    ({"retention_seconds": 0}, "retention_seconds"),
    ({"redetect_after_expiry": 0}, "redetect_after_expiry"),
    ({"version": "2"}, "version"),
    ({"scope": [{"field": "service", "missing": "fallback"}]}, "fallback"),
    ({"grouping": [{"field": "service"}, {"field": "service"}]}, "field"),
])
def test_invalid_novelty_settings(tmp_path, changes, reason):
    with pytest.raises(ConfigError, match=reason):
        load_config(tmp_path, {"pattern": {"detectors": {"novelty": changes}}})


def test_severity_assignments_must_target_declared_rules_and_not_repeat(tmp_path):
    assignment = {"detector": "novelty", "rule_id": "first-seen", "level": "high"}
    assert load_config(tmp_path, {"pattern": {"severity": [assignment]}}).severity == {("novelty", "first-seen"): "high"}
    for assignments in ([assignment, assignment], [{**assignment, "rule_id": "other"}]):
        with pytest.raises(ConfigError, match="severity"):
            load_config(tmp_path, {"pattern": {"severity": assignments}})


@pytest.mark.parametrize(("detector", "settings", "reason"), [
    ("distribution", {"enabled": True}, "requires rules"),
    ("distribution", {"rules": [{"id": "p", "version": "1.0", "field": "semantic.outcome", "value": "failure",
                                 "min_sample_count": 1, "min_change_points": 2}]}, "baseline_share"),
    ("distribution", {"rules": [{"id": "p", "version": "1.0", "field": "semantic.outcome", "value": "failure",
                                 "baseline_share": 1.1, "min_sample_count": 1, "min_change_points": 2}]}, "baseline_share"),
    ("co_occurrence", {"rules": [{"id": "p", "version": "1.0", "members": [
        {"id": "a", "match": {"semantic.outcome": "failure"}, "min_count": 5},
        {"id": "b", "match": {"semantic.event_type": "request.failed"}, "min_count": 5},
    ]}]}, "mutually exclusive"),
    ("co_occurrence", {"rules": [{"id": "p", "version": "1.0", "members": [
        {"id": "a", "match": {"semantic.outcome": "failure"}, "min_count": 5},
        {"id": "a", "match": {"semantic.outcome": "success"}, "min_count": 5},
    ]}]}, "duplicate member"),
])
def test_optional_detectors_validate_even_when_disabled(tmp_path, detector, settings, reason):
    with pytest.raises(ConfigError, match=reason):
        load_config(tmp_path, {"pattern": {"detectors": {detector: settings}}})
