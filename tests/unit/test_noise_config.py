import pytest

from logsense_agent.config import ConfigError
from logsense_agent.noise.config import load_noise_config


def load_config(tmp_path, text, *, preview=True):
    path = tmp_path / "noise.yaml"
    path.write_text(text, encoding="utf-8")
    return load_noise_config(path, preview=preview)


def test_defaults_and_window_dependent_expiry(tmp_path):
    config = load_config(tmp_path, "{}")
    assert (config.window_seconds, config.repetition_threshold, config.future_skew_seconds,
            config.fallback_to_ingested_at, config.max_groups, config.expiry_seconds) == (60, 2, 30, True, 10000, 300)
    assert tuple((item.name, item.missing) for item in config.dimensions) == (
        ("service", "marker"), ("component", "marker"), ("semantic.event_type", "marker"),
        ("semantic.outcome", "marker"), ("message", "require"),
    )
    assert load_config(tmp_path, "noise: {window_seconds: 900}").expiry_seconds == 900


@pytest.mark.parametrize(("text", "setting"), [
    ("noise: {window_seconds: true}", "noise.window_seconds"),
    ("noise: {window_seconds: 86401}", "noise.window_seconds"),
    ("noise: {repetition_threshold: 1}", "noise.repetition_threshold"),
    ("noise: {future_skew_seconds: -1}", "noise.future_skew_seconds"),
    ("noise: {state: {expiry_seconds: 59}}", "noise.state.expiry_seconds"),
    ("noise: {state: {max_groups: 100001}}", "noise.state.max_groups"),
    ("noise: {grouping: {dimensions: [{name: mystery}]}}", "noise.grouping.dimensions"),
    ("noise: {grouping: {dimensions: [{name: service, missing: guess}]}}", "noise.grouping.dimensions"),
    ("noise: {grouping: {dimensions: [{name: service}, {name: service}]}}", "noise.grouping.dimensions"),
    ("noise: {enabled: true, enabled: false}", "duplicate key"),
    ("noise: {secret-marker: 1}", "noise: unknown field"),
    ("kafka: {bootstrap_servers: ['localhost:9092'], output_topic: logs-semantic}", "topics must be distinct"),
])
def test_rejects_invalid_settings_without_payloads(tmp_path, text, setting):
    with pytest.raises(ConfigError, match=setting) as error:
        load_config(tmp_path, text)
    assert "secret-marker" not in str(error.value)


def test_live_settings_defaults_custom_topics_and_preview_secrets(tmp_path, monkeypatch):
    live = load_config(tmp_path, "kafka: {bootstrap_servers: ['localhost:9092']}", preview=False).live
    assert (live.input_topic, live.output_topic, live.group, live.start_from) == (
        "logs-semantic", "logs-noise-analyzed", "logsense-noise", "beginning")
    text = """
kafka:
  bootstrap_servers: ['localhost:9092']
  input_topic: other-input
  output_topic: other-output
  consumer_group: other-group
  security:
    protocol: SASL_SSL
    ssl_ca_location: missing.pem
    sasl_mechanism: PLAIN
    sasl_username_env: LOGSENSE_TEST_MISSING_NAME
    sasl_password_env: LOGSENSE_TEST_MISSING_PASS
"""
    monkeypatch.delenv("LOGSENSE_TEST_MISSING_NAME", raising=False)
    monkeypatch.delenv("LOGSENSE_TEST_MISSING_PASS", raising=False)
    live = load_config(tmp_path, text).live
    assert (live.input_topic, live.output_topic, live.group) == ("other-input", "other-output", "other-group")
    assert live.security.username is None and live.security.password is None


@pytest.mark.parametrize("entry", [
    "{id: mask, pattern: '[', replacement: 'sensitive-marker'}",
    "{id: mask, pattern: 'x*', replacement: 'sensitive-marker'}",
    "{id: mask, pattern: '" + "x" * 257 + "', replacement: 'sensitive-marker'}",
    "{id: mask, pattern: 'x', replacement: '" + "x" * 257 + "'}",
    "{id: mask, pattern: 'x', replacement: ''}, {id: mask, pattern: 'y', replacement: ''}",
])
def test_unsafe_normalization_is_rejected_even_when_disabled(tmp_path, entry):
    with pytest.raises(ConfigError, match="noise.normalization") as error:
        load_config(tmp_path, f"noise: {{enabled: false, normalization: [{entry}]}}")
    assert "sensitive-marker" not in str(error.value)


_RULE = """
noise:
  policies:
    - id: health
      version: "1.0"
      priority: 10
      action: noise
      reason: "Expected health checks"
      match:
        message: {eq: Healthy}
        rate_per_second: {gte: 0.123456}
"""


@pytest.mark.parametrize(("old", "new", "setting"), [
    ('"1.0"', '1.0', 'version'),
    ('priority: 10', 'priority: true', 'priority'),
    ('{gte: 0.123456}', '{gt: 0.123456}', 'gte'),
    ('0.123456', '0.12345600000000000001', 'rate_per_second'),
    ('0.123456', '.inf', 'rate_per_second'),
    ('        message: {eq: Healthy}\n', '', 'event-identifying'),
    ('        rate_per_second: {gte: 0.123456}\n', '', 'repetition'),
    ('message: {eq: Healthy}', 'other_data: {eq: Healthy}', 'unknown field'),
])
def test_invalid_policy_contract(tmp_path, old, new, setting):
    with pytest.raises(ConfigError, match=setting):
        load_config(tmp_path, _RULE.replace(old, new))


def test_policy_ids_and_priorities_must_be_unambiguous_within_a_tier(tmp_path):
    duplicate = _RULE + _RULE.split("  policies:\n", 1)[1]
    with pytest.raises(ConfigError, match="duplicate identifier"):
        load_config(tmp_path, duplicate)
    tied = _RULE + _RULE.split("  policies:\n", 1)[1].replace("id: health", "id: another")
    with pytest.raises(ConfigError, match="duplicate priority"):
        load_config(tmp_path, tied)
    across_tiers = _RULE + tied[len(_RULE):].replace("action: noise", "action: exclude")
    assert len(load_config(tmp_path, across_tiers).policies) == 2
