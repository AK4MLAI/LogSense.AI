from pathlib import Path

import pytest
import yaml

from logsense_agent.config import ConfigError
from logsense_agent.correlation.config import load_correlation_config

FIXTURE = Path(__file__).parents[1] / "fixtures" / "correlation" / "correlation.yaml"


def test_preview_only_and_live_defaults(tmp_path, monkeypatch):
    settings = tmp_path / "settings.yaml"
    settings.write_text("{}", encoding="utf-8")
    assert not load_correlation_config(settings, preview=True).enabled
    assert load_correlation_config(FIXTURE, preview=True).enabled
    with pytest.raises(ConfigError, match="required for live"):
        load_correlation_config(FIXTURE)
    monkeypatch.delenv("CORRELATION_TEST_SECRET", raising=False)
    settings.write_text(
        "kafka:\n  bootstrap_servers: ['localhost:9092']\n  security:\n"
        "    protocol: SASL_SSL\n    sasl_mechanism: PLAIN\n"
        "    sasl_username_env: CORRELATION_TEST_SECRET\n    sasl_password_env: CORRELATION_TEST_SECRET\n",
        encoding="utf-8",
    )
    live = load_correlation_config(settings, preview=True).live
    assert live and (live.input_topic, live.output_topic, live.group) == (
        "logs-pattern-analyzed", "logs-correlated", "logsense-correlate",
    )
    with pytest.raises(ConfigError, match="unset"):
        load_correlation_config(settings)


@pytest.mark.parametrize(("path", "value"), [
    (("scope", "fields"), [["raw", "content"]]),
    (("identifiers", 0, "type"), "private-unknown-type"),
    (("identifiers", 0, "normalization"), {"format": "(?=unsupported)"}),
    (("rules", 0, "priority"), 20),
    (("rules", 0, "kind"), "unknown"),
    (("rules", 2, "opens_group"), True),
    (("state", "max_evidence_per_event"), 2),
    (("time", "allowed_lateness_seconds"), True),
])
def test_rejects_invalid_settings_without_echoing_values(tmp_path, path, value):
    settings = yaml.safe_load(FIXTURE.read_text(encoding="utf-8"))
    target = settings["correlation"]
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    file = tmp_path / "settings.yaml"
    file.write_text(yaml.safe_dump(settings), encoding="utf-8")
    with pytest.raises(ConfigError, match="correlation") as failure:
        load_correlation_config(file, preview=True)
    assert "private-unknown-type" not in str(failure.value)


def test_overlapping_topics_rejected_in_preview(tmp_path):
    config = tmp_path / "settings.yaml"
    config.write_text("kafka: {bootstrap_servers: ['localhost:9092'], input_topic: logs-correlated}")
    with pytest.raises(ConfigError, match="distinct"):
        load_correlation_config(config, preview=True)


def test_duplicate_rule_predicate_rejected_even_with_different_label_and_priority(tmp_path):
    settings = yaml.safe_load(FIXTURE.read_text(encoding="utf-8"))
    rules = settings["correlation"]["rules"]
    rules.append({**rules[0], "id": "copy", "priority": 42})
    file = tmp_path / "settings.yaml"
    file.write_text(yaml.safe_dump(settings), encoding="utf-8")
    with pytest.raises(ConfigError, match="duplicate rule predicate"):
        load_correlation_config(file, preview=True)
