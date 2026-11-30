import json
from pathlib import Path

import pytest
import yaml

from logsense_agent.config import ConfigError
from logsense_agent.identity import cli
from logsense_agent.identity.config import load_identity_config

KAFKA = {"bootstrap_servers": ["localhost:9092"]}


def write_config(path: Path, content: dict) -> Path:
    path.write_text(yaml.safe_dump(content), encoding="utf-8")
    return path


@pytest.mark.parametrize(("rules", "category"), [
    ({"field_mappings": [{"id": "bad", "dimension": "host", "kind": "source_metadata",
                          "path": "raw.content"}]}, "path"),
    ({"field_mappings": [{"id": "bad", "dimension": "host", "kind": "configured_extraction",
                          "path": "attributes..labels"}]}, "path"),
    ({"precedence": {"host": ["source_profile", "source_profile"]}}, "precedence"),
    ({"profiles": [{"id": "p", "match": {"source_id": "s"}, "values": {"host": "a"}}] * 2}, "id"),
    ({"normalization": {"host": {"case": "lower", "aliases": {"X": "a", "x": "b"}}}}, "aliases"),
    ({"normalization": {"host": {"aliases": {"a": "b", "b": "c"}}}}, "aliases"),
    ({"normalization": {"host": {"aliases": {"a": "b", "b": "a"}}}}, "aliases"),
])
def test_invalid_rules_are_actionable_and_do_not_echo_data(tmp_path, rules, category):
    with pytest.raises(ConfigError, match=category):
        load_identity_config(write_config(tmp_path / "input.yaml", {"kafka": KAFKA, "rules": rules}))


@pytest.mark.parametrize("with_live_settings", [False, True])
def test_preview_is_offline_and_keeps_stdout_machine_readable(tmp_path, monkeypatch, capsys, with_live_settings):
    fixtures = Path(__file__).resolve().parents[1] / "fixtures" / "identity"
    rules = yaml.safe_load((fixtures / "rules.yaml").read_text(encoding="utf-8"))
    if with_live_settings:
        rules["kafka"] = {**KAFKA, "security": {
            "protocol": "SASL_SSL", "sasl_mechanism": "PLAIN",
            "sasl_username_env": "LOGSENSE_TEST_USERNAME", "sasl_password_env": "LOGSENSE_TEST_PASSWORD"}}
    for name in ("LOGSENSE_TEST_USERNAME", "LOGSENSE_TEST_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(cli, "KafkaTransport", lambda *_: pytest.fail("preview connected to Kafka"))
    config = write_config(tmp_path / "rules.yaml", rules)
    sample = tmp_path / "sample.ndjson"
    sample.write_bytes((fixtures / "samples.ndjson").read_bytes() + b"{bad-private-marker}\n")
    assert cli.main(["preview", "--config", str(config), "--input", str(sample)]) == 1
    result = capsys.readouterr()
    assert [json.loads(line)["identity"]["identity_status"] for line in result.out.splitlines()] == [
        "resolved", "partial", "partial", "unknown", "conflict", "unknown", "partial"]
    assert "reason=invalid_json" in result.err and "bad-private-marker" not in result.err
