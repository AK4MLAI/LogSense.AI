from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from logsense_agent.identity.config import RuleConfig, load_identity_config
from logsense_agent.identity.events import decode_event
from logsense_agent.identity.resolver import resolve

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "identity"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()


@pytest.mark.parametrize(("index", "status"), [(0, "resolved"), (2, "partial"), (3, "unknown"), (5, "unknown")])
def test_default_resolution(index, status):
    result = resolve(decode_event(SAMPLES[index]), RuleConfig(),
                     clock=lambda: datetime(2026, 11, 30, tzinfo=UTC))
    assert result["identity_status"] == status
    assert result["resolved_at"] == "2026-11-30T00:00:00Z"
    if index == 0:
        assert all(item["evidence"][0]["disposition"] == "supporting"
                   for item in result["dimensions"].values())
    if index == 2:
        component = result["dimensions"]["component"]
        assert component["rule_id"] == "default:logger" and component["value"] == "Handler"
        assert result["dimensions"]["service"]["status"] == "unknown"


def test_language_does_not_change_default_evidence():
    original = decode_event(SAMPLES[0])
    java = {**original, "attributes": {"language": "java"}}
    python = {**original, "attributes": {"language": "python"}}
    assert resolve(java, RuleConfig())["dimensions"] == resolve(python, RuleConfig())["dimensions"]


def test_documented_fixture_statuses_and_nested_values(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text("kafka: {bootstrap_servers: ['localhost:9092']}\n" +
                    (FIXTURES / "rules.yaml").read_text(encoding="utf-8"), encoding="utf-8")
    results = [resolve(decode_event(wire), load_identity_config(path).rules) for wire in SAMPLES]
    assert [r["identity_status"] for r in results] == [
        "resolved", "partial", "partial", "unknown", "conflict", "unknown", "partial"]
    assert results[1]["dimensions"]["environment"]["value"] == "dev"
    assert results[6]["dimensions"]["service"]["value"] == "invoices"


def test_conflict_alias_and_precedence_are_order_independent(tmp_path):
    path = tmp_path / "config.yaml"
    rules = {
        "profiles": [
            {"id": "p2", "match": {"source_location_prefix": "full", "source_id": "full"},
             "values": {"service": " Ex-OLD-v1 ", "host": "other"}},
            {"id": "p1", "match": {"source_location": "full.log"},
             "values": {"service": "canonical", "host": "third"}},
            {"id": "unmatched", "match": {"source_location_prefix": "full", "source_id": "different"},
             "values": {"service": "not-a-candidate"}},
        ],
        "normalization": {"service": {
            "case": "lower", "strip_prefix": "Ex-", "strip_suffix": "-v1", "aliases": {"old": "canonical"}}},
    }

    def run():
        path.write_text(yaml.safe_dump({"kafka": {"bootstrap_servers": ["localhost:9092"]},
                                        "rules": rules}), encoding="utf-8")
        result = resolve(decode_event(SAMPLES[0]), load_identity_config(path).rules)
        return result["dimensions"]

    baseline = run()
    assert baseline["service"]["value"] == "canonical"
    assert baseline["service"]["rule_id"] == "profile:p1:service"
    assert baseline["service"]["evidence"][-1]["disposition"] == "lower_rank"
    assert baseline["host"]["status"] == "conflict"
    assert [e["normalized_value"] for e in baseline["host"]["evidence"] if e["disposition"] == "conflicting"] == [
        "third", "other"]
    assert all(run() == baseline for _ in range(3))
    rules["profiles"].reverse()
    assert run() == baseline
    rules["precedence"] = {
        "service": ["parsed_identity_field", "source_profile", "source_metadata", "configured_extraction"]}
    assert run()["service"]["value"] == "invoices"
