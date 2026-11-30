from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from logsense_agent.semantic.config import load_semantic_config
from logsense_agent.semantic.events import decode_event
from logsense_agent.semantic.resolver import resolve

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "semantic"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()


def _settings(tmp_path, semantic):
    config = tmp_path / "semantic.yaml"
    config.write_text(yaml.safe_dump({"semantic": semantic}), encoding="utf-8")
    return load_semantic_config(config, preview=True).rules


def _condition(field, value, *, ident="match", operator="equals", **kwargs):
    return {"id": ident, "path": field, "operator": operator, "value": value, **kwargs}


def _rule(ident, claims, *, priority=10, conditions=None, mode="all", extract=None):
    result = {"id": ident, "priority": priority, "claims": claims, "match": {
        mode: conditions if conditions is not None else [_condition("parsed.event", "test")]}}
    if extract is not None:
        result["extract"] = extract
    return result


def _rules(tmp_path, *rules):
    return _settings(tmp_path, {"rule_packs": {"enabled": []}, "rules": list(rules)})


def _resolve(data, rules):
    result = dict(resolve(data, rules))
    result.pop("resolved_at")
    return result


def test_default_rules_ignore_unrelated_events_and_source_language(tmp_path):
    config = tmp_path / "rules.yaml"
    config.write_text("{}", encoding="utf-8")
    rules = load_semantic_config(config, preview=True).rules
    events = [decode_event(SAMPLES[i]) for i in [0, 1, 2, 5, 12, 14]]
    results = [_resolve(event, rules) for event in events]
    assert [(r["category"], r["action"], r["outcome"]) for r in results] == [
        ("lifecycle", "started", "success"), ("request", "received", "not_applicable"),
        ("request", "completed", "success"), ("dependency", "timed_out", "failure"),
        ("unknown", "unknown", "unknown"), ("request", "completed", "success")]
    assert results[2] == results[5]
    assert [_resolve(event, rules) for event in reversed(events)] == list(reversed(results))
    assert _resolve({**events[0], "parsed": {"level": "ERROR"}}, rules)["status"] == "unknown"


def test_context_and_missing_or_wrong_type_cannot_satisfy_any(tmp_path):
    conditions = [_condition("identity.dimensions.service.value", "billing", ident="context"),
                  _condition("parsed.http_status", 200, ident="status"),
                  _condition("parsed.message", "STRASSE", ident="text", operator="contains", case_sensitive=False)]
    rules = _rules(tmp_path, _rule("match", {"outcome": "success"}, conditions=conditions, mode="any"))
    source = decode_event(SAMPLES[0])
    assert _resolve({**source, "parsed": {"http_status": "200"}}, rules)["status"] == "unknown"
    assert _resolve({**source, "parsed": {"message": "Straße accepted"}}, rules)["status"] == "partial"
    assert _resolve({**source, "parsed": {"http_status": 200}}, rules)["outcome"] == "success"
    all_rules = _rules(tmp_path, _rule("match", {"outcome": "success"}, conditions=conditions[:2]))
    assert _resolve({**source, "parsed": {"http_status": 200}}, all_rules)["outcome"] == "success"
    stale = {**source, "parsed": {"http_status": 200},
             "identity": {"identity_version": "future", "dimensions": {"service": {"status": "resolved", "value": "billing"}}}}
    assert _resolve(stale, all_rules)["status"] == "unknown"
    bool_rules = _rules(tmp_path, _rule("typed", {"outcome": "success"}, conditions=[
        _condition("parsed.http_status", 1)]))
    assert _resolve({**source, "parsed": {"http_status": True}}, bool_rules)["status"] == "unknown"


def test_conflicts_and_composition_are_independent_of_order_and_lower_ranks(tmp_path):
    event = {"parsed": {"event": "test", "code": " E42 ", "conflicting_code": "other"}}
    rule_a = _rule("a", {"category": "request", "action": "completed", "outcome": "success"},
                   extract={"error_code": {"path": "parsed.code", "type": "text"}})
    rule_b = _rule("b", {"category": "request", "outcome": "failure"}, extract={
        "error_code": {"path": "parsed.conflicting_code", "type": "text"}})
    lower = _rule("lower", {"event_type": "lower.fallback"}, priority=1)
    expected = _resolve(event, _rules(tmp_path, rule_a, rule_b, lower))
    assert expected["status"] == "ambiguous" and expected["outcome"] == "unknown"
    assert expected["category"] == "request" and "event_type" not in expected
    assert expected["attributes"] == {} and expected["extraction_issues"] == []
    assert expected["conflicts"][0]["candidates"] == [
        {"value": "failure", "rule_ids": ["b"]}, {"value": "success", "rule_ids": ["a"]}]
    assert all(_resolve(event, _rules(tmp_path, lower, rule_b, rule_a)) == expected for _ in range(3))
    rule_b["claims"]["outcome"] = "unknown"
    agreed = _resolve(event, _rules(tmp_path, rule_a, rule_b, lower))
    assert agreed["status"] == "classified" and agreed["outcome"] == "success"
    assert "error_code" not in agreed["attributes"]
    assert {issue["reason"] for issue in agreed["extraction_issues"]} == {"conflict"}


def test_pack_rule_and_event_order_do_not_change_evidence(tmp_path):
    packs = {
        "first": [
            _rule("request-category", {"category": "request", "action": "completed"}),
            _rule("request-success", {"outcome": "success"}),
        ],
        "second": [_rule("request-failure", {"outcome": "failure"}, conditions=[
            _condition("parsed.event", "test"), _condition("parsed.code", "failed", ident="failure"),
        ])],
    }

    def evaluate(order, *, reverse=False):
        for name, rules in packs.items():
            path = tmp_path / f"{name}.yaml"
            path.write_text(yaml.safe_dump({"pack_id": name, "rules_version": "1.0",
                                            "rules": list(reversed(rules)) if reverse else rules}), encoding="utf-8")
        settings = _settings(tmp_path, {"rule_packs": {
            "enabled": order, "files": {name: f"{name}.yaml" for name in order},
        }})
        events = [{"parsed": {"event": "test", "code": code}} for code in ("ok", "failed")]
        return [_resolve(event, settings) for event in (reversed(events) if reverse else events)]

    ordered = evaluate(["first", "second"])
    assert [result["status"] for result in ordered] == ["classified", "ambiguous"]
    assert {item["pack_id"] for item in ordered[1]["evidence"]} == {"first", "second"}
    assert evaluate(["second", "first"], reverse=True) == list(reversed(ordered))


@pytest.mark.parametrize(("text", "expected", "reason"), [
    ("took 0.000001 s", Decimal("0.001"), None), ("took -2 s", None, "invalid"),
    ("took 3 seconds", None, "invalid"), ("took 1e2 s", None, "invalid"),
    ("took 3", None, "missing"), ("took 2 s and took 3 s", None, "invalid"),
])
def test_optional_duration_requires_explicit_unit_and_preserves_classification(tmp_path, text, expected, reason):
    rule = _rule("duration", {"category": "dependency", "action": "called", "outcome": "success"}, extract={
        "duration_ms": {"path": "parsed.message", "between": {"prefix": "took ", "suffix": " s"},
                        "type": "duration", "unit": "s"},
        "attempt": {"path": "parsed.attempt", "type": "integer"},
    })
    result = _resolve({"parsed": {"event": "test", "message": text, "attempt": 2}}, _rules(tmp_path, rule))
    assert result["status"] == "classified" and result["attributes"]["attempt"] == 2
    assert result["attributes"].get("duration_ms") == expected
    assert [issue["reason"] for issue in result["extraction_issues"]] == ([] if reason is None else [reason])


def test_matching_limit_cannot_hide_a_tie_or_become_a_lower_rank_match(tmp_path):
    match = [_condition("raw.content", "yes", operator="contains")]
    lower = _rule("fallback", {"outcome": "failure"}, priority=0)
    higher = _rule("primary", {"outcome": "success"}, conditions=match)
    rules = _rules(tmp_path, lower, higher)
    event = {"parsed": {"event": "test"}, "raw": {"content": "x" * (65_536 - 3) + "yes"}}
    assert _resolve(event, rules)["outcome"] == "success"
    event["raw"]["content"] += "x"
    result = _resolve(event, rules)
    assert result["status"] == "unknown" and result["reason"] == "classification_limit"
    assert not result["rule_ids"] and not result["evidence"]


def test_total_budget_and_separate_extraction_budget(tmp_path):
    provider = _rule("attributes", {}, extract={"operation": {"path": "parsed.operation", "type": "text"}})
    result = _resolve({"parsed": {"event": "test", "operation": "submit"}}, _rules(tmp_path, provider))
    assert result["status"] == "partial" and result["attributes"] == {"operation": "submit"}
    slow = _rule("large-attribute", {"outcome": "success"},
                 extract={"operation": {"path": "raw.content", "type": "text"}})
    event = {"parsed": {"event": "test"}, "raw": {"content": "x" * 65_537}}
    extraction = _resolve(event, _rules(tmp_path, slow))
    assert extraction["outcome"] == "success" and extraction["extraction_issues"][0]["reason"] == "limit"
    equality = [_condition("raw.content", "x", ident=f"text-{n}", operator="contains") for n in range(16)]
    more = _rule("last", {"outcome": "success"}, conditions=[dict(equality[0])])
    main = _rule("first", {"outcome": "success"}, conditions=equality)
    event["raw"]["content"] = "x" * 65_536
    assert _resolve(event, _rules(tmp_path, main))["outcome"] == "success"
    assert _resolve(event, _rules(tmp_path, main, more))["reason"] == "classification_limit"


def test_zero_duration_with_large_input_exponent_is_safe(tmp_path):
    elapsed = {"duration_ms": {"path": "parsed.elapsed", "type": "duration", "unit": "s"}}
    rule = _rule("elapsed", {"outcome": "success"}, extract=elapsed)
    result = _resolve({"parsed": {"event": "test", "elapsed": Decimal("0E+999999")}}, _rules(tmp_path, rule))
    assert result["attributes"] == {"duration_ms": Decimal(0)}
    assert result["extraction_issues"] == []
