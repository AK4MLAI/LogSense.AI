import json
import os
from pathlib import Path

import pytest
import yaml

from logsense_agent.config import ConfigError
from logsense_agent.semantic.config import load_semantic_config

MAX_BYTES = 256 * 1024
KAFKA = {"bootstrap_servers": ["localhost:9092"]}
LIVE_SECURITY = {
    "protocol": "SASL_SSL",
    "ssl_ca_location": "unavailable-ca.pem",
    "sasl_mechanism": "PLAIN",
    "sasl_username_env": "LOGSENSE_SEMANTIC_TEST_USER",
    "sasl_password_env": "LOGSENSE_SEMANTIC_TEST_PASSWORD",
}


def _write(path: Path, content: dict) -> Path:
    path.write_text(yaml.safe_dump(content, sort_keys=False), encoding="utf-8")
    return path


def _condition(**changes) -> dict:
    return {"id": "token", "path": "parsed.event", "operator": "equals", "value": "custom.event", **changes}


def _rule(identifier: str = "custom", **changes) -> dict:
    return {"id": identifier, "priority": 50, "match": {"all": [_condition()]},
            "claims": {"outcome": "success"}, **changes}


def _settings(path: Path, rule: dict):
    return load_semantic_config(_write(path, {"semantic": {"rules": [rule]}}), preview=True)


def test_default_bundle_loads_with_semantic_live_defaults(tmp_path):
    config = load_semantic_config(_write(tmp_path / "semantic.yaml", {"kafka": KAFKA}))
    assert config.log_level == "INFO"
    assert config.live is not None
    assert (config.live.input_topic, config.live.output_topic, config.live.group) == (
        "logs-identified", "logs-semantic", "logsense-semantic")
    expected = [
        ("lifecycle.started", "lifecycle", "started", "success"),
        ("request.received", "request", "received", "not_applicable"),
        ("request.completed", "request", "completed", "success"),
        ("request.failed", "request", "failed", "failure"),
        ("dependency.call.succeeded", "dependency", "called", "success"),
        ("dependency.call.timed_out", "dependency", "timed_out", "failure"),
        ("validation.rejected", "validation", "rejected", "failure"),
        ("resource.created", "operation", "created", "success"),
        ("resource.updated", "operation", "updated", "success"),
        ("resource.deleted", "operation", "deleted", "success"),
        ("operation.retried", "operation", "retried", "not_applicable"),
        ("exception.failed", "exception", "failed", "failure"),
    ]
    assert len(config.rules) == len(expected)
    for rule, (event_type, category, action, outcome) in zip(config.rules, expected, strict=True):
        assert rule.pack_id == "generic-common"
        assert any(condition.path == ("parsed", "event") and condition.value == event_type
                   and not condition.context_only for condition in rule.conditions)
        assert dict(rule.claims) == {
            "category": category, "action": action, "outcome": outcome, "event_type": event_type,
        }


@pytest.mark.parametrize(("document", "message"), [
    ("semantic: {}\nsemantic: {}\n", "duplicate key"),
    ("semantic: &local {}\n", "anchors"),
    ("semantic: *local\n", "aliases"),
    ("semantic: !!python/object:private-marker {}\n", "invalid YAML"),
    ("{}\n---\n{}\n", "invalid YAML"),
    ("semantic: null\n", "null"),
    ("semantic: {rule_packs: {enabled: [null]}}\n", "null"),
    ("semantic: {rules_version: 1.0}\n", "rules_version"),
    ('semantic: {rules_version: "2.0"}\n', "rules_version"),
    ("semantic: {private-marker: []}\n", "semantic"),
    ("private-marker: []\n", "configuration"),
])
def test_rejects_unsafe_or_unsupported_yaml(tmp_path, document, message):
    path = tmp_path / "semantic.yaml"
    path.write_text(document, encoding="utf-8")
    with pytest.raises(ConfigError, match=message) as exc:
        load_semantic_config(path, preview=True)
    assert "private-marker" not in str(exc.value)


@pytest.mark.parametrize(("changes", "message"), [
    ({"operator": "private-marker"}, "operator"),
    ({"operator": "contains", "value": 7}, "value"),
    ({"operator": "contains", "value": " \u2002 "}, "value"),
    ({"value": ["private-marker"]}, "value"),
    ({"value": "x" * 257}, "value"),
    ({"case_sensitive": "true"}, "case_sensitive"),
    ({"path": "parsed.events[0]"}, "path"),
    ({"path": "parsed.*"}, "path"),
    ({"path": "parsed.a.b.c.d.e.f.g.h"}, "path"),
    ({"path": "parsed." + "a" * 122}, "path"),
    ({"path": "raw.content.extra"}, "path"),
    ({"path": "identity.dimensions.service.status"}, "path"),
    ({"path": "identity.dimensions.logger.value"}, "path"),
    ({"value": " fAtAl "}, "value"),
    ({"path": "parsed.LOGGER-Name"}, "meaning-bearing"),
    ({"path": "parsed.Service-ID.detail"}, "meaning-bearing"),
    ({"path": "source.source_id"}, "meaning-bearing"),
    ({"path": "identity.dimensions.application.value"}, "meaning-bearing"),
])
def test_rejects_unsupported_or_context_only_conditions(tmp_path, changes, message):
    rule = _rule(match={"all": [_condition(**changes)]})
    with pytest.raises(ConfigError, match=message) as exc:
        _settings(tmp_path / "semantic.yaml", rule)
    assert "private-marker" not in str(exc.value)


@pytest.mark.parametrize(("changes", "message"), [
    ({"priority": True}, "priority"),
    ({"priority": -10001}, "priority"),
    ({"priority": 10001}, "priority"),
    ({"id": "x" * 65}, "id"),
    ({"match": {"all": []}}, "match"),
    ({"match": {"all": [_condition()], "any": [_condition()]}}, "match"),
    ({"match": {"any": [_condition(), _condition(value="extra")]}}, "id"),
    ({"claims": {"category": "private-marker"}}, "category"),
    ({"claims": {"outcome": "cancelled"}}, "outcome"),
    ({"claims": {"event_type": "private-marker"}}, "event_type"),
    ({"claims": {"outcome": "unknown"}}, "known claim"),
])
def test_rejects_invalid_rule_shape_or_claims(tmp_path, changes, message):
    with pytest.raises(ConfigError, match=message) as exc:
        _settings(tmp_path / "semantic.yaml", _rule(**changes))
    assert "private-marker" not in str(exc.value)


@pytest.mark.parametrize("vocabulary", [
    {"actions": ["started"]}, {"actions": ["unknown"]}, {"actions": ["paused", "paused"]},
    {"categories": ["Upper"]}, {"categories": ["bad-token"]}, {"categories": ["a" * 65]},
])
def test_rejects_builtin_duplicate_or_invalid_vocabulary(tmp_path, vocabulary):
    path = _write(tmp_path / "semantic.yaml", {"semantic": {"vocabulary": vocabulary}})
    with pytest.raises(ConfigError, match="vocabulary"):
        load_semantic_config(path, preview=True)


def test_accepts_typed_conditions_context_and_declared_vocabulary(tmp_path):
    conditions = [
        _condition(id="int", path="attributes.attempt", value=7),
        _condition(id="bool", path="parsed.confirmed", value=True),
        _condition(id="raw", path="raw.content", operator="contains", value="Straße", case_sensitive=False),
        _condition(id="identity", path="identity.dimensions.service.value", value="billing"),
        _condition(id="source", path="source.source_id", value="pilot"),
        _condition(id="logger", path="parsed.Logger-ID.detail", value="context"),
        _condition(id="meaning", path="parsed.service_identity", value="data"),
    ]
    path = _write(tmp_path / "semantic.yaml", {"semantic": {
        "rules_version": "1.0",
        "vocabulary": {"categories": ["business_event"], "actions": ["cancelled"]},
        "rule_packs": {"enabled": []},
        "rules": [
            _rule("a", priority=10000, match={"any": conditions}, claims={
                "category": "business_event", "action": "cancelled", "outcome": "unknown",
                "event_type": "business_event.transaction.cancelled",
            }),
            _rule("b", priority=10000, claims={"category": "audit", "outcome": "not_applicable"}),
        ],
    }})
    config = load_semantic_config(path, preview=True)
    assert config.live is None
    rules = {rule.id: rule for rule in config.rules}
    assert set(rules) == {"a", "b"}
    assert rules["a"].mode == "any"
    assert dict(rules["a"].claims)["action"] == "cancelled"
    cond = {item.id: item for item in rules["a"].conditions}
    assert type(cond["int"].value) is int
    assert type(cond["bool"].value) is bool
    assert cond["raw"].path == ("raw", "content") and not cond["raw"].case_sensitive
    assert {item.id for item in cond.values() if item.context_only} == {"identity", "source", "logger"}


@pytest.mark.parametrize(("attribute", "definition", "message"), [
    ("duration_ms", {"type": "duration"}, "unit"),
    ("duration_ms", {"type": "integer", "unit": "ms"}, "type"),
    ("duration_ms", {"type": "duration", "unit": "min"}, "unit"),
    ("duration_ms", {"type": "duration", "unit": "ms", "between": {"prefix": "for ", "suffix": "second"}}, "suffix"),
    ("duration_ms", {"type": "duration", "unit": "s", "between": {"prefix": "for ", "suffix": " seconds"}}, "suffix"),
    ("error_code", {"type": "integer"}, "type"),
    ("custom", {"type": "duration", "unit": "s"}, "type"),
    ("custom", {"type": "text", "unit": "ms"}, "unit"),
    ("Custom", {"type": "text"}, "attribute"),
    ("custom", {"type": "text", "between": {"prefix": "-", "suffix": "-"}}, "between"),
    ("custom", {"type": "text", "between": {"prefix": "", "suffix": "-"}}, "prefix"),
    ("custom", {"type": "text", "between": {"prefix": "x" * 257, "suffix": "-"}}, "prefix"),
])
def test_rejects_incompatible_extractors(tmp_path, attribute, definition, message):
    rule = _rule(extract={attribute: {"path": "parsed.message", **definition}})
    with pytest.raises(ConfigError, match=message):
        _settings(tmp_path / "semantic.yaml", rule)


def test_accepts_extract_only_rule_and_delimiter_literals(tmp_path):
    rule = _rule(claims={}, extract={
        "duration_ms": {"path": "parsed.message", "type": "duration", "unit": "ms",
                        "between": {"prefix": "after ", "suffix": " ms,"}},
        "attempt": {"path": "attributes.attempt", "type": "integer"},
        "operation": {"path": "raw.content", "type": "text", "between": {"prefix": " ", "suffix": "!"}},
    })
    config = _settings(tmp_path / "semantic.yaml", rule)
    inline = next(rule for rule in config.rules if rule.pack_id is None)
    extract = {value.attribute: value for value in inline.extractors}
    assert inline.claims == ()
    duration = extract["duration_ms"]
    assert (duration.path, duration.type, duration.unit, duration.prefix, duration.suffix) == (
        ("parsed", "message"), "duration", "ms", "after ", " ms,")
    assert extract["attempt"].unit is extract["attempt"].prefix is extract["attempt"].suffix is None
    assert extract["operation"].prefix == " "


def test_loads_relative_packs_and_checks_disabled_rule_ids(tmp_path):
    pack_dir = tmp_path / "packs"
    pack_dir.mkdir()
    pack_path = _write(pack_dir / "custom.yaml", {
        "pack_id": "custom", "rules_version": "1.0", "rules": [_rule("pack-rule")]})
    packs = {"enabled": ["custom"], "files": {"custom": "packs/custom.yaml"}}
    path = _write(tmp_path / "semantic.yaml", {"semantic": {"rule_packs": packs, "rules": [_rule()]}})
    assert {(rule.id, rule.pack_id) for rule in load_semantic_config(path, preview=True).rules} == {
        ("custom", None), ("pack-rule", "custom")}
    packs["enabled"] = []
    path = _write(path, {"semantic": {"rule_packs": packs}})
    assert load_semantic_config(path, preview=True).rules == ()
    bundle_id = load_semantic_config(_write(tmp_path / "default.yaml", {}), preview=True).rules[0].id
    _write(pack_path, {"pack_id": "custom", "rules_version": "1.0", "rules": [_rule(bundle_id)]})
    with pytest.raises(ConfigError, match="duplicate.*id"):
        load_semantic_config(path, preview=True)


@pytest.mark.parametrize(("packs", "document", "message"), [
    ({"enabled": ["undefined"]}, None, "enabled"),
    ({"enabled": ["generic-common", "generic-common"]}, None, "enabled"),
    ({"files": {"generic-common": "local.yaml"}}, None, "files"),
    ({"files": {"bad/id": "local.yaml"}}, None, "files"),
    ({"files": {"local": "https://private-marker/rules.yaml"}}, None, "files"),
    ({"files": {"local": r"C:\private-marker\rules.yaml"}}, None, "files"),
    ({"files": {"local": r"\\private-marker\share\rules.yaml"}}, None, "files"),
    ({"files": {"local": "local.yaml"}}, {"pack_id": "incorrect", "rules_version": "1.0", "rules": []}, "pack_id"),
    ({"files": {"local": "local.yaml"}}, {"pack_id": "local", "rules_version": "2.0", "rules": []}, "rules_version"),
    ({"files": {"local": "local.yaml"}}, {"pack_id": "local", "rules_version": "1.0", "rules": [],
                                        "rule_packs": {}}, "unknown field"),
])
def test_rejects_invalid_or_nested_pack_declarations(tmp_path, packs, document, message):
    if document is not None:
        _write(tmp_path / "local.yaml", document)
    path = _write(tmp_path / "semantic.yaml", {"semantic": {"rule_packs": packs}})
    with pytest.raises(ConfigError, match=message) as exc:
        load_semantic_config(path, preview=True)
    assert "private-marker" not in str(exc.value)


@pytest.mark.parametrize("external", [False, True])
def test_exact_utf8_size_limit_per_document(tmp_path, external):
    path = tmp_path / "semantic.yaml"
    document = tmp_path / "pack.yaml" if external else path
    prefix = b'pack_id: pack\nrules_version: "1.0"\nrules: []\n#' if external else b"{}\n#"
    if external:
        _write(path, {"semantic": {"rule_packs": {"files": {"pack": document.name}}}})
    exact = prefix + "é".encode() + b"x" * (MAX_BYTES - len(prefix) - 2)
    document.write_bytes(exact)
    assert load_semantic_config(path, preview=True).rules
    document.write_bytes(exact + b"x")
    with pytest.raises(ConfigError, match="256 KiB"):
        load_semantic_config(path, preview=True)


def test_pack_count_limit_applies_to_disabled_packs(tmp_path):
    files = {}
    for index in range(16):
        ident = f"pack-{index}"
        files[ident] = f"{ident}.yaml"
        _write(tmp_path / files[ident], {"pack_id": ident, "rules_version": "1.0", "rules": []})
    path = tmp_path / "semantic.yaml"
    data = {"semantic": {"rule_packs": {"files": files, "enabled": []}}}
    assert load_semantic_config(_write(path, data), preview=True).rules == ()
    files["extra"] = "unused.yaml"
    with pytest.raises(ConfigError, match="16"):
        load_semantic_config(_write(path, data), preview=True)


def test_rule_count_includes_disabled_bundle_and_declared_packs(tmp_path):
    path = tmp_path / "semantic.yaml"
    bundle_count = len(load_semantic_config(_write(path, {}), preview=True).rules)
    pack_path = _write(tmp_path / "extra.yaml", {"pack_id": "extra", "rules_version": "1.0",
                                                "rules": [_rule("pack-rule")]})
    rules = [_rule(f"rule-{index}") for index in range(256 - bundle_count - 1)]
    data = {"semantic": {"rules": rules, "rule_packs": {"files": {"extra": pack_path.name}, "enabled": []}}}
    assert len(load_semantic_config(_write(path, data), preview=True).rules) == len(rules)
    rules.append(_rule("too-many"))
    with pytest.raises(ConfigError, match="256"):
        load_semantic_config(_write(path, data), preview=True)


def test_condition_and_extractor_count_and_literal_boundaries(tmp_path):
    path = tmp_path / "semantic.yaml"
    conditions = [_condition(id=f"condition-{i}", path="parsed." + "p" * 121, value="é" * 256)
                  for i in range(16)]
    extract = {f"attribute_{i}": {"path": "parsed.message", "type": "text",
                                 "between": {"prefix": "x" * 256, "suffix": "!"}}
               for i in range(16)}
    rule = _rule("a" * 64, priority=-10000, match={"all": conditions}, extract=extract)
    assert _settings(path, rule).rules
    extract["extra"] = {"path": "parsed.message", "type": "text"}
    with pytest.raises(ConfigError, match="extract.*16"):
        _settings(path, rule)
    del extract["extra"]
    conditions.append(_condition(id="extra"))
    with pytest.raises(ConfigError, match="match.*16"):
        _settings(path, rule)


def _guard_security(monkeypatch):
    original_get = type(os.environ).get
    original_open = Path.open

    def checked_get(environ, key, *args):
        if key in (LIVE_SECURITY["sasl_username_env"], LIVE_SECURITY["sasl_password_env"]):
            pytest.fail("preview looked up a credential")
        return original_get(environ, key, *args)

    def checked_open(path, *args, **kwargs):
        if path.name == LIVE_SECURITY["ssl_ca_location"]:
            pytest.fail("preview opened a CA bundle")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(type(os.environ), "get", checked_get)
    monkeypatch.setattr(Path, "open", checked_open)


def test_preview_validates_live_structure_without_resolving_security(tmp_path, monkeypatch):
    _guard_security(monkeypatch)
    path = _write(tmp_path / "semantic.yaml", {"kafka": {**KAFKA, "security": LIVE_SECURITY}})
    config = load_semantic_config(path, preview=True)
    assert config.live is not None
    assert config.live.security.username is config.live.security.password is None
    assert config.live.security.ssl_ca_location == tmp_path / LIVE_SECURITY["ssl_ca_location"]
    data = {"kafka": {**KAFKA, "security": {**LIVE_SECURITY, "sasl_password_env": "not an env name"}}}
    with pytest.raises(ConfigError, match="sasl_password_env"):
        load_semantic_config(_write(path, data), preview=True)
    with pytest.raises(ConfigError, match="bootstrap_servers"):
        load_semantic_config(_write(path, {"kafka": {}}), preview=True)
    with pytest.raises(ConfigError, match="kafka"):
        load_semantic_config(_write(path, {}))


@pytest.mark.parametrize("live_settings", [False, True])
def test_cli_preview_writes_only_valid_utf8_events_and_never_uses_live_settings(
    tmp_path, monkeypatch, capsys, live_settings,
):
    from logsense_agent.identity import transport
    from logsense_agent.semantic import cli

    _guard_security(monkeypatch)

    def no_transport(*args, **kwargs):
        pytest.fail("preview constructed a Kafka client or transport")

    for module in (cli, transport):
        for name in ("KafkaTransport", "Consumer", "Producer"):
            if hasattr(module, name):
                monkeypatch.setattr(module, name, no_transport)
    config = _write(tmp_path / "semantic.yaml", {"kafka": {**KAFKA, "security": LIVE_SECURITY}}
                    if live_settings else {})
    event = {
        "schema_version": "1.0",
        "event_id": "bead254a-e84c-4c0f-a0cc-c5fb9870a956",
        "collected_at": "2026-11-30T14:35:10.350Z",
        "ingested_at": "2026-11-30T14:35:10.351Z",
        "source": {"source_id": "sample", "source_type": "file", "source_location": "sample.log"},
        "raw": {"content": "été — 启动"},
        "attributes": {},
        "parsed": {"event": "lifecycle.started"},
    }
    second = {**event, "parsed": {"message": "Request failed"}}
    lines = [json.dumps(item, ensure_ascii=False) for item in (event, second)]
    sample = tmp_path / "sample.ndjson"
    sample.write_text("\n".join([lines[0], "{bad-private-marker}", lines[1]]) + "\n", encoding="utf-8")
    argv = ["preview", "--config", str(config), "--input", str(sample)]
    assert cli.main(argv) == 1
    captured = capsys.readouterr()
    rows = [json.loads(line) for line in captured.out.splitlines()]
    assert len(rows) == 2
    assert [row["semantic"]["outcome"] for row in rows] == ["success", "failure"]
    for row, original in zip(rows, (event, second), strict=True):
        assert {key: value for key, value in row.items() if key != "semantic"} == original
    assert "line=2 reason=invalid_json" in captured.err and "bad-private-marker" not in captured.err
    assert "été" not in captured.err
    sample.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert cli.main(argv) == 0
    assert len(capsys.readouterr().out.splitlines()) == 2
    _write(config, {"semantic": {"rules_version": "bad-private-marker"}})
    assert cli.main(argv) == 2
    captured = capsys.readouterr()
    assert captured.out == "" and "rules_version" in captured.err and "bad-private-marker" not in captured.err
