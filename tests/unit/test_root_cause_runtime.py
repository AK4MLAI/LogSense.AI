import logging
from pathlib import Path

import pytest
import simplejson
from jsonschema import Draft202012Validator
from test_pattern_runtime import FixtureTransport
from test_root_cause_analysis import event, findings_settings, recovery_settings
from test_root_cause_config import load_settings, settings

from logsense_agent.event_codec import InvalidInput, encode_enriched, output_key
from logsense_agent.identity.transport import TransportError

ROOT = Path(__file__).parents[2]
SCHEMA = ROOT / "specs" / "007-root-cause-recoverability" / "contracts" / "root-cause-analysis.v1.schema.json"
VALIDATOR = Draft202012Validator(simplejson.loads(SCHEMA.read_text(encoding="utf-8")),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)
WIRE = (
    b'{"event_id":"bead254a-e84c-4c0f-a0cc-c5fb9870a956","schema_version":"1.0",'
    b'"collected_at":"2026-12-01T10:00:00Z","ingested_at":"2026-12-01T10:00:00Z",'
    b'"source":{"source_id":"app","source_type":"file","source_location":"sample"},'
    b'"raw":{"content":"private-log\\r\\n "},"parsed":null,"attributes":{"number":0.1234567890123456789},'
    b'"identity":[],"semantic":{"semantic_version":"2.0"},"noise_analysis":false,'
    b'"pattern_analysis":{"pattern_analysis_version":"2.0"},"extension":{"other":[1,true]}}'
)


def test_additive_snapshot_preserves_optional_enrichments_and_keys(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer
    from logsense_agent.root_cause.events import ADDITION, decode_event

    event = decode_event(WIRE)
    analyzer = RootCauseAnalyzer(load_settings(tmp_path, settings()))
    snapshot = analyzer.analyze(event)
    assert snapshot["reason"] == "missing_scope"
    assert analyzer.report()["active_scopes"] == 0
    VALIDATOR.validate(snapshot)
    enriched = simplejson.loads(encode_enriched(event, ADDITION, snapshot), use_decimal=True)
    assert enriched.pop(ADDITION) == snapshot
    assert enriched == simplejson.loads(WIRE, use_decimal=True)
    for key, expected in [(None, str(event["event_id"]).encode()), (b"", b""), (b"\xff", b"\xff")]:
        assert output_key(event, key) == expected


@pytest.mark.parametrize(("wire", "reason"), [
    (WIRE[:-1] + b',"root_cause_analysis":null}', "root_cause_analysis_collision"),
    (WIRE.replace(b'"schema_version":"1.0"', b'"schema_version":"2.0"'), "unsupported_schema"),
    (WIRE.replace(b'"ingested_at":"2026-12-01T10:00:00Z"', b'"ingested_at":null'), "invalid_envelope"),
    (b"\xff", "invalid_encoding"),
])
def test_invalid_input_categories(wire, reason):
    from logsense_agent.root_cause.events import decode_event

    with pytest.raises(InvalidInput, match=reason):
        decode_event(wire)


def test_findings_preview_preserves_input_and_does_not_log_values(tmp_path, capsys):
    from logsense_agent.root_cause.cli import main
    from logsense_agent.root_cause.events import ADDITION

    load_settings(tmp_path, findings_settings())
    fixture = ROOT / "tests" / "fixtures" / "root_cause" / "samples.ndjson"
    assert main(["preview", "--config", str(tmp_path / "analysis.yaml"), "--input", str(fixture)]) == 0
    captured = capsys.readouterr()
    originals = [simplejson.loads(line) for line in fixture.read_bytes().splitlines()]
    blocks = []
    upstream_schema = (ROOT / "specs" / "006-transaction-request-correlation" / "contracts"
                       / "correlation.v1.schema.json")
    upstream = Draft202012Validator(simplejson.loads(upstream_schema.read_bytes()),
                                    format_checker=Draft202012Validator.FORMAT_CHECKER)
    for line, original in zip(captured.out.splitlines(), originals, strict=True):
        body = simplejson.loads(line)
        block = body.pop(ADDITION)
        VALIDATOR.validate(block)
        upstream.validate(original["correlation"])
        assert body == original
        assert block["recovery"]["status"] == "not_assessed"
        blocks.append(block)
    assert blocks[0]["findings"][0]["type"] == "candidate_cause"
    assert {item["type"] for item in blocks[4]["findings"]} == {"candidate_cause", "contributing_condition", "symptom"}
    assert blocks[-1]["reason"] == "missing_scope"
    assert "private-" not in simplejson.dumps(blocks) and not captured.err


def test_real_correlation_stage_assignments_are_read_as_membership():
    from logsense_agent.correlation.analyzer import CorrelationAnalyzer
    from logsense_agent.correlation.config import load_correlation_config
    from logsense_agent.correlation.events import decode_event
    from logsense_agent.root_cause.events import read_assignment

    sample_dir = ROOT / "tests" / "fixtures" / "correlation"
    correlate = CorrelationAnalyzer(load_correlation_config(sample_dir / "correlation.yaml", preview=True))
    rows = (sample_dir / "samples.ndjson").read_bytes().splitlines()[:2]
    for row, expected in zip(rows, ("opening_member", "member"), strict=True):
        body = decode_event(row)
        body["correlation"] = correlate.analyze(body)
        assignment, issue = read_assignment(body)
        assert assignment is not None and assignment.relation == expected and issue is None


def test_findings_are_omitted_as_a_whole_when_proof_does_not_fit(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    config = findings_settings()
    config["root_cause_analysis"]["limits"]["max_evidence_per_result"] = 2
    analyze = RootCauseAnalyzer(load_settings(tmp_path, config)).analyze
    analyze(event())
    result = analyze(event(2, count=2, effect="operation.failed", time="10:00:01"))
    VALIDATOR.validate(result)
    assert "evidence_limit" in result["limitations"] and result["omitted_findings"] == 1
    assert [finding["type"] for finding in result["findings"]] == ["candidate_cause"]


def test_recovery_proof_budget_does_not_hide_a_conflict(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = recovery_settings()
    data["root_cause_analysis"]["limits"]["max_evidence_per_result"] = 2
    rules = data["root_cause_analysis"]["packs"][0]["rules"]
    for rule in rules[:2]:
        rule["when"].append({"field": "dependency", "op": "eq", "value": "private-dependency"})
    analyze = RootCauseAnalyzer(load_settings(tmp_path, data)).analyze
    analyze(event(effect="operation.failed"))
    result = analyze(event(2, count=2, effect="operation.completed", time="10:00:01"))
    VALIDATOR.validate(result)
    assert result["status"] == "no_findings"
    assert result["recovery"] == {"status": "unknown", "reason": "evidence_limit", "evidence": []}
    assert "evidence_limit" in result["limitations"]


def test_recovery_combined_preview_has_seven_valid_snapshots(tmp_path, capsys):
    from logsense_agent.root_cause.cli import main
    from logsense_agent.root_cause.events import ADDITION

    load_settings(tmp_path, settings())
    fixture = ROOT / "tests" / "fixtures" / "root_cause" / "samples.ndjson"
    assert main(["preview", "--config", str(tmp_path / "analysis.yaml"), "--input", str(fixture)]) == 0
    results = [simplejson.loads(row)[ADDITION] for row in capsys.readouterr().out.splitlines()]
    for result in results:
        VALIDATOR.validate(result)
    assert [row["recovery"]["status"] for row in results] == [
        "unknown", "ongoing", "ongoing", "recovered", "failed", "recovered", "unknown",
    ]


def _stage(tmp_path, transport, *, disabled=False, quarantine=False):
    from logsense_agent.root_cause.cli import build_stage

    data = {"root_cause_analysis": {"enabled": False}} if disabled else settings()
    data["kafka"] = {"bootstrap_servers": ["localhost:9092"], "input_topic": "in", "output_topic": "out",
                     "retry_backoff_ms": 0}
    if quarantine:
        data["kafka"]["invalid_input"] = {"policy": "quarantine", "error_topic": "err"}
    transport.stage = build_stage(load_settings(tmp_path, data, preview=False), transport)
    return transport.stage


def test_operability_invalid_config_never_opens_transport(tmp_path, monkeypatch, capsys):
    from logsense_agent.root_cause.cli import main

    path = tmp_path / "invalid.yaml"
    path.write_text("root_cause_analysis: {private-invalid-field: true}", encoding="utf-8")
    monkeypatch.setattr("logsense_agent.root_cause.cli.KafkaTransport",
                        lambda *args, **kwargs: pytest.fail("invalid settings opened transport"))
    assert main(["run", "--config", str(path)]) == 2
    error = capsys.readouterr().err
    assert "configuration_error root_cause_analysis: unknown field" in error and "private-" not in error


def test_operability_retry_reuses_one_snapshot_and_reports_scoped_work(tmp_path, caplog):
    fixture = ROOT / "tests" / "fixtures" / "root_cause" / "samples.ndjson"
    values = fixture.read_bytes().splitlines()[:3]
    transport = FixtureTransport(values, failures=(TransportError("delivery", "transient", retryable=True),))
    caplog.set_level(logging.INFO)
    assert _stage(tmp_path, transport).run() == 0
    assert transport.attempts[0] == transport.attempts[1] and transport.commits == [1, 2, 3]
    block = simplejson.loads(transport.attempts[-1][3])["root_cause_analysis"]
    VALIDATOR.validate(block)
    assert block["history_partial"] is False
    assert {"active_scopes=1", "retained_events=3", "published=3", "evidence_collections=3"} <= set(caplog.text.split())
    assert "private-" not in caplog.text


@pytest.mark.parametrize("quarantine", [False, True])
def test_operability_unconfirmed_output_or_quarantine_stays_replayable(tmp_path, caplog, quarantine):
    value = b"\xffprivate-rejected-value" if quarantine else WIRE
    transport = FixtureTransport([value], failures=(TransportError("delivery", "denied"),))
    assert _stage(tmp_path, transport, quarantine=quarantine).run() == 1
    assert not transport.commits and "disposition=unconfirmed" in caplog.text
    assert "private-" not in caplog.text


def test_operability_unsafe_state_failure_stops_without_acknowledgement(tmp_path, caplog, monkeypatch):
    from logsense_agent.root_cause.state import AnalysisState, StateInvariantError

    def corrupted(*args, **kwargs):
        raise StateInvariantError("private-native-error")

    monkeypatch.setattr(AnalysisState, "project", corrupted)
    samples = ROOT / "tests" / "fixtures" / "root_cause" / "samples.ndjson"
    transport = FixtureTransport(samples.read_bytes().splitlines()[:1])
    assert _stage(tmp_path, transport).run() == 1
    assert not transport.commits and not transport.attempts
    assert "category=state_invariant_failure" in caplog.text and "private-" not in caplog.text


def test_operability_disabled_skip_preserves_valid_event_without_state(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    transport = FixtureTransport((b"\xffprivate-rejected-value", WIRE))
    assert _stage(tmp_path, transport, disabled=True).run() == 0
    assert transport.commits == [1, 2]
    [attempt] = transport.attempts
    result = simplejson.loads(attempt[3], use_decimal=True)
    block = result.pop("root_cause_analysis")
    VALIDATOR.validate(block)
    assert result == simplejson.loads(WIRE, use_decimal=True) and block["reason"] == "disabled"
    assert {"active_scopes=0", "retained_facts=0", "published=1", "invalid=1"} <= set(caplog.text.split())
