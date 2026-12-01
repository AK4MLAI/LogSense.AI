from pathlib import Path
import logging

import pytest
import simplejson
from jsonschema import Draft202012Validator

from logsense_agent.correlation.events import ADDITION, decode_event, result
from logsense_agent.event_codec import InvalidInput, encode_enriched, output_key
from logsense_agent.identity.transport import TransportError
from test_pattern_runtime import FixtureTransport

ROOT = Path(__file__).parents[2]
SCHEMA = ROOT / "specs" / "006-transaction-request-correlation" / "contracts" / "correlation.v1.schema.json"
VALIDATOR = Draft202012Validator(simplejson.loads(SCHEMA.read_text(encoding="utf-8")),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)
WIRE = (
    b'{"event_id":"bead254a-e84c-4c0f-a0cc-c5fb9870a956","schema_version":"1.0",'
    b'"collected_at":"2026-11-30T16:00:00Z","ingested_at":"2026-11-30T16:00:00Z",'
    b'"source":{"source_id":"app","source_type":"file","source_location":"sample"},'
    b'"raw":{"content":"log\\r\\n "},"parsed":null,"attributes":{"number":0.1234567890123456789},'
    b'"identity":null,"semantic":{"semantic_version":"2.0"},"noise_analysis":{},'
    b'"pattern_analysis":{"pattern_analysis_version":"2.0"},"extension":{"other":[1,true]}}'
)


def test_additive_encoding_preserves_all_values_and_keys():
    event = decode_event(WIRE)
    block = result("not_analyzed", "disabled")
    VALIDATOR.validate(block)
    enriched = simplejson.loads(encode_enriched(event, ADDITION, block), use_decimal=True)
    assert enriched.pop(ADDITION) == block
    assert enriched == simplejson.loads(WIRE, use_decimal=True)
    for key, expected in [(None, str(event["event_id"]).encode()), (b"", b""), (b"\xff", b"\xff")]:
        assert output_key(event, key) == expected


@pytest.mark.parametrize(("wire", "reason"), [
    (WIRE[:-1] + b',"correlation":null}', "correlation_collision"),
    (WIRE.replace(b'"schema_version":"1.0"', b'"schema_version":"2.0"'), "unsupported_schema"),
    (WIRE.replace(b'"noise_analysis":{}', b'"noise_analysis":[]'), "invalid_envelope"),
    (b"\xff", "invalid_encoding"),
])
def test_invalid_input_categories(wire, reason):
    with pytest.raises(InvalidInput, match=reason):
        decode_event(wire)


def _stage(tmp_path, transport, *, disabled=False, quarantine=False):
    from logsense_agent.correlation.cli import build_stage
    from logsense_agent.correlation.config import load_correlation_config
    fixture = ROOT / "tests" / "fixtures" / "correlation" / "correlation.yaml"
    file = tmp_path / "live.yaml"
    disposition = ", invalid_input: {policy: quarantine, error_topic: err}" if quarantine else ""
    file.write_text("kafka: {bootstrap_servers: ['localhost:9092'], input_topic: in, output_topic: out, "
                    f"retry_backoff_ms: 0{disposition}}}\n" +
                    ("correlation: {enabled: false}\n" if disabled else fixture.read_text(encoding="utf-8")),
                    encoding="utf-8")
    transport.stage = build_stage(load_correlation_config(file), transport)
    return transport.stage


def test_live_retry_preserves_bytes_and_does_not_admit_twice(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    samples = ROOT / "tests" / "fixtures" / "correlation" / "samples.ndjson"
    transport = FixtureTransport(samples.read_bytes().splitlines()[:2],
                                 failures=(TransportError("delivery", "transient", retryable=True),))
    assert _stage(tmp_path, transport).run() == 0
    assert transport.attempts[0] == transport.attempts[1] and transport.commits == [1, 2]
    block = simplejson.loads(transport.attempts[-1][3])["correlation"]
    assert block["group"]["member_count"] == 2
    assert {"active_groups=1", "retained_identifiers=1", "published=2", "delivery_failed=0"} <= set(caplog.text.split())
    assert "synthetic-private-key" not in caplog.text and "R-12" not in caplog.text


@pytest.mark.parametrize("quarantine", [False, True])
def test_undelivered_output_or_quarantine_stays_unconfirmed(tmp_path, caplog, quarantine):
    wire = b"\xffsynthetic-private-log" if quarantine else WIRE
    transport = FixtureTransport([wire], failures=(TransportError("delivery", "denied"),))
    assert _stage(tmp_path, transport, quarantine=quarantine).run() == 1
    assert not transport.commits and "disposition=unconfirmed" in caplog.text
    assert "synthetic-private-" not in caplog.text


def test_invalid_config_never_constructs_transport(tmp_path, monkeypatch, capsys):
    from logsense_agent.correlation.cli import main
    config = tmp_path / "bad.yaml"
    config.write_text("correlation: {enabled: true, mechanism: invalid}", encoding="utf-8")
    monkeypatch.setattr("logsense_agent.correlation.cli.KafkaTransport",
                        lambda *args, **kwargs: pytest.fail("invalid config opened transport"))
    assert main(["run", "--config", str(config)]) == 2
    assert "configuration_error correlation: unknown field" in capsys.readouterr().err


def test_disabled_and_invalid_skip_do_not_block_valid_input(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    transport = FixtureTransport([b"\xffsynthetic-private-log", WIRE])
    assert _stage(tmp_path, transport, disabled=True).run() == 0
    assert transport.commits == [1, 2]
    [attempt] = transport.attempts
    block = simplejson.loads(attempt[3])["correlation"]
    VALIDATOR.validate(block)
    assert block["reason"] == "disabled"
    assert {"active_scopes=0", "active_groups=0", "published=1", "invalid=1"} <= set(caplog.text.split())
    assert "synthetic-private-" not in caplog.text


def test_unsafe_state_failure_stops_without_acknowledging_input(tmp_path, caplog, monkeypatch):
    from logsense_agent.correlation.state import CorrelationState, StateInvariantError

    def corrupted_index(*args, **kwargs):
        raise StateInvariantError("synthetic-private-index")

    monkeypatch.setattr(CorrelationState, "project", corrupted_index)
    samples = ROOT / "tests" / "fixtures" / "correlation" / "samples.ndjson"
    transport = FixtureTransport(samples.read_bytes().splitlines()[:1])
    assert _stage(tmp_path, transport).run() == 1
    assert not transport.attempts and not transport.commits
    assert "stage=state category=state_invariant_failure" in caplog.text
    assert "synthetic-private-" not in caplog.text
