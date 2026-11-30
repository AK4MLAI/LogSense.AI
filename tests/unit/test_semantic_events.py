import copy
import json
from decimal import Decimal
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from logsense_agent.semantic.config import load_semantic_config
from logsense_agent.semantic.events import (
    InvalidInput,
    decode_event,
    encode_enriched,
    output_key,
)
from logsense_agent.semantic.resolver import resolve

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = (ROOT / "tests" / "fixtures" / "semantic" / "samples.ndjson").read_bytes().splitlines()[0]
SCHEMA = ROOT / "specs" / "003-semantic-understanding" / "contracts" / "semantic.v1.schema.json"


def test_additive_semantics_preserve_identity_precision_and_key(tmp_path):
    settings = tmp_path / "semantic.yaml"
    settings.write_text("{}", encoding="utf-8")
    event = decode_event(SAMPLE)
    original = copy.deepcopy(event)
    wire = encode_enriched(event, dict(resolve(event, load_semantic_config(settings, preview=True).rules)))
    output = json.loads(wire, parse_float=Decimal)
    semantic = output.pop("semantic")
    Draft202012Validator(json.loads(SCHEMA.read_text(encoding="utf-8")),
                         format_checker=Draft202012Validator.FORMAT_CHECKER).validate(semantic)
    assert output == original == event
    assert output["attributes"]["precise"] == Decimal("0.123456789012345678901")
    assert output_key(event, None) == output["event_id"].encode()
    assert output_key(event, b"") == b""
    assert output_key(event, b"\xff") == b"\xff"


@pytest.mark.parametrize("optional", [{}, {"identity": None, "parsed": None},
                                      {"identity": {"identity_version": "future"}, "parsed": {"event": None}}])
def test_optional_evidence_is_tolerated_without_synthesizing_data(optional):
    event = json.loads(SAMPLE)
    del event["identity"], event["parsed"]
    event.update(optional)
    assert decode_event(json.dumps(event).encode()) == json.loads(json.dumps(event), parse_float=Decimal)


@pytest.mark.parametrize(("wire", "reason"), [
    (None, "missing_value"), (b"\xff", "invalid_encoding"),
    (SAMPLE.replace(b'"schema_version":"1.0"', b'"schema_version":"2.0"'), "unsupported_schema"),
    (b'{"semantic":null,' + SAMPLE[1:], "semantic_collision"),
    (b'{"source":{} ,' + SAMPLE[1:], "invalid_json"),
    (b'{"extra":NaN,' + SAMPLE[1:], "invalid_json"),
    (b'{"extra":"\\ud800",' + SAMPLE[1:], "invalid_encoding"),
    (json.dumps({**json.loads(SAMPLE), "identity": []}).encode(), "invalid_envelope"),
])
def test_invalid_event_reasons_are_fixed(wire, reason):
    with pytest.raises(InvalidInput, match=f"^{reason}$"):
        decode_event(wire)
