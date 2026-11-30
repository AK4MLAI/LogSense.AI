import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from logsense_agent.identity.config import RuleConfig
from logsense_agent.identity.events import InvalidInput, decode_event, encode_enriched, output_key
from logsense_agent.identity.resolver import resolve

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = (ROOT / "tests" / "fixtures" / "identity" / "samples.ndjson").read_bytes().splitlines()[0]


@pytest.mark.parametrize("parsed", ["absent", None, {"service": None}])
def test_tolerated_parsed_section_is_preserved(parsed):
    source = json.loads(SAMPLE)
    if parsed == "absent":
        del source["parsed"]
    else:
        source["parsed"] = parsed
    decoded = decode_event(json.dumps(source).encode())
    enriched = json.loads(encode_enriched(decoded, resolve(decoded, RuleConfig())))
    identity = enriched.pop("identity")
    assert enriched == source
    assert identity["identity_status"] == "unknown"


def test_enrichment_preserves_decimal_raw_and_key():
    source = decode_event(SAMPLE)
    wire = encode_enriched(source, resolve(source, RuleConfig()))
    assert b"0.123456789012345678901" in wire
    enriched = json.loads(wire)
    identity = enriched.pop("identity")
    schema = json.loads((ROOT / "specs" / "002-identity-sensing" / "contracts" /
                         "identity.v1.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER).validate(identity)
    assert enriched == json.loads(SAMPLE)
    assert "identity" not in source
    assert output_key(source, b"") == b""
    assert output_key(source, b"\xff") == b"\xff"
    assert output_key(source, None) == enriched["event_id"].encode()


@pytest.mark.parametrize(("wire", "reason"), [
    (None, "missing_value"), (b"\xff", "invalid_encoding"), (b"{broken", "invalid_json"),
    (SAMPLE.replace(b'"1.0"', b'"2.0"', 1), "unsupported_schema"),
    (b'{"identity":null,' + SAMPLE[1:], "identity_collision"),
    (b'{"raw":{},' + SAMPLE[1:], "invalid_json"),
    (b'{"extra":NaN,' + SAMPLE[1:], "invalid_json"),
    (b'{"extra":"\\ud800",' + SAMPLE[1:], "invalid_encoding"),
    (SAMPLE.replace(b'"start":0', b'"start":12'), "invalid_envelope"),
])
def test_rejected_input_reasons(wire, reason):
    with pytest.raises(InvalidInput, match=f"^{reason}$"):
        decode_event(wire)
