import json
from pathlib import Path

import pytest

from logsense_agent.event_codec import InvalidInput
from logsense_agent.operator.projection import project, utc_micros

_FIXTURE = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
_NOW = utc_micros("2026-12-01T10:01:00Z")


def test_normalizes_final_stream_and_reconciles_exact_replays():
    rows = [project(line, "main", _NOW) for line in _FIXTURE.read_bytes().splitlines()]
    assert rows[-1] == rows[2]
    assert {r.environment for r in rows} == {"east", "west"}
    findings = {f.type: f for result in rows for f in result.findings}
    assert {"frequency_increase", "first_seen", "candidate_cause", "recovery_assessment"} <= findings.keys()
    hypothesis = findings["candidate_cause"]
    assert hypothesis.detail["strength"] == {"level": "limited", "basis": ["timeout"]}
    assert hypothesis.detail["qualified"] is True
    assert [link.role for link in hypothesis.links] == ["supporting", "contradicting"]
    assert [link.event_id for link in hypothesis.links] == [rows[0].event_id, rows[1].event_id]
    assert hypothesis.links[0].field == "semantic.event_type"
    assert {f.detail["status"] for f in rows[3].findings if f.kind == "correlation"} == {"probable"}
    assert {f.detail["status"] for f in rows[2].findings if f.kind == "recovery"} == {"recovered"}
    assert "omit-this-" not in repr(rows)
    assert rows[0].fields["semantic.event_type"] == "dependency.call.timed_out"


def test_optional_unsupported_blocks_do_not_suppress_valid_root_and_new_decision_is_distinct():
    original = _FIXTURE.read_bytes().splitlines()[1]
    source = json.loads(original)
    source["correlation"] = {"correlation_version": "9.0"}
    source["operator_projection"] = {"future_extension": True}
    source["root_cause_analysis"]["findings"][0]["strength"]["level"] = "strong"
    changed = project(json.dumps(source).encode(), "main", _NOW)
    prior = project(original, "main", _NOW)
    assert changed.optional_invalid == ("correlation",)
    assert not any(row.kind == "correlation" for row in changed.findings)
    assert {row.id for row in prior.findings} != {row.id for row in changed.findings}


@pytest.mark.parametrize("kind", ["missing", "unknown", "malformed", "future"])
def test_invalid_required_results_are_not_findings(kind):
    source = json.loads(_FIXTURE.read_bytes().splitlines()[0])
    if kind == "missing":
        del source["root_cause_analysis"]
    elif kind == "unknown":
        source["root_cause_analysis"]["root_cause_analysis_version"] = "2.0"
    elif kind == "malformed":
        source["root_cause_analysis"]["recovery"]["status"] = "confirmed"
    else:
        source["ingested_at"] = "2026-12-01T10:06:01Z"
    with pytest.raises(InvalidInput):
        project(json.dumps(source).encode(), "main", _NOW)
