from datetime import UTC, datetime, timedelta
from uuid import UUID

import yaml
import pytest

from logsense_agent.correlation.analyzer import CorrelationAnalyzer
from logsense_agent.correlation.config import load_correlation_config
from logsense_agent.correlation.rules import RuleFailure
from logsense_agent.correlation.state import StateFailure
from test_correlation_config import FIXTURE
from test_correlation_runtime import VALIDATOR


def event(n, second, *, source="api", scope="prod", **ids):
    stamp = (datetime(2026, 11, 30, 16, tzinfo=UTC) + timedelta(seconds=second)).isoformat().replace("+00:00", "Z")
    return {
        "event_id": str(UUID(int=n)), "schema_version": "1.0", "collected_at": stamp,
        "ingested_at": stamp, "parsed": {"event_timestamp": stamp},
        "source": {"source_id": source, "source_type": "file", "source_location": "sample"},
        "raw": {"content": "synthetic event"},
        "attributes": {"deployment": scope, **ids},
    }


def settings():
    return yaml.safe_load(FIXTURE.read_text(encoding="utf-8"))


def analyzer(tmp_path, cfg):
    path = tmp_path / "correlation.yaml"
    path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return CorrelationAnalyzer(load_correlation_config(path, preview=True))


def decisions(stage, *events):
    items = [stage.analyze(event) for event in events]
    for item in items:
        VALIDATOR.validate(item)
    return items


def mapping(kind, field=None, **options):
    return {"type": kind, "field": ["attributes", field or kind], "normalization": {}, **options}


def test_cross_service_normalization_and_scope():
    stage = CorrelationAnalyzer(load_correlation_config(FIXTURE, preview=True))
    opened, linked, separate, ignored, blank = decisions(
        stage, event(1, 0, request_id=" R-12 "), event(2, 1, source="payments", request_id="R-12"),
        event(3, 2, scope="staging", request_id="R-12"), event(4, 3, id="R-12"), event(5, 4, request_id=" "),
    )
    assert opened["reason"] == "awaiting_peer" and linked["status"] == "confirmed"
    assert opened["group"]["ref"] == linked["group"]["ref"] != separate["group"]["ref"]
    link = linked["evidence"][0]
    assert link["rule_id"] == "request" and link["witness_event_id"] == event(1, 0)["event_id"]
    assert link["identifiers"] == [{"type": "request_id", "field": ["attributes", "request_id"],
                                    "operations": ["trim"]}]
    assert "R-12" not in repr(linked)
    assert {ignored["reason"], blank["reason"]} == {"no_usable_identifier"}


def test_composite_witness_requires_co_observed_components(tmp_path):
    cfg = settings()
    cfg["correlation"]["rules"] = [
        {"id": "request", "priority": 1, "kind": "exact", "identifier": "request_id", "opens_group": True},
        {"id": "compound", "priority": 2, "kind": "composite",
         "identifiers": ["transaction_id", "workflow_id"]},
    ]
    stage = analyzer(tmp_path, cfg)
    opened, _, not_combined, combined, hit = decisions(
        stage, event(1, 0, request_id="r", transaction_id="t"),
        event(2, 1, request_id="r", workflow_id="w"), event(3, 2, transaction_id="t", workflow_id="w"),
        event(4, 3, request_id="r", transaction_id="t", workflow_id="w"),
        event(5, 4, transaction_id="t", workflow_id="w"),
    )
    assert "group" not in not_combined
    assert hit["group"]["ref"] == opened["group"]["ref"] == combined["group"]["ref"]
    assert hit["evidence"][0]["witness_event_id"] == event(4, 3)["event_id"]


def test_scoped_span_with_witness_and_trace_guard(tmp_path):
    cfg = settings()
    cfg["correlation"]["identifiers"] += [mapping(name) for name in ("trace_id", "span_id", "parent_span_id")]
    cfg["correlation"]["rules"] += [{"id": "parent", "priority": 40, "kind": "parent_child"}]
    stage = analyzer(tmp_path, cfg)
    opened, child, incompatible, unknown = decisions(
        stage, event(1, 0, request_id="r", trace_id="a", span_id="p"),
        event(2, 1, trace_id="a", span_id="c", parent_span_id="p"),
        event(3, 2, request_id="r", trace_id="b", span_id="c", parent_span_id="p"),
        event(4, 3, trace_id="a", span_id="c", parent_span_id="absent"),
    )
    assert child["status"] == "confirmed" and child["group"]["ref"] == opened["group"]["ref"]
    assert child["evidence"][0]["kind"] == "parent_child"
    assert incompatible["status"] == "ambiguous" and "group" not in incompatible
    assert unknown["reason"] == "unresolved_parent" and "group" not in unknown


def test_source_mapping_and_explicit_normalization(tmp_path):
    cfg = settings()
    cfg["correlation"]["identifiers"].append(mapping(
        "request_id", "alternate", source_id="payments",
        normalization={"trim": True, "prefix": "[", "suffix": "]", "case": "upper", "format": "R-[0-9]+"},
    ))
    stage = analyzer(tmp_path, cfg)
    _, skipped, matched = decisions(
        stage, event(1, 0, request_id="R-12"), event(2, 1, alternate="[r-12]"),
        event(3, 2, source="payments", alternate=" [r-12] "),
    )
    assert skipped["status"] == "uncorrelated"
    assert matched["status"] == "confirmed"
    assert matched["evidence"][0]["identifiers"][0]["operations"] == [
        "trim", "remove_prefix", "remove_suffix", "upper", "validate_format",
    ]


@pytest.mark.parametrize("policy", ["ambiguous", "prefer_precedence"])
def test_conflicting_groups_and_selected_group_does_not_inherit_aliases(tmp_path, policy):
    cfg = settings()
    cfg["correlation"]["conflict_policy"] = policy
    stage = analyzer(tmp_path, cfg)
    req, tx, disputed, again, new_alias = decisions(
        stage, event(1, 0, request_id="r"), event(2, 1, transaction_id="t"),
        event(3, 2, request_id="r", transaction_id="t", workflow_id="not-admitted"),
        event(4, 3, request_id="r"), event(5, 4, workflow_id="not-admitted"),
    )
    assert disputed["conflict"]
    assert {ref["group_ref"] for ref in disputed["evidence"]} == {req["group"]["ref"], tx["group"]["ref"]}
    if policy == "ambiguous":
        assert disputed["status"] == "ambiguous" and "group" not in disputed
    else:
        assert disputed["status"] == "confirmed" and disputed["group"]["ref"] == tx["group"]["ref"]
        assert disputed["conflict_policy"] == policy
        assert disputed["evidence"][1]["kind"] == "rejected_candidate"
    assert again["status"] == "confirmed" and again["group"]["ref"] == req["group"]["ref"]
    assert again["group"]["member_count"] == 2 and new_alias["status"] == "uncorrelated"


def test_qualified_time_boundary_never_refreshes_membership():
    stage = CorrelationAnalyzer(load_correlation_config(FIXTURE, preview=True))
    opened, time_only, inside, boundary, confirmed = decisions(
        stage, event(1, 0, transaction_id="t", workflow_id="w"), event(2, 298),
        event(3, 299, workflow_id="w"), event(4, 300, workflow_id="w"),
        event(5, 301, transaction_id="t"),
    )
    assert time_only["status"] == boundary["status"] == "uncorrelated"
    assert inside["status"] == "probable"
    assert inside["group"] == {"ref": opened["group"]["ref"], "relation": "probable_reference"}
    assert inside["evidence"][0]["time_condition"] == {
        "observed_at": "2026-11-30T16:04:59Z", "candidate_last_observed_at": "2026-11-30T16:00:00Z",
        "observed_basis": "event", "candidate_basis": "event", "max_difference_seconds": 300,
    }
    assert confirmed["group"]["member_count"] == 2


def test_bounded_evidence_never_hides_competing_candidates(tmp_path):
    cfg = settings()
    cfg["correlation"]["conflict_policy"] = "prefer_precedence"
    cfg["correlation"]["state"]["max_evidence_per_event"] = 3
    stage = analyzer(tmp_path, cfg)
    initial = [event(i, i, transaction_id=f"t{i}") for i in range(1, 6)]
    admitted = [event(i + 5, i + 5, transaction_id=f"t{i}", workflow_id="w") for i in range(1, 6)]
    *_, disputed = decisions(stage, *initial, *admitted, event(11, 11, workflow_id="w"))
    assert disputed["status"] == "ambiguous" and "group" not in disputed
    assert len({item["group_ref"] for item in disputed["evidence"]}) == 3
    assert disputed["omitted_evidence"] == 2


def test_conflicting_mapping_is_not_overridden_by_precedence(tmp_path):
    cfg = settings()
    cfg["correlation"]["conflict_policy"] = "prefer_precedence"
    cfg["correlation"]["identifiers"].append(mapping("request_id", "alternate"))
    stage = analyzer(tmp_path, cfg)
    first, dispute, later = decisions(
        stage, event(1, 0, request_id="r"), event(2, 1, request_id="r", alternate="other"),
        event(3, 2, request_id="r"),
    )
    assert dispute["reason"] == "identifier_conflict" and "group" not in dispute
    assert len(dispute["evidence"][0]["identifiers"]) == 2
    assert later["group"]["ref"] == first["group"]["ref"] and later["group"]["member_count"] == 2


def test_top_rank_disqualified_by_trace_does_not_fall_through(tmp_path):
    cfg = settings()
    cfg["correlation"]["conflict_policy"] = "prefer_precedence"
    cfg["correlation"]["identifiers"].append(mapping("trace_id"))
    stage = analyzer(tmp_path, cfg)
    _, _, dispute = decisions(
        stage, event(1, 0, request_id="r", trace_id="input-trace"),
        event(2, 1, transaction_id="t", trace_id="different-trace"),
        event(3, 2, request_id="r", transaction_id="t", trace_id="input-trace"),
    )
    assert dispute["reason"] == "trace_conflict" and "group" not in dispute
    assert dispute["evidence"][0]["kind"] == "rejected_candidate"


def test_later_parent_only_resolves_new_output(tmp_path):
    cfg = settings()
    cfg["correlation"]["identifiers"] += [mapping(name) for name in ("trace_id", "span_id", "parent_span_id")]
    cfg["correlation"]["rules"].append({"id": "parent", "priority": 40, "kind": "parent_child"})
    stage = analyzer(tmp_path, cfg)
    first, parent, later = decisions(
        stage, event(1, 0, trace_id="a", span_id="c", parent_span_id="p"),
        event(2, 1, request_id="r", trace_id="a", span_id="p"),
        event(3, 2, trace_id="a", span_id="c", parent_span_id="p"),
    )
    assert first["reason"] == "unresolved_parent" and "group" not in first
    assert later["group"]["ref"] == parent["group"]["ref"]


def test_trace_conflict_records_where_trace_was_learned(tmp_path):
    cfg = settings()
    cfg["correlation"]["identifiers"].append(mapping("trace_id"))
    stage = analyzer(tmp_path, cfg)
    _, _, dispute = decisions(
        stage, event(1, 0, request_id="r"), event(2, 1, request_id="r", trace_id="a"),
        event(3, 2, request_id="r", trace_id="b"),
    )
    [evidence] = dispute["evidence"]
    assert evidence["witness_event_id"] == event(1, 0)["event_id"]
    assert evidence["trace_witness_event_id"] == event(2, 1)["event_id"]


def test_root_with_null_parent_and_child_with_ranked_trace(tmp_path):
    cfg = settings()
    cfg["correlation"]["identifiers"] += [mapping(name) for name in ("trace_id", "span_id", "parent_span_id")]
    cfg["correlation"]["rules"] += [
        {"id": "trace", "priority": 1, "kind": "exact", "identifier": "trace_id", "opens_group": True},
        {"id": "parent", "priority": 40, "kind": "parent_child"},
    ]
    opened, linked = decisions(
        analyzer(tmp_path, cfg), event(1, 0, trace_id="a", span_id="p", parent_span_id=None),
        event(2, 1, trace_id="a", span_id="c", parent_span_id="p"),
    )
    assert opened["reason"] == "awaiting_peer"
    assert linked["group"]["ref"] == opened["group"]["ref"]
    assert [item["kind"] for item in linked["evidence"]] == ["exact", "parent_child"]


def test_time_boundaries_and_new_reference_after_expiry(tmp_path):
    cfg = settings()
    cfg["correlation"]["state"]["retention_seconds"] = 300
    stage = analyzer(tmp_path, cfg)
    opened, _, boundary, older, before, expired, reopened = decisions(
        stage, event(1, 0, request_id="r"), event(2, 20),
        event(3, -10, request_id="r"), event(4, -11, request_id="r"),
        event(5, 299), event(6, 300), event(7, 301, request_id="r"),
    )
    assert boundary["group"]["first_observed_at"] == "2026-11-30T15:59:50Z"
    assert boundary["group"]["last_observed_at"] == "2026-11-30T16:00:00Z"
    assert older["reason"] == "late" and before["expired_groups"] == 0
    assert expired["expired_groups"] == 1 and expired["history_truncated"]
    assert reopened["reason"] == "awaiting_peer" and reopened["group"]["ref"] != opened["group"]["ref"]
    assert reopened["history_truncated"]
    _, inside = decisions(analyzer(tmp_path, cfg), event(1, 0, request_id="r"),
                          event(2, 299, request_id="r"))
    _, outside = decisions(analyzer(tmp_path, cfg), event(1, 0, request_id="r"),
                           event(2, 300, request_id="r"))
    assert inside["status"] == "confirmed"
    assert outside["reason"] == "awaiting_peer" and outside["expired_groups"] == 1


def test_skew_fallback_and_missing_timestamp(tmp_path):
    cfg = settings()
    item = event(1, 0, request_id="r")
    item["parsed"]["event_timestamp"] = "2026-11-30T16:00:31Z"
    [fallback] = decisions(analyzer(tmp_path, cfg), item)
    assert fallback["time_basis"] == "ingestion"
    cfg["correlation"]["time"]["ingestion_fallback"] = False
    [missing] = decisions(analyzer(tmp_path, cfg), item)
    assert missing["reason"] == "missing_time" and "group" not in missing


def test_state_caps_and_deterministic_eviction(tmp_path):
    cfg = settings()
    cfg["correlation"]["state"].update(max_active_groups=2, max_scopes=1, max_member_refs_per_group=1,
                                        max_identifiers_per_group=1)
    inputs = (event(1, 0, request_id="a"), event(2, 0, request_id="b"), event(3, 1, request_id="c"),
              event(4, 2, scope="other", request_id="d"), event(5, 2, request_id="c", workflow_id="over-limit"),
              event(6, 3, request_id="c"))
    stage = analyzer(tmp_path, cfg)
    baseline = decisions(stage, *inputs)
    assert all(decisions(analyzer(tmp_path, cfg), *inputs) == baseline for _ in range(2))
    assert baseline[2]["evicted_groups"] == 1
    assert [item["reason"] for item in baseline[3:5]] == ["scope_limit", "identifier_limit"]
    assert baseline[5]["group"]["member_count"] == 2 and baseline[5]["group"]["detail_limited"]
    assert baseline[5]["evidence"][0]["witness_event_id"] == inputs[2]["event_id"]
    assert stage.report()["active_groups"] == stage.report()["retained_identifiers"] == 2
    victim = min(baseline[0]["group"]["ref"], baseline[1]["group"]["ref"])
    victim_id = "a" if victim == baseline[0]["group"]["ref"] else "b"
    [reopened] = decisions(stage, event(7, 4, request_id=victim_id))
    assert reopened["reason"] == "awaiting_peer" and reopened["group"]["ref"] != victim
    restarted = analyzer(tmp_path, cfg)
    [fresh] = decisions(restarted, inputs[-1])
    assert fresh["reason"] == "awaiting_peer" and fresh["group"]["member_count"] == 1


@pytest.mark.parametrize(("site", "failure", "reason"), [
    ("project", StateFailure, "state_failure"),
    ("commit", StateFailure, "state_failure"),
    ("matches_for", RuleFailure, "rule_failure"),
])
def test_attempt_failure_does_not_change_membership(tmp_path, monkeypatch, site, failure, reason):
    stage = analyzer(tmp_path, settings())
    [opened] = decisions(stage, event(1, 0, request_id="r"))

    def fail(*args, **kwargs):
        raise failure("synthetic-private-rule-value")

    from logsense_agent.correlation import rules
    target = rules if site == "matches_for" else stage._state
    with monkeypatch.context() as patch:
        patch.setattr(target, site, fail)
        [failed] = decisions(stage, event(2, 901, request_id="r"))
    [later] = decisions(stage, event(3, 1, request_id="r"))
    assert failed["status"] == "not_analyzed" and failed["reason"] == reason
    assert "synthetic-private-" not in repr(failed) and failed["expired_groups"] == 0
    assert later["group"]["ref"] == opened["group"]["ref"] and later["group"]["member_count"] == 2
