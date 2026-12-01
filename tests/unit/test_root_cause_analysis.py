from copy import deepcopy
from datetime import datetime
from uuid import UUID

import pytest
from test_root_cause_config import load_settings, settings

GROUP = "cg-" + "a" * 64
OTHER = "cg-" + "b" * 64


def event(n=1, *, group=GROUP, count=1, effect="dependency.call.timed_out", operation="private-operation",
          time="10:00:00", application=None, member=None):
    when = f"2026-12-01T{time}Z"
    relation = member or ("opening_member" if count == 1 else "member")
    statuses = {"opening_member": ("incomplete", "awaiting_peer"), "member": ("confirmed", "confirmed_match"),
                "probable_reference": ("probable", "qualified_match")}
    status, reason = statuses[relation]
    identifiers = [{"type": "request_id", "field": ["attributes", "operation_id"], "operations": []}]
    evidence = {"kind": "opening", "rule_id": "request", "rule_version": "1.0", "group_ref": group,
                "identifiers": identifiers}
    if relation != "opening_member":
        evidence.update(kind="exact", witness_event_id=str(UUID(int=999)), witness_identifiers=identifiers)
    return {
        "event_id": str(UUID(int=n)), "schema_version": "1.0", "collected_at": when, "ingested_at": when,
        "source": {"source_id": "sample", "source_type": "file", "source_location": "synthetic"},
        "raw": {"content": "private-payload"}, "parsed": {
            "event_timestamp": f"2026-12-01T{application or time}Z",
        },
        "attributes": {"operation_id": operation} if operation is not None else {},
        "semantic": {"semantic_version": "1.0", "event_type": effect,
                     "attributes": {"dependency": "private-dependency"}},
        "correlation": {"correlation_version": "1.0", "status": status, "reason": reason, "conflict": False,
                        "history_truncated": False, "omitted_evidence": 0, "evidence": [evidence],
                        "group": {"ref": group, "relation": relation, "member_count": count,
                                  "first_observed_at": "2026-12-01T09:00:00Z", "last_observed_at": when,
                                  "retention_seconds": 900, "detail_limited": False}},
    }


def test_assignment_is_only_reported_membership():
    from logsense_agent.root_cause.events import read_assignment

    assert read_assignment(event())[0].relation == "opening_member"
    unsupported = event()
    unsupported["correlation"]["evidence"] = []
    assert read_assignment(unsupported) == (None, "correlation_unsupported")
    assigned = event(2, count=2)
    assigned["correlation"].update(conflict=True, conflict_policy="prefer_precedence")
    assert read_assignment(assigned)[0].conflict
    assert read_assignment(event(2, count=2, member="probable_reference")) == (None, "correlation_unassigned")
    assigned["correlation"]["group"]["member_count"] = True
    assert read_assignment(assigned) == (None, "correlation_unsupported")


def test_fact_catalog_ignores_disputed_and_unrecognized_evidence(tmp_path):
    from logsense_agent.root_cause.events import observe, read_assignment

    config = load_settings(tmp_path, settings())
    raw = event()
    assigned, _ = read_assignment(raw)
    assert observe(raw, assigned, config).facts["dependency"].value == "private-dependency"
    raw["semantic"]["extraction_issues"] = [{"attribute": "dependency", "reason": "conflict"}]
    assert "dependency" not in observe(raw, assigned, config).facts
    raw["semantic"]["semantic_version"] = "2.0"
    assert set(observe(raw, assigned, config).facts) == {"operation_id"}


def test_projection_is_read_only_until_commit_and_keeps_capped_history(tmp_path):
    from logsense_agent.root_cause.events import observe, read_assignment
    from logsense_agent.root_cause.state import AnalysisState

    data = settings()
    data["root_cause_analysis"]["limits"]["max_events_per_scope"] = 1
    config = load_settings(tmp_path, data)
    state = AnalysisState(config.limits)
    raw = event()
    first = state.project(observe(raw, read_assignment(raw)[0], config))
    assert state.report()["active_scopes"] == 0
    state.commit(first)
    nxt = event(2, count=2, time="10:00:01")
    proposed = state.project(observe(nxt, read_assignment(nxt)[0], config))
    assert proposed.window.partial and proposed.issues == ("event_limit",)
    assert [row.event_id for row in proposed.window.observations] == [raw["event_id"]]
    assert state.progress == datetime.fromisoformat(raw["ingested_at"])


def test_predicate_missing_is_indeterminate_and_definite_false_wins(tmp_path):
    from logsense_agent.root_cause.config import Condition
    from logsense_agent.root_cause.events import observe, read_assignment
    from logsense_agent.root_cause.rules import Budget, WorkLimit, predicate_result

    config = load_settings(tmp_path, settings())
    raw = event()
    row = observe(raw, read_assignment(raw)[0], config)
    missing = Condition("missing", "ne", "anything")
    false = Condition("event_type", "eq", "different")
    assert predicate_result(row, (missing,), Budget(1)) is None
    assert predicate_result(row, (missing, false), Budget(2)) is False
    with pytest.raises(WorkLimit):
        predicate_result(row, (missing, false), Budget(1))


def findings_settings():
    data = settings()
    data["root_cause_analysis"]["recovery"] = {"enabled": False}
    return data


def test_findings_can_coexist_and_later_evidence_qualifies_one(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = findings_settings()
    rules = data["root_cause_analysis"]["packs"][0]["rules"]
    competing = deepcopy(rules[0])
    competing["id"] = "competing-cause"
    rules.append(competing)
    rules[0]["strong_when"] = {"id": "retry-strength", "anchor": [
        {"field": "event_type", "op": "eq", "value": "operation.retry.started"}]}
    rules[0]["contradicts"] = [{"id": "healthy-check", "anchor": [
        {"field": "event_type", "op": "eq", "value": "dependency.healthy"}]}]
    analyze = RootCauseAnalyzer(load_settings(tmp_path, data)).analyze
    initial = analyze(event())
    before = deepcopy(initial)
    analyze(event(2, group=OTHER, effect="dependency.healthy"))
    analyze(event(3, count=2, effect="operation.retry.started"))
    analyze(event(4, count=3, effect="operation.retry.started"))
    analyze(event(5, count=4, effect="dependency.healthy"))
    result = analyze(event(6, count=5, effect="operation.failed", time="10:00:10"))
    findings = {entry["rule_id"]: entry for entry in result["findings"]}
    assert set(findings) == {"dependency-timeout", "competing-cause", "repeated-retry", "linked-operation-failure"}
    assert {row["type"] for row in findings.values()} == {"candidate_cause", "contributing_condition", "symptom"}
    cause = findings["dependency-timeout"]
    assert cause["strength"]["level"] == "moderate" and cause["qualified"]
    assert {proof["event_id"] for proof in cause["contradicting_evidence"]} == {str(UUID(int=5))}
    assert not findings["competing-cause"]["contradicting_evidence"]
    assert initial == before


def test_findings_same_time_cross_operation_and_duplicate_are_not_support(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    analyze = RootCauseAnalyzer(load_settings(tmp_path, findings_settings())).analyze
    analyze(event())
    wrong_operation = analyze(event(2, count=2, effect="operation.failed", operation="other", time="10:00:01"))
    assert wrong_operation["status"] == "no_findings"
    same_time = analyze(event(3, count=3, effect="operation.failed", time="10:00:02", application="10:00:00"))
    assert {entry["type"] for entry in same_time["findings"]} == {"candidate_cause"}
    retry = event(4, count=4, effect="operation.retry.started")
    analyze(retry)
    duplicate = analyze(retry)
    assert not any(entry["type"] == "contributing_condition" for entry in duplicate["findings"])
    probable = analyze(event(5, member="probable_reference"))
    assert probable["reason"] == "missing_scope" and probable["findings"] == []


def test_findings_missing_operation_on_a_definite_nonmatch_does_not_create_uncertainty(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    analyze = RootCauseAnalyzer(load_settings(tmp_path, findings_settings())).analyze
    analyze(event(effect="health.check.completed", operation=None))
    result = analyze(event(2, count=2, effect="health.check.completed"))
    assert result["status"] == "no_findings"


def test_findings_only_use_novelty_linked_to_the_eligible_event(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = findings_settings()
    block = data["root_cause_analysis"]
    block["facts"]["novelty"] = {"source": "pattern.novelty", "type": "boolean"}
    block["packs"][0]["rules"] = [{
        "id": "novel", "version": "1.0", "type": "candidate_cause", "scope": "group",
        "subject": "dependency", "support": {"id": "observed", "anchor": [
            {"field": "novelty", "op": "eq", "value": True}]},
    }]
    analyze = RootCauseAnalyzer(load_settings(tmp_path, data)).analyze
    unrelated = event()
    finding_id = "pf-" + "c" * 64
    unrelated["pattern_analysis"] = {"pattern_analysis_version": "1.0", "findings": [
        {"finding_id": finding_id, "detector": "novelty", "finding_type": "first_seen", "key_version": "1.0",
         "detail": {"first_event_id": str(UUID(int=2))}},
    ]}
    assert analyze(unrelated)["reason"] == "missing_evidence"
    linked = event(2, count=2)
    linked["pattern_analysis"] = unrelated["pattern_analysis"]
    [finding] = analyze(linked)["findings"]
    assert any(item["reference"] == finding_id and item["event_id"] == linked["event_id"]
               for item in finding["supporting_evidence"])


def test_findings_cite_explicit_upstream_parent_and_configured_relationship(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = findings_settings()
    rule = data["root_cause_analysis"]["packs"][0]["rules"][2]
    rule["support"]["relations"] = [
        {"kind": "correlation_parent"},
        {"kind": "declared_dependency", "anchor_field": "dependency", "related_field": "dependency",
         "pairs": [{"anchor": "service-a", "related": "service-b"}]},
    ]
    analyze = RootCauseAnalyzer(load_settings(tmp_path, data)).analyze
    parent = event()
    parent["semantic"]["attributes"]["dependency"] = "service-b"
    analyze(parent)
    child = event(2, count=2, effect="operation.failed")
    child["semantic"]["attributes"]["dependency"] = "service-a"
    child["correlation"]["evidence"][0].update(kind="parent_child", witness_event_id=parent["event_id"])
    entry = next(finding for finding in analyze(child)["findings"] if finding["type"] == "symptom")
    proof = {(fact["source"], fact["reference"]) for fact in entry["supporting_evidence"]}
    assert {("configuration", "declared_dependency"), ("correlation", "correlation_parent")} <= proof


def recovery_settings():
    data = settings()
    pack = data["root_cause_analysis"]["packs"][0]
    pack["rules"] = [rule for rule in pack["rules"] if "when" in rule]
    return data


def test_recovery_is_independent_and_same_operation_only(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    analyze = RootCauseAnalyzer(load_settings(tmp_path, recovery_settings())).analyze
    initial = analyze(event())
    assert initial["findings"] == [] and initial["recovery"]["reason"] == "no_indicator"
    assert analyze(event(2, count=2, effect="operation.retry.started"))["recovery"]["status"] == "ongoing"
    assert analyze(event(3, group=OTHER, effect="operation.completed"))["recovery"]["status"] == "recovered"
    analyze(event(4, count=3, effect="operation.completed", operation="unrelated"))
    terminal = analyze(event(5, count=4, effect="operation.failed", time="10:00:10"))
    assert terminal["status"] == "no_findings" and terminal["recovery"]["status"] == "failed"
    success = analyze(event(6, count=5, effect="operation.retry.completed", time="10:00:11"))["recovery"]
    assert (success["status"], success["reason"]) == ("recovered", "superseding_success")
    assert {row["event_id"] for row in success["evidence"]} == {str(UUID(int=5)), str(UUID(int=6))}


@pytest.mark.parametrize("effect,application", [
    ("operation.completed", "10:00:12"),
    ("operation.retry.completed", "10:00:10"),
    ("operation.retry.completed", "unparseable"),
])
def test_recovery_never_hides_unresolved_terminal_conflict(tmp_path, effect, application):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    analyze = RootCauseAnalyzer(load_settings(tmp_path, recovery_settings())).analyze
    analyze(event(effect="operation.failed", time="10:00:10"))
    recovery = analyze(event(2, count=2, effect=effect, time="10:00:12", application=application))["recovery"]
    assert recovery["status"] == "unknown" and recovery["reason"] == "terminal_conflict"
    assert {ev["role"] for ev in recovery["evidence"]} == {"success", "failure"}


def test_recovery_distinguishes_inapplicability_and_missing_operation(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = recovery_settings()
    data["root_cause_analysis"]["recovery"] = {"applicable_when": [
        {"field": "dependency", "op": "eq", "value": "private-dependency"}]}
    analyze = RootCauseAnalyzer(load_settings(tmp_path, data)).analyze
    missing = analyze(event(operation=None, effect="operation.completed"))
    assert missing["recovery"]["reason"] == "missing_operation"
    outside = event(2, group=OTHER, effect="operation.completed")
    outside["semantic"]["attributes"]["dependency"] = "excluded"
    assert analyze(outside)["recovery"]["reason"] == "not_applicable"
    no_selector = event(3, count=2, group=OTHER, effect="operation.completed")
    no_selector["semantic"]["attributes"].clear()
    assert analyze(no_selector)["recovery"]["reason"] == "missing_evidence"


def test_recovery_group_mode_requires_positive_evidence_and_respects_partial_history(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = recovery_settings()
    data["root_cause_analysis"]["operation"] = {"mode": "group"}
    analyze = RootCauseAnalyzer(load_settings(tmp_path, data)).analyze
    gap = analyze(event(3, count=3, operation=None, effect="operation.completed"))
    assert gap["history_partial"] and gap["recovery"]["reason"] == "history_gap"
    result = analyze(event(4, group=OTHER, operation=None, effect="operation.completed"))
    assert result["scope"]["operation_basis"] == "group" and result["recovery"]["status"] == "recovered"


def test_operability_boundary_lateness_and_expiry_precedes_eviction(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = recovery_settings()
    data["root_cause_analysis"]["limits"]["max_active_scopes"] = 2
    config = load_settings(tmp_path, data)
    third = "cg-" + "c" * 64
    wire = (
        event(), event(2, group=OTHER, time="10:01:00"),
        event(3, group=third, time="10:05:00"),
        event(4, group=OTHER, count=2, time="10:04:00", effect="operation.retry.started"),
        event(5, group=OTHER, count=3, time="10:03:59", effect="operation.completed"),
    )
    snapshots = []
    for _ in range(3):
        analyzer = RootCauseAnalyzer(config)
        snapshots.append([analyzer.analyze(row) for row in wire])
        assert analyzer.report()["active_scopes"] == 2 and analyzer.report()["retained_events"] == 3
    assert snapshots[0] == snapshots[1] == snapshots[2]
    expired, boundary, late = snapshots[0][2:]
    assert expired["lifecycle"] == {"expired_scopes": 1, "evicted_scopes": 0}
    assert boundary["recovery"]["status"] == "ongoing"
    assert late["reason"] == "late" and late["recovery"]["status"] == "unknown"


def test_operability_tie_break_reorder_duplicate_and_restart(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = recovery_settings()
    data["root_cause_analysis"]["limits"]["max_active_scopes"] = 2
    config = load_settings(tmp_path, data)
    analyzer = RootCauseAnalyzer(config)
    analyzer.analyze(event())
    analyzer.analyze(event(2, group=OTHER))
    third = "cg-" + "c" * 64
    assert analyzer.analyze(event(3, group=third))["lifecycle"]["evicted_scopes"] == 1
    count3 = event(4, group=OTHER, count=3, effect="operation.completed")
    assert analyzer.analyze(count3)["history_partial"]
    assert analyzer.analyze(deepcopy(count3))["history_partial"]
    cleared = analyzer.analyze(event(5, group=OTHER, count=2))
    assert not cleared["history_partial"] and cleared["recovery"]["status"] == "recovered"
    member = event(6, group=GROUP, count=2, effect="operation.completed")
    assert analyzer.analyze(member)["history_partial"]
    assert RootCauseAnalyzer(config).analyze(member)["history_partial"]


def test_operability_reports_fact_and_work_caps_without_silent_decisions(tmp_path):
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer

    data = settings()
    limits = data["root_cause_analysis"]["limits"]
    limits.update(max_retained_facts_per_scope=3, max_comparisons_per_event=1)
    analyzer = RootCauseAnalyzer(load_settings(tmp_path, data))
    first = analyzer.analyze(event())
    assert first["reason"] == "work_limit" and first["recovery"]["reason"] == "work_limit"
    second = analyzer.analyze(event(2, count=2, effect="operation.completed"))
    assert second["history_partial"] and "fact_limit" in second["limitations"]
    assert second["recovery"]["reason"] == "evidence_limit"
    assert analyzer.report()["retained_facts"] == 3 and analyzer.report()["retained_events"] == 1


@pytest.mark.parametrize("stage", ["rule", "state"])
def test_operability_recoverable_error_is_atomic_and_scope_isolated(tmp_path, monkeypatch, caplog, stage):
    from logsense_agent.root_cause import rules
    from logsense_agent.root_cause.analyzer import RootCauseAnalyzer
    from logsense_agent.root_cause.state import AnalysisState, StateFailure

    analyzer = RootCauseAnalyzer(load_settings(tmp_path, recovery_settings()))
    analyzer.analyze(event())
    with monkeypatch.context() as patch:
        def fail(*args, **kwargs):
            exception = rules.RuleFailure if stage == "rule" else StateFailure
            raise exception("private-native-error")
        if stage == "rule":
            patch.setattr(rules, "assess_recovery", fail)
        else:
            patch.setattr(AnalysisState, "commit", fail)
        carrier = analyzer.analyze(event(2, group=OTHER, time="10:09:00"))
    assert carrier["status"] == "not_analyzed" and carrier["reason"] == f"{stage}_failure"
    assert carrier["lifecycle"] == {"expired_scopes": 0, "evicted_scopes": 0}
    assert "private-native-error" not in caplog.text
    original = analyzer.analyze(event(3, count=2, time="10:00:02", effect="operation.completed"))
    assert not original["history_partial"] and original["recovery"]["status"] == "recovered"
