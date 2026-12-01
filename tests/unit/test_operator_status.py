import logging
from time import time_ns

import pytest

from logsense_agent.operator.status import Sample, pipeline_status, read_stage_report
from logsense_agent.stream_runtime import StageReport

_SECOND = 1_000_000
_NOW = 100 * _SECOND


@pytest.mark.parametrize(("backlog", "expected"), [(0, "idle"), (2, "backlogged")])
def test_fresh_progress_distinguishes_idle_and_backlog_and_derives_rate(backlog, expected):
    prior = Sample(_NOW - 5 * _SECOND, "one", {"received": 4}, {0: 4}, {0: 4}, None)
    sample = Sample(_NOW, "one", {"received": 9}, {0: 9}, {0: 9 + backlog}, _NOW)
    result = pipeline_status(sample, prior, _NOW, "r1")
    assert result["ready"] is True
    assert result["activity"] == expected
    metrics = {entry["name"]: entry for entry in result["measurements"]}
    assert metrics["offset_backlog"]["value"] == backlog
    assert metrics["processing_rate"]["value"] == 1
    assert result["active_revisions"] == {"operator": "r1"}


def test_start_stop_dependency_loss_stale_and_recovery_are_not_application_findings():
    starting = pipeline_status(None, None, _NOW, None)
    assert starting["live"] is True and starting["ready"] is False
    assert starting["activity"] == "starting"
    sample = Sample(_NOW, "one", {"received": 9}, {0: 9}, {0: 9}, _NOW)
    boundary = pipeline_status(sample, None, _NOW + 15 * _SECOND, "r1")
    assert boundary["ready"] is True
    stale = pipeline_status(sample, None, _NOW + 15 * _SECOND + 1, "r1")
    assert stale["ready"] is False
    assert all("value" not in metric for metric in stale["measurements"])
    degraded = pipeline_status(sample, None, _NOW, "r1", failure=("kafka", "watermarks_unavailable"))
    assert degraded["live"] is True and degraded["ready"] is False
    assert degraded["failure"] == {"operation": "kafka", "category": "watermarks_unavailable"}
    assert "findings" not in degraded
    assert pipeline_status(sample, None, _NOW, "r1", phase="draining")["ready"] is False
    assert pipeline_status(sample, None, _NOW, "r1")["ready"] is True


def test_counter_reset_does_not_invent_zero_rate():
    prior = Sample(_NOW - 5 * _SECOND, "one", {"received": 10}, {0: 10}, {0: 10}, None)
    restarted = Sample(_NOW, "two", {"received": 0}, {0: 10}, {0: 10}, None)
    result = pipeline_status(restarted, prior, _NOW, "r1")
    rate = next(metric for metric in result["measurements"] if metric["name"] == "processing_rate")
    assert rate["availability"] == "unavailable"
    assert "value" not in rate


def test_stage_reports_publish_only_supported_metrics_and_do_not_mix_with_findings(tmp_path):
    report_file = tmp_path / "stage-status.json"
    reporter = StageReport(report_file, logging.getLogger(__name__), {"max_active_scopes": 4})
    reporter.submit("running", {"received": 4, "active_scopes": 2, "do_not_expose": 5}, None)
    reporter.close()
    component, metrics = read_stage_report(report_file, time_ns() // 1000, "root-cause")
    assert component["live"] is True
    assert {m["name"]: m["value"] for m in metrics} == {"received": 4, "active_scopes": 2, "max_active_scopes": 4}
