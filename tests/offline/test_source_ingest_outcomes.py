import logging
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from sempervigil import ingest, worker

pytestmark = pytest.mark.offline


def source_result(status):
    return ingest.SourceResult(
        source_id="source", status=status, http_status=200 if status == "ok" else 503,
        found_count=0, accepted_count=0, skipped_duplicates=0, skipped_filters=0,
        skipped_missing_url=0, already_seen_count=0,
        error=None if status == "ok" else "proxy CONNECT 503", articles=[], decisions=[], raw_entry=None,
    )


@pytest.mark.parametrize("statuses,expected", [(("ok", "error"), "ok"), (("error", "error"), "error")])
def test_failed_fallback_does_not_hide_successful_empty_tactic(monkeypatch, statuses, expected):
    source = SimpleNamespace(id="source", name="Source", kind="rss", overrides={})
    tactics = [SimpleNamespace(tactic_type="rss"), SimpleNamespace(tactic_type="html_index")]
    monkeypatch.setattr(ingest, "list_tactics", lambda *_args: tactics)
    monkeypatch.setattr(ingest, "_run_tactic", Mock(side_effect=[
        (source_result(status), {"status": status}) for status in statuses
    ]))
    result = ingest.process_source(source, None, logging.getLogger(__name__), None)
    assert result.status == expected
    assert result.notes == [{"status": status} for status in statuses]


def test_claimed_ingest_reports_failure_after_recording_source_outcome(monkeypatch):
    source = SimpleNamespace(id="source", name="Source", enabled=True, pause_until=None,
                             default_frequency_minutes=30)
    job = SimpleNamespace(id="job", job_type="ingest_source", payload={"source_id": "source"})
    conn = Mock()
    monkeypatch.setattr(worker, "get_source", lambda *_args: source)
    monkeypatch.setattr(worker, "process_source", lambda *_args: source_result("error"))
    for name in ("_log_job_claimed", "mark_source_ingest_started", "record_source_run",
                 "insert_source_health_event", "_maybe_pause_source", "finalize_source_ingest_state",
                 "fail_job", "complete_job"):
        monkeypatch.setattr(worker, name, Mock())
    monkeypatch.setattr(worker, "_job_context_fields", lambda *_args: {})
    monkeypatch.setattr(worker, "is_job_canceled", lambda *_args: False)

    def fail(*_args):
        assert worker.record_source_run.call_args.kwargs["error"] == "proxy CONNECT 503"
        assert worker.record_source_run.call_args.kwargs["status"] == "error"
        assert worker.insert_source_health_event.call_args.kwargs["ok"] is False
        assert worker.finalize_source_ingest_state.call_args.kwargs["job_id"] == job.id
        return True

    worker.fail_job.side_effect = fail
    assert worker._process_claimed_job(conn, None, job, logging.getLogger(__name__)) == 1
    worker.fail_job.assert_called_once_with(conn, job.id, "source_ingest_failed")
    worker.complete_job.assert_not_called()
