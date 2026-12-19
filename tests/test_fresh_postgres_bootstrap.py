from hashlib import sha256

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from sempervigil import openai_budget, research_editorial
from sempervigil.admin_workspace_api import router
from sempervigil.research_arxiv_store import daily_activity, get_snapshot, latest_decision, list_snapshots, store_snapshot
from sempervigil.storage import enqueue_job, get_article_by_id, init_db
from sempervigil.worker import _is_public_feed_article


def test_fresh_database_reaches_current_queue_schema():
    conn = init_db()
    columns = {
        row[0]
        for row in conn.execute(
            """
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'jobs'
            """
        ).fetchall()
    }
    assert {"queue_name", "available_at", "lease_expires_at"} <= columns
    assert conn.execute(
        "SELECT 1 FROM schema_migrations WHERE version = %s",
        ("pg_jobs_stage_035",),
    ).fetchone()


def test_usage_reports_settled_provider_metrics(monkeypatch):
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    stage = "fixture_usage_summary"
    init_db().close()
    call_id = openai_budget.reserve(
        {"model": "gpt-6-luna", "messages": [], "max_completion_tokens": 100}, stage
    )
    openai_budget.finish(call_id, {"id": f"fixture-{call_id}", "usage": {
        "prompt_tokens": 16, "completion_tokens": 8,
        "prompt_tokens_details": {"cached_tokens": 0},
        "completion_tokens_details": {"reasoning_tokens": 2},
    }}, job_id="fixture-job", duration_ms=115)
    app = FastAPI()
    app.include_router(router(lambda: None, init_db))
    response = TestClient(app).get("/api/v1/admin-workspace/usage?hours=1")
    assert response.status_code == 200
    call = next(row for row in response.json()["calls"] if row["id"] == call_id)
    assert call["status"] == "charged"
    assert call["measurement_source"] == "canonical_budget_ledger"
    assert call["usage"] == {
        "input_tokens": 16, "output_tokens": 8, "cached_tokens": 0,
        "reasoning_tokens": 2, "job_id": "fixture-job", "duration_ms": 115,
    }


def test_research_snapshots_keep_exact_versions_and_hide_passages_in_list():
    conn = init_db()
    try:
        p = {"paper": {"version": "2612.05999v1"}, "status": "metadata_only"}
        original = store_snapshot(conn, p)
        assert original == store_snapshot(conn, p)
        revised = {**p, "status": "html_ready", "passages": [{"id": "p0001", "text": "Example"}]}
        digest = store_snapshot(conn, revised)
        assert get_snapshot(conn, original) == p
        assert get_snapshot(conn, digest) == revised
        assert list_snapshots(conn) == [(digest, {**p, "status": "html_ready"})]
        # Historically retained HTML may predate the editorial decision.
        rejected = {"status": "rejected", "score": -6, "reason": "Audience scope"}
        assessment = store_snapshot(conn, {**p, "decision": rejected})
        assert assessment != digest
        assert latest_decision(conn, "2612.05999v1") == rejected
        assert list_snapshots(conn) == [(digest, {**p, "status": "html_ready", "decision": rejected})]
        assert get_snapshot(conn, digest) == revised
    finally:
        conn.close()
from datetime import datetime, timezone
import json



def test_research_activity_counts_recorded_outcomes_by_utc_day():
    conn = init_db()
    now = datetime.now(timezone.utc)
    try:
        for job_type, status, result in [
            ("research_arxiv_discover", "succeeded", {"checked": 5, "records": 3}),
            ("research_arxiv_discover", "failed", {}),
            ("research_arxiv_acquire", "succeeded", {"status": "html_ready"}),
            ("research_arxiv_acquire", "succeeded", {"status": "html_unavailable"}),
            ("research_arxiv_acquire", "succeeded", {"status": "no_eligible_paper"}),
        ]:
            job = enqueue_job(conn, job_type, None, commit=False)
            conn.execute("UPDATE jobs SET status = %s, result_json = %s, finished_at = %s WHERE id = %s",
                         (status, json.dumps(result), now.isoformat(), job))
        newest, previous = daily_activity(conn, now.date(), 2)
        assert newest["day"] == now.date().isoformat()
        assert newest["checked"] == 5
        assert newest["success"] == 1
        assert newest["failure"] == 1
        assert newest["discovery_failures"] == 1
        assert previous["checked"] == 0
    finally:
        conn.rollback()
        conn.close()


def test_research_report_requires_image_and_explicit_release(monkeypatch):
    conn = init_db()
    try:
        passages = [{"id": "p0001", "section": "Results", "text": "A controlled benchmark."}]
        snapshot = store_snapshot(conn, {
            "paper": {"paper_id": "2612.77777", "version": "2612.77777v1",
                      "title": "Research paper", "authors": ["Author"]},
            "status": "html_ready", "decision": {"status": "selected"}, "passages": passages,
            "passages_sha256": sha256(json.dumps(passages, sort_keys=True, ensure_ascii=False).encode()).hexdigest(),
        })
        point = {"text": "A controlled benchmark", "passage_ids": ["p0001"]}
        draft = research_editorial.save_distillation(conn, research_editorial.Distillation(
            snapshot_sha256=snapshot, title="Editorial title", findings=[point], applicability=[point],
            limitations=[point],
        ))
        report = research_editorial.stage_report(conn, draft["draft_sha256"])
        article_id = report["article_id"]
        assert research_editorial.stage_report(conn, draft["draft_sha256"]) == report
        assert any(row["id"] == article_id for row in research_editorial.pending_illustration_rows(conn))
        assert not _is_public_feed_article(get_article_by_id(conn, article_id))
        with pytest.raises(ValueError, match="illustration must be ready"):
            research_editorial.release_report(conn, article_id)
        conn.rollback()
        monkeypatch.setattr(research_editorial, "image_ready", lambda conn, key: key == article_id)
        assert research_editorial.release_report(conn, article_id)["status"] == "approved_for_publication"
        assert _is_public_feed_article(get_article_by_id(conn, article_id))
    finally:
        conn.close()
