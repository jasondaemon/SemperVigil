import json
import logging
import sys

import pytest

from sempervigil import breach_adapters, breach_jobs, breach_reports, breach_summary, event_followup_migrate, openai_budget, worker
from sempervigil.breach_fetch import Response
from sempervigil.llm import router
from sempervigil.services import inference_config
from sempervigil.storage import claim_next_job, complete_job, enqueue_job, init_db


@pytest.mark.parametrize("notice_text", [False, True], ids=["legacy", "notice-text"])
def test_breach_summary_admission_render_and_material_revision(monkeypatch, tmp_path, notice_text):
    # Distinct source IDs are unnecessary because CI runs this fixture on disposable PostgreSQL.
    suffix = "5678" if notice_text else "1234"
    organization = f"Breach Summary Fixture {suffix}"
    for name in ("SV_BREACH_INTAKE_DEV", "SV_BREACH_REPORTS_ENABLED", "SV_BREACH_SUMMARY_ENABLED",
                 "SV_EVENT_ATTENTION_DEV_ENABLED", "SV_EVENT_FOLLOWUP_DEV_ENABLED"):
        monkeypatch.setenv(name, "1")
    monkeypatch.setenv("SV_ENV", "dev")
    conn = init_db()
    event_followup_migrate.apply(conn)
    previous = inference_config.get_current(conn, breach_summary.STAGE)
    configured = inference_config.create_draft(conn, breach_summary.STAGE, {
        "prompt": {"system_template": breach_summary.PROMPT, "user_template": "{{input}}"},
        "profile": {"params": {"max_completion_tokens": 128}}, "schema": (breach_summary.OUTPUT_SCHEMA if notice_text else
                   {"type": "object", "required": ["fact_ids"], "properties": {"fact_ids": {"type": "array"}}}),
        "route": {"attempts": [{"provider": {"id": "test", "type": "openai_compatible"},
                                "model": {"model_name": "gpt-6-luna"}}]},
    }, actor="fixture")
    revision = configured["revision_id"]
    inference_config.activate(conn, breach_summary.STAGE, revision,
                              expected_current=previous,
                              actor="fixture", reason="stub-only fixture")
    conn.execute("UPDATE breach_sources SET enabled=true WHERE id='de'")
    conn.commit()
    count = 7

    def fetch(url, kind):
        if kind == "pdf":
            body = f"%PDF-fixture-{suffix}".encode()
            return Response(url, "application/pdf", body, breach_adapters.sha256(body))
        row = {"record_id": f"row-summary-fixt.{suffix}", "company_name": organization,
               "date_of_notice": "2026-12-06T00:00:00.000", "de_residents_affected": str(count)}
        if notice_text:
            row["sample_of_notice"] = {"url": "https://data.delaware.gov/notice.pdf"}
        body = json.dumps([row]).encode()
        return Response(url, "application/json", body, breach_adapters.sha256(body))

    def check():
        enqueue_job(conn, "breach_check", {"source_id": "de"})
        job = claim_next_job(conn, "summary-collector", allowed_types=["breach_check"], allowed_queues=["fetch"])
        assert complete_job(conn, job.id, result=breach_jobs.run_check(conn, job))

    monkeypatch.setattr(breach_jobs, "AuthorityFetcher", lambda *_: fetch)
    monkeypatch.setattr(breach_jobs, "_extract_pdf", lambda *_: {
        "extraction_status": "partial_text", "page_count": 1,
        "pages": [{"text": "The investigation found that an unauthorized party copied insurance records. "
                            "For information please call 555-555-0110."}],
    })
    monkeypatch.setattr(openai_budget, "configured_cap", lambda: 90)
    requests = []

    def inference(_conn, config, text, *, job_id):
        assert config["revision_id"] == revision
        requests.append(job_id)
        assert "private" not in text
        if notice_text:
            assert "copied insurance records" in text
            assert "555-555-0110" not in text
            assert json.loads(text)["notice_body"]
            return {"schema_valid": True, "parsed": {
                "summary": "The filer says its investigation found that insurance records were copied without permission."
            }}
        return {"schema_valid": True, "parsed": {"fact_ids": [1]}}

    monkeypatch.setattr(router, "run_inference_revision", inference)
    check()
    check()
    notice_id = conn.execute("SELECT id FROM breach_notices WHERE organization=%s", (organization,)).fetchone()[0]
    assert breach_summary.read(conn, notice_id, revision)["status"] == "pending"
    completed = []

    def launch(worker_id, allowed_types, *, queue_name, lease_seconds):
        assert allowed_types == [breach_summary.JOB_TYPE]
        assert queue_name == "llm_local"
        job = claim_next_job(conn, worker_id, allowed_types=allowed_types, allowed_queues=[queue_name],
                             lease_seconds=lease_seconds)
        assert job is not None
        result = worker.run_claimed_job(conn, None, job, logging.getLogger("summary-fixture"))
        assert complete_job(conn, job.id, result=result)
        completed.append(job.id)
        return 0

    monkeypatch.setattr(worker, "run_once", launch)
    monkeypatch.setattr(sys, "argv", ["sempervigil-worker", "--once", "--worker-id", "summary-worker",
                                   "--queue", "llm_local", "--only-job-types", breach_summary.JOB_TYPE])
    assert worker.main() == 0
    assert requests == completed and len(completed) == 1
    expected = "insurance records were copied without permission" if notice_text else "7 affected DE residents"
    assert expected in breach_summary.read(conn, notice_id, revision)["summary"]
    breach_reports.prepare_site(conn, tmp_path)
    public_file = next(path for path in (tmp_path / "content/breach-reports/filings").glob("de-*.md")
                       if json.loads(path.read_text())["title"] == organization)
    rendered = json.loads(public_file.read_text())
    assert rendered["summary_status"] == "ready"
    assert expected in rendered["summary"]
    if notice_text:
        assert "partial" in rendered["document_status"].lower()
        assert "evidence" not in rendered
        assert "unauthorized party" not in rendered["summary"]

    count = 11
    check()
    assert breach_summary.read(conn, notice_id, revision) == {"summary": None, "status": "pending"}
    breach_reports.prepare_site(conn, tmp_path)
    fallback = json.loads(public_file.read_text())
    assert fallback["summary_status"] == "pending"
    assert expected not in fallback["summary"]
    assert fallback["filing_url"].startswith(breach_adapters.DE_API + "?")
    assert f"row-summary-fixt.{suffix}" in fallback["filing_url"]
    pending = claim_next_job(conn, "fixture-cleanup", allowed_types=[breach_summary.JOB_TYPE],
                             allowed_queues=["llm_local"])
    assert pending is not None and pending.payload["notice_id"] == notice_id
    assert complete_job(conn, pending.id, result={"fixture_cleanup": True})
