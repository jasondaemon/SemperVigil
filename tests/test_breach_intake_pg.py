from datetime import datetime, timezone
from io import BytesIO
import json

from pypdf import PdfWriter
import pytest

from sempervigil import breach_adapters as adapters, breach_jobs, breach_store, event_attention
from sempervigil.breach_fetch import FetchError, Response
from sempervigil import event_followup, event_followup_editorial as editorial, event_followup_migrate, event_followup_transfer as transfer, event_illustration
from sempervigil.event_dev_preview import EventDraft
from sempervigil.storage import claim_next_job, complete_job, enqueue_job, init_db


def test_breach_repeat_amendment_retry_and_private_pdf(monkeypatch):
    monkeypatch.setenv("SV_ENV", "dev")
    monkeypatch.setenv("SV_BREACH_INTAKE_DEV", "1")
    monkeypatch.setenv("SV_EVENT_ATTENTION_DEV_ENABLED", "1")
    monkeypatch.setenv("SV_EVENT_FOLLOWUP_DEV_ENABLED", "1")
    conn = init_db()
    conn.execute("UPDATE breach_sources SET enabled=true, next_due_at=now() WHERE id='de'")
    conn.commit()
    version = 1
    document_revision = 1
    listing_note = "Original metadata"
    available = True
    source_retrieval = datetime(2026, 12, 6, 10, tzinfo=timezone.utc)

    def make_pdf():
        writer = PdfWriter()
        writer.add_blank_page(width=72, height=72)
        writer.add_metadata({"/Title": f"Fixture PDF {version}.{document_revision}"})
        out = BytesIO()
        writer.write(out)
        return out.getvalue()

    pdf_url = "https://attorneygeneral.delaware.gov/wp-content/uploads/sample-fixture.pdf"

    def fetch(url, kind):
        if kind == "pdf":
            if not available:
                raise FetchError("Authority HTTP 429", transient=True, retry_after=900)
            content = make_pdf()
            media_type = "application/pdf"
        else:
            content = json.dumps([{
                "record_id": "row-intake-fixt.1234", "company_name": "Breach Intake Test Company",
                "date_of_notice": "2026-12-06T00:00:00.000", "de_residents_affected": str(version),
                "listing_note": listing_note,
                "sample_of_notice": {"url": pdf_url},
            }]).encode()
            media_type = "application/json"
        return Response(url, media_type, content, adapters.sha256(content), retrieved_at=source_retrieval)

    monkeypatch.setattr(breach_jobs, "AuthorityFetcher", lambda source: fetch)

    def run(job_id=None, replay_fetch=None, replay_provenance=None):
        if job_id is None:
            job_id = enqueue_job(conn, "breach_check", {"source_id": "de"}, max_attempts=3)
        job = claim_next_job(conn, "test-breach", allowed_types=["breach_check"], allowed_queues=["fetch"])
        assert job.id == job_id
        result = breach_jobs.run_check(conn, job, replay_fetch=replay_fetch, replay_provenance=replay_provenance)
        if not result.get("requeued"):
            assert complete_job(conn, job.id, result=result)
        return result, job.id

    job_ids = breach_jobs.enqueue_due(conn)
    assert len(job_ids) == 1
    assert breach_jobs.enqueue_due(conn) == []
    first, _ = run(job_ids[0])
    repeat, _ = run()
    assert (first["new"], repeat["new"], repeat["changed"]) == (1, 0, 0)
    assert event_attention.pending(conn, "breach")["high_water"] == 1
    evidence = {"source": "de", "key": "row-intake-fixt.1234",
                "digest": conn.execute("SELECT version_sha256 FROM breach_observations ORDER BY id DESC LIMIT 1").fetchone()[0]}
    slug = "breach-transfer-2026-12-06"
    paragraph = {"text": "A reviewed breach transfer fixture.", "citations": [1]}
    draft = EventDraft(title="Breach transfer fixture", summary=paragraph,
                       sections=[{"heading": "Impact", "paragraphs": [paragraph]}],
                       sources=[{"title": "Notice", "url": pdf_url}])
    conn.execute("SAVEPOINT event_export")
    event_followup.register(conn, slug=slug, title=draft.title, organizations=["Fixture"], incidents=["breach transfer"])
    revision = editorial.stage_draft(conn, slug=slug, predecessor=None, author="fixture-writer",
                                     change_kind="initial", change_reason="Transfer fixture", draft=draft)
    editorial.record_review(conn, slug=slug, revision_sha=revision, reviewer="fixture-reviewer", decision="pass",
                            rationale="Verified source and scope")
    packet = transfer.export_review(conn, slug, revision, evidence)
    conn.execute("ROLLBACK TO SAVEPOINT event_export")
    conn.execute("RELEASE SAVEPOINT event_export")
    with monkeypatch.context() as promotion:
        promotion.setenv("SV_ENV", "prod")
        promotion.setenv("SV_EVENT_ATTENTION_PROD_ENABLED", "1")
        promotion.setenv("SV_EVENT_FOLLOWUP_PROD_ENABLED", "1")
        previous = {row[0] for row in conn.execute("SELECT version FROM schema_migrations").fetchall()}
        event_followup_migrate.apply(conn)
        applied = {row[0] for row in conn.execute("SELECT version FROM schema_migrations").fetchall()}
        assert applied == previous | {
            "pg_event_followup_leads_001",
            "pg_breach_report_summary_001",
            "pg_event_attention_breach_advance_001",
        }
        event_followup_migrate.apply(conn)
        assert {row[0] for row in conn.execute("SELECT version FROM schema_migrations").fetchall()} == applied
        with pytest.raises(ValueError, match="expected draft and retained evidence"):
            transfer.import_review(conn, {**packet, "evidence": {**evidence, "digest": "0" * 64}},
                                   revision, packet["draft_sha"])
        for _ in range(2):
            assert transfer.import_review(conn, packet, revision, packet["draft_sha"]) == revision
        assert transfer.export_review(conn, slug, revision, evidence) == packet
        assert conn.execute("SELECT count(*) FROM event_followup_served_reports").fetchone() == (0,)
        promotion.setenv("SV_EVENT_AUTOMATIC_PUBLICATION_ENABLED", "1")
        promotion.setenv("SV_EVENT_ILLUSTRATIONS_PROD_ENABLED", "1")
        assert editorial.approved_candidates(conn) == [(slug, revision)]
        event_illustration.stage_approved(conn)
        event_illustration.stage_approved(conn)
        event_illustration.request_approved_publication(conn)
        assert conn.execute("SELECT count(*) FROM articles WHERE source_id=%s", (event_illustration.SOURCE_ID,)).fetchone() == (1,)
    conn.commit()
    version = 2
    amendment, _ = run()
    assert amendment["changed"] == 1
    assert event_attention.pending(conn, "breach")["high_water"] == 2
    notices = breach_store.list_notices(
        conn, source="de", q="breach intake test", date_from="2026-12-06",
        extraction_status="ocr_needed", limit=1,
    )
    assert notices["total"] == 1
    notice_id = notices["items"][0]["id"]
    details = breach_store.get_notice(conn, notice_id)
    assert (len(details["observations"]), len(details["documents"])) == (2, 2)
    doc_id = details["documents"][0]["id"]
    document = breach_store.get_document(conn, doc_id)
    assert document["pages"] == [{"page": 1, "text": "", "has_embedded_text": False, "text_truncated": False}]
    assert datetime.fromisoformat(document["retrieved_at"]) == source_retrieval
    assert document["transport"] == "https"
    assert breach_store.get_document_pdf(conn, doc_id) == make_pdf()
    assert breach_store.get_document_pdf(conn, 0) is None
    schedule = "SELECT next_due_at, last_success_at FROM breach_sources WHERE id='de'"
    before = conn.execute(schedule).fetchone()
    capture = {"manifest_sha256": "a" * 64, "responses": [{"retrieved_at": source_retrieval.isoformat()}]}
    replay, _ = run(replay_fetch=fetch, replay_provenance=capture)
    assert replay["transport"] == "operator_replay" and replay["capture"] == capture
    assert replay["changed"] == 0
    assert conn.execute(schedule).fetchone() == before
    available = False
    retry, job_id = run()
    assert retry["requeued"] and retry["attempt"] == 2
    assert breach_store.get_notice(conn, notice_id)["extraction_status"] == "fetch_failed"
    assert breach_store.get_document(conn, doc_id)["ocr_needed"] is True
    queued = conn.execute("SELECT status, available_at::timestamptz > now() FROM jobs WHERE id=%s",
                          (job_id,)).fetchone()
    assert queued == ("queued", True)
    de = next(row for row in breach_store.list_sources(conn)["items"] if row["id"] == "de")
    assert (de["document_count"], de["ocr_needed_count"]) == (2, 2)
    assert de["last_check"]["status"] == "degraded"
    assert event_attention.pending(conn, "breach")["high_water"] == 2

    available = True
    run()  # Restore the previously retrieved PDF after the transient failure.
    listing_note = "Listing-only metadata changed"
    assert run()[0]["changed"] == 1
    assert event_attention.pending(conn, "breach")["high_water"] == 2
    document_revision = 2
    assert run()[0]["changed"] == 1
    assert event_attention.pending(conn, "breach")["high_water"] == 3
    version = 3
    assert run(replay_fetch=fetch, replay_provenance=capture)[0]["changed"] == 1
    assert event_attention.pending(conn, "breach")["high_water"] == 3
    conn.close()


def test_report_date_filter_uses_discrete_days_and_interval_overlap():
    conn = init_db()
    cases = (
        ('ca', 'date-fixture-a', [{'field': 'incident_listed_dates', 'value': ['2026-10-05', '2026-10-12']}]),
        ('ca', 'date-fixture-b', [{'field': 'incident_listed_date', 'value': '2026-10-09'}]),
        ('wa', 'date-fixture-c', [{'field': 'incident_start_date', 'value': '2026-10-05'},
                                  {'field': 'incident_end_date', 'value': '2026-10-12'}]),
        ('vt', 'date-fixture-d', [{'field': 'reported_to_authority', 'value': '2026-10-08'}]),
    )
    for source, key, facts in cases:
        conn.execute("""
            INSERT INTO breach_notices (source_id, authority_record_key, organization, organization_role,
                detail_url, reported_date, date_kind, facts, extraction_status)
            VALUES (%s, %s, 'Breach Date Fixture', 'notifier', 'https://example.gov', '2026-11-01',
                'reported_to_authority', %s::jsonb, 'not_applicable')
        """, (source, key, json.dumps(facts)))
    query = {'q': 'Breach Date Fixture', 'date_from': '2026-11-01'}
    result = breach_store.list_notices(conn, **query, breach_from='2026-10-08', breach_to='2026-10-08')
    assert result['total'] == 1 and result['items'][0]['authority_record_key'] == 'date-fixture-c'
    assert result['items'][0]['breach_dates'] == [{'from_date': '2026-10-05', 'through_date': '2026-10-12'}]
    result = breach_store.list_notices(conn, **query, breach_to='2026-10-12', breach_from='2026-10-12')
    assert result['total'] == 2
    assert {item['authority_record_key'] for item in result['items']} == {'date-fixture-a', 'date-fixture-c'}
    ca = breach_store.list_notices(conn, **query, source='ca', limit=1, offset=1)
    assert ca['total'] == 2 and ca['items'][0]['authority_record_key'] == 'date-fixture-a'
    assert breach_store.get_notice(conn, ca['items'][0]['id'])['breach_dates'] == [
        {'from_date': '2026-10-05', 'through_date': '2026-10-05'},
        {'from_date': '2026-10-12', 'through_date': '2026-10-12'},
    ]
    conn.close()
