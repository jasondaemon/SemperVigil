"""Exercise the private API against the repository's PostgreSQL schema."""
import os
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
import psycopg
import pytest

from sempervigil import admin_content_api, migrations_pg, storage
from sempervigil.db import DBConn
from sempervigil.event_publication_store import SCHEMA as PUBLICATION_SCHEMA

PREFIX = "/api/v1/admin-workspace/content"
NOW = "2026-11-26T01:00:00Z"
AUTH = {"x-test-admin": "yes"}


@pytest.fixture
def content():
    url = os.environ["SV_TEST_DB_URL"]
    schema = f"content_test_{uuid4().hex}"
    with psycopg.connect(url, autocommit=True) as root:
        root.execute(f"CREATE SCHEMA {schema}")
        try:
            def connect():
                return DBConn(psycopg.connect(url, options=f"-c search_path={schema}"), "postgres")

            setup = connect()
            try:
                migrations_pg._bootstrap_schema(setup)
                migrations_pg._migrate_jobs_stage_fields(setup)
                migrations_pg._migrate_events_publish_fields(setup)
                migrations_pg._migrate_article_evidence_revisions(setup)
                migrations_pg._migrate_incident_candidates(setup)
                migrations_pg._migrate_event_ledger_revisions(setup)
                migrations_pg._migrate_event_ledger_compositions(setup)
                setup.execute(PUBLICATION_SCHEMA)
                setup.execute(
                    "INSERT INTO sources(id,name,created_at,updated_at) VALUES ('a','Source',%s,%s)",
                    (NOW, NOW),
                )
                setup.execute("""
                    INSERT INTO articles(id,source_id,stable_id,original_url,normalized_url,title,
                                         ingested_at,created_at,updated_at)
                    SELECT n, 'a', n::text, 'https://example.test/' || n,
                           'https://example.test/' || n,
                           'Article ' || n || CASE WHEN n < 4 THEN ' 100%%' ELSE '' END,
                           %s,%s,%s
                    FROM generate_series(1,4) n
                """, (NOW, NOW, NOW))
                storage.update_article_summary(
                    setup, 1, summary_llm='{"summary":"Stored summary","bullets":["Point"]}',
                    summary_model="stored-model", summary_generated_at=NOW, summary_error=None,
                )
                storage.record_article_enrichment_error(
                    setup, 1, kind="summary", error="private failure text"
                )
                storage.update_article_content(
                    setup, 1, content_text="A short teaser", content_html=None,
                    content_fetched_at=NOW, content_error=None, has_full_content=False,
                )
                storage.update_article_content(
                    setup, 2, content_text=None, content_html=None,
                    content_fetched_at=NOW, content_error="stale_older_than_week", has_full_content=False,
                )
                setup.execute("""
                    UPDATE articles SET summary_llm=E' \t', article_products_checked_at=%s,
                        article_threat_actors_checked_at=%s WHERE id=2
                """, (NOW, NOW))
                setup.execute("""
                    UPDATE articles SET extracted_text_path='/fixture/legacy.txt', has_full_content=1
                    WHERE id=3
                """)
                setup.execute("""
                    INSERT INTO jobs(id, job_type, status, payload_json, requested_at,
                                     started_at, finished_at, lease_expires_at, error)
                    VALUES
                        ('refresh', 'summarize_article_llm', 'queued',
                         '{"article_id": "1", "secret": "fixture-secret"}', %s, NULL, NULL, NULL, NULL),
                        ('working', 'fetch_article_content', 'running',
                         '{"article_id":1}', %s, %s, NULL, '2999-01-01T00:00:00Z', NULL),
                        ('retry', 'fetch_article_content', 'queued',
                         '{"article_id":1}', '2026-11-26T01:01:00Z', NULL, NULL, NULL, NULL),
                        ('failed', 'article_enrich_products', 'failed',
                         '{"article_id":1}', %s, NULL, %s, NULL, 'raw error fixture-secret'),
                        ('older', 'article_enrich_threat_actors', 'failed',
                         '{"article_id":1}', '2026-11-25T01:00:00Z', NULL, %s, NULL, 'http_429'),
                        ('newer', 'article_enrich_threat_actors', 'succeeded',
                         '{"article_id":1}', %s, NULL, %s, NULL, NULL),
                        ('expired', 'article_enrich_threat_actors', 'running',
                         '{"article_id":4}', %s, %s, NULL, '2000-01-01T00:00:00Z', NULL),
                        ('different', 'fetch_article_content', 'queued',
                         '{"article_id":11}', %s, NULL, NULL, NULL, NULL),
                        ('nested', 'fetch_article_content', 'queued',
                         '{"option":{"article_id":3}}', %s, NULL, NULL, NULL, NULL),
                        ('malformed', 'fetch_article_content', 'queued',
                         '{"article_id":3', %s, NULL, NULL, NULL, NULL),
                        ('context', 'summarize_article_context_llm', 'running',
                         '{"article_id":2}', %s, %s, NULL, NULL, NULL)
                """, (NOW,) * 15)
                setup.execute("INSERT INTO vendors(id,name_norm,display_name,created_at) VALUES (1,'v','V',%s)", (NOW,))
                setup.execute("""
                    INSERT INTO products(id,vendor_id,name_norm,display_name,product_key,created_at)
                    VALUES (1,1,'p','P','v:p',%s)
                """, (NOW,))
                setup.execute("INSERT INTO article_products(article_id,product_id,created_at) VALUES (3,1,%s)", (NOW,))
                setup.execute("INSERT INTO article_tags(article_id,tag) VALUES (1,'Briefing'), (2,'Briefing'), (4,'other')")
                setup.execute("UPDATE articles SET meta_json=%s WHERE id=1", ('{"suppressed":true}',))
                setup.execute("""
                    INSERT INTO threat_actors(id,actor_key,display_name,actor_type,created_at,updated_at)
                    VALUES (1,'actor','Actor','unknown',%s,%s)
                """, (NOW, NOW))
                setup.execute("INSERT INTO article_threat_actors(article_id,actor_id) VALUES (3,1)")
                setup.execute("""
                    INSERT INTO cves(cve_id,updated_at,preferred_base_severity,description_text,
                                     epss_score,epss_checked_at,kev_checked_at)
                    VALUES ('CVE-2026-1111',%s,'HIGH','Stored description',0,%s,%s),
                           ('CVE-2026-2222',%s,'LOW',NULL,NULL,NULL,NULL)
                """, (NOW, NOW, NOW, NOW))
                setup.execute("INSERT INTO cve_products(cve_id,product_id,created_at) VALUES ('CVE-2026-1111',1,%s)", (NOW,))
                setup.execute("""
                    INSERT INTO events(id,kind,title,summary,event_key,visibility,
                                       last_seen_at,first_seen_at,created_at,updated_at)
                    VALUES ('managed','incident','Managed event','Stored event summary',
                            'event-ledger:fixture','active',%s,%s,%s,%s),
                           ('legacy','incident','Legacy event',NULL,NULL,'suppressed',%s,%s,%s,%s)
                """, (NOW,) * 8)
                setup.execute("""
                    INSERT INTO event_articles(event_id,article_id,added_by,created_at)
                    VALUES ('managed',1,'fixture',%s)
                """, (NOW,))
                setup.commit()
            finally:
                setup.close()

            def authorize(request: Request):
                if request.headers.get("x-test-admin") != "yes":
                    raise HTTPException(403)

            def request_connect():
                conn = psycopg.connect(url, options=f"-c search_path={schema}")
                connections.append(conn)
                return conn

            connections = []
            app = FastAPI()
            app.include_router(admin_content_api.router(authorize, request_connect, prefix=PREFIX))
            with TestClient(app) as client:
                yield client, connections
        finally:
            root.execute(f"DROP SCHEMA {schema} CASCADE")


def test_article_states_match_counts_filters_and_details(content):
    client, connections = content
    assert client.get(f"{PREFIX}/articles").status_code == 403
    assert connections == []
    response = client.get(f"{PREFIX}/articles", params={"page_size": 2}, headers=AUTH)
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    result = response.json()
    assert result["total"] == 4
    assert [row["id"] for row in result["items"]] == [4, 3]
    assert result["counts"]["fetch"] == {
        "available": 1, "partial": 1, "missing": 1, "checked_none": 0, "error": 1,
    }
    assert result["counts"]["summary"]["error"] == 1
    assert result["counts"]["summary"]["missing"] == 3
    assert client.get(f"{PREFIX}/articles", params={"query": "%"}, headers=AUTH).json()["total"] == 3

    for component in ("products", "actors"):
        filtered = client.get(f"{PREFIX}/articles", headers=AUTH, params={
            "component": component, "state": "checked_none", "source_id": "a", "query": "%",
        }).json()
        assert filtered["total"] == filtered["counts"][component]["checked_none"] == 1
        row, = filtered["items"]
        assert row["id"] == 2
        assert row["components"][component]["recorded_at"] == NOW
        assert row["components"][component]["has_result"] is False
        assert row["components"]["fetch"]["error_kind"] == "stale_older_than_week"
        assert result["items"][1]["components"][component]["state"] == "available"

    article = client.get(f"{PREFIX}/articles/1", headers=AUTH).json()
    assert article["summary"] == "Stored summary"
    assert article["summary_bullets"] == ["Point"]
    assert article["components"]["summary"] == {
        "state": "error", "has_result": True, "model": "stored-model",
        "recorded_at": NOW, "error_kind": "other",
        "activity": {"state": "queued", "recorded_at": NOW, "error_kind": None},
        "freshness": None, "applicability": None,
    }
    assert all(conn.closed for conn in connections)


def test_article_tags_and_suppression_share_list_count_and_detail_predicates(content):
    client, _ = content
    endpoint = f"{PREFIX}/articles"
    params = {"tag": "briefing", "page_size": 1}
    first = client.get(endpoint, params=params, headers=AUTH).json()
    second = client.get(endpoint, params={**params, "page": 2}, headers=AUTH).json()
    assert first["total"] == second["total"] == 2
    assert [first["items"][0]["id"], second["items"][0]["id"]] == [2, 1]
    filtered = client.get(endpoint, params={**params, "visibility_filter": "suppressed"}, headers=AUTH).json()
    assert filtered["total"] == 1
    assert filtered["items"][0]["id"] == 1
    detail = client.get(f"{endpoint}/1", headers=AUTH).json()
    assert detail["tags"] == ["Briefing"]
    assert detail["verified_public_tags"] is None
    assert detail["suppressed"] is True
    assert detail["has_fetched_text"] is True
    assert detail["publication_reason"] == "manually_suppressed"
    assert "publication_reason" not in first["items"][0]
    assert "A short teaser" not in str(detail)


def test_cve_product_vendor_and_kev_filters_combine(content):
    client, _ = content
    endpoint = f"{PREFIX}/cves"
    match = client.get(endpoint, params={"product": "p", "vendor": "v", "severity": "high",
                                        "kev": "not_listed", "page_size": 1}, headers=AUTH).json()
    assert match["total"] == 1
    assert match["items"][0]["cve_id"] == "CVE-2026-1111"
    assert client.get(endpoint, params={"product": "%"}, headers=AUTH).json()["total"] == 0
    assert client.get(endpoint, params={"vendor": "wrong"}, headers=AUTH).json()["total"] == 0
    unchecked = client.get(endpoint, params={"kev": "unchecked"}, headers=AUTH).json()
    assert unchecked["total"] == 1 and unchecked["items"][0]["cve_id"] == "CVE-2026-2222"


def test_summary_coverage_totals_match_filtered_article_lists(content, monkeypatch):
    client, _ = content
    endpoint = f"{PREFIX}/articles"
    monkeypatch.setattr(admin_content_api, "_summary_cutoff", lambda: "2026-11-25")
    counts = client.get(f"{endpoint}/summary-coverage", headers=AUTH).json()
    assert counts == {"actionable": 3, "historical": 0, "all": 3}
    monkeypatch.setattr(admin_content_api, "_summary_cutoff", lambda: "2026-11-27")
    counts = client.get(f"{endpoint}/summary-coverage", headers=AUTH).json()
    assert counts["historical"] > 0
    assert counts["all"] == counts["actionable"] + counts["historical"]
    for scope, count in counts.items():
        result = client.get(endpoint, params={"summary_scope": scope, "source_id": "a"}, headers=AUTH)
        assert result.status_code == 200, result.text
        assert result.json()["total"] == count


def test_article_activity_is_separate_safe_and_consistent(content):
    client, _ = content
    response = client.get(f"{PREFIX}/articles", headers=AUTH)
    assert response.status_code == 200, response.text
    assert "fixture-secret" not in response.text
    assert "has_fetched_text" not in response.text
    by_id = {row["id"]: row["components"] for row in response.json()["items"]}
    first = by_id[1]
    assert first["summary"]["has_result"] is True
    assert first["summary"]["activity"]["state"] == "queued"
    assert first["fetch"]["state"] == "partial"
    assert first["fetch"]["activity"] == {"state": "running", "recorded_at": NOW, "error_kind": None}
    assert first["products"]["state"] == "missing"
    assert first["products"]["activity"] == {"state": "failed", "recorded_at": NOW, "error_kind": "other"}
    assert first["actors"]["activity"] is None
    assert by_id[2]["fetch"]["freshness"] == "fetch_marked_stale"
    assert by_id[2]["summary"]["activity"] is None
    assert by_id[2]["products"]["applicability"] is None
    assert by_id[3]["fetch"]["activity"] is None
    assert by_id[4]["products"]["applicability"] == "requires_fetched_text"
    assert by_id[4]["actors"]["activity"]["state"] == "lease_expired"

    detail = client.get(f"{PREFIX}/articles/1", headers=AUTH)
    assert detail.json()["components"] == first
    assert "fixture-secret" not in detail.text


def test_cve_and_event_projections(content):
    client, _ = content
    cves = client.get(f"{PREFIX}/cves", headers=AUTH, params={
        "query": "1111", "severity": "high", "component": "kev", "state": "checked_none",
    }).json()
    row, = cves["items"]
    assert cves["total"] == cves["counts"]["kev"]["checked_none"] == 1
    assert row["epss_score"] == 0
    assert row["components"]["epss"]["state"] == "available"
    assert client.get(f"{PREFIX}/cves/cve-2026-1111", headers=AUTH).json()["description"] == "Stored description"

    events = client.get(f"{PREFIX}/events", headers=AUTH, params={
        "visibility": "active", "component": "articles", "state": "available",
    }).json()
    row, = events["items"]
    assert events["total"] == events["counts"]["articles"]["available"] == 1
    assert row["id"] == "managed"
    detail = client.get(f"{PREFIX}/events/managed", headers=AUTH).json()
    assert detail["components"] == row["components"]
    assert detail["summary"] == "Stored event summary"
    curation = client.get(f"{PREFIX}/events/managed/curation", headers=AUTH).json()
    assert curation["managed"] is True
    assert curation["sources"][0]["next_step"] == "extract_evidence"
    assert client.get(f"{PREFIX}/events/legacy/curation", headers=AUTH).json()["managed"] is False


def test_rejects_invalid_filters_before_opening_database(content):
    client, connections = content
    for query in ("page=0", "page_size=101", "component=products", "state=missing",
                  "component=bogus&state=available", "query=%00", "query=" + "a" * 161):
        assert client.get(f"{PREFIX}/articles?{query}", headers=AUTH).status_code == 422
    assert connections == []
    assert client.get(f"{PREFIX}/events/missing", headers=AUTH).status_code == 404
    response = client.get(f"{PREFIX}/articles?page=1000", headers=AUTH).json()
    assert response["items"] == []
    assert response["total"] == 4
    assert response["counts"]["products"]["checked_none"] == 1
