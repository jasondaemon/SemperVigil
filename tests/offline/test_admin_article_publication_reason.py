from contextlib import nullcontext
from unittest.mock import MagicMock, Mock

import pytest

from sempervigil import admin_content_api

pytestmark = pytest.mark.offline


def test_detail_only_reason_uses_edition_cutoff_and_keeps_evidence_private(monkeypatch):
    monkeypatch.setenv("SV_PUBLICATION_POLICY_START_DAY", "2026-12-04")
    evidence = {
        "content_text": "Listen now",
        "content_fetched_at": "2026-12-05T03:00:00Z",
        "content_error": None,
        "extracted_text_path": None,
        "summary_llm": "A stored teaser",
    }
    cursor = Mock()
    cursor.fetchone.return_value = evidence
    conn = Mock()
    conn.cursor.return_value = nullcontext(cursor)
    row = {
        "id": 7,
        "source_id": "source",
        "title": "Episode 7: Quarterly news",
        "original_url": "https://example.test/podcasts/episode-7",
        "published_at": None,
        "ingested_at": "2026-12-05T03:00:00Z",
        "publication_meta": None,
        "publication_day": "2026-12-04",
    }

    earlier = {**row, "publication_day": "2026-12-03"}
    admin_content_api._attach_publication_reason(conn, earlier)
    assert earlier["publication_reason"] is None
    conn.cursor.assert_not_called()

    admin_content_api._attach_publication_reason(conn, row)
    assert row["publication_reason"] == "empty_podcast"
    assert cursor.execute.call_args.args[1] == (7,)
    assert evidence.keys().isdisjoint(row)
    assert not {"publication_meta", "publication_day"} & row.keys()
    assert " AS publication_meta" not in admin_content_api._ARTICLES.row_sql
    assert " AS publication_day" not in admin_content_api._ARTICLES.row_sql
    assert "t.extracted_text_path," not in admin_content_api._ARTICLES.row_sql


def test_article_detail_keeps_metadata_and_reason_in_protected_response(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    conn = Mock()
    conn.cursor.return_value = nullcontext(MagicMock())
    monkeypatch.setattr(admin_content_api, "_snapshot", lambda connect: nullcontext(conn))
    conn.execute.return_value.fetchall.return_value = [("Stored",)]
    monkeypatch.setattr(admin_content_api, "published_tags", lambda conn, article_id: None)
    summary = {"state": "available", "has_result": True, "recorded_at": None, "model": None, "error_kind": None}
    row = {
        "id": 7, "source_id": "source", "title": "Article 7",
        "original_url": "https://example.test/article-7",
        "published_at": None, "ingested_at": "2026-12-05T03:00:00Z",
        "publication_day": "2026-12-04", "publication_meta": '{"suppressed":true}',
        "suppressed": True, "has_fetched_text": True, "summary_output": "Summary",
        "components": {name: dict(summary) for name in ("summary", "fetch", "products", "actors")},
    }
    monkeypatch.setattr(admin_content_api, "_detail", lambda *_: row)
    app = FastAPI()
    app.include_router(admin_content_api.router(lambda: None, lambda: conn))
    res = TestClient(app).get("/api/v1/admin/content/articles/7")
    assert res.status_code == 200
    data = res.json()
    assert data["has_fetched_text"] is True
    assert data["tags"] == ["Stored"]
    conn.execute.assert_called_once_with(
        "SELECT tag FROM article_tags WHERE article_id = %s ORDER BY tag", (7,),
    )
    assert data["publication_reason"] == "manually_suppressed"
    assert "publication_meta" not in data
