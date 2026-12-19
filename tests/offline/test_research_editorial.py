import asyncio
from datetime import datetime, timezone
from hashlib import sha256
import json
from types import SimpleNamespace
from unittest.mock import Mock

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from sempervigil import research_editorial as research
from sempervigil import research_editorial_api
from sempervigil.research_editorial_api import router
from sempervigil.worker import _is_public_feed_article


pytestmark = pytest.mark.offline
PIN = "a" * 64
VERSION = "2612.00001v1"


def test_editorial_draft_pins_passages_citation_and_replay(monkeypatch):
    passages = [{"id": "p0001", "section": "Results", "text": "Observed evidence"}]
    record = {
        "paper": {"paper_id": "2612.00001", "version": VERSION, "title": "Study",
                  "authors": ["A. Researcher"]},
        "status": "html_ready", "decision": {"status": "selected"}, "passages": passages,
        "passages_sha256": sha256(json.dumps(passages, sort_keys=True, ensure_ascii=False).encode()).hexdigest(),
    }
    monkeypatch.setattr(research, "get_snapshot", lambda conn, digest: record)
    monkeypatch.setattr(research, "list_snapshots", lambda conn: [(PIN, record)])
    monkeypatch.setattr(research, "latest_decision", lambda conn, version: None)
    monkeypatch.setattr(research, "effective_decision", lambda conn, item: item["decision"])
    point = {"text": "Applicable in the environment described", "passage_ids": ["p0001"]}
    source = {"url": "https://example.org/advisories/1", "title": "Test advisory", "publisher": "Vendor",
              "published_on": "2026-12-01"}
    submission = research.Distillation(snapshot_sha256=PIN, title="Editorial title", findings=[point],
                                        applicability=[{**point, "external_sources": [source]}], limitations=[point])
    conn = Mock()
    assert research.read_paper(conn, PIN)["passages"][0]["id"] == "p0001"
    first = research.save_distillation(conn, submission)
    assert research.save_distillation(conn, submission) == first
    saved = json.loads(conn.execute.call_args.args[1][2])
    assert saved["source"] == "SemperVigil Research"
    assert saved["references"][0]["url"] == f"https://arxiv.org/abs/{VERSION}"
    assert saved["references"][0]["authors"] == ["A. Researcher"]
    assert saved["references"][1] == {**source, "supports": point["text"]}
    assert saved["applicability"][0]["external_sources"] == [source]
    for unsafe in ("javascript:alert(1)", "https://user:password@example.org/advisory"):
        with pytest.raises(ValueError):
            research.ExternalCitation(**{**source, "url": unsafe})
    submission.findings[0].passage_ids = ["p9999"]
    with pytest.raises(ValueError, match="unknown passage"):
        research.save_distillation(conn, submission)
    record["decision"] = {"status": "rejected"}
    with pytest.raises(ValueError, match="not selected"):
        research.read_paper(conn, PIN)


def test_research_backend_requires_its_own_opt_in_token(monkeypatch):
    app = FastAPI()
    app.include_router(router(lambda: SimpleNamespace(close=lambda: None)))
    with TestClient(app) as client:
        monkeypatch.delenv("SV_RESEARCH_MCP_TOKEN", raising=False)
        assert client.get("/v1/research-editorial/ready").status_code == 404
        monkeypatch.setenv("SV_RESEARCH_MCP_TOKEN", "t" * 40)
        assert client.get("/v1/research-editorial/ready").status_code == 401


def test_rejection_records_reason_and_replays_without_rewriting(monkeypatch):
    record = {"paper": {"paper_id": "2612.00001", "version": VERSION}, "passages": [{"id": "p0001"}]}
    monkeypatch.setattr(research, "get_snapshot", lambda conn, digest: record)
    monkeypatch.setattr(research, "_ready_snapshot", lambda conn, digest: record)
    state = {}
    monkeypatch.setattr(research, "get_setting", lambda conn, key, default: state.get(key, default))
    save = Mock(side_effect=lambda conn, key, value: state.update({key: value}))
    monkeypatch.setattr(research, "set_setting", save)
    candidate = research.Rejection(snapshot_sha256=PIN, rationale={
        "text": "The benchmark only covers a narrow lab scenario.", "passage_ids": ["p0001"],
    })
    conn = Mock()
    conn.execute.return_value.fetchone.return_value = None
    first = research.reject_paper(conn, candidate)
    assert research.reject_paper(conn, candidate) == first
    save.assert_called_once()
    assert state[research.OVERRIDE + VERSION]["editorial_reason"].startswith("The benchmark")
    assert state[research.OVERRIDE + VERSION]["status"] == "rejected"


def test_mcp_exposes_rejection_and_draft_but_no_release_tool():
    pytest.importorskip("mcp")
    from sempervigil.research_mcp import create_server

    server = create_server("https://research.example", "token")
    tools = {tool.name: tool for tool in asyncio.run(server.list_tools())}
    assert set(tools) == {"research_list_ready", "research_list_papers", "research_read_paper", "research_submit_distillation",
                     "research_reject_paper"}
    assert all(tool.output_schema["type"] == "object" for tool in tools.values())
    reviewer = create_server("https://research.example", "reviewer-token", reviewer=True)
    assert {tool.name for tool in asyncio.run(reviewer.list_tools())} == {
        "research_list_pending_reviews", "research_read_review_draft", "research_read_review_evidence",
        "research_record_review",
    }


def test_only_separate_reviewer_credential_can_record_a_pass(monkeypatch):
    writer, reviewer = "w" * 40, "r" * 40
    monkeypatch.setenv("SV_RESEARCH_MCP_TOKEN", writer)
    monkeypatch.setenv("SV_RESEARCH_REVIEWER_TOKEN", reviewer)
    review = Mock(return_value={"verdict": "pass"})
    monkeypatch.setattr(research_editorial_api, "save_review", review)
    pending = Mock(return_value={"drafts": [{"draft_sha256": PIN}]})
    monkeypatch.setattr(research_editorial_api, "pending_review_drafts", pending)
    app = FastAPI()
    app.include_router(router(lambda: SimpleNamespace(close=lambda: None)))
    payload = {"draft_sha256": PIN, "snapshot_sha256": PIN, "publication_sha256": PIN,
               "verdict": "pass", "reason": "Claims and links checked.", "paper_evidence_verified": True,
               "external_sources_verified": True, "editorial_quality_verified": True,
               "practical_applicability_verified": True}
    with TestClient(app) as client:
        assert client.get("/v1/research-editorial/review/pending", headers={"Authorization": f"Bearer {writer}"}).status_code == 401
        response = client.get("/v1/research-editorial/review/pending", headers={"Authorization": f"Bearer {reviewer}"})
        assert response.json() == {"drafts": [{"draft_sha256": PIN}]}
        assert client.get("/v1/research-editorial/review/pending?limit=11",
                          headers={"Authorization": f"Bearer {reviewer}"}).status_code == 422
        for token, expected in ((writer, 401), (reviewer, 200)):
            assert client.post("/v1/research-editorial/review/decisions", json=payload,
                               headers={"Authorization": f"Bearer {token}"}).status_code == expected
        assert client.post("/v1/research-editorial/drafts", json={}, headers={"Authorization": f"Bearer {reviewer}"}).status_code == 401
        assert client.post("/v1/research-editorial/review/decisions", json={**payload, "external_sources_verified": False},
                           headers={"Authorization": f"Bearer {reviewer}"}).status_code == 422
        assert client.post("/v1/research-editorial/review/decisions", json={**payload, "practical_applicability_verified": False},
                           headers={"Authorization": f"Bearer {reviewer}"}).status_code == 422
        monkeypatch.setenv("SV_RESEARCH_REVIEWER_TOKEN", writer)
        assert client.post("/v1/research-editorial/review/decisions", json=payload,
                           headers={"Authorization": f"Bearer {writer}"}).status_code == 404
    review.assert_called_once()
    pending.assert_called_once()


def test_automatic_release_checks_current_rendered_prose_and_image(monkeypatch):
    proof = {"article_id": 42, "draft_sha256": PIN, "snapshot_sha256": PIN, "publication_sha256": PIN}
    review = {**proof, "verdict": "pass", "reviewer": "research-reviewer", "practical_applicability_verified": True}
    meta = {"suppressed": True, "primary_research": {
        "draft_sha256": PIN, "source_snapshot_sha256": PIN, "state": "awaiting_illustration",
    }}
    material = Mock(return_value=(proof, meta))
    monkeypatch.setattr(research, "_review_material", material)
    monkeypatch.setattr(research, "_ready_snapshot", Mock())
    image = Mock(return_value=False)
    monkeypatch.setattr(research, "image_ready", image)
    dirty = Mock()
    monkeypatch.setattr(research, "mark_build_dirty", dirty)
    conn = Mock()
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    for record in (None, {**review, "verdict": "hold"}, {**review, "publication_sha256": "b" * 64},
                   {**review, "practical_applicability_verified": False}):
        meta["primary_research"]["independent_review"] = record
        conn.execute.return_value.fetchone.return_value = (json.dumps(meta),)
        with pytest.raises(ValueError, match="independent passing review"):
            research.release_report(conn, 42, automatic_at=now)
    meta["primary_research"]["independent_review"] = review
    conn.execute.return_value.fetchone.return_value = (json.dumps(meta),)
    with pytest.raises(ValueError, match="illustration"):
        research.release_report(conn, 42, automatic_at=now)
    dirty.assert_not_called()
    image.return_value = True
    assert research.release_report(conn, 42, automatic_at=now)["status"] == "approved_for_publication"
    saved = json.loads(conn.execute.call_args.args[1][0])
    assert saved["primary_research"]["auto_published_at"] == now.isoformat()
    assert "suppressed" not in saved
    dirty.assert_called_once()


def test_review_rejects_an_edited_staged_render():
    point = {"text": "Paper result.", "passage_ids": ["p0001"]}
    draft = {"title": "Reviewed", "snapshot_sha256": PIN, "findings": [point],
             "applicability": [point], "limitations": [point],
             "references": [{"url": f"https://arxiv.org/abs/{VERSION}"}]}
    digest = sha256(json.dumps(draft, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
    meta = {"primary_research": {"draft_sha256": digest, "source_snapshot_sha256": PIN,
                                  "references": draft["references"]}}
    conn = Mock()
    row = (42, draft["title"], json.dumps(research._draft_summary(draft)),
           draft["references"][0]["url"], json.dumps(meta), draft, PIN)
    conn.execute.return_value.fetchone.return_value = row
    assert research.read_review_draft(conn, digest)["draft_sha256"] == digest
    conn.execute.return_value.fetchone.return_value = (*row[:2], json.dumps({"summary": "Edited prose"}), *row[3:])
    with pytest.raises(ValueError, match="does not match"):
        research.read_review_draft(conn, digest)


def test_auto_publish_is_opt_in_and_selects_applicable_candidates_under_lock(monkeypatch):
    conn = Mock()
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    monkeypatch.delenv("SV_RESEARCH_AUTO_PUBLISH_ENABLED", raising=False)
    assert research.auto_publish_ready(conn, now) is None
    conn.execute.assert_not_called()
    monkeypatch.setenv("SV_RESEARCH_AUTO_PUBLISH_ENABLED", "1")
    monkeypatch.setenv("SV_RESEARCH_EDITORIAL_ENABLED", "1")
    monkeypatch.setattr(research, "has_pending_queue_job", lambda *_: False)
    conn.execute.return_value.fetchall.return_value = []
    assert research.auto_publish_ready(conn, now) is None
    assert "pg_advisory_xact_lock" in conn.execute.call_args_list[0].args[0]
    assert "practical_applicability_verified" in conn.execute.call_args.args[0]
    assert conn.execute.call_args.args[1] == (research.SOURCE_ID,)
    conn.commit.assert_called_once()
    conn.execute.return_value.fetchall.side_effect = [[(42,)], [(43,)]]
    release = Mock(side_effect=[{"article_id": 42}, {"article_id": 43}])
    monkeypatch.setattr(research, "release_report", release)
    assert research.auto_publish_ready(conn, now)["article_id"] == 42
    assert research.auto_publish_ready(conn, now)["article_id"] == 43


def test_draft_stages_illustration_but_remains_private(monkeypatch):
    token = "t" * 40
    monkeypatch.setenv("SV_RESEARCH_MCP_TOKEN", token)
    monkeypatch.setenv("SV_RESEARCH_EDITORIAL_ENABLED", "1")
    conn = SimpleNamespace(close=lambda: None)
    save = Mock(return_value={"draft_sha256": PIN, "status": "draft"})
    stage = Mock(return_value={"article_id": 42, "status": "awaiting_illustration"})
    monkeypatch.setattr(research_editorial_api, "save_distillation", save)
    monkeypatch.setattr(research_editorial_api, "stage_report", stage)
    app = FastAPI()
    app.include_router(router(lambda: conn))
    point = {"text": "Controlled benchmark", "passage_ids": ["p0001"]}
    with TestClient(app) as client:
        response = client.post("/v1/research-editorial/drafts", headers={"Authorization": f"Bearer {token}"},
                               json={"title": "Paper", "snapshot_sha256": PIN, "findings": [point],
                                     "applicability": [point], "limitations": [point]})
    assert response.status_code == 200 and response.json()["status"] == "awaiting_illustration"
    assert save.call_args.kwargs == {"commit": False}
    stage.assert_called_once_with(conn, PIN)
    assert not _is_public_feed_article({"source_id": research.SOURCE_ID, "meta_json": None})
