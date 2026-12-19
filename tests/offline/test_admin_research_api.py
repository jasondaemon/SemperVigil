import hashlib
import json
from types import SimpleNamespace

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
import pytest

from sempervigil.admin_research_api import router
from sempervigil import admin_research_api
from sempervigil.research_arxiv import store_record

pytestmark = pytest.mark.offline
BASE = "/api/v1/admin-workspace/research/arxiv"


def test_research_reader_filters_versions_and_links_exact_snapshot(tmp_path, monkeypatch):
    monkeypatch.setenv("SV_ARXIV_RESEARCH_DIR", str(tmp_path))
    paper = {"version": "2612.05999v1", "title": "Example security paper", "authors": ["Author"],
             "abstract": "A bounded example", "published_at": "2026-12-03", "categories": ["cs.CR"]}
    record = {"paper": paper, "status": "metadata_only", "topic_matches": ["identity-and-access"]}
    store_record(tmp_path, record)
    passages = [{"id": "p0001", "section": "Method", "text": "Example evidence"}]
    digest = hashlib.sha256(json.dumps(passages, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    store_record(tmp_path, {**record, "status": "html_ready", "passages": passages, "passages_sha256": digest})
    store_record(tmp_path, {**record, "paper": {**paper, "version": "2612.05999v2"}})

    def session(request: Request):
        if request.headers.get("X-Test-Session") != "active":
            raise HTTPException(401)

    seen = []

    def execute(sql, args):
        seen.append((sql, args))
        return SimpleNamespace(fetchall=lambda: [(42, "Linked CyberNews reporting")])

    app = FastAPI()
    app.include_router(router(session, lambda: SimpleNamespace(execute=execute, close=lambda: None)))
    with TestClient(app) as client:
        assert client.get(BASE).status_code == 401
        client.headers["X-Test-Session"] = "active"
        assert client.get(BASE).json()["total"] == 2
        result = client.get(BASE, params={"q": "example", "category": "cs.CR", "topic": "identity-and-access",
                                           "status": "html_ready", "page_size": "50"})
        assert result.status_code == 200 and result.headers["cache-control"] == "no-store"
        listing = result.json()
        assert listing["total"] == 1 and "passages" not in listing["rows"][0]
        key = listing["rows"][0]["digest"]
        detail = client.get(f"{BASE}/{key}").json()
        assert detail["passages"] == passages
        assert detail["related_articles"] == [{"id": 42, "title": "Linked CyberNews reporting"}]
        assert "source_snapshot_sha256" in seen[0][0] and seen[0][1] == (key,)
        assert client.get(f"{BASE}/invalid").status_code == 404


def test_editorial_review_requires_write_authorization_and_records_reason(monkeypatch):
    monkeypatch.setenv("SV_ARXIV_RESEARCH_ENABLED", "1")
    record = {"paper": {"version": "2612.05999v1"}, "decision": {"status": "held", "score": 4}}
    saved = {}
    monkeypatch.setattr(admin_research_api, "get_snapshot", lambda conn, digest: record)
    monkeypatch.setattr(admin_research_api, "set_setting", lambda conn, key, value: saved.update({key: value}))
    monkeypatch.setattr(admin_research_api, "effective_decision", lambda conn, row: next(iter(saved.values())))

    def session(request: Request):
        if request.headers.get("X-Test-Write") != "active":
            raise HTTPException(403)
        return SimpleNamespace(subject="editor")

    app = FastAPI()
    app.include_router(router(session, lambda: SimpleNamespace(close=lambda: None)))
    with TestClient(app) as client:
        url = f"{BASE}/{'a' * 64}/decision"
        payload = {"action": "select", "reason": "Relevant enterprise defense"}
        assert client.post(url, json=payload).status_code == 403
        assert not saved
        result = client.post(url, json=payload, headers={"X-Test-Write": "active"})
        assert result.status_code == 200
        assert result.json()["actor"] == "editor"
        assert result.json()["reviewed_digest"] == "a" * 64
        assert saved["research.arxiv.override.2612.05999v1"]["status"] == "selected"


def test_research_activity_and_view_filtering(monkeypatch):
    monkeypatch.setenv("SV_ARXIV_RESEARCH_ENABLED", "1")
    monkeypatch.setenv("SV_RESEARCH_EDITORIAL_ENABLED", "1")
    records = []
    for i in range(1, 28):
        version = f"2612.{i:05d}v1"
        records.append((str(i), {
            "paper": {"version": version, "title": "Paper", "abstract": "", "authors": [],
                      "categories": ["cs.CR"], "published_at": "2026-12-05"},
            "status": "metadata_only",
            "decision": {"status": "selected" if i != 27 else "rejected"},
        }))
    monkeypatch.setattr(admin_research_api, "list_snapshots", lambda conn: records)
    monkeypatch.setattr(admin_research_api, "effective_decision", lambda conn, record: record["decision"])
    monkeypatch.setattr(admin_research_api, "written_up_versions", lambda conn: {"2612.00001v1"})
    monkeypatch.setattr(admin_research_api, "daily_activity", lambda conn, today, days: [{"window": days}])
    def execute(sql, args):
        digests = args[1]
        assert len(digests) <= 25
        rows = [(digest, "pass", "approved_for_publication") for digest in digests if digest == "1"]
        return SimpleNamespace(fetchall=lambda: rows)

    app = FastAPI()
    app.include_router(router(lambda: None, lambda: SimpleNamespace(close=lambda: None, execute=execute)))
    with TestClient(app) as client:
        assert client.get(f"{BASE}/activity?days=30").json()["days"] == [{"window": 30}]
        assert client.get(BASE).json()["total"] == 27
        retained = client.get(BASE, params={"view": "retained", "page": 2}).json()
        assert retained["total"] == 26 and len(retained["rows"]) == 1
        written = client.get(BASE, params={"view": "written_up"}).json()
        assert written["total"] == 1 and written["rows"][0]["written_up"]
        assert written["rows"][0]["review_status"] == "pass"
        monkeypatch.delenv("SV_ARXIV_RESEARCH_ENABLED")
        assert client.get(f"{BASE}/activity").json() == {"available": False, "days": []}
