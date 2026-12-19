from types import SimpleNamespace

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
import pytest

import sempervigil
from sempervigil.admin_breaches_api import router
from sempervigil.admin_workspace_ui import mount_workspace

pytestmark = pytest.mark.offline

BASE = "/api/v1/admin-workspace/breaches"
SESSION = {"Cookie": "test_admin_session=present"}
UNTRUSTED = "<script>alert(1)</script>"


@pytest.fixture
def breach_api(monkeypatch):
    calls = []
    store = SimpleNamespace()

    def authorize(request: Request):
        if request.cookies.get("test_admin_session") != "present":
            raise HTTPException(401)

    def connect():
        calls.append("opened")
        return SimpleNamespace(close=lambda: calls.append("closed"))

    app = FastAPI()
    app.include_router(router(authorize, connect))
    monkeypatch.setattr(sempervigil, "breach_store", store, raising=False)
    return TestClient(app), store, calls


def test_all_breach_reads_require_admin_session(breach_api):
    client, _, calls = breach_api
    for path in ("/sources", "/notices", "/notices/17", "/documents/22", "/documents/22/pdf"):
        assert client.get(BASE + path).status_code == 401
    assert calls == []


def test_source_pagination_and_validated_notice_filters(breach_api):
    client, store, calls = breach_api
    store.list_sources = lambda conn: {"items": [
        {"id": "de", "enabled": False}, {"id": "ca", "enabled": True, "availability": "verified",
        "ocr_needed_count": 0, "url": "https://oag.ca.gov/example", "credential": "secret"},
    ], "total": 2}

    def list_notices(conn, **kwargs):
        assert kwargs == {
            "source": "ca", "q": "Example", "date_from": "2026-11-01", "date_to": "2026-12-01",
            "breach_from": "2026-10-01", "breach_to": "2026-10-20", "extraction_status": "ocr_needed", "limit": 25, "offset": 50,
        }
        return {"items": [{"id": 17, "source_id": "ca", "organization_role": "notifier", "title": "Example notice",
                           "breach_dates": [{"from_date": "2026-10-08", "through_date": "2026-10-08"}]}], "total": 51}

    store.list_notices = list_notices
    sources = client.get(BASE + "/sources?limit=1&offset=1", headers=SESSION)
    assert sources.headers["cache-control"] == "no-store"
    assert sources.json() == {"items": [
        {"id": "ca", "enabled": True, "availability": "verified", "ocr_needed_count": 0,
         "url": "https://oag.ca.gov/example", "last_check": None, "evidence": []},
    ], "total": 2}
    result = client.get(
        BASE + "/notices?source=ca&q=Example&date_from=2026-11-01&date_to=2026-12-01"
        "&breach_from=2026-10-01&breach_to=2026-10-20&extraction_status=ocr_needed&offset=50", headers=SESSION,
    )
    assert result.json()["total"] == 51
    assert result.json()["items"][0]["organization_role"] == "notifier"
    for query in ("limit=101", "offset=-1", "date_from=2026-02-31", "date_from=2026-12-01&date_to=2026-01-01"):
        assert client.get(BASE + "/notices?" + query, headers=SESSION).status_code == 422
    assert calls == ["opened", "closed", "opened", "closed"]


def test_detail_provenance_and_bounded_plain_text(breach_api):
    client, store, _ = breach_api
    document = {
        "id": 22, "notice_id": 17, "role": "sample_notice", "media_type": "application/pdf",
        "url": "javascript:alert(1)", "response_url": "https://user@example.org/example.pdf",
        "content_sha256": "a" * 64, "text_preview": UNTRUSTED + "x" * 5000,
        "pages": [{"page": number, "text": "x" * 5000} for number in range(1, 8)],
        "storage_ref": "/private/evidence", "html": UNTRUSTED,
    }
    store.get_notice = lambda conn, key: {
        "id": key, "facts": {"notifier": "Example"},
        "observations": [{"id": n, "source_locator": str(n), "provenance": {"file": "official"}} for n in range(30)],
        "documents": [document],
    }
    store.get_document = lambda conn, key: document if key == 22 else None
    notice = client.get(BASE + "/notices/17", headers=SESSION).json()
    assert notice["id"] == 17
    assert len(notice["observations"]) == 25
    assert notice["observation_total"] == 30
    assert notice["observations"][0]["provenance"] == {"file": "official"}
    assert len(notice["documents"][0]["text_preview"]) == 4000

    response = client.get(BASE + "/documents/22?page_offset=5", headers=SESSION)
    assert response.headers["content-type"] == "application/json"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.headers["x-content-type-options"] == "nosniff"
    view = response.json()
    assert view["url"] is None and view["response_url"] is None
    assert "storage_ref" not in view and "html" not in view
    assert view["text_preview"].startswith(UNTRUSTED)
    assert len(view["text_preview"]) == 4000 and view["text_preview_truncated"]
    assert view["pages_total"] == 7
    assert [page["page"] for page in view["pages"]] == [6, 7]
    assert all(len(page["text"]) == 4000 and page["truncated"] for page in view["pages"])
    assert client.get(BASE + "/documents/999", headers=SESSION).status_code == 404
    assert client.get(BASE + "/documents/not-a-number", headers=SESSION).status_code == 422
    assert client.get(BASE + "/documents/22?page_limit=6", headers=SESSION).status_code == 422


def test_retained_pdf_is_an_authenticated_private_attachment(breach_api):
    client, store, calls = breach_api
    body = b"%PDF-1.7 test attachment"
    store.get_document_pdf = lambda conn, key: body if key == 22 else None
    path = BASE + "/documents/22/pdf"
    assert client.get(path, headers={"Authorization": "Bearer unrelated"}).status_code == 401
    assert calls == []
    response = client.get(path, headers=SESSION)
    assert response.status_code == 200 and response.content == body
    assert response.headers["content-type"] == "application/pdf"
    assert response.headers["content-disposition"] == 'attachment; filename="breach-notice-22.pdf"'
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["cross-origin-resource-policy"] == "same-origin"
    assert client.get(BASE + "/documents/99/pdf", headers=SESSION).status_code == 404
    assert calls == ["opened", "closed", "opened", "closed"]


@pytest.mark.parametrize("enabled", [False, True])
def test_breaches_navigation_marker_is_opt_in(tmp_path, enabled):
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text("<html><head></head><body></body></html>")
    app = FastAPI()
    mount_workspace(app, tmp_path, breaches_enabled=enabled)
    response = TestClient(app).get("/admin/workspace/breaches")
    assert response.status_code == 200
    assert ('name="sv-admin-breaches"' in response.text) is enabled
