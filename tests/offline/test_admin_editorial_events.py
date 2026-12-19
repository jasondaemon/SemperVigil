"""Check the private DEV readback boundary without a live database."""

from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock, patch

from fastapi import FastAPI, HTTPException, Request
from httpx import ASGITransport, AsyncClient

from sempervigil.admin_editorial_events import router


class EditorialReadbackTest(IsolatedAsyncioTestCase):
    async def test_replacement_only_previews_current_revision(self):
        conn = MagicMock()
        app = FastAPI()
        app.include_router(router(lambda: None, lambda: conn))
        pin = "c" * 64
        path = f"/api/v1/admin-workspace/editorial/events/example/{pin}/replacement-preview"
        paragraph = {"text": "Replacement sentence", "citations": [1]}
        body = {"report": {"title": "Replacement title", "summary": paragraph,
                           "sections": [{"heading": "Impact", "paragraphs": [paragraph]}],
                           "sources": [{"title": "Official source", "url": "https://example.org/notice"}]},
                "feedback": "Clarify impact"}
        flags = {"SV_ENV": "dev", "SV_ADMIN_EDITORIAL_DEV_ENABLED": "1",
                 "SV_EVENT_ATTENTION_DEV_ENABLED": "1", "SV_EVENT_FOLLOWUP_DEV_ENABLED": "1"}
        with patch.dict("os.environ", flags, clear=True), patch(
                "sempervigil.event_followup_editorial.read_revision", return_value={"report": {"title": "Original"}}):
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                conn.execute.return_value.fetchone.return_value = ("d" * 64,)
                assert (await client.post(path, json=body)).status_code == 409
                conn.execute.return_value.fetchone.return_value = (pin,)
                response = await client.post(path, json=body)
                assert response.status_code == 200, response.text
                assert response.json()["saved"] is False
                assert "Replacement title" in response.json()["diff"]
                assert response.json()["feedback"] == "Clarify impact"
                body["report"]["summary"]["citations"] = [2]
                assert (await client.post(path, json=body)).status_code == 422
        conn.commit.assert_not_called()

    async def test_readback_diff_and_environment_gate(self):
        conn = MagicMock()
        conn.execute.return_value.fetchone.return_value = None
        app = FastAPI()

        def authorize(request: Request):
            if request.headers.get("x-fixture-session") != "authenticated":
                raise HTTPException(401)

        app.include_router(router(authorize, lambda: conn))
        current, previous = "a" * 64, "b" * 64
        path = f"/api/v1/admin-workspace/editorial/events/example/{current}"
        notices = {current: {"title": "New title", "sources": [{"url": "https://example.org/source"}]},
                   previous: {"title": "Prior title"}}

        def read_revision(_, slug, pin):
            assert slug == "example"
            return {"revision_sha": pin, "report": notices[pin]}

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.get(path)).status_code == 401
            conn.execute.assert_not_called()
            headers = {"x-fixture-session": "authenticated"}
            for env, expected in (("prod", 404), ("dev", 200)):
                flags = {"SV_ENV": env, "SV_ADMIN_EDITORIAL_DEV_ENABLED": "1",
                         "SV_EVENT_ATTENTION_DEV_ENABLED": "1", "SV_EVENT_FOLLOWUP_DEV_ENABLED": "1"}
                with patch.dict("os.environ", flags, clear=True), patch(
                    "sempervigil.event_followup_editorial.read_revision", side_effect=read_revision,
                ):
                    response = await client.get(path, headers=headers, params={"compare": previous})
                assert response.status_code == expected
                assert response.headers["cache-control"] == "no-store"
            item = response.json()
            assert item["report"] == notices[current]
            assert "Prior title" in item["diff"] and "New title" in item["diff"]
            assert item["publication_approval_available"] is False
            conn.close.assert_called_once()

    async def test_save_requires_current_revision_and_stages_without_approval(self):
        from types import SimpleNamespace

        current, saved = "c" * 64, "d" * 64
        conn = MagicMock()
        app = FastAPI()
        app.include_router(router(lambda: SimpleNamespace(subject="owner"), lambda: conn))
        path = f"/api/v1/admin-workspace/editorial/events/example/{current}/edit"
        paragraph = {"text": "Updated text", "citations": [1]}
        body = {"report": {"title": "Updated title", "public_byline": "Jason Daemon",
                           "publication_section": "editorial", "summary": paragraph,
                           "sections": [{"heading": "Context", "paragraphs": [paragraph]}],
                           "sources": [{"title": "Source", "url": "https://example.org/notice"}]},
                "change_reason": "Clarify the analysis"}
        flags = {"SV_ENV": "prod", "SV_ADMIN_EDITORIAL_PROD_ENABLED": "1",
                 "SV_EVENT_ATTENTION_PROD_ENABLED": "1", "SV_EVENT_FOLLOWUP_PROD_ENABLED": "1",
                 "SV_EVENT_EDITORIAL_WRITER_APPROVAL_PROD_ENABLED": "1"}
        module = "sempervigil.admin_editorial_events"
        with (
            patch.dict("os.environ", flags, clear=True),
            patch(f"{module}.editorial._lock_event"),
            patch(f"{module}.editorial._serving", return_value=current),
            patch(f"{module}._revision", return_value={
                "report": {"publication_section": "editorial"}, "draft_sha": "a" * 64,
            }),
            patch(f"{module}.editorial.stage_draft", return_value=saved) as stage,
            patch(f"{module}.editorial._record_approval") as approve,
        ):
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                conn.execute.return_value.fetchone.return_value = ("b" * 64,)
                assert (await client.post(path, json=body)).status_code == 409
                stage.assert_not_called()
                conn.execute.return_value.fetchone.return_value = (current,)
                result = await client.post(path, json=body)
                assert result.status_code == 201, result.text
                assert result.json() == {"revision_sha": saved, "status": "awaiting_review"}
                assert result.headers["cache-control"] == "no-store"
            assert stage.call_args.kwargs["predecessor"] == current
            assert stage.call_args.kwargs["author"] == "admin:owner"
            assert stage.call_args.kwargs["draft"].public_byline == "Jason Daemon"
            approve.assert_not_called()
