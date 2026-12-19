"""Synthetic queue/read regressions, without a production or network client."""
import asyncio
from io import BytesIO
import json
import sqlite3
import unittest
from unittest.mock import patch
from uuid import UUID

from fastapi import FastAPI

from sempervigil import event_attention_api, event_attention_mcp, investigation

LEASE = UUID(int=1)
TOKEN = "w" * 40
REVIEWER = "r" * 40
TEXT = "Vanguard " + "x" * 2500
PIN = investigation._version({
    "id": 42, "source_id": "fixture", "title": "Vanguard", "url": "https://example.org/notice",
    "content_text": TEXT, "version_schema": "article_text_v1",
})


class Session:
    def __init__(self, db):
        self.db = db

    def execute(self, sql, params=()):
        if sql == "SET TRANSACTION READ ONLY" or sql.startswith("SET LOCAL "):
            return None
        params = tuple(str(x) if isinstance(x, UUID) else x for x in params)
        return self.db.execute(sql.replace("%s", "?"), params)

    def close(self):
        pass


class QueuedArticleEvidence(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.addCleanup(self.db.close)
        self.db.create_function("clock_timestamp", 0, lambda: 10)
        self.db.create_function("octet_length", 1, lambda value: len(value.encode()) if value else 0)
        self.db.executescript("""
            CREATE TABLE event_attention_items (lane,sequence,followup_evidence_id);
            CREATE TABLE event_attention_lanes (lane,acknowledged,high_water);
            CREATE TABLE event_attention_writer (singleton,lease_id,expires_at);
            CREATE TABLE event_followup_evidence (id,article_id,source_version);
            CREATE TABLE articles (id,source_id,title,original_url,meta_json,content_text,has_full_content,summary_llm);
            INSERT INTO event_attention_items VALUES ('article',3,1), ('breach',4,1), ('article',5,1);
            INSERT INTO event_attention_lanes VALUES ('article',2,3), ('breach',3,4);
        """)
        self.db.execute("INSERT INTO event_attention_writer VALUES (1,?,20)", (str(LEASE),))
        self.db.execute("INSERT INTO event_followup_evidence VALUES (1,42,?)", (PIN,))
        self.db.execute("INSERT INTO articles VALUES (42,'fixture','Vanguard','https://example.org/notice',NULL,?,1,'Summary')", (TEXT,))
        # No Analyst tables or shadow admission exist in this fixture.
        environment = patch.dict("os.environ", {
            "SV_ENV": "dev", "SV_EVENT_ATTENTION_DEV_ENABLED": "1", "SV_EVENT_FOLLOWUP_DEV_ENABLED": "1",
            "SV_EVENT_ATTENTION_WRITER_TOKEN": TOKEN, "SV_EVENT_FOLLOWUP_REVIEWER_TOKEN": REVIEWER,
        }, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        self.app = FastAPI()
        self.app.include_router(event_attention_api.router(lambda: Session(self.db)))

    def read(self, token=TOKEN, **changes):
        body = json.dumps({"lease_id": str(LEASE), "sequence": 3, "source_version": PIN, **changes}).encode()
        path = "/v1/event-attention/work/article/evidence"
        headers = [(b"content-type", b"application/json")]
        if token:
            headers.append((b"authorization", f"Bearer {token}".encode()))
        messages = []

        async def run():
            delivered = False

            async def receive():
                nonlocal delivered
                if delivered:
                    return {"type": "http.disconnect"}
                delivered = True
                return {"type": "http.request", "body": body}

            async def send(message):
                messages.append(message)

            await self.app({"type": "http", "method": "POST", "path": path,
                            "raw_path": path.encode(), "headers": headers, "query_string": b"",
                            "scheme": "http", "root_path": "", "http_version": "1.1"}, receive, send)

        asyncio.run(run())
        return messages[0]["status"], json.loads(messages[-1]["body"])

    def test_exact_queued_pin_without_analyst_admission(self):
        status, first = self.read()
        self.assertEqual(status, 200)
        self.assertEqual(first["source_version"], PIN)
        self.assertEqual(first["url"], "https://example.org/notice")
        status, second = self.read(start=first["next_start"])
        self.assertEqual(status, 200)
        self.assertEqual(first["text"] + second["text"], TEXT)
        self.assertIsNone(second["next_start"])
        self.assertEqual(self.db.execute("SELECT acknowledged FROM event_attention_lanes WHERE lane='article'").fetchone(), (2,))

    def test_scope_and_unavailable_evidence_fail_closed(self):
        for token in (None, REVIEWER):
            self.assertEqual(self.read(token)[0], 401)
        for changes in ({"sequence": 4}, {"sequence": 5}, {"source_version": "a" * 64},
                        {"lease_id": str(UUID(int=2))}, {"start": len(TEXT)}):
            self.assertEqual(self.read(**changes)[0], 404)
        self.db.execute("UPDATE articles SET content_text='Changed'")
        self.assertEqual(self.read()[0], 404)
        self.db.execute("UPDATE articles SET content_text=?", ("é" * 8000,))
        self.assertEqual(self.read()[0], 404)
        self.db.execute("DELETE FROM articles")
        self.assertEqual(self.read()[0], 404)

    def test_expired_or_acknowledged_pointer_is_unavailable(self):
        self.db.execute("UPDATE event_attention_writer SET expires_at=10")
        self.assertEqual(self.read()[0], 404)
        self.db.execute("UPDATE event_attention_writer SET expires_at=20")
        self.db.execute("UPDATE event_attention_lanes SET acknowledged=3 WHERE lane='article'")
        self.assertEqual(self.read()[0], 404)

    def test_native_connector_exposes_writer_read_only(self):
        try:
            from mcp import Client
        except ImportError:
            self.skipTest("MCP runtime is not installed")

        fixture = self

        class Transport:
            def open(self, request, timeout):
                fixture.assertEqual(request.get_method(), "POST")
                fixture.assertEqual(request.full_url, "https://events.example.test/v1/event-attention/work/article/evidence")
                fixture.assertEqual(request.get_header("Authorization"), f"Bearer {TOKEN}")
                fixture.assertEqual(json.loads(request.data), {
                    "lease_id": str(LEASE), "sequence": 3, "source_version": PIN, "start": 0,
                })
                return BytesIO(b'{"article_id":42}')

        async def verify():
            with patch.object(event_attention_mcp, "build_opener", return_value=Transport()):
                name = "events_read_article_evidence"
                async with Client(event_attention_mcp.create_server("https://events.example.test", TOKEN)) as writer:
                    tools = {tool.name: tool for tool in (await writer.list_tools()).tools}
                    self.assertTrue(tools[name].annotations.model_dump(by_alias=True)["readOnlyHint"])
                    result = await writer.call_tool(name, {"evidence": {
                        "lease_id": str(LEASE), "sequence": 3, "source_version": PIN,
                    }})
                    self.assertEqual(result.structured_content, {"article_id": 42})
                async with Client(event_attention_mcp.create_server(
                        "https://events.example.test", REVIEWER, reviewer=True)) as reviewer:
                    self.assertNotIn(name, {tool.name for tool in (await reviewer.list_tools()).tools})

        asyncio.run(verify())
