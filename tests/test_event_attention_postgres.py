import os
import asyncio
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
from urllib.error import HTTPError
from urllib.parse import urlsplit
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import psycopg
from psycopg import sql
import pytest

from sempervigil import event_activation, event_attention as attention
from sempervigil import event_followup, event_followup_editorial as editorial, event_illustration, storage
from sempervigil import event_followup_activation as activation, event_followup_release as release
from sempervigil.db import DBConn
from sempervigil.event_dev_preview import EventDraft, draft_digest
from sempervigil.event_attention_api import router
from sempervigil.migrations_pg import migrate_event_attention
from sempervigil.migrations_pg import _bootstrap_schema
from sempervigil.migrations_pg import _migrate_article_evidence_revisions


def test_normal_summary_admits_only_pinned_event_hints(monkeypatch, tmp_path):
    name = f"event_followup_{uuid4().hex}"
    schema = sql.Identifier(name)
    with psycopg.connect(os.environ["SV_TEST_DB_URL"], autocommit=True) as root:
        root.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            with psycopg.connect(os.environ["SV_TEST_DB_URL"], options=f"-c search_path={name}") as raw:
                conn = DBConn(raw, "postgres")
                _bootstrap_schema(conn)
                _migrate_article_evidence_revisions(conn)
                conn.execute("CREATE TABLE breach_observations (id bigint PRIMARY KEY, notice_id bigint)")
                conn.execute(attention.SCHEMA)
                conn.execute(event_followup.SCHEMA)
                conn.execute(editorial.SCHEMA)
                conn.execute(event_followup.LEAD_SCHEMA)
                monkeypatch.setenv("SV_ENV", "dev")
                monkeypatch.setenv("SV_EVENT_ATTENTION_DEV_ENABLED", "1")
                monkeypatch.setenv("SV_EVENT_FOLLOWUP_DEV_ENABLED", "1")
                event_followup.register(conn, slug="maritz-2026-10-05", title="Maritz rebate incident",
                                        organizations=["Maritz"], incidents=["rebate portal"])
                conn.execute("INSERT INTO sources(id,name,created_at,updated_at) VALUES ('news','News','now','now')")
                for number, content, meta in ((1, "Maritz says its rebate portal is fixed.", None),
                                              (2, "Maritz reported an Oracle incident.", None),
                                              (3, "Maritz said the rebate portal was fixed.", '{"suppressed":true}')):
                    url = f"https://example.test/{number}"
                    conn.execute("""INSERT INTO articles(id,source_id,stable_id,original_url,normalized_url,title,
                                      content_text,has_full_content,meta_json,ingested_at,created_at,updated_at)
                                    VALUES (%s,'news',%s,%s,%s,'Reported update',%s,1,%s,'now','now','now')""",
                                 (number, str(number), url, url, content, meta))
                conn.commit()

                def summarize(number):
                    storage.update_article_summary(conn, number, summary_llm='{"summary":"News"}',
                                                   summary_model=None, summary_generated_at="now", summary_error=None)

                for number in (1, 1, 2, 3):
                    summarize(number)
                assert attention.pending(conn, "article")["high_water"] == 1
                item = event_followup.hints(conn, 0, 1)[1]
                assert item["article_id"] == 1 and len(item["source_version"]) == 64
                assert item["possible_events"][0]["slug"] == "maritz-2026-10-05"
                storage.update_article_content(conn, 1,
                                               content_text="Maritz says its rebate portal is fixed. New confirmed scope.",
                                               content_html=None, content_fetched_at="now", content_error=None,
                                               has_full_content=True)
                next_item = event_followup.hints(conn, 1, 2)[2]
                assert next_item["source_version"] != item["source_version"]
                with raw.transaction():
                    lease = attention.claim_writer(conn)["lease_id"]
                    assert attention.acknowledge(conn, "article", cursor=0, request_key=uuid4(),
                                                 lease_id=lease, assessed_by="editor", decisions=[
                                                     (1, "hold", "Original report"),
                                                     (2, "candidate", "New scope merits verification"),
                                                 ]) == 2
                assert conn.execute("SELECT count(*) FROM events").fetchone() == (0,)
                lead = {"lane": "article", "sequence": 2, "lease_id": lease, "slug": "independent-case-2026-12-07",
                        "title": "Independent case", "organizations": ["Fixture"], "incidents": ["Follow-up report"]}
                assert event_followup.register_lead(conn, **lead) == lead["slug"]
                assert event_followup.register_lead(conn, **lead) == lead["slug"]
                with pytest.raises(ValueError, match="already registered"):
                    event_followup.register_lead(conn, **{**lead, "slug": "duplicate-case-2026-12-07"})
                with pytest.raises(ValueError, match="candidate disposition"):
                    event_followup.register_lead(conn, **{**lead, "sequence": 1})
                monkeypatch.setenv("SV_EVENT_NEWS_DISCOVERY_ENABLED", "1")
                summarize(2)
                summarize(2)
                assert attention.pending(conn, "article")["high_water"] == 3
                assert event_followup.hints(conn, 2, 3)[3]["possible_events"] == []

                slug = "maritz-2026-10-05"
                base = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)

                def draft(text):
                    p = {"text": text, "citations": [1]}
                    return EventDraft(title="Rebate incident", summary=p,
                                      sections=[{"heading": "Impact", "paragraphs": [p]}],
                                      sources=[{"title": "Notice", "url": "https://example.test/notice"}])

                def stage(predecessor, kind, text):
                    return editorial.stage_draft(conn, slug=slug, predecessor=predecessor, author="writer",
                                                 change_kind=kind, change_reason=text, draft=draft(text))

                def review(pin, reviewer="reviewer", decision="pass"):
                    return editorial.record_review(conn, slug=slug, revision_sha=pin, reviewer=reviewer,
                                                   decision=decision, rationale="Verified material facts")

                def activate(pin, when):
                    editorial.record_verified_activation(conn, slug=slug, revision_sha=pin,
                                                         manifest_id=f"fixture-{pin}", activated_at=when)

                initial = stage(None, "initial", "Initial confirmed report")
                assert stage(None, "initial", "Initial confirmed report") == initial
                with pytest.raises(ValueError, match="independent reviewer"):
                    review(initial, reviewer="writer")
                with pytest.raises(ValueError, match="No current independent approval"):
                    release.prepare(conn, slug, initial)
                review(initial)
                packet = release.prepare(conn, slug, initial)
                rendered = (
                    f'<meta content={initial} name=event-editorial-revision>'
                    f'<meta name=event-editorial-draft content={packet["release"]["draft_sha"]}>'
                ).encode()
                assert conn.execute("SELECT count(*) FROM event_followup_served_reports").fetchone() == (0,)
                with pytest.raises(ValueError, match="does not match the reviewed packet"):
                    release.verify_rendered(packet, rendered + rendered)
                pictured = {**packet, "image": {"url": "illustrations/19/hero.webp", "alt": "Editorial illustration"}}
                with pytest.raises(ValueError, match="featured illustration"):
                    release.verify_rendered(pictured, rendered)
                release.verify_rendered(pictured, rendered + b'<img src=/illustrations/19/hero.webp alt="Editorial illustration">')
                with pytest.raises(ValueError, match="active manifest"):
                    release.reconcile(conn, packet, rendered_html=rendered, manifest_id=f"fixture-{initial}",
                                      activated_at=base, expected_html_sha="0" * 64)
                assert conn.execute("SELECT count(*) FROM event_followup_served_reports").fetchone() == (0,)

                site = tmp_path / "site"
                old = site / "releases" / "20261207000100"
                candidate = site / "releases" / "20261207000200"
                detail = candidate / "events" / slug / "index.html"
                assets = tmp_path / "source" / "assets" / "editorial-events"
                for path in (old, detail.parent, assets):
                    path.mkdir(parents=True)
                (candidate / "index.html").write_text("home")
                detail.write_bytes(rendered)
                (assets / f"{slug}.json").write_text(json.dumps(packet))
                current, journal = site / "current", tmp_path / "journal.json"
                current.symlink_to("releases/20261207000100")
                conn.commit()

                with monkeypatch.context() as promotion:
                    promotion.setenv("SV_ENV", "prod")
                    promotion.setenv("SV_EVENT_ATTENTION_PROD_ENABLED", "1")
                    promotion.setenv("SV_EVENT_FOLLOWUP_PROD_ENABLED", "1")
                    with pytest.raises(ValueError, match="requires its ready featured illustration"):
                        activation.activate(raw, assets.parent.parent, candidate, current, journal)
                assert current.resolve() == old and not journal.exists()

                def interrupted(*args):
                    raise RuntimeError("fixture interruption")

                def protected_switch(*args):
                    assert args == (candidate, current)
                    assert journal.exists() and current.resolve() == old
                    raise ValueError("protected Event authority rejected the candidate")

                with monkeypatch.context() as patch:
                    patch.setenv("SV_EVENT_ACTIVATION_CHECK", "1")
                    patch.setattr(event_activation, "activate_release", protected_switch)
                    with pytest.raises(ValueError, match="protected Event authority"):
                        activation.activate(raw, assets.parent.parent, candidate, current, journal)
                activation.recover(raw, current, journal)
                assert current.resolve() == old and not journal.exists()

                with monkeypatch.context() as patch:
                    patch.setattr(activation, "atomic_switch", interrupted)
                    with pytest.raises(RuntimeError, match="fixture interruption"):
                        activation.activate(raw, assets.parent.parent, candidate, current, journal)
                activation.recover(raw, current, journal)
                assert current.resolve() == old and not journal.exists()

                with monkeypatch.context() as patch:
                    patch.setattr(activation, "recover", interrupted)
                    with pytest.raises(RuntimeError, match="fixture interruption"):
                        activation.activate(raw, assets.parent.parent, candidate, current, journal)
                assert current.resolve() == candidate and journal.exists()
                assert conn.execute("SELECT count(*) FROM event_followup_served_reports").fetchone() == (0,)
                conn.commit()
                for _ in range(2):
                    activation.recover(raw, current, journal)
                assert not journal.exists()
                base = datetime.fromtimestamp(current.lstat().st_mtime, timezone.utc)
                old_asset, replacement_asset = uuid4(), uuid4()
                conn.execute("SELECT setval(pg_get_serial_sequence('articles', 'id'), (SELECT max(id) FROM articles))")
                conn.execute("""CREATE TABLE illustration_assets (id uuid PRIMARY KEY, file_path text, alt_text text);
                                CREATE TABLE article_illustration_assignments (
                                    article_id bigint, asset_id uuid, published_at timestamptz, retired_at timestamptz
                                )""")
                conn.commit()
                with monkeypatch.context() as art:
                    art.setenv("SV_EVENT_ILLUSTRATIONS_DEV_ENABLED", "1")
                    brief = event_illustration.ArtBrief(breach_theme="Exposure of records")
                    old_id = event_illustration.stage(conn, event_slug=slug, draft=draft("Initial confirmed report"),
                                                      reviewed_digest=packet["release"]["draft_sha"], brief=brief)
                    conn.execute("INSERT INTO illustration_assets VALUES (%s,%s,'Original')",
                                 (old_asset, f"illustrations/{old_id}/hero.webp"))
                    conn.execute("INSERT INTO article_illustration_assignments VALUES (%s,%s,now(),NULL)", (old_id, old_asset))
                    args = dict(slug=slug, revision=initial, old_article_id=old_id, old_asset_id=str(old_asset), brief=brief)
                    new_id = event_illustration.stage_replacement(conn, **args)
                    assert event_illustration.stage_replacement(conn, **args) == new_id != old_id
                    assert [item["id"] for item in event_illustration.pending(conn)] == [new_id]
                    with pytest.raises(ValueError, match="currently serving"):
                        event_illustration.stage_replacement(conn, **{**args, "revision": "0" * 64})
                    packet["image"] = release.featured_image(conn, packet, old_id)
                    assert not release.refresh_served_illustration(conn, packet)
                    conn.execute("INSERT INTO illustration_assets VALUES (%s,%s,'Revised')",
                                 (replacement_asset, f"illustrations/{new_id}/hero.webp"))
                    conn.execute("INSERT INTO article_illustration_assignments VALUES (%s,%s,now(),NULL)",
                                 (new_id, replacement_asset))
                    assert release.refresh_served_illustration(conn, packet)
                    release.project_order(conn, packet)
                    (assets / f"{slug}.json").write_text(json.dumps(packet))
                    art_release = site / "releases" / "20261207000300"
                    art_detail = art_release / "events" / slug / "index.html"
                    art_detail.parent.mkdir(parents=True)
                    (art_release / "index.html").write_text("home")
                    art_detail.write_bytes(rendered + f'<img src="/illustrations/{new_id}/hero.webp" alt="Revised">'.encode())
                    conn.commit()

                    art.setenv("SV_ENV", "prod")
                    art.setenv("SV_EVENT_ATTENTION_PROD_ENABLED", "1")
                    art.setenv("SV_EVENT_FOLLOWUP_PROD_ENABLED", "1")
                    with monkeypatch.context() as failure:
                        failure.setattr(activation, "atomic_switch", interrupted)
                        with pytest.raises(RuntimeError, match="fixture interruption"):
                            activation.activate(raw, assets.parent.parent, art_release, current, journal)
                    activation.recover(raw, current, journal)
                    assert current.resolve() == candidate
                    active = "SELECT retired_at IS NULL FROM article_illustration_assignments WHERE article_id=%s"
                    assert conn.execute(active, (old_id,)).fetchone() == (True,)
                    conn.commit()
                    with monkeypatch.context() as interruption:
                        interruption.setattr(activation, "recover", interrupted)
                        with pytest.raises(RuntimeError, match="fixture interruption"):
                            activation.activate(raw, assets.parent.parent, art_release, current, journal)
                    assert current.resolve() == art_release
                    assert conn.execute(active, (old_id,)).fetchone() == (True,)
                    conn.commit()
                    activation.recover(raw, current, journal)
                    activation.recover(raw, current, journal)
                    assert conn.execute(active, (old_id,)).fetchone() == (False,)
                    assert conn.execute(active, (new_id,)).fetchone() == (True,)
                    assert conn.execute("""SELECT revision_sha,first_published_at,last_material_update_at,activated_at
                                           FROM event_followup_served_reports WHERE slug=%s""", (slug,)).fetchone() == (
                        initial, base, None, base,
                    )
                    assert conn.execute("SELECT 1 FROM illustration_assets WHERE id=%s", (old_asset,)).fetchone()
                    conn.commit()
                followup = base + timedelta(days=1)
                minor = base + timedelta(days=2)
                held = stage(initial, "material", "Insufficiently sourced claim")
                review(held, decision="hold")
                with pytest.raises(ValueError, match="No current independent approval"):
                    activate(held, followup)
                changed = stage(initial, "material", "New scope confirmed by authority")
                review(changed)
                material_order = release.prepare(conn, slug, changed)["release"]
                assert material_order["lead_on_activation"] is True
                assert material_order["first_published_at"] == base.isoformat()
                assert material_order["last_material_update_at"] is None
                activate(changed, followup)
                with pytest.raises(ValueError, match="predecessor has changed"):
                    stage(initial, "material", "Competing stale edit")
                correction = stage(changed, "cosmetic", "New scope confirmed by the authority")
                review(correction)
                cosmetic_order = release.prepare(conn, slug, correction)["release"]
                assert cosmetic_order["lead_on_activation"] is False
                assert cosmetic_order["first_published_at"] == base.isoformat()
                assert cosmetic_order["last_material_update_at"] == followup.isoformat()
                activate(correction, minor)
                assert conn.execute("""SELECT revision_sha,first_published_at,last_material_update_at,activated_at
                                       FROM event_followup_served_reports WHERE slug=%s""", (slug,)).fetchone() == (
                    correction, base, followup, minor,
                )
                event_followup.register(conn, slug="unpublished-2026-12-07", title="Unpublished test Event",
                                        organizations=["Fixture company"], incidents=["reset incident"])
                conn.commit()
                monkeypatch.setenv("SV_DB_URL", psycopg.conninfo.make_conninfo(
                    os.environ["SV_TEST_DB_URL"], options=f"-c search_path={name}",
                ))
                monkeypatch.setenv("SV_EVENT_ATTENTION_WRITER_TOKEN", "x" * 40)
                monkeypatch.setenv("SV_EVENT_FOLLOWUP_REVIEWER_TOKEN", "y" * 40)
                app = FastAPI()
                app.include_router(router(attention.connect))
                with TestClient(app) as client:
                    writer = {"Authorization": "Bearer " + "x" * 40}
                    reviewer = {"Authorization": "Bearer " + "y" * 40}
                    body = {"slug": slug, "predecessor": correction, "lease_id": str(lease),
                            "change_kind": "material", "change_reason": "New notice",
                            "draft": draft("Authority confirms a new exposed population").model_dump(mode="json")}
                    assert client.get("/v1/event-review/pending", headers=writer).status_code == 401
                    assert client.post("/v1/event-attention/drafts", headers=reviewer, json=body).status_code == 401
                    saved = client.post("/v1/event-attention/drafts", headers=writer, json=body).json()["revision_sha"]
                    pending = client.get("/v1/event-review/pending", headers=reviewer).json()["items"]
                    assert [item["revision_sha"] for item in pending] == [saved]
                    target = f"/v1/event-review/{slug}/{saved}"
                    page = client.get(target + "?limit=80", headers=reviewer).json()
                    assert page["next_offset"] == 80 and len(page["report_json_chunk"]) == 80
                    assert page["draft_sha"] == draft_digest(
                        EventDraft.model_validate(body["draft"]),
                    )
                    assert client.post(target, headers=reviewer, json={"decision": "pass", "rationale": "Checked evidence"}).status_code == 200
                    assert client.get(f"/v1/event-attention/events/{slug}", headers=writer).json()["revision_sha"] == correction

                    try:
                        import mcp
                    except ImportError:
                        return
                    from sempervigil import event_attention_mcp

                    class RevisionTransport:
                        def open(self, request, timeout):
                            response = client.get(urlsplit(request.full_url).path, headers=dict(request.header_items()))
                            if response.status_code != 200:
                                raise HTTPError(request.full_url, response.status_code, response.reason_phrase,
                                                None, BytesIO(response.content))
                            return BytesIO(response.content)

                    monkeypatch.setattr(event_attention_mcp, "build_opener", lambda *_: RevisionTransport())

                    async def read_predecessors():
                        server = event_attention_mcp.create_server("https://dev.example.test", "x" * 40)
                        async with mcp.Client(server) as sdk:
                            states = {}
                            for target_slug in (slug, "unpublished-2026-12-07", "missing-2026-12-07"):
                                result = await sdk.call_tool("events_get_current_revision", {"slug": target_slug})
                                states[target_slug] = result.structured_content
                            assert states[slug]["revision_sha"] == correction
                            assert states["unpublished-2026-12-07"]["revision_sha"] is None
                            assert states["missing-2026-12-07"] == {
                                "error": "event_revision_unverified", "http_status": 404,
                            }

                    asyncio.run(read_predecessors())
        finally:
            root.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def test_event_artwork_stage_is_dated_private_and_idempotent(monkeypatch):
    name = f"event_image_{uuid4().hex}"
    schema = sql.Identifier(name)
    with psycopg.connect(os.environ["SV_TEST_DB_URL"], autocommit=True) as root:
        root.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            with psycopg.connect(os.environ["SV_TEST_DB_URL"], options=f"-c search_path={name}") as raw:
                conn = DBConn(raw, "postgres")
                _bootstrap_schema(conn)
                paragraph = {"text": "Reviewed Event evidence", "citations": [1]}
                draft = EventDraft(title="Test Event", summary=paragraph,
                                   sections=[{"heading": "Impact", "paragraphs": [paragraph]}],
                                   sources=[{"title": "Notice", "url": "https://example.test/notice"}])
                args = {"event_slug": "example-company-2026-10-18", "draft": draft,
                        "reviewed_digest": draft_digest(draft),
                        "brief": event_illustration.ArtBrief(breach_theme="Medical files exposed")}
                monkeypatch.setenv("SV_EVENT_ILLUSTRATIONS_DEV_ENABLED", "1")
                monkeypatch.setenv("SV_ENV", "prod")
                with pytest.raises(ValueError, match="disabled"):
                    event_illustration.stage(conn, **args)
                monkeypatch.setenv("SV_ENV", "dev")
                with pytest.raises(ValueError, match="ISO incident date"):
                    event_illustration.stage(conn, **{**args, "event_slug": "example-company"})
                article_id = event_illustration.stage(conn, **args)
                assert event_illustration.stage(conn, **args) == article_id
                assert conn.execute("SELECT count(*) FROM articles").fetchone() == (1,)
                url, suppressed = conn.execute("SELECT original_url, meta_json::jsonb -> 'suppressed' FROM articles").fetchone()
                assert url.endswith("/events/example-company-2026-10-18/") and suppressed is True
        finally:
            root.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def test_committed_prefix_and_receipt_replay(monkeypatch):
    schema_name = f"attention_{uuid4().hex}"
    schema = sql.Identifier(schema_name)
    with psycopg.connect(os.environ["SV_TEST_DB_URL"], autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            with conn.transaction():
                conn.execute("CREATE TABLE article_evidence_revisions (revision_id text PRIMARY KEY, article_id bigint, source_version text)")
                conn.execute("CREATE TABLE breach_observations (id bigint PRIMARY KEY, notice_id bigint)")
                conn.execute("INSERT INTO article_evidence_revisions VALUES ('r1', 1, 's1'), ('r2', 2, 's2'), ('r3', 3, 's3')")
                conn.execute("INSERT INTO breach_observations VALUES (42, 14)")
                conn.execute("CREATE TABLE schema_migrations (version text PRIMARY KEY, applied_at text)")
                monkeypatch.setenv("SV_ENV", "prod")
                monkeypatch.setenv("SV_EVENT_ATTENTION_DEV_ENABLED", "1")
                migrate_event_attention(conn)
                assert conn.execute("SELECT to_regclass('event_attention_lanes')").fetchone() == (None,)
                monkeypatch.setenv("SV_EVENT_ATTENTION_PROD_ENABLED", "1")
                assert attention.enabled() and not event_followup.enabled()
                monkeypatch.setenv("SV_EVENT_FOLLOWUP_PROD_ENABLED", "1")
                assert event_followup.enabled()
                migrate_event_attention(conn)
                monkeypatch.delenv("SV_EVENT_ATTENTION_PROD_ENABLED")
                monkeypatch.delenv("SV_EVENT_FOLLOWUP_PROD_ENABLED")
                monkeypatch.setenv("SV_ENV", "dev")
                migrate_event_attention(conn)
                migrate_event_attention(conn)
                assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone() == (1,)
                assert attention.enqueue(conn, "article", "r1") == 1
                assert attention.enqueue(conn, "article", "r1") == 1
                assert attention.enqueue(conn, "article", "r2") == 2
                assert attention.enqueue(conn, "breach", 42) == 1

            with pytest.raises(RuntimeError), conn.transaction():
                assert attention.enqueue(conn, "article", "r3") == 3
                raise RuntimeError("simulate producer crash before commit")
            assert attention.pending(conn, "article") == {
                "cursor": 0, "high_water": 2, "items": [(1, "r1", None, 1, "s1", None), (2, "r2", None, 2, "s2", None)],
            }

            with pytest.raises(RuntimeError, match="requires a transaction"):
                attention.enqueue(conn, "article", "r3")
            with conn.transaction():
                lease = attention.claim_writer(conn)["lease_id"]
            request = {"cursor": 0, "request_key": uuid4(), "assessed_by": "editor", "lease_id": lease}
            with pytest.raises(ValueError, match="contiguous"), conn.transaction():
                attention.acknowledge(conn, "article", decisions=[(2, "hold", "Needs corroboration")], **request)
            batch = [(1, "hold", "Missing primary source"), (2, "candidate", "Confirmed incident")]
            with pytest.raises(RuntimeError), conn.transaction():
                attention.acknowledge(conn, "article", decisions=batch, **request)
                raise RuntimeError("simulate caller crash before commit")
            assert attention.pending(conn, "article")["cursor"] == 0
            with conn.transaction():
                assert attention.acknowledge(conn, "article", decisions=batch, **request) == 2
            with conn.transaction():
                assert attention.acknowledge(conn, "article", decisions=batch, **request) == 2
            with pytest.raises(ValueError, match="already used"), conn.transaction():
                attention.acknowledge(conn, "article", decisions=batch[:1], **request)
            assert attention.pending(conn, "article")["items"] == []
            assert attention.pending(conn, "breach")["items"] == [(1, None, 42, None, None, 14)]

            with conn.transaction():
                assert attention.enqueue(conn, "article", "r3") == 3
                conn.execute("DELETE FROM article_evidence_revisions WHERE revision_id='r3'")
                conn.execute("UPDATE event_attention_writer SET expires_at=clock_timestamp() - interval '1 second'")

            def connect():
                return psycopg.connect(os.environ["SV_TEST_DB_URL"], options=f"-c search_path={schema_name}")

            with conn.transaction(), connect() as second:
                assert attention.enqueue(conn, "article", "r1") == 1
                with pytest.raises(psycopg.errors.LockNotAvailable), second.transaction():
                    second.execute("SET LOCAL lock_timeout = '100ms'")
                    attention.enqueue(second, "article", "r1")

            app = FastAPI()
            monkeypatch.setenv("SV_DB_URL", psycopg.conninfo.make_conninfo(
                os.environ["SV_TEST_DB_URL"], options=f"-c search_path={schema_name}",
            ))
            app.include_router(router(attention.connect))
            client = TestClient(app)
            base = "/v1/event-attention"
            auth = {"Authorization": "Bearer " + "x" * 40}
            monkeypatch.setenv("SV_EVENT_ATTENTION_WRITER_TOKEN", "x" * 40)
            monkeypatch.setenv("SV_EVENT_ATTENTION_DEV_ENABLED", "1")
            monkeypatch.setenv("SV_ENV", "prod")
            assert client.get(f"{base}/work/article", headers=auth).status_code == 404
            monkeypatch.setenv("SV_ENV", "dev")
            assert client.get(f"{base}/work/article").status_code == 401
            assert client.get(f"{base}/work/article", headers=[*auth.items(), *auth.items()]).status_code == 401
            monkeypatch.setenv("SV_RESEARCH_MCP_TOKEN", "x" * 40)
            assert client.post(f"{base}/lease", headers=auth).status_code == 404
            monkeypatch.delenv("SV_RESEARCH_MCP_TOKEN")
            new_lease = client.post(f"{base}/lease", headers=auth).json()["lease_id"]
            assert client.post(f"{base}/lease", headers=auth).status_code == 409
            assert client.get(f"{base}/work/article", headers=auth).json()["items"][0]["evidence_removed"]
            body = {"cursor": 2, "request_key": str(uuid4()), "lease_id": str(lease),
                    "decisions": [{"sequence": 3, "decision": "candidate", "rationale": "Removed evidence"}]}
            endpoint = f"{base}/work/article/dispositions"
            assert client.post(endpoint, headers=auth, json=body).status_code == 409
            body["lease_id"] = new_lease
            assert client.post(endpoint, headers=auth, json=body).status_code == 409
            body["decisions"][0]["decision"] = "reject"
            assert client.post(endpoint, headers=auth, json=body).json() == {"acknowledged": 3}
            assert client.post(endpoint, headers=auth, json=body).json() == {"acknowledged": 3}
            assert conn.execute("SELECT assessed_by FROM event_attention_dispositions WHERE sequence = 3").fetchone() == ("jorge-events-dev",)

            try:
                import mcp
            except ImportError:
                return
            from sempervigil import event_attention_mcp

            class RouterTransport:
                def open(self, request, timeout):
                    url = urlsplit(request.full_url)
                    assert url.hostname == "dev.example.test"
                    response = client.request(request.method, f"{url.path}?{url.query}",
                                              headers=dict(request.header_items()), content=request.data)
                    assert response.status_code == 200, response.text
                    return BytesIO(response.content)

            monkeypatch.setattr(event_attention_mcp, "build_opener", lambda *_: RouterTransport())
            client.post(f"{base}/lease/release", headers=auth, json={"lease_id": new_lease})

            async def native():
                async with mcp.Client(event_attention_mcp.create_server("https://dev.example.test", "x" * 40)) as sdk:
                    names = {tool.name for tool in (await sdk.list_tools()).tools}
                    assert names == {"events_claim_triage", "events_list_work", "events_record_dispositions", "events_release_triage"}
                    claimed = (await sdk.call_tool("events_claim_triage", {})).structured_content
                    queue = (await sdk.call_tool("events_list_work", {"lane": "breach"})).structured_content
                    assert queue["items"][0]["breach_observation_id"] == 42
                    assert queue["items"][0]["breach_notice_id"] == 14
                    saved = await sdk.call_tool("events_record_dispositions", {"lane": "breach", "submission": {
                        "cursor": queue["cursor"], "request_key": str(uuid4()), "lease_id": claimed["lease_id"],
                        "decisions": [{"sequence": 1, "decision": "hold", "rationale": "Need an authority source"}],
                    }})
                    assert saved.structured_content == {"acknowledged": 1}
                    released = await sdk.call_tool("events_release_triage", {"lease": {"lease_id": claimed["lease_id"]}})
                    assert released.structured_content == {"released": True}

            asyncio.run(native())
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def test_owner_can_advance_held_breach_without_rewriting_jorge_decision():
    name = f"event_advance_{uuid4().hex}"
    schema = sql.Identifier(name)
    with psycopg.connect(os.environ["SV_TEST_DB_URL"], autocommit=True) as root:
        root.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            with psycopg.connect(os.environ["SV_TEST_DB_URL"], options=f"-c search_path={name}") as conn:
                conn.execute("CREATE TABLE articles (id bigint PRIMARY KEY)")
                conn.execute("CREATE TABLE article_evidence_revisions (revision_id text PRIMARY KEY, article_id bigint, source_version text)")
                conn.execute("CREATE TABLE breach_notices (id bigint PRIMARY KEY)")
                conn.execute("CREATE TABLE breach_observations (id bigint PRIMARY KEY, notice_id bigint REFERENCES breach_notices(id))")
                conn.execute(attention.SCHEMA)
                conn.execute(event_followup.SCHEMA)
                conn.execute(event_followup.LEAD_SCHEMA)
                conn.execute(attention.BREACH_ADVANCE_SCHEMA)
                conn.execute("INSERT INTO breach_notices VALUES (17), (18)")
                conn.execute("INSERT INTO breach_observations VALUES (101, 17), (102, 18)")
                assert attention.enqueue(conn, "breach", 101) == 1
                lease = attention.claim_writer(conn)["lease_id"]
                assert attention.acknowledge(
                    conn, "breach", cursor=0, request_key=uuid4(), assessed_by="jorge",
                    decisions=[(1, "hold", "Scope unclear")], lease_id=lease,
                ) == 1
                assert attention.breach_review_status(conn, 17)["items"][0]["rationale"] == "Scope unclear"
                with pytest.raises(ValueError, match="filing changed"):
                    attention.advance_breach(conn, 17, 102, "owner", "Wrong filing")
                assert attention.advance_breach(conn, 17, 101, "owner", "Investigate scope") == {"sequence": 2, "status": "queued"}
                assert attention.advance_breach(conn, 17, 101, "owner", "Duplicate request") == {"sequence": 2, "status": "already_requested"}
                assert attention.pending_breach_requests(conn, 1, 3) == {2: "Investigate scope"}
                assert attention.enqueue(conn, "breach", 101) == 1
                state = attention.breach_review_status(conn, 17)
                assert not state["can_advance"]
                assert state["items"][1]["decision"] == "hold"
                assert state["items"][1]["rationale"] == "Scope unclear"
                assert attention.advance_breach(conn, 18, 102, "owner", "Investigate impact")["sequence"] == 3
                assert attention.pending(conn, "breach")["high_water"] == 3
                assert attention.pending(conn, "breach")["cursor"] == 1
        finally:
            root.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
