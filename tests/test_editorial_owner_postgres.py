import os
import json
from uuid import uuid4

import psycopg
import pytest

from sempervigil import event_attention, event_followup, event_followup_editorial as editorial
from sempervigil import event_illustration
from sempervigil import event_followup_activation as activation
from sempervigil.event_dev_preview import EventDraft
from sempervigil.event_followup_release import _hugo_page, prepare, prepare_ready_reports, verify_rendered


def test_exact_owner_consent_and_distinct_public_editorial(monkeypatch, tmp_path):
    for name, value in {
        "SV_ENV": "dev", "SV_EVENT_ATTENTION_DEV_ENABLED": "1", "SV_EVENT_FOLLOWUP_DEV_ENABLED": "1",
        "SV_EVENT_OWNER_PUBLICATION_DEV_ENABLED": "1", "SV_EVENT_OWNER_OIDC_ISSUER": "https://id.example.test",
        "SV_EVENT_OWNER_OIDC_SUBJECT": "owner-fixture", "SV_EVENT_AUTOMATIC_PUBLICATION_ENABLED": "1",
        "SV_EVENT_ILLUSTRATIONS_DEV_ENABLED": "1",
    }.items():
        monkeypatch.setenv(name, value)
    owner = {"issuer": "https://id.example.test", "subject": "owner-fixture"}
    slug = "editorial-fixture"
    with psycopg.connect(os.environ["SV_TEST_DB_URL"]) as db:
        # Everything is transaction-scoped and rolled back on exit.
        schema = "editorial_owner_" + uuid4().hex
        db.execute(f"CREATE SCHEMA {schema}")
        db.execute(f"SET LOCAL search_path TO {schema}")
        db.execute("""
            CREATE TABLE sources (id text PRIMARY KEY, name text, enabled integer,
                default_frequency_minutes integer, created_at text, updated_at text);
            CREATE TABLE articles (id bigserial PRIMARY KEY, source_id text, stable_id text,
                original_url text, normalized_url text, title text, ingested_at text, summary_llm text,
                summary_generated_at text, meta_json text, created_at text, updated_at text,
                UNIQUE (source_id, stable_id));
            CREATE TABLE illustration_assets (id uuid PRIMARY KEY, file_path text, alt_text text);
            CREATE TABLE article_illustration_assignments (article_id bigint, asset_id uuid,
                published_at timestamptz, retired_at timestamptz);
        """)
        db.execute("CREATE TABLE article_evidence_revisions (revision_id text PRIMARY KEY)")
        db.execute("CREATE TABLE breach_observations (id bigint PRIMARY KEY)")
        db.execute(event_attention.SCHEMA)
        db.execute(event_followup.SCHEMA)
        db.execute(editorial.SCHEMA)
        db.execute(editorial.OWNER_APPROVAL_SCHEMA)
        editorial.assign_topic(db, slug=slug, topic="Editorial fixture", **owner)
        assert editorial.pending_topics(db) == [{"slug": slug, "topic": "Editorial fixture"}]

        def stage(text, reason, predecessor=None):
            paragraph = {"text": text, "citations": [1]}
            draft = EventDraft(title="Editorial fixture", summary=paragraph, publication_section="editorial",
                               public_byline="Jorge (AI editorial assistant)",
                               sections=[{"heading": "Scope", "paragraphs": [paragraph]}],
                               sources=[{"title": "Original source", "url": "https://example.test/source"}])
            return editorial.stage_draft(db, slug=slug, predecessor=predecessor, author="jorge",
                                         change_kind="material" if predecessor else "initial",
                                         change_reason=reason, draft=draft)

        def review(revision):
            editorial.record_review(db, slug=slug, revision_sha=revision, reviewer="editorial", decision="pass",
                                    rationale="Checked source and claims")

        prior = stage("Original prose", "Initial draft")
        assert editorial.pending_topics(db) == []
        review(prior)
        prior_view = editorial.record_owner_view(db, slug=slug, revision_sha=prior, **owner)
        revised = stage("Replacement prose", "Edited for accuracy")
        assert editorial.approved_candidates(db) == []
        with pytest.raises(ValueError, match="stale"):
            editorial.approve_owner_view(db, slug=slug, revision_sha=prior, token=prior_view["token"], **owner)
        with pytest.raises(ValueError, match="independent approval"):
            editorial.record_owner_view(db, slug=slug, revision_sha=revised, **owner)
        review(revised)
        with pytest.raises(ValueError, match="unavailable"):
            editorial.record_owner_view(db, slug=slug, revision_sha=revised,
                                        issuer=owner["issuer"], subject="another-user")
        with pytest.raises(ValueError, match="owner approval"):
            prepare(db, slug, revised)
        event_illustration.stage_approved(db)
        assert event_illustration.pending(db) == []
        view = editorial.record_owner_view(db, slug=slug, revision_sha=revised, **owner)
        editorial.approve_owner_view(db, slug=slug, revision_sha=revised, token=view["token"], **owner)
        with pytest.raises(ValueError, match="already used"):
            editorial.approve_owner_view(db, slug=slug, revision_sha=revised, token=view["token"], **owner)
        assert editorial.approved_candidates(db) == [(slug, revised)]
        packet = prepare(db, slug, revised)
        assert _hugo_page(packet)["url"] == f"/editorial/{slug}/"
        html = f'<meta name="event-editorial-revision" content="{revised}"><meta name="event-editorial-draft" content="{view["draft_sha"]}">'
        with pytest.raises(ValueError, match="does not match"):
            verify_rendered(packet, html.encode())
        rendered = (html + '<meta name="author" content="Jorge (AI editorial assistant)">').encode()
        assert verify_rendered(packet, rendered)
        source = tmp_path / "source"
        assets = source / "assets" / "editorial-events"
        assets.mkdir(parents=True)
        packet_path = assets / f"{slug}.json"
        prepare_ready_reports(db, source)
        assert not packet_path.exists()
        packet_path.write_text(json.dumps(packet))
        site = tmp_path / "public"
        previous = site / "releases" / "20261209000100"
        previous.mkdir(parents=True)
        candidate = site / "releases" / "20261209000200"
        article = candidate / "editorial" / slug
        article.mkdir(parents=True)
        (candidate / "index.html").write_text("<a href='/editorial/editorial-fixture/'>Editorial</a>")
        (article / "index.html").write_bytes(rendered)
        current = site / "current"
        current.symlink_to("releases/20261209000100", target_is_directory=True)
        journal = tmp_path / "event-journal.json"
        with pytest.raises(ValueError, match="requires its ready featured illustration"):
            activation.activate(db, source, candidate, current, journal)
        assert os.readlink(current) == "releases/20261209000100"
        event_illustration.stage_approved(db)
        event_illustration.stage_approved(db)
        item, = event_illustration.pending(db)
        assert item["is_editorial"] and item["summary"] == "Replacement prose"
        image_url, alt = f"illustrations/{item['id']}/hero.webp", "Engraving of the editorial subject"
        asset_id = uuid4()
        db.execute("INSERT INTO illustration_assets VALUES (%s,%s,%s)", (asset_id, image_url, alt))
        db.execute("INSERT INTO article_illustration_assignments VALUES (%s,%s,now(),NULL)", (item["id"], asset_id))
        prepare_ready_reports(db, source)
        assert json.loads(packet_path.read_text())["image"] == {"url": image_url, "alt": alt}
        (article / "index.html").write_bytes(rendered + f'<img src="/{image_url}" alt="{alt}">'.encode())
        activation.activate(db, source, candidate, current, journal)
        assert os.readlink(current) == "releases/20261209000200"
        assert editorial._serving(db, slug) == revised

        edited = stage("Later reviewed change", "New supported information", predecessor=revised)
        with pytest.raises(ValueError, match="unavailable"):
            editorial.writer_reviewed_revision(db, slug, edited)
        monkeypatch.setenv("SV_EVENT_EDITORIAL_WRITER_APPROVAL_DEV_ENABLED", "1")
        with pytest.raises(ValueError, match="independent approval"):
            editorial.writer_reviewed_revision(db, slug, edited)
        review(edited)
        inspected = editorial.writer_reviewed_revision(db, slug, edited)
        assert inspected["report"]["public_byline"] == "Jorge (AI editorial assistant)"
        with pytest.raises(ValueError, match="does not match"):
            editorial.record_writer_approval(db, slug=slug, revision_sha=edited, draft_sha="0" * 64)
        editorial.record_writer_approval(db, slug=slug, revision_sha=edited, draft_sha=inspected["draft_sha"])
        assert db.execute("SELECT issuer,subject FROM event_editorial_owner_approvals WHERE revision_sha=%s",
                          (edited,)).fetchone() == ("sempervigil-editorial-writer", "jorge-events-dev")
        with pytest.raises(ValueError, match="already approved"):
            editorial.record_writer_approval(db, slug=slug, revision_sha=edited, draft_sha=inspected["draft_sha"])
        assert editorial.approved_candidates(db) == [(slug, edited)]
        prepare_ready_reports(db, source)
        assert json.loads(packet_path.read_text())["release"]["revision_sha"] == revised
        event_illustration.stage_approved(db)
        successor, = event_illustration.pending(db)
        assert successor["id"] != item["id"] and successor["summary"] == "Later reviewed change"
        db.rollback()


def test_production_flags_allow_chat_assignment_and_exact_review_only(monkeypatch):
    for name, value in {
        "SV_ENV": "prod", "SV_EVENT_ATTENTION_PROD_ENABLED": "1", "SV_EVENT_FOLLOWUP_PROD_ENABLED": "1",
        "SV_EVENT_OWNER_PUBLICATION_DEV_ENABLED": "1", "SV_EVENT_EDITORIAL_WRITER_APPROVAL_DEV_ENABLED": "1",
        "SV_EVENT_OWNER_OIDC_ISSUER": "https://id.example.test", "SV_EVENT_OWNER_OIDC_SUBJECT": "owner-fixture",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("SV_EVENT_EDITORIAL_WRITER_APPROVAL_PROD_ENABLED", raising=False)
    slug = "production-shaped-editorial"
    with psycopg.connect(os.environ["SV_TEST_DB_URL"]) as db:
        schema = "editorial_prod_" + uuid4().hex
        db.execute(f"CREATE SCHEMA {schema}")
        db.execute(f"SET LOCAL search_path TO {schema}")
        db.execute("CREATE TABLE articles (id bigint PRIMARY KEY)")
        db.execute("CREATE TABLE article_evidence_revisions (revision_id text PRIMARY KEY)")
        db.execute("CREATE TABLE breach_observations (id bigint PRIMARY KEY)")
        db.execute(event_attention.SCHEMA)
        db.execute(event_followup.SCHEMA)
        db.execute(editorial.SCHEMA)
        db.execute(editorial.OWNER_APPROVAL_SCHEMA)

        with pytest.raises(ValueError, match="unavailable"):
            editorial.assign_writer_topic(db, slug=slug, topic="An Editorial from chat")
        monkeypatch.setenv("SV_EVENT_EDITORIAL_WRITER_APPROVAL_PROD_ENABLED", "1")
        assert not editorial.owner_can_approve("https://id.example.test", "owner-fixture")
        editorial.assign_writer_topic(db, slug=slug, topic="An Editorial from chat")
        assert editorial.pending_topics(db) == [{"slug": slug, "topic": "An Editorial from chat"}]
        paragraph = {"text": "A sourcing and approval fixture.", "citations": [1]}
        draft = EventDraft(title="Editorial fixture", summary=paragraph, publication_section="editorial",
                           public_byline="Jason Daemon", sections=[{"heading": "Scope", "paragraphs": [paragraph]}],
                           sources=[{"title": "Primary source", "url": "https://example.test/source"}])
        revision = editorial.stage_draft(db, slug=slug, predecessor=None, author="jorge-events-prod",
                                         change_kind="initial", change_reason="Chat assignment", draft=draft)
        record = editorial.read_revision(db, slug, revision)
        with pytest.raises(ValueError, match="independent approval"):
            editorial.record_writer_approval(db, slug=slug, revision_sha=revision, draft_sha=record["draft_sha"])
        editorial.record_review(db, slug=slug, revision_sha=revision, reviewer="independent-events-reviewer-prod",
                                decision="pass", rationale="Verified primary source.")
        editorial.record_writer_approval(db, slug=slug, revision_sha=revision, draft_sha=record["draft_sha"])
        assert editorial.writer_revision_status(db, slug, revision) == {
            "revision_sha": revision, "review_decision": "pass", "review_rationale": "Verified primary source.",
            "approved": True, "published": False,
        }
        assert db.execute("SELECT subject FROM event_editorial_owner_approvals").fetchone() == ("jorge-events-prod",)
        assert editorial.approved_candidates(db) == [(slug, revision)]
        db.rollback()
