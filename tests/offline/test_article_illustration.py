from datetime import datetime, timezone
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

from sempervigil import article_illustration as images, openai_budget
from sempervigil.event_illustration import ArtBrief


pytestmark = pytest.mark.offline


def test_reviewed_event_gets_breach_art_direction_without_changing_news(tmp_path, monkeypatch):
    (tmp_path / "days").mkdir()
    (tmp_path / "index.json").write_text('{"latest_day":"2026-11-30"}')
    (tmp_path / "days/2026-11-30.json").write_text(json.dumps({"items": [
        {"kind": "article", "id": 12, "title": "News", "summary": "Public summary"},
    ]}))
    conn = SimpleNamespace(execute=lambda *args: SimpleNamespace(fetchall=lambda: []))
    monkeypatch.delenv("SV_EVENT_ILLUSTRATIONS_DEV_ENABLED", raising=False)
    assert "no readable text, logos" in images._candidate(conn, tmp_path, tmp_path)["art_direction"]
    brief = ArtBrief(breach_theme="Potential exposure of medical files", verified_breached_companies=["Prism"])
    monkeypatch.setattr(images.event_illustration, "pending", lambda _: [
        {"kind": "article", "id": 99, "title": "Prism Event", "summary": "Reviewed analysis", "brief": brief},
    ])
    event = images._candidate(conn, tmp_path, tmp_path)
    assert event["key"] == "99:event-editorial-v2"
    assert event["summary"] == "Reviewed analysis"
    assert "Potential exposure of medical files" in event["art_direction"]
    assert "official logos of these verified breached organizations: Prism" in event["art_direction"]
    assert "No newspaper or article layout" in images._image_prompt(event)
    assert "Reviewed analysis" not in images._image_prompt(event)
    monkeypatch.setattr(images.event_illustration, "pending", lambda _: [
        {"kind": "article", "id": 99, "title": "Prism Event", "summary": "Reviewed analysis", "brief": brief,
         "replacement": True},
    ])
    conn.execute = lambda _, args: SimpleNamespace(fetchall=lambda: (
        [("failed", "illustration_provider_http_429", datetime(2000, 1, 1, tzinfo=timezone.utc))]
        if args[1].startswith("99:") else []
    ))
    assert images._candidate(conn, tmp_path, tmp_path)["article_id"] == "12"


def test_current_feature_selection_skips_old_attempt_and_preserves_coverage(tmp_path):
    (tmp_path / "days").mkdir()
    (tmp_path / "index.json").write_text('{"latest_day":"2026-11-30"}')
    (tmp_path / "days/2026-11-30.json").write_text(json.dumps({"items": [
        {"kind": "article", "article_id": i, "summary": "Public summary"} for i in range(1, 9)
    ]}))
    available = SimpleNamespace(fetchall=lambda: [])
    blocked = SimpleNamespace(fetchall=lambda: [("failed", "illustration_provider_outcome_unknown", None)])
    conn = SimpleNamespace(execute=lambda sql, args: blocked if args[1].startswith("1:") else available)
    candidate = images._candidate(conn, tmp_path, tmp_path / "illustrations")
    assert candidate["article_id"] == "2"
    conn.execute = lambda sql, args: blocked if int(args[1].split(":")[0]) < 5 else available
    assert images._candidate(conn, tmp_path, tmp_path / "illustrations")["article_id"] == "5"
    conn.execute = lambda sql, args: blocked if int(args[1].split(":")[0]) <= 5 else available
    assert images._candidate(conn, tmp_path, tmp_path / "illustrations") is None


def test_feature_plan_prioritizes_newest_five_summaries_and_skips_superseded_candidates():
    import runpy

    plan = runpy.run_path(str(images.TOOLS / "illustration_lineup.py"))["plan"]
    edition = {"day": "2026-11-30", "items": [
        {"kind": "article", "article_id": number, "summary": "Public summary"} for number in range(1, 9)
    ]}
    edition["items"].insert(0, {"kind": "article", "article_id": 90, "summary": "  "})
    ready = set()
    for expected in ("1", "2", "3", "4", "5"):
        assert plan(edition, ready, ())["candidate"]["article_id"] == expected
        ready.add(expected)
    assert plan(edition, ready, ())["candidate"] is None
    edition["items"][:0] = [
        {"kind": "article", "article_id": number, "summary": "New public summary"} for number in range(91, 97)
    ]
    burst = plan(edition, ready, ())
    assert burst["featured_ids"] == ["91", "92", "93", "94", "95"]
    assert burst["candidate"]["article_id"] == "91"


def test_fixed_image_request_reservation_and_measured_charge(monkeypatch):
    payload = {"model": openai_budget.IMAGE_MODEL, "quality": "low", "size": "1200x800", "n": 1}
    assert openai_budget._reserved_cost(payload) > Decimal("0.12")
    assert openai_budget._actual_cost(payload["model"], {"input_tokens": 100, "output_tokens": 400}) == Decimal("0.012500")
    assert openai_budget._actual_cost(payload["model"], {}) is None
    with pytest.raises(ValueError, match="unsupported_image_request"):
        openai_budget._reserved_cost({**payload, "quality": "medium"})
    with pytest.raises(ValueError, match="unsupported_image_request"):
        openai_budget._reserved_cost({**payload, "size": "1536x1024"})
    monkeypatch.delenv("SV_OPENAI_MONTHLY_BUDGET_USD", raising=False)
    with pytest.raises(openai_budget.BudgetExceeded, match="image_budget_required"):
        openai_budget.reserve(payload, openai_budget.IMAGE_STAGE, image_cap=Decimal("5"))


def test_orchestrator_uses_existing_enqueue_on_normal_ticks(monkeypatch):
    import logging
    from sempervigil import orchestrator
    from sempervigil.config import validate_schedule_settings

    config = {"tasks": {"illustrations": {"enabled": True}}}
    assert validate_schedule_settings(config) == []
    calls = []
    monkeypatch.setattr(orchestrator, "get_schedule_settings", lambda conn: config)
    monkeypatch.setattr(images, "enqueue_current", lambda conn: calls.append(conn))
    conn = object()
    logger = logging.getLogger(__name__)
    monkeypatch.delenv("SV_ORCH_ILLUSTRATIONS_ENABLED", raising=False)
    orchestrator._tick_illustrations(conn, logger)
    assert not calls
    monkeypatch.setenv("SV_ORCH_ILLUSTRATIONS_ENABLED", "1")
    for _ in range(2):
        orchestrator._tick_illustrations(conn, logger)
    assert calls == [conn, conn]
    config["tasks"]["illustrations"]["enabled"] = False
    orchestrator._tick_illustrations(conn, logger)
    assert calls == [conn, conn]
