from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

from sempervigil.research_arxiv import Paper
from sempervigil import research_arxiv_discovery
from sempervigil.research_arxiv_discovery import Cursor, prepare_page
from sempervigil.research_arxiv_selection import assess, discovery_url

pytestmark = pytest.mark.offline


@pytest.mark.parametrize(("title", "abstract", "status"), [
    ("Prompt-injection defense", "We evaluate mitigation for production tool calling.", "selected"),
    ("Dependency confusion in software packages", "We measure package deployment exposure.", "selected"),
    ("Cybersecurity policy", "A field study of regulation and enforcement.", "selected"),
    ("Prompt injection in agent workflows", "An overview of related research.", "held"),
    ("Prompt injection in agent workflows", "", "held"),
    ("Learning to retrieve images", "We evaluate a neural retrieval system in production.", "rejected"),
    ("An antiphishing spelling test", "An evaluation of generic AI and cryptography.", "rejected"),
    (
        "Post-Quantum Location-Attested Spectrum Access with Bilateral Privacy for Database-Driven Cognitive Radio Networks",
        "A spectrum-grant scheme gives licensed and secondary users location privacy and assurance. "
        "The authors use anonymous credentials and game-based reductions, then evaluate CBRS network simulations.",
        "rejected",
    ),
    (
        "Phishing and credential theft in cognitive radio operators",
        "We demonstrate prompt injection and privilege escalation in production browser tool calling and evaluate mitigation.",
        "selected",
    ),
])
def test_cybernews_relevance(title, abstract, status):
    paper = Paper("2612.05999v1", "2612.05999", title, abstract, "", "", ("cs.CR",), ())
    decision = assess(paper)
    assert decision.status == status
    assert decision == assess(paper)
    assert decision.rules_version and decision.reason


def test_discovery_has_category_specific_constraints_and_stable_paging():
    start = datetime(2026, 11, 28, tzinfo=timezone.utc)
    end = datetime(2026, 12, 5, tzinfo=timezone.utc)
    params = parse_qs(urlsplit(discovery_url(start, end, 25, 25)).query)
    query = params["search_query"][0]
    assert "(cat:cs.CR) OR" in query
    assert 'cat:cs.CV) AND (ti:"prompt injection"' in query
    assert 'cat:cs.SI) AND (ti:"phishing"' in query
    assert "submittedDate:[202611280000 TO 202612050000]" in query
    assert params["start"] == ["25"]


def test_page_keeps_license_and_advances_by_feed_slots():
    cursor = Cursor.window(datetime(2026, 12, 5, tzinfo=timezone.utc))
    entry = """
      <entry><id>https://arxiv.org/abs/2612.12345v1</id>
        <title>Prompt injection defense</title><summary>We evaluate browser mitigation.</summary>
        <link rel="license" href="https://creativecommons.org/licenses/by/4.0/" />
      </entry>"""
    feed = f"""<feed xmlns="http://www.w3.org/2005/Atom"
      xmlns:os="http://a9.com/-/spec/opensearch/1.1/">
      <os:totalResults>3</os:totalResults><os:startIndex>0</os:startIndex>
      {entry}{entry}</feed>"""
    records, next_cursor = prepare_page(feed.encode(), cursor, 2)
    assert len(records) == 1
    assert records[0]["decision"]["status"] == "selected"
    assert records[0]["paper"]["license_url"] == "https://creativecommons.org/licenses/by/4.0/"
    assert records[0]["status"] == "metadata_only"
    assert next_cursor.offset == 2
    with pytest.raises(ValueError, match="does not match"):
        prepare_page(feed.encode(), next_cursor, 2)


def test_failed_page_preserves_frozen_cursor_and_backs_off(monkeypatch):
    monkeypatch.setenv("SV_ARXIV_DISCOVERY_ENABLED", "1")
    monkeypatch.setattr(research_arxiv_discovery, "get_setting", lambda conn, key, default: default)
    state = Mock()
    monkeypatch.setattr(research_arxiv_discovery, "set_setting", state)
    monkeypatch.setattr(research_arxiv_discovery, "download", Mock(side_effect=TimeoutError()))
    conn = Mock()
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    with pytest.raises(TimeoutError):
        research_arxiv_discovery.run_discovery(conn, now, Path("/unused"))
    receipt = state.call_args.args[2]
    assert receipt["cursor"]["start"] == "2026-11-28T00:00:00+00:00"
    assert receipt["cursor"]["offset"] == 0
    assert receipt["due"] == "2026-12-05T00:02:00+00:00"
    conn.commit.assert_not_called()


def test_refresh_only_stores_new_revisions_for_known_ids(monkeypatch):
    from urllib.parse import parse_qs, urlsplit

    current = {"paper": {"version": "2612.12345v1"}}
    monkeypatch.setattr(research_arxiv_discovery, "list_snapshots", lambda conn: [("digest", current)])
    atom = b"""<feed xmlns="http://www.w3.org/2005/Atom"><entry>
      <id>https://arxiv.org/abs/2612.12345v2</id><title>Prompt injection defense</title>
      <summary>We evaluate browser mitigation.</summary></entry></feed>"""
    fetch = Mock(return_value=atom)
    checkpoint = Mock()
    monkeypatch.setattr(research_arxiv_discovery, "download", fetch)
    monkeypatch.setattr(research_arxiv_discovery, "_commit_page", checkpoint)
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    research_arxiv_discovery._refresh_versions(
        Mock(), {"refresh_pending": True}, now, Path("/unused"), 360, "pin",
        {"held_at": 3, "selected_at": 6},
    )
    params = parse_qs(urlsplit(fetch.call_args.args[0]).query)
    assert params["id_list"] == ["2612.12345"]
    _, state, records = checkpoint.call_args.args
    assert records[0]["paper"]["version"] == "2612.12345v2"
    assert state["refresh_after"] == "2612.12345"
    assert state["due"] == "2026-12-05T06:00:00+00:00"
