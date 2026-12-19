from datetime import datetime, timezone
import json
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import pytest

from sempervigil import research_arxiv as arxiv

pytestmark = pytest.mark.offline


FEED = b'''<feed xmlns="http://www.w3.org/2005/Atom">
<entry><id>http://arxiv.org/abs/2612.01234v1</id><title>Security paper</title><category term="cs.CR"/></entry>
<entry><id>http://arxiv.org/abs/2612.01234v1</id><title>Security paper</title><category term="cs.AI"/></entry>
<entry><id>http://arxiv.org/abs/2612.01234v2</id><title>Security paper revised</title></entry>
</feed>'''
HTML = b'''<article class="ltx_document"><nav><p>Skip links</p></nav>
<h2>Evaluation</h2><p>One <em>result</em>.</p><script>ignored()</script>
<h3>Limitations</h3><p>What the test did not cover.</p></article>'''


def test_query_requires_topics_and_bounds_the_search():
    now = datetime(2026, 12, 4, 12, 15, tzinfo=timezone.utc)
    params = parse_qs(urlsplit(arxiv.query_url({"cloud": ("cloud security",)}, now, 12)).query)
    query = params["search_query"][0]
    assert 'abs:"cloud security"' in query and 'cat:cs.CR' in query
    assert 'submittedDate:[202611271215 TO 202612041215]' in query
    with pytest.raises(ValueError):
        arxiv.query_url({"cloud": ('security" OR *',)}, now, 12)


def test_cross_lists_dedupe_without_collapsing_revisions():
    papers = arxiv.parse_feed(FEED)
    assert [p.version for p in papers] == ['2612.01234v1', '2612.01234v2']
    assert {p.paper_id for p in papers} == {'2612.01234'}
    with pytest.raises(ValueError, match="explicit paper version"):
        arxiv.parse_feed(FEED.replace(b"01234v1", b"01234"))


def test_html_retains_order_sections_and_passage_ids():
    passages = arxiv.html_passages(HTML)
    assert [p["section"] for p in passages] == ["Evaluation", "Limitations"]
    assert [p["id"] for p in passages] == ["p0001", "p0002"]
    assert all("Skip links" not in p["text"] for p in passages)
    with pytest.raises(ValueError, match="no structured article"):
        arxiv.html_passages(b"<p>Unavailable</p>")


def test_only_approved_version_is_fetched_and_snapshots_are_idempotent(tmp_path, monkeypatch):
    requests = []

    def download(url, media_type, lock):
        requests.append(url)
        return FEED if media_type == "application/atom+xml" else HTML

    monkeypatch.setattr(arxiv, "download", download)
    root = tmp_path / "private"
    for _ in range(2):
        assert arxiv.collect(root, arxiv.TOPICS, 5, {"2612.01234v1"}) == {
            "metadata_only": 1, "html_ready": 1, "html_unavailable": 0,
        }
    assert [url for url in requests if "/html/" in url] == ["https://arxiv.org/html/2612.01234v1"] * 2
    records = [json.loads(path.read_text()) for path in root.glob("*.json")]
    assert len(records) == 2
    ready = next(record for record in records if record["status"] == "html_ready")
    assert ready["source_type"] == "preprint" and len(ready["html_sha256"]) == 64
    ready_path = next(path for path in root.glob("*.json") if json.loads(path.read_text()) == ready)
    assert arxiv.read_evidence(root, ready_path.stem) == ready
    ready_path.write_text("{}")
    with pytest.raises(ValueError, match="snapshot digest mismatch"):
        arxiv.read_evidence(root, ready_path.stem)


def test_unavailable_html_keeps_metadata_without_false_fulltext(tmp_path, monkeypatch):
    def download(url, media_type, lock):
        if media_type == "application/atom+xml":
            return FEED
        raise HTTPError(url, 404, "Not Found", {}, None)

    monkeypatch.setattr(arxiv, "download", download)
    root = tmp_path / "private"
    assert arxiv.collect(root, arxiv.TOPICS, 5, {"2612.01234v1"})["html_unavailable"] == 1
    held = next(record for path in root.glob("*.json") if (record := json.loads(path.read_text()))["status"] == "html_unavailable")
    assert held["reason"] == "http_404" and "passages" not in held
