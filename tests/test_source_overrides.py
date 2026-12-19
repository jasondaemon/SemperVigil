from __future__ import annotations

import logging
import re
import pytest

from sempervigil.pipelines.content_fetch import extract_content_from_html
from sempervigil.source_overrides import normalize_source_overrides, should_allow_url


def test_override_allowlist_blocklist() -> None:
    allow = re.compile(r"^https://example\\.com/story/")
    block = re.compile(r"/tag/")
    ok, reason = should_allow_url("https://example.com/story/ok", allow, block)
    assert ok is True
    assert reason is None

    ok, reason = should_allow_url("https://example.com/tag/something", allow, block)
    assert ok is False
    assert reason == "blocklist_match"

    ok, reason = should_allow_url("https://example.com/other", allow, block)
    assert ok is False
    assert reason == "allowlist_miss"


@pytest.mark.offline
def test_jsonld_articlebody_extraction() -> None:
    html = """
    <html><head>
    <script type="application/ld+json">
    {"@context":"https://schema.org","@type":"NewsArticle","articleBody":"Hello world body."}
    </script>
    </head><body><p>fallback</p></body></html>
    """
    overrides = {"content": {"mode": "jsonld_articlebody", "min_chars": 1, "allow_fallback_to_default": False}}
    result = extract_content_from_html(
        html, overrides=overrides, logger=logging.getLogger("test")
    )
    assert result == {"method": "jsonld_articlebody", "content_text": "Hello world body."}


@pytest.mark.offline
@pytest.mark.parametrize("selectors,expected", [
    (["#articlebody", ".post-body", "#articlebody"], "Main body Repeated Repeated Caption"),
    ([".post-body", "#articlebody"], "Caption Main body Repeated Repeated"),
])
def test_overlapping_content_selectors_emit_each_text_node_once(selectors, expected):
    html = ('<div class="post-body"><p>Caption</p><div id="articlebody">'
            '<p>Main <strong>body</strong></p><p>Repeated</p><p>Repeated</p>'
            '<div class="latest">Excluded</div></div></div>')
    overrides = {"content": {"mode": "css_selectors", "include_selectors": selectors,
                             "exclude_selectors": [".latest"], "allow_fallback_to_default": False}}
    result = extract_content_from_html(html, overrides=overrides, logger=logging.getLogger("test"))
    assert result == {"method": "css_selectors", "content_text": expected}


def test_discovery_mode_rss_only_defaults() -> None:
    overrides = normalize_source_overrides({"discovery": {"mode": "rss_only"}})
    assert overrides["discovery"]["mode"] == "default"


def test_discovery_mode_unknown_defaults() -> None:
    overrides = normalize_source_overrides({"discovery": {"mode": "typo_value"}})
    assert overrides["discovery"]["mode"] == "default"


def test_discovery_not_before_requires_iso_date() -> None:
    assert normalize_source_overrides({"discovery": {"not_before": "2026-11-14"}})["discovery"]["not_before"] == "2026-11-14"
    with pytest.raises(ValueError, match="discovery.not_before"):
        normalize_source_overrides({"discovery": {"not_before": "11/14/2026"}})
