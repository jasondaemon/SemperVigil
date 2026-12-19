"""Deterministic publication decisions based on retained source evidence."""
from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from datetime import date, datetime
from urllib.parse import unquote, urlsplit

from .storage import _brief_day_from, _load_text_file, _meta_is_suppressed


PUBLICATION_POLICY_VERSION = 1
PUBLIC_FEED_EXCLUDED_SOURCE_IDS = frozenset({"web_enrich"})

_CYBER = re.compile(
    r"\b(?:cyber[\s-]?(?:security|attack|crime|defen[cs]e|espionage)|"
    r"cve-\d{4}-\d+|ransomware|malware|phishing|data breach|"
    r"information security|security (?:flaws?|patch(?:es)?|research|updates?|"
    r"advisory|vulnerabilit\w+|incident)|digital (?:privacy|forensics)|"
    r"credential theft|vulnerabilit\w+|zero[ -]day|software supply chain|"
    r"prompt injection|data protection|encryption|authentication|"
    r"account takeover|unauthori[sz]ed access|hackers?|hacked|surveillance|data leak|digital rights|scams?|fraud|social engineering)\b",
    re.IGNORECASE,
)
# Require corroboration between a source section and the headline. A missing
# cyber keyword alone is insufficient evidence to exclude a story.
_OFF_TOPIC = {
    "sports": re.compile(r"\b(?:football|basketball|baseball|soccer|playoffs?|touchdowns?)\b", re.I),
    "entertainment": re.compile(r"\b(?:film premiere|movie review|box office|concert tour|album review)\b", re.I),
    "food": re.compile(r"\b(?:recipes?|baking|cookbook|dinner ideas)\b", re.I),
    "lifestyle": re.compile(r"\b(?:recipes?|baking|cookbook|dinner ideas)\b", re.I),
    "travel": re.compile(r"\b(?:vacation|holiday destinations?|travel guide)\b", re.I),
}
_PODCAST_TITLE = re.compile(r"^(?:\[podcast\]|podcast\s*[:|–—-]|(?:podcast )?episode\s*#?\d+\b)", re.I)
_PODCAST_BOILERPLATE = re.compile(
    r"^(?:listen(?: now| here| on\b| to (?:the|this) (?:full )?(?:podcast|episode)\b)|"
    r"subscribe(?:\b|$)|(?:play|download) (?:the |this )?(?:podcast|episode|audio)\b|"
    r"(?:show notes|transcript|apple podcasts|spotify|rss feed)\s*[:.]?$)",
    re.I,
)
_EPISODE_TEASER = re.compile(r"^(?:in (?:this|today.s) episode|on this episode|this week on)\b", re.I)
_TECHNICAL_FINDING = re.compile(r"\b(?:found|confirmed|observed|detected|demonstrated|"
                                r"exposed|exfiltrated|blocked|revoked|patched|compromised)\b", re.I)
_SHOPPING_EVENT = re.compile(r"\b(?:cyber monday|black friday)\b", re.I)
_COMMERCE_SLUG = re.compile(r"(?:^|[-_/])(?:deals?|discounts?|shopping)(?:[-_/]|$)", re.I)


def publication_policy_start_day() -> str:
    value = os.environ.get("SV_PUBLICATION_POLICY_START_DAY", "").strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError:
            pass
    return ""


def article_edition_day(article: Mapping[str, object]) -> str:
    day = str(article.get("brief_day") or "").strip()
    timestamp = str(article.get("published_at") or article.get("ingested_at") or "")
    try:
        if day:
            return date.fromisoformat(day).isoformat()
        datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError:
        return ""
    return _brief_day_from(timestamp)


def publication_policy_applies(day: str, *, start_day: str) -> bool:
    return bool(start_day and day >= start_day)


def has_public_summary(value: object) -> bool:
    if isinstance(value, str):
        value = re.sub(r"^\x60\x60\x60[\w-]*\s*|\s*\x60\x60\x60$", "", value.strip()).strip()
        if not value:
            return False
        try:
            value = json.loads(value)
        except ValueError:
            return not value.startswith(("{", "["))
    if isinstance(value, Mapping):
        value = value.get("summary")
    return isinstance(value, str) and bool(value.strip())


def article_exclusion_reason(article: Mapping[str, object]) -> str | None:
    title = str(article.get("title") or "").strip()
    try:
        url = urlsplit(str(article.get("original_url") or ""))
        path = unquote(url.path).lower().strip("/")
        sections = path.split("/")[:-1]
    except ValueError:
        path, sections = "", []
    podcast = bool({"podcast", "podcasts"}.intersection(sections) or _PODCAST_TITLE.search(title))
    off_topic = any(pattern.search(title) for section, pattern in _OFF_TOPIC.items() if section in sections)
    off_topic = off_topic or bool(_SHOPPING_EVENT.search(title) and _COMMERCE_SLUG.search(path))
    if not (podcast or off_topic):
        return None

    body = str(article.get("content_text") or "").strip()
    if not body and article.get("extracted_text_path"):
        try:
            body = (_load_text_file(str(article["extracted_text_path"])) or "").strip()
        except UnicodeError:
            pass
        if not body:
            # A legacy extraction may be on another retained volume. Missing
            # access to that text is insufficient to call it an empty episode.
            return None

    acquired = bool(article.get("content_fetched_at") and not article.get("content_error"))
    if podcast and acquired:
        lines = [
            line for raw in body.splitlines()
            if (line := raw.strip()) and line.casefold() != title.casefold()
            and not line.startswith(("http://", "https://"))
            and not (len(line.split()) < 25 and _PODCAST_BOILERPLATE.search(line))
        ]
        if not lines or (
            len(lines) == 1 and _EPISODE_TEASER.search(lines[0]) and len(lines[0].split()) < 30
            and not _TECHNICAL_FINDING.search(lines[0])
        ):
            return "empty_podcast"
    if off_topic and body and not (_CYBER.search(title) or _CYBER.search(body)):
        return "non_cyber_section"
    return None


def article_publication_reason(
    article: Mapping[str, object], *, enforce_source_policy: bool = True, require_summary: bool = True,
) -> str | None:
    if _meta_is_suppressed(article.get("meta_json")):
        return "manually_suppressed"
    if str(article.get("source_id") or "").strip() in PUBLIC_FEED_EXCLUDED_SOURCE_IDS:
        return "source_not_public"
    if enforce_source_policy and (reason := article_exclusion_reason(article)):
        return reason
    if require_summary and not has_public_summary(article.get("summary_llm")):
        return "missing_summary"
    return None
