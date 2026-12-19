"""Deterministic arXiv discovery scope and Cybernews relevance decisions."""

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import re
from unicodedata import normalize
from urllib.parse import urlencode

from .research_arxiv import API, Paper


AI_TOPICS = (
    "prompt injection", "agent security", "tool poisoning", "rag security",
    "data poisoning", "model poisoning", "model extraction", "privacy leakage",
    "adversarial evasion", "deepfake detection", "deepfake fraud",
    "llm jailbreak", "jailbreaking large language models", "agent-targeted cloaking",
)
SYSTEM_TOPICS = (
    "software supply chain", "dependency confusion", "vulnerability detection",
    "privilege escalation", "malware", "ransomware", "container isolation",
    "cloud security", "access control", "memory safety", "credential theft",
    "side-channel attack", "logon anomaly detection", "security threats from logon data",
)
HUMAN_TOPICS = (
    "phishing", "usable authentication", "social engineering", "security behavior",
    "cybersecurity policy", "privacy regulation", "online abuse",
    "internet security measurement",
)
DISCOVERY_GROUPS = (
    (("cs.CR",), ()),
    (("cs.SE", "cs.OS", "cs.NI", "cs.DC", "cs.AR", "cs.PL", "cs.DB"), SYSTEM_TOPICS),
    (("cs.AI", "cs.LG", "cs.CL", "cs.MA", "cs.IR", "cs.CV"), AI_TOPICS),
    (("cs.CY", "cs.HC", "cs.SI"), HUMAN_TOPICS),
)
RULES_VERSION = "cybernews-arxiv-v1"
RULES = (
    ("AI security topic", 4, AI_TOPICS),
    ("Systems security topic", 4, SYSTEM_TOPICS),
    ("Human or policy security topic", 4, HUMAN_TOPICS),
    ("Practical environment", 2, (
        "production", "enterprise", "open source", "browser", "operating system",
        "deployment", "real world", "software packages", "tool calling", "cloud",
        "saas", "consumer bci headsets",
    )),
    ("Mitigation or measured impact", 2, (
        "mitigation", "defense", "defence", "detection", "field study", "measurement",
        "patch", "demonstrate", "evaluate",
    )),
    ("Specialized wireless spectrum research", -5, (
        "cognitive radio", "spectrum access", "spectrum sharing", "signal reconstruction",
    )),
    ("Theoretical cryptography", -3, (
        "game based reductions", "random oracle model", "security reduction",
    )),
)


def discovery_url(
    start: datetime, end: datetime, offset: int, page_size: int,
    groups=DISCOVERY_GROUPS,
) -> str:
    if (start.tzinfo is None or end.tzinfo is None or start >= end
            or not 1 <= page_size <= 100 or not 0 <= offset <= 1000 or not groups):
        raise ValueError("Invalid arXiv discovery window or page")
    clauses = []
    for categories, terms in groups:
        if not categories or any(not re.fullmatch(r"cs\.[A-Z]{2}", cat) for cat in categories):
            raise ValueError("Invalid arXiv category")
        if any(not re.fullmatch(r"[\w -]{2,80}", term) for term in terms):
            raise ValueError("Invalid arXiv search phrase")
        category_query = " OR ".join(f"cat:{category}" for category in categories)
        topic_query = " OR ".join(f'{field}:"{term}"' for term in terms for field in ("ti", "abs"))
        clauses.append(f"(({category_query}) AND ({topic_query}))" if terms else f"({category_query})")
    start, end = (date.astimezone(timezone.utc) for date in (start, end))
    query = f"({' OR '.join(clauses)}) AND submittedDate:[{start:%Y%m%d%H%M} TO {end:%Y%m%d%H%M}]"
    return API + "?" + urlencode({
        "search_query": query, "start": offset, "max_results": page_size,
        "sortBy": "submittedDate", "sortOrder": "ascending",
    })


@dataclass(frozen=True)
class Decision:
    status: str
    score: int
    reason: str
    evidence: tuple[dict, ...]
    rules_version: str = RULES_VERSION


def _words(value: str) -> str:
    return " " + " ".join(re.findall(r"\w+", normalize("NFKC", value).casefold())) + " "


def assess(paper: Paper, *, held_at: int = 3, selected_at: int = 6) -> Decision:
    if not 1 <= held_at < selected_at <= 16:
        raise ValueError("Invalid arXiv selection thresholds")
    text = {"title": _words(paper.title), "abstract": _words(paper.abstract)}
    score = 0
    evidence = []
    has_topic = False
    for label, weight, phrases in RULES:
        matches = [
            {"phrase": phrase, "field": field}
            for phrase in phrases
            for field, value in text.items()
            if _words(phrase) in value
        ]
        if matches:
            score += weight
            evidence.append({"rule": label, "weight": weight, "matches": matches})
            has_topic |= weight == 4
    if not has_topic:
        status, reason = "rejected", "No matched cybersecurity topic for the Cybernews audience"
    elif not paper.abstract.strip():
        status, reason = "held", "Abstract missing"
    elif score >= selected_at:
        status, reason = "selected", "Cybersecurity topic and supporting relevance evidence met the threshold"
    elif score >= held_at:
        status, reason = "held", "Cybersecurity topic matched but relevance evidence is limited"
    else:
        status, reason = "rejected", "Matched scope penalties outweighed relevance evidence"
    return Decision(status, score, reason, tuple(evidence))


def configuration_digest(groups=DISCOVERY_GROUPS, *, held_at: int = 3, selected_at: int = 6) -> str:
    """Pin the discovery and scoring inputs independently of the page cursor."""
    value = (groups, RULES_VERSION, RULES, held_at, selected_at)
    return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()
