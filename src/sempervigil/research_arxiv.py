"""Bounded DEV intake for arXiv metadata and individually approved HTML."""

from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from xml.etree import ElementTree

from bs4 import BeautifulSoup


TOPICS = {
    "ai-security": ("prompt injection", "AI agent security", "machine learning security", "model extraction"),
    "software-supply-chain": ("software supply chain", "dependency security", "software signing"),
    "identity-and-access": ("authentication", "access control", "credential theft"),
    "vulnerability-and-defense": ("vulnerability detection", "vulnerability mitigation", "malware", "ransomware"),
    "privacy-and-infrastructure": ("privacy leakage", "cloud security", "network security", "usable security", "post-quantum security"),
}
API = "https://export.arxiv.org/api/query"
ATOM = "{http://www.w3.org/2005/Atom}"
VERSION = re.compile(r"(?:\d{4}\.\d{4,5}|[a-z][a-z.\-]+/\d{7})v[1-9]\d*")
MAX_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class Paper:
    version: str
    paper_id: str
    title: str
    abstract: str
    published_at: str
    updated_at: str
    categories: tuple[str, ...]
    authors: tuple[str, ...]
    license_url: str | None = None


def query_url(topics: dict[str, tuple[str, ...]], now: datetime, limit: int) -> str:
    if not 1 <= limit <= 25 or not topics:
        raise ValueError("Choose one or more topic groups and a limit from 1 through 25")
    clauses = []
    for terms in topics.values():
        if not terms:
            raise ValueError("Every topic group needs at least one search phrase")
        for term in terms:
            if not re.fullmatch(r"[\w -]{2,80}", term):
                raise ValueError("Search phrases must be plain words")
            clauses.extend((f'ti:"{term}"', f'abs:"{term}"'))
    now = now.astimezone(timezone.utc)
    start = now - timedelta(days=7)
    scope = "(cat:cs.CR OR cat:cs.AI OR cat:cs.LG OR cat:cs.SE)"
    query = f"{scope} AND ({' OR '.join(clauses)}) AND submittedDate:[{start:%Y%m%d%H%M} TO {now:%Y%m%d%H%M}]"
    return API + "?" + urlencode({"search_query": query, "start": 0, "max_results": limit,
                                  "sortBy": "submittedDate", "sortOrder": "descending"})


def parse_feed(raw: bytes) -> list[Paper]:
    # Atom does not require a DTD. Reject it before parsing external data.
    if len(raw) > MAX_BYTES or b"<!doctype" in raw.lower() or b"<!entity" in raw.lower():
        raise ValueError("Invalid arXiv Atom payload")
    root = ElementTree.fromstring(raw.decode("utf-8"))
    if root.tag != ATOM + "feed":
        raise ValueError("Expected an arXiv Atom feed")
    papers: dict[str, Paper] = {}
    for entry in root.findall(ATOM + "entry"):
        identifier = urlsplit(entry.findtext(ATOM + "id", ""))
        version = identifier.path.removeprefix("/abs/")
        if (identifier.scheme not in {"http", "https"} or identifier.netloc not in {"arxiv.org", "export.arxiv.org"}
                or not identifier.path.startswith("/abs/") or not VERSION.fullmatch(version)):
            raise ValueError("arXiv entry is missing an explicit paper version")
        title = " ".join(entry.findtext(ATOM + "title", "").split())
        if not title:
            raise ValueError("arXiv entry is missing a title")
        papers.setdefault(version, Paper(
            version, version.rsplit("v", 1)[0], title,
            " ".join(entry.findtext(ATOM + "summary", "").split()),
            entry.findtext(ATOM + "published", ""), entry.findtext(ATOM + "updated", ""),
            tuple(sorted({node.attrib["term"] for node in entry.findall(ATOM + "category") if node.get("term")})),
            tuple(node.findtext(ATOM + "name", "") for node in entry.findall(ATOM + "author")),
            next((node.get("href") for node in entry.findall(ATOM + "link")
                  if node.get("rel") == "license" and node.get("href")), None),
        ))
    return list(papers.values())


def html_passages(raw: bytes) -> list[dict[str, str]]:
    soup = BeautifulSoup(raw, "html.parser")
    article = soup.select_one("article.ltx_document, .ltx_document article, article")
    if article is None:
        raise ValueError("arXiv HTML contains no structured article")
    for node in article.select("script,style,template,nav,aside,.ltx_bibliography,.ltx_page_footer,[hidden]"):
        node.decompose()
    section = "Paper"
    passages = []
    for node in article.find_all(["h2", "h3", "h4", "h5", "h6", "p", "figcaption"]):
        value = " ".join(node.get_text(" ", strip=True).split())
        if not value:
            continue
        if node.name.startswith("h"):
            section = value
            continue
        anchor = node.get("id")
        if not anchor and (parent := node.find_parent("section", id=True)):
            anchor = parent.get("id")
        passage = {"id": f"p{len(passages) + 1:04d}", "section": section, "text": value}
        if anchor:
            passage["source_anchor"] = anchor
        passages.append(passage)
    if not passages:
        raise ValueError("arXiv HTML contains no readable passages")
    return passages


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def download(url: str, media_type: str, lock: Path) -> bytes:
    # All requests share this lock on the private research volume. The delay
    # before each request also applies after a previous process was restarted.
    with lock.open("ab") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        time.sleep(3)
        request = Request(url, headers={"User-Agent": "CyberNews primary-source DEV intake"})
        with build_opener(NoRedirect()).open(request, timeout=20) as response:
            if response.headers.get_content_type() != media_type:
                raise ValueError("Unexpected arXiv content type")
            raw = response.read(MAX_BYTES + 1)
            if len(raw) > MAX_BYTES:
                raise ValueError("arXiv response exceeded intake size limit")
        return raw


def store_record(root: Path, record: dict) -> None:
    data = json.dumps(record, sort_keys=True, ensure_ascii=False).encode()
    name = hashlib.sha256(data).hexdigest() + ".json"
    # Link a complete tempfile into place, retaining any previous snapshot.
    with tempfile.NamedTemporaryFile(dir=root) as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
        try:
            os.link(handle.name, root / name)
        except FileExistsError:
            pass


def read_snapshot(root: Path, digest: str) -> dict:
    """Resolve an exact private snapshot without allowing arbitrary paths."""
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("Expected a research snapshot digest")
    data = (root / f"{digest}.json").read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Research snapshot digest mismatch")
    return json.loads(data)


def read_evidence(root: Path, digest: str) -> dict:
    """Resolve and verify approved passages for the drafting boundary."""
    record = read_snapshot(root, digest)
    verify_passages(record)
    return record


def verify_passages(record: dict) -> None:
    if record.get("status") != "html_ready":
        raise ValueError("Research snapshot has no approved full-text evidence")
    passages = json.dumps(record["passages"], sort_keys=True, ensure_ascii=False).encode()
    if hashlib.sha256(passages).hexdigest() != record.get("passages_sha256"):
        raise ValueError("Research passage digest mismatch")


def collect(root: Path, topics: dict[str, tuple[str, ...]], limit: int, approved: set[str]) -> dict[str, int]:
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.stat().st_mode & 0o077:
        raise ValueError("Research intake directory must be private")
    lock = root / ".arxiv-request.lock"
    papers = parse_feed(download(query_url(topics, datetime.now(timezone.utc), limit), "application/atom+xml", lock))
    counts = {"metadata_only": 0, "html_ready": 0, "html_unavailable": 0}
    for paper in papers:
        text = f"{paper.title} {paper.abstract}"
        topic_matches = [name for name, terms in topics.items() if any(
            re.search(r"(?<!\w)" + re.escape(term) + r"(?!\w)", text, re.IGNORECASE) for term in terms
        )]
        record = {"paper": asdict(paper), "source_url": f"https://arxiv.org/abs/{paper.version}",
                  "source_type": "preprint", "topic_matches": topic_matches, "status": "metadata_only"}
        if paper.version in approved:
            url = f"https://arxiv.org/html/{paper.version}"
            try:
                raw = download(url, "text/html", lock)
                passages = html_passages(raw)
            except HTTPError as exc:
                if exc.code not in {404, 410}:
                    raise
                record.update(status="html_unavailable", reason=f"http_{exc.code}")
            except ValueError as exc:
                record.update(status="html_unavailable", reason=str(exc))
            else:
                encoded = json.dumps(passages, sort_keys=True, ensure_ascii=False).encode()
                record.update(status="html_ready", html_url=url, html_sha256=hashlib.sha256(raw).hexdigest(),
                              extraction_revision="arxiv-html-1", passages=passages,
                              passages_sha256=hashlib.sha256(encoded).hexdigest())
        store_record(root, record)
        counts[record["status"]] += 1
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private-dir", type=Path, required=True)
    parser.add_argument("--topics", type=Path, help="JSON mapping of editor-selected topic names to search phrases")
    parser.add_argument("--limit", type=int, default=12)
    parser.add_argument("--store-postgres", action="store_true", help="Persist the private snapshots to the DEV database")
    parser.add_argument("--approved-html", action="append", default=[], metavar="VERSIONED_ARXIV_ID",
                        help="Paper version individually cleared for private full-text storage and processing")
    args = parser.parse_args()
    topics = json.loads(args.topics.read_text()) if args.topics else TOPICS
    if not isinstance(topics, dict) or any(not isinstance(terms, (list, tuple)) or
            not all(isinstance(term, str) for term in terms) for terms in topics.values()):
        parser.error("topics must be a JSON object of named phrase lists")
    if not all(VERSION.fullmatch(version) for version in args.approved_html):
        parser.error("approved HTML requires an exact versioned arXiv ID")
    counts = collect(args.private_dir, topics, args.limit, set(args.approved_html))
    if args.store_postgres:
        from .db import connect_db
        from .research_arxiv_store import store_snapshot

        with closing(connect_db()) as conn:
            for path in args.private_dir.glob("*.json"):
                if re.fullmatch(r"[a-f0-9]{64}", path.stem):
                    store_snapshot(conn, read_snapshot(args.private_dir, path.stem))
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
