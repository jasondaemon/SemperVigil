"""Bounded acquisition of selected, licensed arXiv full text."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from .research_arxiv import VERSION, download, html_passages
from .research_arxiv_discovery import CONFIG
from .research_arxiv_store import latest_versions, list_snapshots, store_snapshot
from .storage import enqueue_job, get_setting, set_setting


JOB = "research_arxiv_acquire"
OVERRIDE = "research.arxiv.override."
ATTEMPT = "research.arxiv.acquisition."
QUOTA = "research.arxiv.downloads."
LICENSE_QUOTA = "research.arxiv.license_checks."
LICENSE_CHECK = "research.arxiv.license_check."
OPEN_LICENSE = re.compile(r"https?://creativecommons\.org/(?:licenses/by(?:-sa)?/4\.0|publicdomain/zero/1\.0)/?")
ARXIV_LICENSE = re.compile(r"https?://arxiv\.org/licenses/nonexclusive-distrib/1\.0/(?:license\.html)?")


def _permits_private_review(url: str) -> bool:
    return bool(OPEN_LICENSE.fullmatch(url) or ARXIV_LICENSE.fullmatch(url))


def _official_license(raw: bytes, source_url: str) -> str | None:
    page = BeautifulSoup(raw, "html.parser")
    links = {urljoin(source_url, link["href"]) for link in page.select(".abs-license a[href]")}
    return next(iter(links)) if len(links) == 1 else None


def effective_decision(conn, record: dict) -> dict | None:
    decision = record.get("decision")
    override = get_setting(conn, OVERRIDE + record["paper"]["version"], None)
    if not override:
        return decision
    return {**(decision or {}), **override, "overridden": True}


def _eligible(conn, config: dict, now: datetime, lookup_available: bool):
    rows = list_snapshots(conn)
    latest = latest_versions(rows)
    for _, record in rows:
        paper = record["paper"]
        version = paper["version"]
        if version not in latest or not VERSION.fullmatch(version):
            continue
        if (effective_decision(conn, record) or {}).get("status") != "selected":
            continue
        license_url = paper.get("license_url") or ""
        approved = not license_url and version in config.get("approved_html_versions", ())
        attempt = get_setting(conn, ATTEMPT + version, None)
        legacy_failure = (record["status"] == "html_unavailable" and attempt
                          and attempt.get("status") == "html_unavailable"
                          and not attempt.get("pdf_fallback"))
        if not legacy_failure and (record["status"] != "metadata_only" or attempt):
            continue
        if _permits_private_review(license_url) or approved:
            yield record, False
        elif not license_url:
            check = get_setting(conn, LICENSE_CHECK + version, {})
            verified = check.get("license_url") or ""
            if _permits_private_review(verified):
                yield {**record, "paper": {**paper, "license_url": verified},
                       "license_provenance": check["provenance"]}, False
            elif (lookup_available and not check.get("complete")
                  and (not check.get("retry_at") or datetime.fromisoformat(check["retry_at"]) <= now)):
                yield record, True


def _quota(conn, now: datetime, config: dict) -> tuple[str, int, int | None]:
    key = QUOTA + now.astimezone(timezone.utc).date().isoformat()
    used = int(get_setting(conn, key, 0))
    if os.getenv("SV_ARXIV_UNLIMITED_DOWNLOADS") == "1":
        return key, used, None
    limit = int(config.get("downloads_per_day", 10))
    if not 0 <= limit <= 50:
        raise ValueError("Invalid arXiv download limit")
    return key, used, limit


def enqueue_acquisition(conn, now: datetime) -> None:
    if os.getenv("SV_ARXIV_DISCOVERY_ENABLED") != "1":
        return
    config = get_setting(conn, CONFIG, {})
    key, used, limit = _quota(conn, now, config)
    checks = int(get_setting(conn, key.replace(QUOTA, LICENSE_QUOTA, 1), 0))
    if (limit is None or used < limit) and next(_eligible(conn, config, now, limit is None or checks < limit), None):
        enqueue_job(conn, JOB, None, debounce=True)


def pdf_passages(raw: bytes) -> list[dict[str, str]]:
    """Extract the PDF's embedded text in page order, with page citations."""
    if not raw.startswith(b"%PDF-"):
        raise ValueError("invalid_pdf")
    try:
        extracted = subprocess.run(
            ["pdftotext", "-enc", "UTF-8", "-", "-"], input=raw,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=15, check=True,
        ).stdout
    except (subprocess.SubprocessError, OSError) as exc:
        raise ValueError("pdf_extraction_failed") from exc
    passages = []
    for number, page in enumerate(extracted.decode("utf-8", errors="replace").split("\f"), 1):
        value = " ".join(page.split())
        if value:
            passages.append({"id": f"p{len(passages) + 1:04d}", "section": f"Page {number}",
                             "source_anchor": f"page={number}", "text": value})
    if sum(len(passage["text"]) for passage in passages) < 1000:
        raise ValueError("insufficient_embedded_pdf_text")
    return passages


def acquire_one(conn, now: datetime, lock: Path) -> dict:
    if os.getenv("SV_ARXIV_DISCOVERY_ENABLED") != "1":
        return {"status": "disabled"}
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("research.arxiv.acquisition",))
    config = get_setting(conn, CONFIG, {})
    key, used, limit = _quota(conn, now, config)
    license_key = key.replace(QUOTA, LICENSE_QUOTA, 1)
    checks = int(get_setting(conn, license_key, 0))
    candidate = None
    if limit is None or used < limit:
        candidate = next(_eligible(conn, config, now, limit is None or checks < limit), None)
    if candidate is None:
        conn.commit()
        return {"status": "no_eligible_paper"}
    selected, lookup = candidate
    record = dict(selected)
    version = record["paper"]["version"]
    if lookup:
        check_key = LICENSE_CHECK + version
        retry = {"retry_at": (now + timedelta(hours=6)).isoformat()}
        set_setting(conn, license_key, checks + 1, commit=False)
        set_setting(conn, check_key, retry, commit=False)
        conn.commit()
        source_url = f"https://arxiv.org/abs/{version}"
        try:
            raw = download(source_url, "text/html", lock)
        except (OSError, ValueError):
            return {"status": "license_lookup_retry", "version": version}
        license_url = _official_license(raw, source_url)
        provenance = {"source_url": source_url, "method": "arxiv_abstract_page",
                      "page_sha256": hashlib.sha256(raw).hexdigest()}
        set_setting(conn, check_key, {"complete": True, "license_url": license_url,
                                     "provenance": provenance})
        return {"status": "license_checked", "version": version,
                "eligible": _permits_private_review(license_url or "")}
    attempt = ATTEMPT + version
    set_setting(conn, key, used + 1, commit=False)
    set_setting(conn, attempt, {"status": "started", "at": now.isoformat(),
                                "pdf_fallback": True}, commit=False)
    conn.commit()

    url = f"https://arxiv.org/html/{version}"
    record.pop("reason", None)
    source_format = "html"
    try:
        raw = download(url, "text/html", lock)
        passages = html_passages(raw)
        sections = {passage["section"] for passage in passages if passage["section"].casefold() != "abstract"}
        character_count = sum(len(passage["text"]) for passage in passages)
        if len(sections) < 2 or character_count < 1000:
            raise ValueError("insufficient_fulltext_coverage")
    except (OSError, ValueError):
        source_format = "pdf"
        url = f"https://arxiv.org/pdf/{version}"
        try:
            raw = download(url, "application/pdf", lock)
            passages = pdf_passages(raw)
        except HTTPError as exc:
            record.update(status="html_unavailable", reason=f"pdf_http_{exc.code}")
        except (OSError, ValueError) as exc:
            reason = str(exc) if isinstance(exc, ValueError) else "pdf_transport_error"
            record.update(status="html_unavailable", reason=reason)
        else:
            sections = {passage["section"] for passage in passages}
            character_count = sum(len(passage["text"]) for passage in passages)
    if "reason" not in record:
        encoded = json.dumps(passages, sort_keys=True, ensure_ascii=False).encode()
        source_hash = hashlib.sha256(raw).hexdigest()
        if source_format == "html":
            record.update(html_url=url, html_sha256=source_hash)
        record.update(status="html_ready", passages=passages, passage_count=len(passages),
                      extracted_character_count=character_count, section_count=len(sections),
                      source_format=source_format, fulltext_url=url, fulltext_sha256=source_hash,
                      extraction_revision=f"arxiv-{source_format}-1",
                      passages_sha256=hashlib.sha256(encoded).hexdigest())
    digest = store_snapshot(conn, record, commit=False)
    set_setting(conn, attempt, {"status": record["status"], "digest": digest,
                                "pdf_fallback": True}, commit=False)
    conn.commit()
    return {"status": record["status"], "version": version, "digest": digest}
