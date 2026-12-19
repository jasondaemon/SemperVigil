"""Resumable arXiv metadata page preparation for the discovery job."""

from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from urllib.error import URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from xml.etree import ElementTree

from .research_arxiv import API, Paper, download, parse_feed
from .research_arxiv_selection import DISCOVERY_GROUPS, assess, configuration_digest, discovery_url
from .research_arxiv_store import list_snapshots, store_snapshot
from .storage import enqueue_job, get_setting, set_setting


OPENSEARCH = "{http://a9.com/-/spec/opensearch/1.1/}"
STATE = "research.arxiv.discovery.state"
CONFIG = "research.arxiv.discovery.config"
JOB = "research_arxiv_discover"
PAGE_SIZE = 25


def _record(paper: Paper, provenance: dict, thresholds: dict) -> dict:
    return {
        "paper": asdict(paper),
        "source_type": "preprint",
        "source_url": f"https://arxiv.org/abs/{paper.version}",
        "status": "metadata_only",
        "decision": asdict(assess(paper, **thresholds)),
        "discovery": provenance,
    }


@dataclass(frozen=True)
class Cursor:
    start: datetime
    end: datetime
    offset: int = 0

    @classmethod
    def window(cls, now: datetime, previous_end: datetime | None = None) -> "Cursor":
        if now.tzinfo is None or (previous_end and previous_end.tzinfo is None):
            raise ValueError("arXiv discovery requires aware timestamps")
        end = now.astimezone(timezone.utc).replace(second=0, microsecond=0)
        start = previous_end - timedelta(hours=12) if previous_end else end - timedelta(days=7)
        if end <= start:
            raise ValueError("arXiv discovery window must move forward")
        return cls(start, end)


def prepare_page(
    raw: bytes, cursor: Cursor, page_size: int,
    *, groups=DISCOVERY_GROUPS, held_at: int = 3, selected_at: int = 6,
) -> tuple[list[dict], Cursor | None]:
    """Validate and prepare records before the caller commits the page and cursor together."""
    url = discovery_url(cursor.start, cursor.end, cursor.offset, page_size, groups)
    papers = parse_feed(raw)
    root = ElementTree.fromstring(raw)
    try:
        total = int(root.findtext(OPENSEARCH + "totalResults", ""))
        start = int(root.findtext(OPENSEARCH + "startIndex", ""))
    except ValueError as exc:
        raise ValueError("arXiv response did not include a valid paging receipt") from exc
    # Count feed entries before deduplication. A duplicate still occupies a slot.
    returned = len(root.findall("{http://www.w3.org/2005/Atom}entry"))
    if start != cursor.offset or total < 0 or returned != min(page_size, max(total - start, 0)):
        raise ValueError("arXiv page is incomplete or does not match the requested cursor")
    query = parse_qs(urlsplit(url).query)["search_query"][0]
    config = configuration_digest(groups, held_at=held_at, selected_at=selected_at)
    records = [
        _record(paper, {"query": query, "configuration_sha256": config},
                {"held_at": held_at, "selected_at": selected_at})
        for paper in papers
    ]
    offset = start + returned
    return records, replace(cursor, offset=offset) if offset < total else None


def enqueue_due(conn, now: datetime) -> None:
    if os.getenv("SV_ARXIV_DISCOVERY_ENABLED") != "1":
        return
    state = get_setting(conn, STATE, {})
    if not state.get("due") or datetime.fromisoformat(state["due"]) <= now:
        enqueue_job(conn, JOB, None, debounce=True)


def _commit_page(conn, state: dict, records: list[dict]) -> None:
    try:
        for record in records:
            store_snapshot(conn, record, commit=False)
        set_setting(conn, STATE, state, commit=False)
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def _refresh_versions(conn, state: dict, now: datetime, lock: Path, interval: int,
                      pin: str, thresholds: dict) -> dict:
    known = {}
    for _, record in list_snapshots(conn):
        identifier, version = record["paper"]["version"].rsplit("v", 1)
        known[identifier] = max(int(version), known.get(identifier, 0))
    after = state.get("refresh_after", "")
    candidates = sorted(identifier for identifier in known if identifier > after)
    identifiers = (candidates or sorted(known))[:PAGE_SIZE]
    records = []
    if identifiers:
        try:
            url = API + "?" + urlencode({"id_list": ",".join(identifiers), "max_results": len(identifiers)})
            papers = parse_feed(download(url, "application/atom+xml", lock))
            if any(paper.paper_id not in identifiers for paper in papers):
                raise ValueError("arXiv version refresh returned an unrequested paper")
        except (OSError, ValueError, ElementTree.ParseError):
            failures = min(int(state.get("failures", 0)) + 1, 6)
            state.update(failures=failures, due=(now + timedelta(minutes=2 ** failures)).isoformat())
            set_setting(conn, STATE, state)
            raise
        records = [
            _record(paper, {"query": "version_refresh", "configuration_sha256": pin}, thresholds)
            for paper in papers if int(paper.version.rsplit("v", 1)[1]) > known[paper.paper_id]
        ]
    state.update(refresh_pending=False, refresh_after=identifiers[-1] if identifiers else "",
                 failures=0, due=(now + timedelta(minutes=interval)).isoformat())
    _commit_page(conn, state, records)
    return {"status": "versions_refreshed", "records": len(records), "checked": len(papers) if identifiers else 0}


def run_discovery(conn, now: datetime, lock: Path) -> dict:
    if os.getenv("SV_ARXIV_DISCOVERY_ENABLED") != "1":
        return {"status": "disabled"}
    config = get_setting(conn, CONFIG, {})
    groups = config.get("groups", DISCOVERY_GROUPS)
    thresholds = {
        "held_at": int(config.get("held_at", 3)),
        "selected_at": int(config.get("selected_at", 6)),
    }
    interval = int(config.get("interval_minutes", 360))
    if not 30 <= interval <= 1440:
        raise ValueError("Invalid arXiv discovery interval")
    pin = configuration_digest(groups, **thresholds)
    state = get_setting(conn, STATE, {})
    if state.get("due") and datetime.fromisoformat(state["due"]) > now:
        return {"status": "not_due"}
    if state.get("refresh_pending"):
        return _refresh_versions(conn, state, now, lock, interval, pin, thresholds)
    previous_end = datetime.fromisoformat(state["last_end"]) if state.get("last_end") else None
    pending = state.get("cursor")
    if pending and pending["configuration"] == pin:
        cursor = Cursor(datetime.fromisoformat(pending["start"]), datetime.fromisoformat(pending["end"]),
                        pending["offset"])
    else:
        cursor = Cursor.window(now, previous_end)
    url = discovery_url(cursor.start, cursor.end, cursor.offset, PAGE_SIZE, groups)

    def encode(value: Cursor) -> dict:
        return {
            "start": value.start.isoformat(), "end": value.end.isoformat(),
            "offset": value.offset, "configuration": pin,
        }

    try:
        raw = download(url, "application/atom+xml", lock)
        records, next_cursor = prepare_page(raw, cursor, PAGE_SIZE, groups=groups, **thresholds)
    except (OSError, URLError, ValueError, ElementTree.ParseError):
        failures = min(int(state.get("failures", 0)) + 1, 6)
        state.update(cursor=encode(cursor), failures=failures,
                     due=(now + timedelta(minutes=2 ** failures)).isoformat())
        set_setting(conn, STATE, state)
        raise

    state = {
        "cursor": encode(next_cursor) if next_cursor else None,
        "last_end": previous_end.isoformat() if previous_end else None,
        "due": now.isoformat(),
        "failures": 0,
        "refresh_after": state.get("refresh_after", ""),
    }
    if next_cursor is None:
        state.update(last_end=cursor.end.isoformat(), refresh_pending=True)
    _commit_page(conn, state, records)
    return {"status": "discovered", "records": len(records), "checked": len(records),
            "window_complete": next_cursor is None}
