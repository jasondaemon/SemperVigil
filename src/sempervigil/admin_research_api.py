"""Authenticated review and reading of private arXiv snapshots."""

from collections.abc import Callable
from contextlib import closing
import os
from datetime import datetime, timezone
from dataclasses import asdict
from pathlib import Path
import re
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, Field, model_validator

from .research_arxiv import Paper, VERSION, read_snapshot, verify_passages
from .research_arxiv_acquisition import OVERRIDE, effective_decision
from .research_arxiv_discovery import CONFIG
from .research_arxiv_selection import DISCOVERY_GROUPS, RULES, RULES_VERSION, assess
from .research_arxiv_store import (
    daily_activity, get_snapshot, latest_decision, latest_versions, list_snapshots, written_up_versions,
)
from .research_editorial import Digest, SOURCE_ID, release_report, stage_report
from .storage import get_setting, set_setting

Status = Literal["metadata_only", "html_ready", "html_unavailable"]
STATUSES = {"metadata_only": 0, "html_unavailable": 1, "html_ready": 2}


class EditorialAction(BaseModel):
    action: Literal["select", "reject", "reassess"]
    reason: str = Field(min_length=1, max_length=500)


class DiscoverySettings(BaseModel):
    interval_minutes: int = Field(default=360, ge=30, le=1440)
    downloads_per_day: int = Field(default=10, ge=0, le=50)
    held_at: int = Field(default=3, ge=1, le=15)
    selected_at: int = Field(default=6, ge=2, le=16)

    @model_validator(mode="after")
    def validate_thresholds(self):
        if self.held_at >= self.selected_at:
            raise ValueError("Held threshold must be below selected threshold")
        return self


def _root() -> Path | None:
    path = os.environ.get("SV_ARXIV_RESEARCH_DIR")
    if not path:
        return None
    root = Path(path)
    if not root.is_dir() or root.stat().st_mode & 0o077:
        raise HTTPException(503, "research_store_unavailable")
    return root


def _read(root: Path, digest: str) -> dict:
    try:
        record = read_snapshot(root, digest)
        if not VERSION.fullmatch(record["paper"]["version"]) or record["status"] not in STATUSES:
            raise ValueError("Invalid research snapshot")
        return record
    except (OSError, TypeError, ValueError, KeyError):
        raise HTTPException(404, "research_snapshot_unavailable") from None


def _item(digest: str, record: dict) -> dict:
    return {"digest": digest, "paper": record["paper"], "status": record["status"],
            "source_format": record.get("source_format", "html" if record["status"] == "html_ready" else None),
            "topics": record.get("topic_matches", []),
            "decision": record.get("decision"), "download_reason": record.get("reason"),
            "source_url": f'https://arxiv.org/abs/{record["paper"]["version"]}'}


def _review_statuses(conn, digests: list[str]) -> dict[str, str]:
    rows = conn.execute("""
        SELECT DISTINCT ON (d.source_snapshot_sha256) d.source_snapshot_sha256,
               a.meta_json::jsonb #>> '{primary_research,independent_review,verdict}',
               a.meta_json::jsonb #>> '{primary_research,state}'
        FROM research_editorial_drafts d
        LEFT JOIN articles a ON a.source_id=%s AND
            (CASE WHEN pg_input_is_valid(a.meta_json, 'jsonb') THEN a.meta_json::jsonb END)
            #>> '{primary_research,draft_sha256}' = d.digest
        WHERE d.source_snapshot_sha256 = ANY(%s)
        ORDER BY d.source_snapshot_sha256, (a.id IS NOT NULL) DESC, d.created_at DESC, d.digest
    """, (SOURCE_ID, digests)).fetchall()
    return {digest: verdict or ("released" if state == "approved_for_publication" else "pending")
            for digest, verdict, state in rows}


def router(authorize: Callable, connect: Callable) -> APIRouter:
    api = APIRouter(prefix="/api/v1/admin-workspace/research/arxiv", dependencies=[Depends(authorize)])

    @api.post("/editorial/{digest}/stage")
    def stage(digest: Digest, response: Response) -> dict:
        response.headers["Cache-Control"] = "no-store"
        if os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") != "1":
            raise HTTPException(404, "research_editorial_unavailable")
        with closing(connect()) as conn:
            try:
                return stage_report(conn, digest)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.post("/editorial/{article_id}/release")
    def release(article_id: int, response: Response) -> dict:
        response.headers["Cache-Control"] = "no-store"
        if os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") != "1":
            raise HTTPException(404, "research_editorial_unavailable")
        with closing(connect()) as conn:
            try:
                return release_report(conn, article_id)
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from None

    @api.get("/activity")
    def activity(response: Response, days: Literal["7", "30"] = "7") -> dict:
        response.headers["Cache-Control"] = "no-store"
        if os.getenv("SV_ARXIV_RESEARCH_ENABLED") != "1":
            return {"available": False, "days": []}
        with closing(connect()) as conn:
            rows = daily_activity(conn, datetime.now(timezone.utc).date(), int(days))
        return {"available": True, "days": rows}

    @api.get("/configuration")
    def configuration(response: Response) -> dict:
        response.headers["Cache-Control"] = "no-store"
        available = os.getenv("SV_ARXIV_RESEARCH_ENABLED") == "1"
        with closing(connect()) as conn:
            config = get_setting(conn, CONFIG, {}) if available else {}
        return {"available": available, "groups": config.get("groups", DISCOVERY_GROUPS),
                "rules_version": RULES_VERSION,
                "rules": [{"label": label, "points": points, "phrases": phrases}
                          for label, points, phrases in RULES],
                **DiscoverySettings.model_validate(config).model_dump()}

    @api.put("/configuration")
    def configure(payload: DiscoverySettings, response: Response) -> dict:
        response.headers["Cache-Control"] = "no-store"
        if os.getenv("SV_ARXIV_RESEARCH_ENABLED") != "1":
            raise HTTPException(404, "research_store_unavailable")
        with closing(connect()) as conn:
            config = get_setting(conn, CONFIG, {})
            set_setting(conn, CONFIG, {**config, **payload.model_dump()})
        return payload.model_dump()

    @api.get("")
    def papers(response: Response, q: str = Query("", max_length=160),
               topic: str = Query("", max_length=100), category: str = Query("", max_length=30),
               status: Status | None = None, page: int = Query(1, ge=1),
               decision: Literal["selected", "held", "rejected"] | None = None,
               view: Literal["all", "retained", "written_up"] = "all",
               ready: bool = False,
               page_size: Literal["25", "50", "100"] = "25") -> dict:
        response.headers["Cache-Control"] = "no-store"
        root = _root()
        postgres = os.environ.get("SV_ARXIV_RESEARCH_ENABLED") == "1"
        by_version: dict[str, dict] = {}
        written_up: set[str] = set()
        if postgres:
            with closing(connect()) as conn:
                snapshots = list_snapshots(conn)
                written_up = written_up_versions(conn)
                latest = latest_versions(snapshots)
                for digest, record in snapshots:
                    if ready and record["paper"]["version"] not in latest:
                        continue
                    item = _item(digest, record)
                    item["decision"] = effective_decision(conn, record)
                    by_version[item["paper"]["version"]] = item
        elif root:
            for path in root.glob("*.json"):
                if not re.fullmatch(r"[a-f0-9]{64}", path.stem):
                    continue
                try:
                    item = _item(path.stem, _read(root, path.stem))
                except HTTPException:
                    continue
                version = item["paper"]["version"]
                saved = by_version.get(version)
                # Prefer a readable snapshot over the initial metadata record.
                if (not saved or (STATUSES[item["status"]], item["digest"])
                        > (STATUSES[saved["status"]], saved["digest"])):
                    by_version[version] = item
        rows = list(by_version.values())
        topics = sorted({value for item in rows for value in item["topics"]})
        categories = sorted({value for item in rows for value in item["paper"]["categories"]})
        needle = q.strip().casefold()
        matched = []
        for item in rows:
            paper = item["paper"]
            item["written_up"] = paper["version"] in written_up
            haystack = " ".join([paper["version"], paper["title"], paper["abstract"], *paper["authors"]]).casefold()
            if ((not needle or needle in haystack) and (not topic or topic in item["topics"])
                    and (not category or category in paper["categories"]) and (not status or status == item["status"])):
                current_decision = (item["decision"] or {}).get("status")
                if view == "retained" and current_decision != "selected":
                    continue
                if view == "written_up" and not item["written_up"]:
                    continue
                if decision and current_decision != decision:
                    continue
                if ready and (item["status"] != "html_ready" or current_decision != "selected"):
                    continue
                matched.append(item)
        matched.sort(key=lambda item: (item["paper"]["published_at"], item["paper"]["version"]), reverse=True)
        size = int(page_size)
        start = (page - 1) * size
        page_rows = matched[start:start + size]
        if page_rows and postgres and os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") == "1":
            with closing(connect()) as conn:
                reviews = _review_statuses(conn, [item["digest"] for item in page_rows])
            for item in page_rows:
                selection = item["decision"] or {}
                review_status = reviews.get(item["digest"])
                if (not review_status and selection.get("status") == "rejected"
                        and selection.get("actor") == "research-mcp"
                        and selection.get("reviewed_digest") == item["digest"]):
                    review_status = "jorge_rejected"
                item["review_status"] = review_status
        return {"available": postgres or root is not None, "total": len(matched), "rows": page_rows,
                "topics": topics, "categories": categories}

    @api.get("/{digest}")
    def paper(digest: str, response: Response) -> dict:
        response.headers["Cache-Control"] = "no-store"
        if not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise HTTPException(404, "research_snapshot_unavailable")
        with closing(connect()) as conn:
            if os.environ.get("SV_ARXIV_RESEARCH_ENABLED") == "1":
                try:
                    record = get_snapshot(conn, digest)
                except ValueError:
                    raise HTTPException(404, "research_snapshot_unavailable") from None
            else:
                root = _root()
                if root is None:
                    raise HTTPException(404, "research_snapshot_unavailable")
                record = _read(root, digest)
            item = _item(digest, record)
            if os.environ.get("SV_ARXIV_RESEARCH_ENABLED") == "1":
                assessed = latest_decision(conn, record["paper"]["version"])
                if assessed:
                    record = {**record, "decision": assessed}
                item["decision"] = effective_decision(conn, record)
            item["can_review"] = os.environ.get("SV_ARXIV_RESEARCH_ENABLED") == "1"
            if item["can_review"] and os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") == "1":
                drafts = conn.execute("""
                    SELECT d.digest, d.draft, a.id,
                        a.meta_json::jsonb #>> '{primary_research,state}',
                        x.asset_id IS NOT NULL, asset.sha256, asset.alt_text,
                        a.meta_json::jsonb #> '{primary_research,independent_review}'
                    FROM research_editorial_drafts d
                    LEFT JOIN articles a ON a.source_id='sempervigil-research' AND
                        (CASE WHEN pg_input_is_valid(a.meta_json, 'jsonb') THEN a.meta_json::jsonb END)
                        #>> '{primary_research,draft_sha256}' = d.digest
                    LEFT JOIN article_illustration_assignments x ON x.article_id=a.id
                        AND x.published_at IS NOT NULL AND x.retired_at IS NULL
                    LEFT JOIN illustration_assets asset ON asset.id=x.asset_id
                    WHERE d.source_snapshot_sha256=%s ORDER BY d.created_at DESC LIMIT 25
                """, (digest,)).fetchall()
                item["drafts"] = [{"digest": key, "report": draft, "article_id": identifier,
                                    "state": state, "image_ready": ready,
                                    "independent_review": review,
                                    "featured_image": {"sha256": checksum, "alt_text": alt} if checksum else None}
                                   for key, draft, identifier, state, ready, checksum, alt, review in drafts]
            item["passages"] = []
            if item["status"] == "html_ready":
                try:
                    verify_passages(record)
                    item["passages"] = record["passages"]
                except (ValueError, KeyError):
                    raise HTTPException(409, "research_evidence_invalid") from None
            # A generated article must explicitly pin this exact snapshot.
            related = conn.execute("""
                SELECT id, title FROM articles
                WHERE (CASE WHEN pg_input_is_valid(meta_json, 'jsonb')
                            THEN meta_json::jsonb ELSE NULL END)
                      #>> '{primary_research,source_snapshot_sha256}' = %s
                ORDER BY id DESC
            """, (digest,)).fetchall()
        item["related_articles"] = [{"id": article_id, "title": title} for article_id, title in related]
        return item

    @api.post("/{digest}/decision")
    def decide(digest: str, payload: EditorialAction, response: Response,
               actor=Depends(authorize)) -> dict:
        response.headers["Cache-Control"] = "no-store"
        if os.getenv("SV_ARXIV_RESEARCH_ENABLED") != "1" or not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise HTTPException(404, "research_snapshot_unavailable")
        note = payload.reason.strip()
        if not note:
            raise HTTPException(422, "research_decision_reason_required")
        with closing(connect()) as conn:
            try:
                record = get_snapshot(conn, digest)
            except ValueError:
                raise HTTPException(404, "research_snapshot_unavailable") from None
            if payload.action == "reassess":
                config = get_setting(conn, CONFIG, {})
                result = asdict(assess(Paper(**record["paper"]),
                                       held_at=int(config.get("held_at", 3)),
                                       selected_at=int(config.get("selected_at", 6))))
            else:
                result = {"status": {"select": "selected", "reject": "rejected"}[payload.action]}
            result.update(editorial_reason=note, actor=getattr(actor, "subject", None),
                          recorded_at=datetime.now(timezone.utc).isoformat(), reviewed_digest=digest)
            set_setting(conn, OVERRIDE + record["paper"]["version"], result)
            return effective_decision(conn, record) or {}

    return api
