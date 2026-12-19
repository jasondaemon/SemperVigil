"""Private podcast APIs for browser Admin and the two MCP roles."""
from contextlib import closing
from hashlib import sha256
from hmac import compare_digest
import os
from pathlib import Path
from time import time
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from psycopg.errors import UniqueViolation
from fastapi.responses import FileResponse

PREVIEW_ROOT = Path("/data/.podcast-previews")

from . import podcast, podcast_release


def require_role(role):
    def authorize(authorization: str = Header(default="")):
        expected = os.getenv(f"SV_PODCAST_{role}_TOKEN", "")
        scheme, _, token = authorization.partition(" ")
        if not expected or scheme.lower() != "bearer" or not compare_digest(token.encode(), expected.encode()):
            raise HTTPException(401, "podcast_authentication_required")
    return authorize


def router(connect, *, role=None, require_session=None):
    admin = role is None
    auth = require_session if admin else require_role(role)
    prefix = "/api/v1/admin-workspace/content/podcasts" if admin else f"/v1/podcast/{role.lower()}"
    api = APIRouter(prefix=prefix, dependencies=[Depends(auth)])

    @api.get("")
    def episodes(limit: int = Query(25, ge=1, le=50), offset: int = Query(0, ge=0)):
        with closing(connect()) as conn:
            return podcast.list_episodes(conn, limit, offset, pending=role == "AUDIO")

    if role in {"WRITER", "REVIEW", "AUDIO"}:
        @api.get("/queue")
        def production_queue(limit: int = Query(5, ge=1, le=20)):
            with closing(connect()) as conn:
                return {"items": podcast_release.pending_production(conn, role.lower(), limit)}

    if role == "AUDIO":
        @api.get("/correction-wakes")
        def correction_wakes():
            with closing(connect()) as conn:
                return podcast_release.correction_wakes(conn)

        @api.post("/{episode}/correction-wake/{revision}")
        def correction_wake(episode: UUID, revision: podcast.Digest):
            with closing(connect()) as conn, conn.transaction():
                try:
                    return podcast_release.correction_wakes(conn, episode, revision)
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

        @api.post("/{episode}/correction-stall/{revision}")
        def correction_stall(episode: UUID, revision: podcast.Digest):
            with closing(connect()) as conn, conn.transaction():
                try:
                    return podcast_release.correction_wakes(conn, episode, revision, stalled=True)
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

    @api.get("/{episode}")
    def episode_detail(episode: UUID, browser_session=Depends(auth)):
        with closing(connect()) as conn:
            item = podcast.read_episode(conn, episode)
            if item is None:
                raise HTTPException(404, "podcast_episode_missing")
            if podcast_release.enabled():
                item["production"] = podcast_release.production(conn, episode, item["current_revision"])
                if role == "REVIEW":
                    item["review_baseline"] = podcast_release.approved_review_baseline(conn, episode, item["current_revision"])
            if admin:
                item["preview_available"] = (PREVIEW_ROOT / str(episode) / "preview.mp3").is_file()
                if podcast_release.enabled():
                    item["release"] = podcast_release.state(conn, episode)
                    if item["release"]:
                        item["release"]["can_approve"] = (not podcast_release.automatic_publication()
                                                           and podcast_release.owner(browser_session))
                        item["preview_available"] = True
            return item

    if admin:
        @api.post("/{episode}/approve")
        def approve(episode: UUID, body: podcast_release.Approval, session=Depends(auth)):
            if (not podcast_release.enabled() or podcast_release.automatic_publication()
                    or not podcast_release.owner(session)):
                raise HTTPException(403, "podcast_owner_required")
            with closing(connect()) as conn, conn.transaction():
                try:
                    return podcast_release.approve(conn, episode, body, session.subject)
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

        @api.get("/{episode}/preview")
        def preview(episode: UUID, audition: bool = False):
            filename = "julia-audition.mp3" if audition else "preview.mp3"
            path = PREVIEW_ROOT / str(episode) / filename
            if not audition and podcast_release.enabled():
                with closing(connect()) as conn:
                    item = podcast.read_episode(conn, episode)
                    if item and podcast_release.state(conn, episode):
                        path = podcast_release.AUDIO_ROOT / str(episode) / item["audio"]["filename"]
            if not path.is_file():
                raise HTTPException(404, "podcast_preview_missing")
            return FileResponse(
                path, media_type="audio/mpeg", headers={"Cache-Control": "private, no-store"},
            )

    if role == "WRITER":
        @api.post("")
        def submit(body: podcast.Submission):
            with closing(connect()) as conn:
                try:
                    result = podcast.save_script(conn, body)
                    if podcast_release.enabled():
                        podcast_release.queue_production(conn, result)
                    conn.commit()
                    return result
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

    if role == "REVIEW":
        @api.post("/{episode}/review-error")
        def review_failure(episode: UUID, body: podcast_release.ReviewFailure):
            with closing(connect()) as conn, conn.transaction():
                try:
                    return podcast_release.record_review_failure(conn, episode, body)
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

        @api.post("/{episode}/review")
        def review(episode: UUID, body: podcast_release.Review):
            with closing(connect()) as conn, conn.transaction():
                try:
                    return podcast_release.record_review(conn, episode, body)
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

    if role == "AUDIO":
        @api.post("/{episode}/production")
        def update_production(episode: UUID, body: podcast_release.ProductionUpdate):
            with closing(connect()) as conn, conn.transaction():
                try:
                    return podcast_release.record_production(conn, episode, body)
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc

        @api.put("/{episode}/audio/{filename}")
        async def stage_audio(episode: UUID, filename: str, request: Request):
            import re
            from tempfile import NamedTemporaryFile

            length = request.headers.get("content-length", "")
            if (not podcast_release.enabled()
                    or not re.fullmatch(r"[a-f0-9]{64}\.mp3", filename)
                    or not length.isdecimal() or not 0 < int(length) <= 500_000_000):
                raise HTTPException(422, "Invalid podcast upload")
            folder = podcast_release.AUDIO_ROOT / str(episode)
            with closing(connect()) as conn:
                item = podcast.read_episode(conn, episode)
                if item is None:
                    raise HTTPException(404, "podcast_episode_missing")
                if item["audio"] and item["audio"]["filename"] != filename:
                    raise HTTPException(409, "Audio is already recorded for this episode")
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
            count = 0
            digest = sha256()
            with NamedTemporaryFile(dir=folder, delete=False) as stream:
                temp = Path(stream.name)
                try:
                    async for chunk in request.stream():
                        count += len(chunk)
                        if count > int(length):
                            raise HTTPException(413, "Podcast upload exceeds its declared length")
                        digest.update(chunk)
                        stream.write(chunk)
                    if count != int(length) or filename != digest.hexdigest() + ".mp3":
                        raise HTTPException(422, "The MP3 checksum or length does not match")
                    stream.close()
                    temp.replace(folder / filename)
                finally:
                    temp.unlink(missing_ok=True)
            return {"filename": filename, "byte_length": count, "sha256": digest.hexdigest()}

        @api.post("/{episode}/audio")
        def complete(episode: UUID, body: podcast.Audio):
            with closing(connect()) as conn:
                try:
                    result = podcast.complete_audio(conn, episode, body)
                    podcast_release.ready(conn, episode, body)
                    conn.commit()
                    return result
                except ValueError as exc:
                    raise HTTPException(409, str(exc)) from exc
                except UniqueViolation as exc:
                    raise HTTPException(409, "Podcast filename is already registered") from exc

    return api


def audition_share_router():
    """Serve a time-limited, single-file private listening link."""
    api = APIRouter()

    @api.get("/api/v1/podcast/listen/{episode}/{token}.mp3")
    def listen(episode: UUID, token: str, conversation: bool = False):
        folder = PREVIEW_ROOT / str(episode)
        if len(token) != 43:
            raise HTTPException(404)
        try:
            grant_filename = "conversation-share" if conversation else "audition-share"
            digest, expiration = (folder / grant_filename).read_text().split()
            valid = time() < int(expiration) and compare_digest(
                digest, sha256(token.encode()).hexdigest(),
            )
        except (OSError, ValueError):
            valid = False
        filename = "conversation-v2.mp3" if conversation else "julia-audition.mp3"
        path = folder / filename
        if not valid or not path.is_file():
            raise HTTPException(404)
        return FileResponse(path, media_type="audio/mpeg", headers={
            "Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer",
            "X-Robots-Tag": "noindex, nofollow",
        })

    return api
