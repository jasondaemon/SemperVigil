"""Stdio MCP for the isolated podcast writer and audio roles."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import re
import subprocess
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID

from .podcast import Audio, EASTERN, Submission


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def create_server(origin, token, role):
    from mcp.server.mcpserver import MCPServer
    from mcp.server.mcpserver.exceptions import ToolError

    parsed = urlsplit(origin)
    internal_service = origin in {
        "http://sempervigil-api:8000",
        "http://sempervigil-admin:8000",
    }
    if (role not in {"writer", "audio"} or not token or not parsed.hostname
            or parsed.username or parsed.password or parsed.path not in ("", "/")
            or parsed.query or parsed.fragment or (parsed.scheme != "https" and not internal_service)):
        raise ValueError("Invalid Podcast MCP configuration")
    server = MCPServer("SemperVigil Podcast")
    base = origin.rstrip("/") + "/v1/podcast/" + role
    opener = build_opener(NoRedirect())

    def request(url, payload=None, *, public=False, max_bytes=524288):
        headers = {"Accept": "application/json", "User-Agent": "CyberNews-Podcast/1.0"}
        if not public:
            headers["Authorization"] = f"Bearer {token}"
        if payload is not None:
            headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode() if payload is not None else None
        try:
            with opener.open(Request(url, headers=headers, data=data), timeout=25) as response:
                content = response.read(max_bytes + 1)
        except HTTPError as exc:
            raise ValueError(f"Podcast endpoint returned HTTP {exc.code}") from None
        if len(content) > max_bytes:
            raise ValueError("Podcast response exceeded its size limit")
        return json.loads(content)

    @server.tool()
    def podcast_list_episodes(limit: int = 10, offset: int = 0) -> dict:
        """List saved episodes. Audio role sees episodes awaiting a recording."""
        return request(base + "?" + urlencode({"limit": limit, "offset": offset}))

    @server.tool()
    def podcast_read_episode(episode: UUID) -> dict:
        """Read the current revision and ordered script segments for an episode."""
        return request(f"{base}/{episode}")

    if role == "writer":
        @server.tool()
        def podcast_pending_corrections() -> dict:
            """List saved revisions with Ada's independent correction notes."""
            return request(base + "/queue")

        @server.tool()
        def podcast_candidates(cutoff_at: str, offset: int = 0) -> dict:
            """Page through published CyberNews candidates within the 24 hours through the cutoff."""
            if offset < 0:
                raise ValueError("Offset must be nonnegative")
            cutoff = datetime.fromisoformat(cutoff_at)
            if cutoff.utcoffset() is None:
                raise ValueError("The cutoff needs a timezone offset")
            cutoff = cutoff.astimezone(EASTERN)
            start = (cutoff.astimezone(timezone.utc) - timedelta(days=1)).astimezone(EASTERN)
            selected = {}
            for delta in range((cutoff.date() - start.date()).days + 1):
                day = start.date() + timedelta(days=delta)
                feed = request(f"https://cybernews.jasondaemon.net/feed/days/{day}.json", public=True,
                               max_bytes=12 * 1024 * 1024)
                for item in feed["items"]:
                    stamp = item.get("published_at_iso")
                    summary = item.get("summary")
                    title = item.get("title") or item.get("product_title") or item.get("cve_id")
                    if item.get("kind") == "cve" and not item.get("kev_known_exploited"):
                        continue
                    if not summary or not title or not item.get("url"):
                        continue
                    try:
                        epoch = item.get("published_epoch")
                        if isinstance(epoch, (int, float)) and epoch > 0:
                            published = datetime.fromtimestamp(epoch, tz=timezone.utc)
                        else:
                            published = datetime.fromisoformat(stamp)
                            if published.utcoffset() is None:
                                continue
                        if not start < published <= cutoff:
                            continue
                    except (TypeError, ValueError, OverflowError, OSError):
                        continue
                    selected[item["url"]] = {
                        "url": item["url"], "title": title, "source": item.get("source"),
                        "kind": item.get("kind"), "published_at": published.isoformat(),
                        "sections": item.get("sections", []), "summary": summary[:360],
                    }
            candidates = sorted(selected.values(), key=lambda item: datetime.fromisoformat(item["published_at"]), reverse=True)
            end = offset + 100
            return {
                "cutoff_at": cutoff.isoformat(), "count": len(candidates),
                "next_offset": end if end < len(candidates) else None,
                "items": candidates[offset:end],
            }

        @server.tool()
        def podcast_save_script(submission: Submission) -> dict:
            """Save a private script. Revisions require the current revision digest."""
            return request(base, submission.model_dump(mode="json"))

    if role == "audio":
        @server.tool()
        def podcast_complete_audio(episode: UUID, audio: Audio) -> dict:
            """Record a completed audio file for the exact script revision."""
            return request(f"{base}/{episode}/audio", audio.model_dump(mode="json"))

    runner = os.getenv("SV_PODCAST_ANVIL_RUNNER")
    if role == "writer" and runner:
        script = Path(runner).resolve()

        def run_anvil(args):
            try:
                process = subprocess.run(
                    [os.environ.get("SV_PODCAST_ANVIL_PYTHON", "python3"), str(script), *args],
                    capture_output=True, text=True, timeout=240,
                )
            except subprocess.TimeoutExpired:
                raise ToolError("Anvil handoff timed out. Check the existing job before retrying.") from None
            if process.returncode:
                message = process.stderr.strip() or process.stdout.strip() or "Anvil operation failed"
                raise ToolError(message.splitlines()[-1][:500])
            return json.loads(process.stdout.splitlines()[-1])

        @server.tool()
        def podcast_render_reviewed_episode(episode: UUID, revision: str,
                                            review_reference: str) -> dict:
            """Render the exact saved script with the show theme after Ada's independent pass."""
            if not re.fullmatch(r"[a-f0-9]{64}", revision) or not review_reference.strip():
                raise ToolError("Supply the exact saved script revision and Ada's independent review reference")
            return run_anvil(["render", str(episode), revision])

        @server.tool()
        def podcast_deliver_anvil_recording(episode: UUID, revision: str, job: str,
                                            review_reference: str, public_rights_confirmed: bool) -> dict:
            """Verify an independently reviewed Anvil recording and stage it for owner approval."""
            if (not public_rights_confirmed or not re.fullmatch(r"[a-f0-9]{64}", revision)
                    or not re.fullmatch(r"[a-f0-9]{32}", job)
                    or not 1 <= len(review_reference.strip()) <= 300):
                raise ToolError("Supply a valid job, exact independently reviewed revision and confirmed public rights")
            workspace = script.parent / "delivery" / str(episode) / revision
            return run_anvil(["deliver", job, str(workspace), str(episode), revision,
                              f"--review-reference={review_reference.strip()}", "--public-rights-confirmed"])

    return server


if __name__ == "__main__":
    role = os.environ["SV_PODCAST_MCP_ROLE"]
    create_server(os.environ["SV_PODCAST_MCP_ORIGIN"], os.environ["SV_PODCAST_MCP_TOKEN"], role).run()
