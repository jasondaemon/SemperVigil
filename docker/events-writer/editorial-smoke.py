"""Offline verification of the exact packaged writer surface."""

import asyncio
from importlib.metadata import version
import os

from mcp import Client

from sempervigil.event_attention_mcp import create_server


async def main():
    assert version("mcp") == "2.2.0"
    os.environ.update(SV_ENV="prod", SV_EVENT_FOLLOWUP_PROD_ENABLED="1")
    expected = {"events_assign_editorial_topic", "events_editorial_status",
                "events_read_reviewed_editorial", "events_mark_editorial_approved"}
    for enabled, reviewer in (("0", False), ("1", True), ("1", False)):
        os.environ["SV_EVENT_EDITORIAL_WRITER_APPROVAL_PROD_ENABLED"] = enabled
        async with Client(create_server("https://localhost:8443", "q" * 40, reviewer=reviewer)) as client:
            tools = {tool.name for tool in (await client.list_tools()).tools}
        if not reviewer:
            assert {"events_claim_triage", "events_read_article_evidence", "events_submit_draft",
                    "events_release_triage"} <= tools
        assert tools & expected == (expected if enabled == "1" and not reviewer else set())


if __name__ == "__main__":
    asyncio.run(main())
