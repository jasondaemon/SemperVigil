"""Verify the real connector surface without an API or live identity."""

import asyncio
from hashlib import sha256
from importlib.metadata import version
import os
from pathlib import Path

from mcp import Client

from sempervigil import event_attention_api, event_attention_mcp


async def main():
    assert version("mcp") == "2.2.0"
    assert version("fastapi") == "0.165.2"
    assert version("psycopg") == version("psycopg-binary") == "3.3.9"
    expected = {
        event_attention_api: "f32ead723ef059a19c3f398735e578e9a3cc675cb8d289daff054b94eb2b0e5a",
        event_attention_mcp: "5b5dc1550fa6a24fd6b4b5a6ab168f263786bb29f24d2447e9151eead8c48ad3",
    }
    for module, digest in expected.items():
        assert sha256(Path(module.__file__).read_bytes()).hexdigest() == digest
    os.environ.update(SV_ENV="dev", SV_EVENT_FOLLOWUP_DEV_ENABLED="1")
    server = event_attention_mcp.create_server("https://localhost:8443", "q" * 40)
    async with Client(server) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
    assert {"events_claim_triage", "events_read_article_evidence", "events_submit_draft",
            "events_release_triage"} <= tools.keys()
    assert tools["events_read_article_evidence"].annotations.model_dump(by_alias=True)["readOnlyHint"] is True
    assert not any(name.startswith("events_review_") for name in tools)


if __name__ == "__main__":
    asyncio.run(main())
