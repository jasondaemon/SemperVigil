# Breaches MCP in DEV

The Breaches MCP uses the Research transport pattern. An authorized consumer
launches a local stdio process that makes bearer-authenticated GET requests to
the existing private Admin API over HTTPS. The consumer only needs the breach
bearer. The server owns the database connection and runs each request in a
bounded read-only transaction.

Mount the router beside the other private routers in `sempervigil.admin` once
the breach intake store is present.

```python
from .breach_api import read_session as breach_read_session
from .breach_api import router as breach_mcp_router

app.include_router(breach_mcp_router(lambda: breach_read_session(get_db_url())))
```

The existing DEV proxy must route `/v1/breaches/` to that app. Configure the
server with `SV_ENV=dev`, `SV_BREACH_MCP_ENABLED=1`, and a distinct, randomly
generated `SV_BREACH_MCP_TOKEN` through the established secret mechanism. The
router refuses shared Research, Analyst and Admin tokens. Give the authorized
MCP consumer the same enable flag and breach token, plus
`SV_BREACH_MCP_ORIGIN` set to the private DEV HTTPS origin. The launcher uses
the existing optional MCP dependency.

```sh
python -m sempervigil.breach_mcp
```

| Tool | GET route | Result |
| --- | --- | --- |
| `breach_list_sources` | `/v1/breaches/sources` | Source register, availability, evidence and health |
| `breach_search_notices` | `/v1/breaches/notices` | Bounded, filtered `items` and `total` |
| `breach_get_notice` | `/v1/breaches/notices/{notice_id}` | Notice facts, recent observation and document revisions |
| `breach_read_document` | `/v1/breaches/documents/{document_id}` | One page slice, extraction/OCR status, hash and authority reference if available |

Continue within a page with `next_char_offset` and pass `page_sha256` as
`expected_page_sha256`. A changed extraction returns a conflict. A page with
no extracted text returns null text and the stored extraction status.
Authority references describe the original source. The launcher only requests
its configured origin and declines redirects. Raw PDF bytes, private paths and
storage references are outside this API. Every result is labeled as untrusted
evidence.

```sh
python -m pytest -q tests/offline/test_breach_mcp.py
```

The tests exercise the bearer gates, bounded reads, page continuation and SDK
tool calls against the FastAPI router using fixture records. The integration
check after mounting is an authenticated native MCP handshake, a search with
known DEV notices, and a read of both a text page and an OCR-needed document.
