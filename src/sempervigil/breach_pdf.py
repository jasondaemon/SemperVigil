"""Child-process entry point for bounded embedded-text extraction."""
from __future__ import annotations

import io
import json
import resource
import sys

MAX_PAGES = 200
MAX_TEXT = 80_000


def extract(content):
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(content))
    count = len(reader.pages) if not reader.is_encrypted else None
    if not count or count > MAX_PAGES:
        return {"extraction_status": "unsupported", "page_count": count, "pages": []}
    pages = []
    remaining = MAX_TEXT
    pages_with_text = 0
    truncated = False
    for index, page in enumerate(reader.pages, 1):
        text = (page.extract_text() or "").replace("\x00", "").strip()
        has_text = bool(text)
        pages_with_text += has_text
        page_truncated = len(text) > remaining
        truncated |= page_truncated
        text = text[:remaining]
        remaining -= len(text)
        pages.append({"page": index, "text": text, "has_embedded_text": has_text,
                      "text_truncated": page_truncated})
    if not pages_with_text:
        status = "ocr_needed"
    elif pages_with_text < count:
        status = "partial_text"
    elif truncated:
        status = "text_truncated"
    else:
        status = "text_ready"
    return {"extraction_status": status, "page_count": count, "pages": pages,
            "text_truncated": truncated}


def main():
    # Limit the pure-Python parser. It receives bytes over stdin and no evidence path.
    resource.setrlimit(resource.RLIMIT_AS, (384 * 1024 * 1024,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (15, 16))
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))

    def reject_external_actions(event, args):
        if event.startswith(("socket.", "subprocess.", "os.exec", "os.fork", "os.posix_spawn")):
            raise PermissionError("External actions unavailable during PDF extraction")

    sys.addaudithook(reject_external_actions)
    result = extract(sys.stdin.buffer.read(5 * 1024 * 1024 + 1))
    print(json.dumps(result, ensure_ascii=True))


if __name__ == "__main__":
    main()
