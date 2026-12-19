#!/usr/bin/env python3
"""Apply the reviewed article derivation guards to a retained worker file."""

import ast
from pathlib import Path
import re
import sys

path = Path(sys.argv[1])
kind = sys.argv[2]
if kind not in {"worker", "orchestrator"}:
    raise SystemExit(f"Unsupported retained component: {kind}")
source = path.read_text()

def replace(old, new):
    global source
    if source.count(old) != 1:
        raise SystemExit(f"Expected exactly one retained anchor: {old.splitlines()[0]}")
    source = source.replace(old, new)

if kind == "worker":
    replace('''            if (hosted.get("event_seed", {}).get("is_event") is True
                    and not list_event_ids_for_article(conn, article_id)
                    and not has_pending_article_job(
                        conn, "derive_events_from_articles", article_id
                    )):
                enqueue_job(conn, "derive_events_from_articles", {"article_id": article_id})''',
            '''            if hosted.get("event_seed", {}).get("is_event") is True:
                _maybe_enqueue_article_event_derivation(conn, article_id)''')

replace('''        if not list_event_ids_for_article(conn, int(article_id)) and not has_pending_article_job(
            conn, "derive_events_from_articles", int(article_id)
        ):
            enqueue_job(conn, "derive_events_from_articles", {"article_id": int(article_id)})''',
        '''        _maybe_enqueue_article_event_derivation(conn, int(article_id))''')
replace('''        derive_profile, _derive_reason = get_active_profile_for_stage(conn, "derive_events_from_articles")
        remaining = _AUTO_CATCHUP_BATCH_LIMIT - queued_total
        if remaining > 0 and derive_profile and "derive_events_from_articles" in allowed_auto_types:''',
        '''        remaining = _AUTO_CATCHUP_BATCH_LIMIT - queued_total
        if (remaining > 0 and "derive_events_from_articles" in allowed_auto_types
                and _article_event_derivation_enabled(conn)):''')
replace('''    if job.job_type == "derive_events_from_articles":
        return _handle_derive_events_from_articles''',
        '''    if job.job_type == "derive_events_from_articles":
        if os.environ.get("SV_EVENT_OPENAI_MIGRATION_ENABLED") != "1":
            return {"status": "skipped", "reason": "legacy_article_event_derivation_retired"}
        return _handle_derive_events_from_articles''')

reviewed = Path("src/sempervigil/worker.py").read_text()
helpers = re.search(r"^def _article_event_derivation_enabled\(.*?(?=^def _require_event_inference_budget)",
                    reviewed, re.MULTILINE | re.DOTALL)
if not helpers:
    raise SystemExit("Reviewed Event derivation helpers missing")
replace("\ndef run_claimed_job(", "\n" + helpers[0] + "def run_claimed_job(")
ast.parse(source)
path.write_text(source)
