"""Make bounded edits to files extracted from the exact Events production bases."""

import argparse
from pathlib import Path


def replace_once(path, old, new):
    source = path.read_text()
    if source.count(old) != 1:
        raise ValueError(f"Retained Events overlay anchor changed: {path.name}")
    path.write_text(source.replace(old, new, 1))


def admin(root):
    path = root / "src/sempervigil/admin.py"
    anchor = "app.include_router(research_editorial_router(_get_conn))\n"
    replace_once(path, anchor, anchor + """
from . import event_attention as _event_attention

if _event_attention.enabled():
    from .event_attention_api import router as event_attention_router

    app.include_router(event_attention_router(_event_attention.connect))
""")


def collector(root):
    path = root / "src/sempervigil/breach_jobs.py"
    anchor = "def _save_notice(conn, source, check_id, notice, documents, errors, extractor):"
    replace_once(path, anchor, anchor[:-2] + ", *, admit_event=False):")
    anchor = '    conn.execute("UPDATE breach_notices SET extraction_status = %s WHERE id = %s", (status, notice_id))\n'
    replace_once(path, anchor, anchor + """    if admit_event and observation is not None:
        from .event_followup import admit_breach_observation

        admit_breach_observation(conn, observation[0], notice_id)
""")
    replace_once(path, "    stats = [_save_notice(conn, source, check_id, notice, documents, failures, extractor)\n",
                 """    from .event_followup import enabled as followup_enabled

    admit_event = replay_fetch is None and followup_enabled()
    stats = [_save_notice(conn, source, check_id, notice, documents, failures, extractor, admit_event=admit_event)
""")
    anchor = "    conn.commit()\n    if transient:\n"
    replace_once(path, anchor, """    conn.commit()
    if replay_fetch is None and (summary["new"] or summary["changed"]):
        from .breach_reports import enabled as reports_enabled

        if reports_enabled():
            from .storage import mark_build_dirty

            mark_build_dirty(conn, reason="breach_reports_changed")
    if transient:
""")
    anchor = "        _advance_due(conn, source, not degraded, retry_after)\n"
    replace_once(path, anchor, anchor + """        from .breach_summary import enqueue_source

        enqueue_source(conn, source)
""")


def illustrations(root):
    path = root / "src/sempervigil/article_illustration.py"
    replace_once(path, "from . import illustration_assets, openai_budget\n",
                 "from . import event_illustration, illustration_assets, openai_budget\n")
    anchor = '    unavailable = set()\n    while (candidate := selector(edition, ready, (), unavailable)["candidate"]) is not None:\n'
    replace_once(path, anchor, """    events = event_illustration.pending(conn)
    event_briefs = {str(row["id"]): row["brief"] for row in events}
    if events:
        edition = {**edition, "items": [*events, *edition["items"]]}
""" + anchor + """        if brief := event_briefs.get(candidate["article_id"]):
            version = "event-editorial-v1"
            candidate.update(art_direction=event_illustration.art_direction(brief), style_version=version,
                             key=f"{candidate['article_id']}:{version}")
""")
    replace_once(path, "    candidate = _candidate(conn, feed, output)\n",
                 "    event_illustration.stage_approved(conn)\n    candidate = _candidate(conn, feed, output)\n")
    anchor = "    if conn.execute(\"SELECT 1 FROM jobs WHERE job_type=%s AND status IN ('queued','running') LIMIT 1\",\n"
    replace_once(path, anchor, "    event_illustration.request_approved_publication(conn)\n" + anchor)
    anchor = "        illustration_assets.mark_published(conn, article_id, call_id)\n"
    replace_once(path, anchor, anchor + "        event_illustration.request_ready_publication(conn, article_id)\n")


def news(root):
    path = root / "src/sempervigil/storage.py"
    source = path.read_text()
    for name, predicate in (("update_article_content", "has_full_content and not content_error"),
                            ("update_article_summary", "summary_llm and not summary_error")):
        start = source.index(f"\ndef {name}(")
        end = source.index("\ndef ", start + 1)
        body = source[start:end]
        anchor = "    conn.commit()\n"
        if body.count(anchor) != 1 or "admit_article" in body or not body.rstrip().endswith("conn.commit()"):
            raise ValueError(f"Retained article write anchor changed: {name}")
        hook = f"""    if {predicate} and os.getenv("SV_EVENT_FOLLOWUP_PROD_ENABLED") == "1":
        from .event_followup import admit_article

        admit_article(conn, article_id)
"""
        source = source[:start] + body.replace(anchor, hook + anchor, 1) + source[end:]
    path.write_text(source)


def summary_worker(root):
    path = root / "src/sempervigil/worker.py"
    for anchor in ("WORKER_JOB_TYPES = [\n", "HANDLED_JOB_TYPES = {\n"):
        replace_once(path, anchor, anchor + '    "summarize_breach_report_llm",\n')
    anchor = '    "llm_local": [\n        "summarize_article_llm",\n'
    replace_once(path, anchor, anchor + '        "summarize_breach_report_llm",\n')
    anchor = '_LLM_JOB_TYPES = {\n'
    replace_once(path, anchor, anchor + '    "summarize_breach_report_llm",\n')
    anchor = '    if job.job_type not in _RETAINED_EVENT_INFERENCE_JOBS and (\n'
    replace_once(path, anchor, '    if job.job_type != "summarize_breach_report_llm" and job.job_type not in _RETAINED_EVENT_INFERENCE_JOBS and (\n')
    anchor = '        (job.job_type in _REVISION_WORKER_STAGES or job.job_type in _RETAINED_EVENT_INFERENCE_JOBS)\n'
    replace_once(path, anchor, '        (job.job_type in _REVISION_WORKER_STAGES or job.job_type in _RETAINED_EVENT_INFERENCE_JOBS\n         or job.job_type == "summarize_breach_report_llm")\n')
    anchor = '    if job.job_type == "summarize_article_llm":\n        return _handle_summarize_article_llm(conn, config, job, logger)\n'
    replace_once(path, anchor, anchor + '''    if job.job_type == "summarize_breach_report_llm":
        from .breach_summary import run

        return run(conn, job, _start_guarded_worker_attempt)
''')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    actions = {"admin": admin, "collector": collector, "illustrations": illustrations, "news": news,
               "summary-worker": summary_worker}
    parser.add_argument("component", choices=actions)
    parser.add_argument("context", type=Path)
    args = parser.parse_args()
    actions[args.component](args.context)
