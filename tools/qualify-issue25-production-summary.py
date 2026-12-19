"""Register the accepted canonical summary job as an activation evaluation."""
import argparse
import hashlib
import json
from decimal import Decimal

import psycopg

from sempervigil.db import get_db_url
from sempervigil.inference_config_api import _article_evaluation_input
from sempervigil.services.inference_config import get_current, get_revision

DATABASE = "sempervigil_darkstart"
ARTICLE = 38862
TARGET = 40347
ROUTE = "summarize_article"
JOB = "job_1d40a1e71afb48dfa185fba4271d56cd"
STAGE = f"issue25-private-summary:{JOB}"
REVISION = "issue25-package143-private-summary-38862-v1"
RESULT_SHA = "8e3ab91fafc51098da2f3fb10f632af70951dc5e5beceb039ccda0942af6b1a7"
INPUT_SHA = "9f11a3ab812f88075f6f6057719782776df285660d769adf5800f0697445f961"
SNAPSHOT_SHA = "20f60b01c7771129f44a3fdad0ccd12ce05cf71cd363bb86204250c88002c68d"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical_json_sha(value):
    return sha(json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8"))


def register(conn, *, role, apply=False):
    if conn.execute("SELECT current_database(), current_user").fetchone() != (DATABASE, role):
        raise ValueError("canonical_database_identity_required")
    if apply:
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (STAGE,))
    revision = get_revision(conn, REVISION)
    snapshot = json.dumps(
        revision["snapshot"], sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    if revision["route_key"] != ROUTE or sha(snapshot) != SNAPSHOT_SHA:
        raise ValueError("canonical_draft_pin_mismatch")
    if get_current(conn, ROUTE) != {"revision_id": None, "generation": 0}:
        raise ValueError("legacy_pointer_required")
    if conn.execute("""
        SELECT 1 FROM inference_config_evaluations
        WHERE revision_id=%s OR result_json->>'job_id'=%s LIMIT 1
    """, (REVISION, JOB)).fetchone():
        raise ValueError("qualification_already_exists")

    record = conn.execute("""
        SELECT status, job_type, queue_name, payload_json, result_json FROM jobs WHERE id=%s
    """, (JOB,)).fetchone()
    if (not record or record[:3] != ("succeeded", "summarize_article_llm", "issue25-private-summary")
            or json.loads(record[3]) != {"article_id": TARGET} or not record[4]):
        raise ValueError("canonical_job_pin_mismatch")
    result = json.loads(record[4])
    if canonical_json_sha(result) != RESULT_SHA:
        raise ValueError("canonical_job_pin_mismatch")
    if (result.get("ok") is not True or result.get("revision_id") != REVISION
            or result.get("input_sha256") != INPUT_SHA or not result["summary"].strip()):
        raise ValueError("canonical_job_result_invalid")
    if conn.execute("""
        SELECT revision_id, input_sha256 FROM inference_job_inputs WHERE job_id=%s AND route_key=%s
    """, (JOB, ROUTE)).fetchone() != (REVISION, INPUT_SHA):
        raise ValueError("canonical_job_input_pin_mismatch")

    _, rendered = _article_evaluation_input(conn, ARTICLE)
    if sha(rendered.encode()) != INPUT_SHA:
        raise ValueError("canonical_article_pin_mismatch")
    target = conn.execute("""
        SELECT summary_llm, summary_model, meta_json, has_full_content, content_text,
               extracted_text_path FROM articles WHERE id=%s
    """, (TARGET,)).fetchone()
    if (not target or json.loads(target[0]).get("summary") != result["summary"]
            or target[1] != "gpt-6-luna" or json.loads(target[2]).get("suppressed") is not True
            or target[3] != 0 or target[4] or target[5]):
        raise ValueError("canonical_summary_readback_mismatch")
    rows = conn.execute("""
        SELECT id::text, status, model, reserved_usd, charged_usd, response_id
        FROM openai_budget_calls WHERE stage=%s
    """, (STAGE,)).fetchall()
    if (len(rows) != 1 or not rows[0][0] or not rows[0][5]
            or rows[0][1:5] != ("charged", "gpt-6-luna", Decimal("0.001398"), Decimal("0.000307"))):
        raise ValueError("canonical_settlement_mismatch")
    if not apply:
        return

    evidence = {
        "raw": target[0], "article_id": ARTICLE, "qa_article_id": TARGET,
        "job_id": JOB, "job_result_sha256": RESULT_SHA, "snapshot_sha256": SNAPSHOT_SHA,
        "accounting": {"id": rows[0][0], "stage": STAGE, "status": "charged",
                       "reserved_usd": "0.001398", "charged_usd": "0.000307"},
    }
    conn.execute("""
        INSERT INTO inference_config_evaluations(revision_id,input_sha256,schema_valid,result_json)
        VALUES (%s,%s,TRUE,%s::jsonb)
    """, (REVISION, INPUT_SHA, json.dumps(evidence)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--canonical-role", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    try:
        with psycopg.connect(get_db_url()) as conn:
            if not args.apply:
                conn.execute("SET TRANSACTION READ ONLY")
            register(conn, role=args.canonical_role, apply=args.apply)
    except Exception as exc:
        parser.exit(1, f"Qualification stopped ({type(exc).__name__}).\n")
    print("Summary qualification inserted." if args.apply else "Summary qualification preflight passed.")


if __name__ == "__main__":
    main()
