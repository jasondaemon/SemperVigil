"""Import a reviewed summary receipt into a pre-created private DEV draft."""
import argparse
import hashlib
import json
from pathlib import Path

import psycopg

from sempervigil.db import get_db_url
from sempervigil.inference_config_api import _article_evaluation_input
from sempervigil.services.inference_config import get_revision


def import_receipt(conn, receipt, *, database, role, revision_id, article_id):
    identity = conn.execute("SELECT current_database(), current_user").fetchone()
    if not database or database == "sempervigil_darkstart" or identity != (database, role):
        raise ValueError("private_dev_database_required")
    if (receipt["admission_key"] != "issue25-native-summary-v1:38862:summarize_article"
            or receipt["article_id"] != 38862 or receipt["schema_valid"] is not True
            or receipt["accounting"]["status"] != "charged" or not receipt["raw"].strip()):
        raise ValueError("qualified_summary_receipt_required")
    revision = get_revision(conn, revision_id)
    snapshot = json.dumps(
        revision["snapshot"], sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    if (revision["route_key"] != "summarize_article"
            or hashlib.sha256(snapshot).hexdigest() != receipt["snapshot_sha256"]):
        raise ValueError("dev_draft_pin_mismatch")
    _, rendered = _article_evaluation_input(conn, article_id)
    if hashlib.sha256(rendered.encode()).hexdigest() != receipt["input_sha256"]:
        raise ValueError("dev_article_pin_mismatch")

    result = {key: receipt[key] for key in (
        "raw", "baseline", "snapshot_sha256", "messages_sha256", "accounting", "admission_key",
    )}
    result.update(article_id=article_id, source_article_id=38862,
                  source_revision_id=receipt["revision_id"])
    row = conn.execute("""
        INSERT INTO inference_config_evaluations(revision_id,input_sha256,schema_valid,result_json)
        VALUES (%s,%s,TRUE,%s::jsonb)
        ON CONFLICT (revision_id,input_sha256) DO NOTHING
        RETURNING revision_id
    """, (revision_id, receipt["input_sha256"], json.dumps(result))).fetchone()
    if row is None:
        raise ValueError("dev_evaluation_already_exists")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--dev-database", required=True)
    parser.add_argument("--dev-role", required=True)
    parser.add_argument("--dev-revision", required=True)
    parser.add_argument("--dev-article", required=True, type=int)
    args = parser.parse_args()
    data = args.receipt.read_bytes()
    if hashlib.sha256(data).hexdigest() != args.receipt_sha256:
        parser.exit(1, "Reviewed receipt digest does not match.\n")
    try:
        with psycopg.connect(get_db_url()) as conn:
            import_receipt(conn, json.loads(data), database=args.dev_database, role=args.dev_role,
                           revision_id=args.dev_revision, article_id=args.dev_article)
    except Exception as exc:
        parser.exit(1, f"DEV import stopped ({type(exc).__name__}).\n")
    print("Private DEV evaluation imported.")


if __name__ == "__main__":
    main()
