"""Register the qualified Luna model without editing a profile or stage binding."""

import argparse
import json
from decimal import Decimal

import psycopg

from sempervigil import openai_budget
from sempervigil.db import get_db_url


MODEL = "gpt-6-luna"
MODEL_ID = "model_openai_gpt_6_luna"
OFFICIAL_BASE_URL = "https://api.openai.com/v1"


def register(conn, provider_id, *, apply):
    if openai_budget.configured_cap() != Decimal("90"):
        raise ValueError("canonical_openai_cap_required")
    if apply:
        conn.execute("LOCK TABLE llm_models IN SHARE ROW EXCLUSIVE MODE")
    provider = conn.execute("""
        SELECT type, base_url, is_enabled FROM llm_providers WHERE id = %s
    """, (provider_id,)).fetchone()
    if not provider or provider[0] != "openai_compatible" or provider[1] != OFFICIAL_BASE_URL or not provider[2]:
        raise ValueError("enabled_official_provider_required")
    rows = conn.execute("""
        SELECT id, provider_id, model_name, is_enabled FROM llm_models
        WHERE id = %s OR (provider_id = %s AND model_name = %s)
    """, (MODEL_ID, provider_id, MODEL)).fetchall()
    if rows and (len(rows) != 1 or tuple(rows[0][:3]) != (MODEL_ID, provider_id, MODEL) or not rows[0][3]):
        raise ValueError("existing_luna_model_requires_review")
    if not rows and apply:
        conn.execute("""
            INSERT INTO llm_models (id, provider_id, model_name, is_enabled)
            VALUES (%s, %s, %s, 1)
        """, (MODEL_ID, provider_id, MODEL))
    return {"model_id": MODEL_ID, "model": MODEL, "provider_id": provider_id,
            "status": "present" if rows else "registered" if apply else "would_register"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider-id", required=True)
    parser.add_argument("--database", required=True, help="Expected PostgreSQL database name")
    parser.add_argument("--apply", action="store_true", help="Insert the catalog entry")
    args = parser.parse_args()
    with psycopg.connect(get_db_url(), application_name="sempervigil-luna-registration") as conn:
        if not args.apply:
            conn.execute("SET TRANSACTION READ ONLY")
        (database,) = conn.execute("SELECT current_database()").fetchone()
        if database != args.database:
            raise ValueError("unexpected_database")
        result = register(conn, args.provider_id, apply=args.apply)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
