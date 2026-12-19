from contextlib import closing
import os

import psycopg

from sempervigil.db import DBConn
from sempervigil.storage import get_public_openai_token_totals


def test_openai_metrics_separate_images_and_keep_missing_usage_unknown():
    with closing(DBConn(psycopg.connect(os.environ["SV_TEST_DB_URL"]), "postgres")) as conn:
        conn.execute("""
            CREATE TEMP TABLE openai_budget_calls (
                stage text NOT NULL, status text NOT NULL,
                created_at timestamptz NOT NULL, usage_metrics jsonb
            )
        """)
        conn.execute("""
            INSERT INTO openai_budget_calls VALUES
              ('summarize_article', 'charged', now(), '{"input_tokens":120,"output_tokens":40}'),
              ('summarize_article', 'charged', now(), NULL),
              ('article_illustration', 'charged', now(), '{"input_tokens":200,"output_tokens":700}'),
              ('article_illustration', 'rejected', now(), '{"output_tokens":1000}'),
              ('summarize_article', 'charged', now() - interval '1 day', NULL)
        """)
        earlier, today = get_public_openai_token_totals(conn, days=2)["days"]
        assert (today["sent"], today["received"], today["image_output_tokens"]) == (120, 40, 700)
        assert today["available"] and not today["finalized"]
        assert today["incomplete_usage"]
        assert earlier["sent"] is None and earlier["image_output_tokens"] is None
        assert not earlier["available"] and earlier["finalized"]
