import os
from pathlib import Path
import runpy

import psycopg
import pytest


def test_luna_registration_plans_and_inserts_without_routing(monkeypatch):
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / "tools/register-openai-luna.py"))
    register = module["register"]
    monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "90")
    with psycopg.connect(os.environ["SV_TEST_DB_URL"]) as conn:
        conn.execute("CREATE TEMP TABLE llm_providers (id TEXT, type TEXT, base_url TEXT, is_enabled INTEGER)")
        conn.execute("CREATE TEMP TABLE llm_models (id TEXT PRIMARY KEY, provider_id TEXT, model_name TEXT, is_enabled INTEGER)")
        conn.execute("""
            INSERT INTO llm_providers VALUES
            ('official','openai_compatible','https://api.openai.com/v1',1),
            ('proxy','openai_compatible','https://proxy.example/v1',1)
        """)
        assert register(conn, "official", apply=False)["status"] == "would_register"
        assert conn.execute("SELECT COUNT(*) FROM llm_models").fetchone() == (0,)
        with pytest.raises(ValueError, match="enabled_official_provider_required"):
            register(conn, "proxy", apply=True)
        assert register(conn, "official", apply=True)["status"] == "registered"
        assert register(conn, "official", apply=True)["status"] == "present"
        assert conn.execute("SELECT id, model_name FROM llm_models").fetchall() == [
            ("model_openai_gpt_6_luna", "gpt-6-luna"),
        ]
        monkeypatch.setenv("SV_OPENAI_MONTHLY_BUDGET_USD", "91")
        with pytest.raises(ValueError, match="canonical_openai_cap_required"):
            register(conn, "official", apply=True)
