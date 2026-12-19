import sqlite3

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from sempervigil.source_operations_api import router

pytestmark = pytest.mark.offline
PREFIX = "/api/v1/source-operations/sources"
AUTH = {"Authorization": "Bearer source-token"}


@pytest.fixture
def setup(tmp_path):
    path = tmp_path / "sources.sqlite"

    class Connection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            return super().execute(sql.replace("%s", "?"), parameters)

    with sqlite3.connect(path) as conn:
        conn.executescript("""
            CREATE TABLE sources (id TEXT, name TEXT, kind TEXT, enabled INTEGER,
                paused_reason TEXT, pause_until TEXT, last_ok_at TEXT, updated_at TEXT);
            INSERT INTO sources VALUES ('news','News','rss',0,'auto_pause','expired',NULL,NULL);
            CREATE TABLE source_tactics (id INTEGER, source_id TEXT, tactic_type TEXT,
                enabled INTEGER, priority INTEGER, config_json TEXT, last_success_at TEXT,
                last_error_at TEXT, error_streak INTEGER, updated_at TEXT);
            INSERT INTO source_tactics VALUES (1,'news','rss',0,10,'{}',NULL,NULL,2,NULL);
            CREATE TABLE source_health_history (id INTEGER, source_id TEXT, ts TEXT, ok INTEGER,
                found_count INTEGER, accepted_count INTEGER, seen_count INTEGER, filtered_count INTEGER,
                error_count INTEGER, last_error TEXT, duration_ms INTEGER);
            INSERT INTO source_health_history VALUES (1,'news','now',0,0,0,0,0,1,
                'Tunnel connection failed: 503 private-url',100);
        """)
    app = FastAPI()
    app.include_router(router(lambda: sqlite3.connect(path, factory=Connection)))
    with TestClient(app) as client:
        yield client, path


def test_source_identity_is_fail_closed(setup, monkeypatch):
    client, _ = setup
    monkeypatch.delenv("SV_SOURCE_OPERATOR_TOKEN", raising=False)
    assert client.get(PREFIX, headers=AUTH).status_code == 404
    monkeypatch.setenv("SV_SOURCE_OPERATOR_TOKEN", "source-token")
    assert client.get(PREFIX, headers={"X-Admin-Token": "source-token"}).status_code == 401


def test_diagnostics_activation_and_tactic_changes(setup, monkeypatch):
    client, path = setup
    monkeypatch.setenv("SV_SOURCE_OPERATOR_TOKEN", "source-token")
    assert client.get(PREFIX, headers=AUTH).json()["sources"][0]["enabled"] is False
    detail = client.get(f"{PREFIX}/news", headers=AUTH).json()
    assert detail["tactics"][0]["enabled"] is False
    assert detail["health"][0]["failure"] == "proxy_connect"
    assert detail["health"][0]["http_status"] == 503
    assert "private-url" not in str(detail)
    assert client.put(f"{PREFIX}/news/activation", json={"enabled": True, "url": "bad"}, headers=AUTH).status_code == 422
    resumed = client.put(f"{PREFIX}/news/activation", json={"enabled": True}, headers=AUTH).json()
    assert resumed["enabled"] and resumed["paused_reason"] is None and resumed["pause_until"] is None
    assert client.put(f"{PREFIX}/another/tactics/1", json={"enabled": True, "priority": 4}, headers=AUTH).status_code == 404
    updated = client.put(f"{PREFIX}/news/tactics/1", json={"enabled": True, "priority": 4}, headers=AUTH).json()
    assert updated["tactics"][0]["priority"] == 4
    client.put(f"{PREFIX}/news/tactics/1", json={"enabled": False, "priority": 10}, headers=AUTH).raise_for_status()
    client.put(f"{PREFIX}/news/activation", json={"enabled": False}, headers=AUTH).raise_for_status()
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT enabled FROM sources").fetchone() == (0,)
        assert conn.execute("SELECT enabled, priority, config_json, error_streak FROM source_tactics").fetchone() == (0, 10, "{}", 2)
