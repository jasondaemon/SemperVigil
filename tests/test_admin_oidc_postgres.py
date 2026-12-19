from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from threading import Barrier

import pytest

from offline.test_admin_oidc import (
    DISCOVERY, JWKS, ORIGIN, TOKEN, callback, make_browser, provider, settings,
    signing_key, start_login,
)
from sempervigil import admin_oidc, db


@pytest.fixture
def shared_settings(settings, monkeypatch):
    with closing(db.connect_db()) as conn:
        assert conn.execute(
            "SELECT 1 FROM schema_migrations WHERE version=%s", ("pg_admin_oidc_state_078",)
        ).fetchone()
        conn.execute("DELETE FROM admin_oidc_state")
        conn.commit()
    monkeypatch.setenv("SV_ADMIN_OIDC_ENABLED", "1")
    monkeypatch.setenv("SV_ADMIN_OIDC_STATE_STORE", "postgres")
    for key in ("issuer", "callback_url", "client_id", "client_secret", "mfa_claim",
                "mfa_value", "mfa_source"):
        monkeypatch.setenv("SV_ADMIN_OIDC_" + key.upper(), getattr(settings, key))
    monkeypatch.setenv("SV_ADMIN_OIDC_ALLOWED_SUBJECTS", "admin-1")
    return settings.from_env()


def test_cross_replica_callback_restart_csrf_and_logout(shared_settings, provider, monkeypatch):
    origin = make_browser(shared_settings)
    state, login = start_login(origin, provider)
    left = make_browser(shared_settings)
    right = make_browser(shared_settings)
    for replica in (left, right):
        replica.cookies.update(login.cookies)

    barrier = Barrier(2)

    def finish(replica):
        barrier.wait(timeout=5)
        return callback(replica, state)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(finish, (left, right)))
    assert sorted(result.status_code for result in results) == [303, 400]
    assert provider[3] == [DISCOVERY, TOKEN, JWKS]
    assert callback(origin, state).status_code == 400

    winner = next(result for result in results if result.status_code == 303)
    origin.close()
    left.close()
    right.close()
    # A new app and a fresh process-local database migration cache.
    monkeypatch.setitem(db._MIGRATIONS_APPLIED, "postgres", False)
    restarted = make_browser(shared_settings)
    restarted.cookies.update(winner.cookies)
    session_url = "/auth/oidc/session"
    session = restarted.get(session_url)
    assert session.status_code == 200
    assert session.json()["subject"] == "admin-1"
    assert restarted.post("/browser-write").status_code == 403
    csrf = {"X-CSRF-Token": session.json()["csrf_token"], "Origin": ORIGIN}
    assert restarted.post("/browser-write", headers=csrf).status_code == 200

    other = make_browser(shared_settings)
    other.cookies.update(winner.cookies)
    assert restarted.delete(session_url).status_code == 403
    assert other.get(session_url).status_code == 200
    logout = restarted.delete(session_url, headers=csrf)
    assert logout.status_code == 204
    assert "Max-Age=0" in logout.headers["set-cookie"]
    assert restarted.get(session_url).status_code == 401
    assert other.get(session_url).status_code == 401


def test_shared_state_expiry_binding_and_capacity(shared_settings, provider, monkeypatch):
    first = make_browser(shared_settings)
    second = make_browser(shared_settings)
    monkeypatch.setattr(admin_oidc, "MAX_PENDING_LOGINS", 1)
    expired_state, expired_login = start_login(first, provider)
    assert second.get("/auth/oidc/login").status_code == 503
    with closing(db.connect_db()) as conn:
        conn.execute("UPDATE admin_oidc_state SET expires_at = clock_timestamp() - interval '1s'")
        conn.commit()
    assert callback(first, expired_state).status_code == 400
    assert provider[3] == [DISCOVERY, DISCOVERY]
    state, login = start_login(second, provider)
    first.cookies.update(login.cookies)
    changed = make_browser(replace(shared_settings, mfa_value="different"))
    changed.cookies.update(login.cookies)
    assert callback(changed, state).status_code == 400
    assert callback(first, state).status_code == 303
    assert expired_login.cookies[admin_oidc.LOGIN_COOKIE] != login.cookies[admin_oidc.LOGIN_COOKIE]
    with closing(db.connect_db()) as conn:
        row = conn.execute("SELECT kind, id_hash FROM admin_oidc_state").fetchone()
        assert row[0] == admin_oidc.SESSION_COOKIE
        assert row[1] == admin_oidc._digest(first.cookies[admin_oidc.SESSION_COOKIE])
        conn.execute("UPDATE admin_oidc_state SET expires_at = clock_timestamp() - interval '1s'")
        conn.commit()
    assert first.get("/auth/oidc/session").status_code == 401
