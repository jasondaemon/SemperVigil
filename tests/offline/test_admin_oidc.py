import base64
import hashlib
import json
from dataclasses import replace
from time import time
from urllib.parse import parse_qs, urlsplit

import jwt
import pytest
import requests
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from sempervigil import admin_oidc
from sempervigil.admin_oidc import AdminOIDC, OIDCSettings


pytestmark = pytest.mark.offline


ISSUER = "https://idp.example/application/o/admin/"
ORIGIN = "https://admin.example"
CALLBACK = ORIGIN + "/auth/oidc/callback"
DISCOVERY = ISSUER + ".well-known/openid-configuration"
AUTHORIZE = "https://idp.example/application/o/authorize/"
TOKEN = "https://idp.example/application/o/token/"
JWKS = ISSUER + "jwks/"


@pytest.fixture
def settings():
    return OIDCSettings(
        issuer=ISSUER, callback_url=CALLBACK, client_id="admin-client",
        client_secret="test-secret", allowed_subjects=frozenset({"admin-1"}),
        mfa_claim="amr", mfa_value="mfa", mfa_source="https://example.test/mfa-policy",
    )


@pytest.fixture(scope="module")
def signing_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def provider(monkeypatch, settings, signing_key):
    metadata = {
        "issuer": ISSUER, "authorization_endpoint": AUTHORIZE,
        "token_endpoint": TOKEN, "jwks_uri": JWKS,
        "code_challenge_methods_supported": ["S256"],
    }
    public_key = jwt.algorithms.RSAAlgorithm.to_jwk(signing_key.public_key(), as_dict=True)
    jwks = {"keys": [dict(public_key, kid="test-key", use="sig")]}
    claims = {
        "iss": ISSUER, "sub": "admin-1", "aud": settings.client_id,
        "iat": int(time()), "exp": int(time()) + 120, "amr": ["pwd", "mfa"],
        "email": "admin@example.test", "groups": ["admins"],
    }
    calls = []
    token_signer = {"key": signing_key, "alg": "RS256"}

    def send(_session, request, **kwargs):
        calls.append(request.url)
        assert kwargs["allow_redirects"] is False
        assert kwargs["timeout"] == admin_oidc.HTTP_TIMEOUT
        response = requests.Response()
        response.status_code = 200
        response.url = request.url
        response.request = request
        if request.url == DISCOVERY:
            payload = metadata
        elif request.url == JWKS:
            payload = jwks
        elif request.url == TOKEN:
            assert request.method == "POST"
            assert request.headers["Authorization"] == "Basic " + base64.b64encode(
                b"admin-client:test-secret"
            ).decode()
            form = parse_qs(request.body)
            assert form == {
                "grant_type": ["authorization_code"], "code": ["returned-code"],
                "redirect_uri": [CALLBACK], "code_verifier": form["code_verifier"],
            }
            challenge = hashlib.sha256(form["code_verifier"][0].encode()).digest()
            assert base64.urlsafe_b64encode(challenge).decode().rstrip("=") == metadata["challenge"]
            payload = {
                "access_token": "provider-only", "token_type": "Bearer",
                "id_token": jwt.encode(
                    claims, token_signer["key"], algorithm=token_signer["alg"],
                    headers={"kid": "test-key"},
                ),
            }
        else:
            pytest.fail(f"Unexpected provider request {request.url}")
        response._content = json.dumps(payload).encode()
        return response

    # Mock HTTP transport, retaining Authlib code exchange and real RSA verification.
    monkeypatch.setattr(requests.Session, "send", send)
    return metadata, jwks, claims, calls, token_signer


@pytest.fixture
def browser(settings):
    return make_browser(settings)


def make_browser(settings):
    adapter = AdminOIDC(settings)
    app = FastAPI()
    app.include_router(adapter.router)

    @app.post("/browser-write")
    def browser_write(session=Depends(adapter.require_session)):
        return {"subject": session.subject}

    return TestClient(app, base_url=ORIGIN, follow_redirects=False)


def start_login(browser, provider):
    response = browser.get("/auth/oidc/login")
    assert response.status_code == 303
    redirect = response.headers["location"]
    assert redirect.partition("?")[0] == AUTHORIZE
    params = {key: value[0] for key, value in parse_qs(urlsplit(redirect).query).items()}
    assert params["response_type"] == "code"
    assert params["redirect_uri"] == CALLBACK
    assert params["scope"] == "openid"
    assert params["code_challenge_method"] == "S256"
    provider[0]["challenge"] = params["code_challenge"]
    provider[2]["nonce"] = params["nonce"]
    return params["state"], response


def callback(browser, state, **extra):
    return browser.get(
        "/auth/oidc/callback", params={"state": state, "code": "returned-code", **extra}
    )


def test_browser_session_and_csrf(browser, provider):
    session_url = "/auth/oidc/session"
    assert browser.get(session_url, headers={"Authorization": "Bearer machine-token"}).status_code == 401
    state, login = start_login(browser, provider)
    assert "HttpOnly" in login.headers["set-cookie"]
    result = callback(browser, state, iss=ISSUER)
    assert provider[3] == [DISCOVERY, TOKEN, JWKS]
    assert result.status_code == 303
    assert result.headers["location"] == "/admin/"
    assert result.headers["cache-control"] == "no-store"
    cookie = next(
        h for h in result.headers.get_list("set-cookie") if h.startswith(admin_oidc.SESSION_COOKIE)
    )
    for attribute in ("Secure", "HttpOnly", "Path=/", "SameSite=lax"):
        assert attribute in cookie
    assert "Domain=" not in cookie
    assert callback(browser, state).status_code == 400
    read = browser.get(session_url)
    assert read.headers["cache-control"] == "no-store"
    session = read.json()
    assert session == {"issuer": ISSUER, "subject": "admin-1", "csrf_token": session["csrf_token"]}
    csrf = {"X-CSRF-Token": session["csrf_token"]}
    assert browser.post("/browser-write").status_code == 403
    assert browser.post("/browser-write", headers={"X-CSRF-Token": "wrong"}).status_code == 403
    assert browser.post(
        "/browser-write", headers={**csrf, "Origin": "https://other.example"}
    ).status_code == 403
    assert browser.post("/browser-write", headers={**csrf, "Origin": ORIGIN}).json() == {
        "subject": "admin-1",
    }
    assert browser.delete(session_url).status_code == 403
    assert browser.delete(session_url, headers=csrf).status_code == 204
    assert browser.get(session_url).status_code == 401


@pytest.mark.parametrize("claim,value", [
    ("nonce", "wrong"), ("iss", "https://wrong.example/"), ("sub", "unknown-admin"),
    ("aud", "another-client"), ("aud", ["admin-client", "another-client"]),
    ("amr", ["pwd"]), ("amr", True), ("amr", None),
    ("exp", 1), ("azp", "another-client"),
])
def test_rejects_signed_invalid_claims(browser, provider, claim, value):
    state, _ = start_login(browser, provider)
    if value is None:
        del provider[2][claim]
    else:
        provider[2][claim] = value
    assert callback(browser, state).status_code == 403
    assert browser.get("/auth/oidc/session").status_code == 401


def test_session_expiry_is_enforced_server_side(browser, provider, monkeypatch):
    state, _ = start_login(browser, provider)
    provider[2]["aud"] = ["admin-client"]
    assert callback(browser, state).status_code == 303
    assert browser.get("/auth/oidc/session").status_code == 200
    after_expiry = admin_oidc.monotonic() + admin_oidc.SESSION_SECONDS + 1
    monkeypatch.setattr(admin_oidc, "monotonic", lambda: after_expiry)
    assert browser.get("/auth/oidc/session").status_code == 401


def test_state_is_browser_bound_single_use_and_expires(browser, provider, monkeypatch):
    state, login = start_login(browser, provider)
    login_id = login.cookies[admin_oidc.LOGIN_COOKIE]
    browser.cookies.clear()
    assert callback(browser, state).status_code == 400
    browser.cookies.set(admin_oidc.LOGIN_COOKIE, login_id)
    assert callback(browser, state, iss="https://wrong.example/").status_code == 400
    assert callback(browser, state).status_code == 400
    state, _ = start_login(browser, provider)
    assert callback(browser, "wrong").status_code == 400
    assert callback(browser, state).status_code == 400
    state, _ = start_login(browser, provider)
    after_expiry = admin_oidc.monotonic() + admin_oidc.LOGIN_SECONDS + 1
    monkeypatch.setattr(admin_oidc, "monotonic", lambda: after_expiry)
    assert callback(browser, state).status_code == 400
    assert provider[3] == [DISCOVERY] * 3


@pytest.mark.parametrize("key,value", [
    ("issuer", ISSUER.rstrip("/")), ("token_endpoint", "http://idp.example/token"),
    ("jwks_uri", "https://other.example/jwks"), ("code_challenge_methods_supported", ["plain"]),
])
def test_rejects_untrusted_discovery(browser, provider, key, value):
    provider[0][key] = value
    assert browser.get("/auth/oidc/login").status_code == 502
    assert provider[3] == [DISCOVERY]


@pytest.mark.parametrize("kind", ["wrong-key", "unknown-key-id", "symmetric"])
def test_rejects_invalid_signature(browser, provider, kind):
    state, _ = start_login(browser, provider)
    if kind == "wrong-key":
        provider[4]["key"] = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    elif kind == "unknown-key-id":
        provider[1]["keys"][0]["kid"] = "unknown"
    else:
        provider[4].update(key=b"s" * 32, alg="HS256")
    assert callback(browser, state).status_code == 403


def test_disabled_and_invalid_configuration(monkeypatch, settings, browser, provider):
    monkeypatch.delenv("SV_ADMIN_OIDC_ENABLED", raising=False)
    assert OIDCSettings.from_env() is None
    app = FastAPI()
    app.include_router(AdminOIDC().router)
    assert TestClient(app, base_url=ORIGIN).get("/auth/oidc/login").status_code == 404
    monkeypatch.setenv("SV_ADMIN_OIDC_ENABLED", "1")
    monkeypatch.delenv("SV_ADMIN_OIDC_ISSUER", raising=False)
    with pytest.raises(ValueError, match="SV_ADMIN_OIDC_ISSUER"):
        OIDCSettings.from_env()
    with pytest.raises(ValueError, match="HTTPS"):
        replace(settings, mfa_source="")
    with pytest.raises(ValueError, match="cannot assert MFA"):
        replace(settings, mfa_claim="groups")
    with pytest.raises(ValueError, match="exact OIDC callback"):
        replace(settings, callback_url=ORIGIN + "/callback")
    assert browser.get("http://admin.example/auth/oidc/login").status_code == 403
    assert browser.get("https://other.example/auth/oidc/login").status_code == 403
    assert provider[3] == []


def test_postgres_requires_application_database_and_fails_closed(monkeypatch, settings, provider):
    with pytest.raises(ValueError, match="SV_ADMIN_OIDC_STATE_STORE"):
        replace(settings, state_store="unknown")
    shared = replace(settings, state_store="postgres")
    with pytest.raises(ValueError, match="SV_DB_URL"):
        AdminOIDC(shared)

    monkeypatch.setenv("SV_DB_URL", "postgresql://example.test/fake")

    def unavailable():
        raise admin_oidc.PostgresError("private database error")

    monkeypatch.setattr(admin_oidc, "connect_db", unavailable)
    browser = make_browser(shared)
    response = browser.get("/auth/oidc/login")
    assert response.status_code == 503
    assert response.json() == {"detail": "Browser authentication storage unavailable"}
    assert response.headers["cache-control"] == "no-store"
    assert not browser.cookies


def test_default_state_is_process_local(settings, browser, provider):
    state, login = start_login(browser, provider)
    other = make_browser(settings)
    other.cookies.update(login.cookies)
    assert callback(other, state).status_code == 400
    assert callback(browser, state).status_code == 303
    other.cookies.update(browser.cookies)
    assert other.get("/auth/oidc/session").status_code == 401
