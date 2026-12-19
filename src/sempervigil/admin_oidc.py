"""Browser-only admin authentication for FastAPI.

Mount AdminOIDC.router and use AdminOIDC.require_session on browser admin APIs.
State is process-local by default. Set SV_ADMIN_OIDC_STATE_STORE=postgres
on every replica to share state through the application's SV_DB_URL.
"""

import json
import os
import secrets
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, field, replace
from hashlib import sha256
from hmac import compare_digest
from threading import Lock
from time import monotonic
from typing import Any, TypeVar
from urllib.parse import urlsplit

import jwt
import requests
from psycopg import Error as PostgresError
from psycopg.types.json import Jsonb
from authlib.integrations.base_client import OAuthError
from authlib.integrations.requests_client import OAuth2Session
from authlib.oauth2 import OAuth2Error
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import RedirectResponse

from .db import connect_db, is_postgres_url


CALLBACK_PATH = "/auth/oidc/callback"
SESSION_COOKIE = "__Host-sv-admin-session"
LOGIN_COOKIE = "__Host-sv-admin-login"
CSRF_HEADER = "X-CSRF-Token"
LOGIN_SECONDS = 300
SESSION_SECONDS = 3600
MAX_PENDING_LOGINS = 1024
MAX_SESSIONS = 4096
HTTP_TIMEOUT = 5
PRIVATE_HEADERS = {"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"}


def _https_origin(url: str) -> str:
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
        or parsed.password is not None or "?" in url or "#" in url
        or "\\" in url or any(ord(char) <= 32 for char in url)
    ):
        raise ValueError("Expected an absolute HTTPS URL without credentials, query or fragment")
    # Validate the port syntax even though the exact authority is retained.
    _ = parsed.port
    return f"https://{parsed.netloc}"


@dataclass(frozen=True)
class OIDCSettings:
    issuer: str
    callback_url: str
    client_id: str
    client_secret: str = field(repr=False)
    allowed_subjects: frozenset[str]
    mfa_claim: str
    mfa_value: str
    mfa_source: str
    scope: str = "openid"
    post_login_path: str = "/admin/"
    state_store: str = "memory"

    def __post_init__(self) -> None:
        if self.state_store not in {"memory", "postgres"}:
            raise ValueError("SV_ADMIN_OIDC_STATE_STORE must be memory or postgres")
        _https_origin(self.issuer)
        _https_origin(self.mfa_source)
        if self.callback_url != _https_origin(self.callback_url) + CALLBACK_PATH:
            raise ValueError("The callback URL must use the exact OIDC callback path")
        if not self.client_id.strip() or not self.client_secret.strip():
            raise ValueError("A confidential OIDC client must be configured")
        if not self.allowed_subjects or any(not sub.strip() for sub in self.allowed_subjects):
            raise ValueError("An explicit subject allowlist for the configured issuer is required")
        if not self.mfa_claim.strip() or not self.mfa_value.strip():
            raise ValueError("An evidence-backed MFA claim and value are required")
        if self.mfa_claim.lower() in {
            "email", "email_verified", "name", "preferred_username", "username",
            "group", "groups", "role", "roles", "sub", "iss", "aud", "azp",
            "nonce", "at_hash", "c_hash", "iat", "nbf", "exp", "auth_time",
        }:
            raise ValueError("An identity, authorization or token metadata claim cannot assert MFA")
        if "openid" not in self.scope.split() or "offline_access" in self.scope.split():
            raise ValueError("OIDC scope must include openid and exclude offline_access")
        parsed_path = urlsplit(self.post_login_path)
        if (
            not self.post_login_path.startswith("/") or self.post_login_path.startswith("//")
            or parsed_path.scheme or parsed_path.netloc or "\\" in self.post_login_path
            or any(ord(char) < 32 for char in self.post_login_path)
        ):
            raise ValueError("Post-login destination must be a local absolute path")

    @classmethod
    def from_env(cls) -> "OIDCSettings | None":
        if os.environ.get("SV_ADMIN_OIDC_ENABLED") != "1":
            return None

        def setting(name: str) -> str:
            value = os.environ.get(f"SV_ADMIN_OIDC_{name}")
            if not value:
                raise ValueError(f"Missing SV_ADMIN_OIDC_{name}")
            return value

        return cls(
            issuer=setting("ISSUER"),
            callback_url=setting("CALLBACK_URL"),
            client_id=setting("CLIENT_ID"),
            client_secret=setting("CLIENT_SECRET"),
            allowed_subjects=frozenset(setting("ALLOWED_SUBJECTS").split(",")),
            mfa_claim=setting("MFA_CLAIM"),
            mfa_value=setting("MFA_VALUE"),
            mfa_source=setting("MFA_SOURCE"),
            scope=os.environ.get("SV_ADMIN_OIDC_SCOPE", "openid"),
            post_login_path=os.environ.get("SV_ADMIN_OIDC_POST_LOGIN_PATH", "/admin/workspace/"),
            state_store=os.environ.get("SV_ADMIN_OIDC_STATE_STORE", "memory"),
        )


@dataclass(frozen=True)
class _PendingLogin:
    expires: float
    state: str
    nonce: str
    verifier: str
    token_endpoint: str
    jwks_uri: str


@dataclass(frozen=True)
class AdminSession:
    issuer: str
    subject: str
    csrf_token: str = field(repr=False)
    expires: float


_State = TypeVar("_State", _PendingLogin, AdminSession)


def _digest(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


class _PostgresState:
    def __init__(self, settings: OIDCSettings) -> None:
        if not is_postgres_url(os.environ.get("SV_DB_URL", "").strip()):
            raise ValueError("PostgreSQL OIDC state requires the application's PostgreSQL SV_DB_URL")
        self.scope = _digest(json.dumps([
            settings.issuer, settings.client_id, settings.callback_url,
            settings.mfa_claim, settings.mfa_value,
        ]))

    @contextmanager
    def _transaction(self):
        try:
            with closing(connect_db()) as conn:
                conn.execute("SET LOCAL statement_timeout = '5s'")
                yield conn
                conn.commit()
        except PostgresError:
            raise HTTPException(503, "Browser authentication storage unavailable",
                                headers=PRIVATE_HEADERS) from None

    def put(self, kind: str, old_id: str, new_id: str, value: _State, ttl: int, limit: int) -> bool:
        payload = asdict(value)
        del payload["expires"]
        with self._transaction() as conn:
            # Serialize creation across replicas to keep the capacity check and
            # cleanup in the same transaction as insertion.
            conn.execute("LOCK TABLE admin_oidc_state IN SHARE ROW EXCLUSIVE MODE")
            conn.execute(
                "DELETE FROM admin_oidc_state WHERE expires_at <= clock_timestamp()"
            )
            if old_id:
                conn.execute(
                    "DELETE FROM admin_oidc_state WHERE scope=%s AND kind=%s AND id_hash=%s",
                    (self.scope, kind, _digest(old_id)),
                )
            count = conn.execute(
                "SELECT count(*) FROM admin_oidc_state WHERE scope=%s AND kind=%s",
                (self.scope, kind),
            ).fetchone()[0]
            if count >= limit:
                return False
            conn.execute(
                """INSERT INTO admin_oidc_state (scope, kind, id_hash, payload, expires_at)
                   VALUES (%s, %s, %s, %s, clock_timestamp() + %s * interval '1 second')""",
                (self.scope, kind, _digest(new_id), Jsonb(payload), ttl),
            )
        return True

    def get(self, kind: str, state_id: str, record: type[_State], *, consume: bool) -> _State | None:
        if not state_id:
            return None
        with self._transaction() as conn:
            # DELETE RETURNING consumes a live pending login exactly once, even
            # when multiple replicas handle the same callback concurrently.
            if consume:
                query = """
                    DELETE FROM admin_oidc_state
                    WHERE scope=%s AND kind=%s AND id_hash=%s AND expires_at > clock_timestamp()
                    RETURNING payload, extract(epoch FROM expires_at)::double precision
                """
            else:
                query = """
                    SELECT payload, extract(epoch FROM expires_at)::double precision
                    FROM admin_oidc_state
                    WHERE scope=%s AND kind=%s AND id_hash=%s AND expires_at > clock_timestamp()
                """
            row = conn.execute(query, (self.scope, kind, _digest(state_id))).fetchone()
        return record(**row[0], expires=row[1]) if row else None


def _get_json(url: str) -> dict[str, Any]:
    response = requests.get(url, timeout=HTTP_TIMEOUT, allow_redirects=False)
    if response.status_code != 200:
        raise ValueError("Unexpected OIDC HTTP response")
    result = response.json()
    if not isinstance(result, dict):
        raise ValueError("Expected an OIDC JSON object")
    return result


def _check_token_response(response: requests.Response) -> requests.Response:
    if response.status_code != 200:
        raise ValueError("Unexpected OIDC token response")
    return response


def _set_cookie(response: Response, name: str, value: str, max_age: int) -> None:
    response.set_cookie(
        name, value, max_age=max_age, path="/", secure=True, httponly=True, samesite="lax"
    )


def _equal(value: str, expected: str) -> bool:
    return compare_digest(value.encode("utf-8"), expected.encode("utf-8"))


class AdminOIDC:
    def __init__(self, settings: OIDCSettings | None = None) -> None:
        self.settings = settings
        self._lock = Lock()
        self._memory: dict[str, dict[str, Any]] = {LOGIN_COOKIE: {}, SESSION_COOKIE: {}}
        self._postgres = (
            _PostgresState(settings) if settings and settings.state_store == "postgres" else None
        )
        self.router = APIRouter()
        self.router.add_api_route("/auth/oidc/login", self.login, methods=["GET"])
        self.router.add_api_route(CALLBACK_PATH, self.callback, methods=["GET"])
        self.router.add_api_route("/auth/oidc/session", self.session, methods=["GET"])
        self.router.add_api_route("/auth/oidc/session", self.logout, methods=["DELETE"])

    def _put(self, request: Request, kind: str, value: _State, ttl: int, limit: int) -> str:
        old_id = request.cookies.get(kind, "")
        new_id = secrets.token_urlsafe(32)
        if self._postgres:
            stored = self._postgres.put(kind, old_id, new_id, value, ttl, limit)
        else:
            with self._lock:
                records = self._memory[kind]
                now = monotonic()
                while records and next(iter(records.values())).expires <= now:
                    records.pop(next(iter(records)))
                records.pop(old_id, None)
                stored = len(records) < limit
                if stored:
                    records[new_id] = replace(value, expires=now + ttl)
        if not stored:
            detail = "Too many pending logins" if kind == LOGIN_COOKIE else "Too many active sessions"
            raise HTTPException(503, detail, headers=PRIVATE_HEADERS)
        return new_id

    def _get(
        self, request: Request, kind: str, record: type[_State], *, consume: bool = False
    ) -> _State | None:
        state_id = request.cookies.get(kind, "")
        if self._postgres:
            return self._postgres.get(kind, state_id, record, consume=consume)
        with self._lock:
            records = self._memory[kind]
            value = records.pop(state_id, None) if consume else records.get(state_id)
            return value if value is not None and value.expires > monotonic() else None

    def _settings_for(self, request: Request) -> OIDCSettings:
        if self.settings is None:
            raise HTTPException(404, "Browser authentication disabled", headers=PRIVATE_HEADERS)
        if f"{request.url.scheme}://{request.url.netloc}" != _https_origin(
            self.settings.callback_url
        ):
            raise HTTPException(403, "Invalid browser origin", headers=PRIVATE_HEADERS)
        return self.settings

    @staticmethod
    def _client(settings: OIDCSettings) -> OAuth2Session:
        client = OAuth2Session(
            settings.client_id,
            settings.client_secret,
            token_endpoint_auth_method="client_secret_basic",
            redirect_uri=settings.callback_url,
            scope=settings.scope,
            code_challenge_method="S256",
        )
        client.register_compliance_hook("access_token_response", _check_token_response)
        return client

    def login(self, request: Request) -> Response:
        settings = self._settings_for(request)
        try:
            metadata = _get_json(settings.issuer.rstrip("/") + "/.well-known/openid-configuration")
            if metadata["issuer"] != settings.issuer:
                raise ValueError("Discovery issuer mismatch")
            methods = metadata.get("code_challenge_methods_supported", ["S256"])
            if not isinstance(methods, list) or "S256" not in methods:
                raise ValueError("Discovery does not support S256")
            for key in ("authorization_endpoint", "token_endpoint", "jwks_uri"):
                if _https_origin(metadata[key]) != _https_origin(settings.issuer):
                    raise ValueError("Expected endpoints on the configured issuer origin")
            nonce, verifier = secrets.token_urlsafe(32), secrets.token_urlsafe(48)
            with self._client(settings) as client:
                url, state = client.create_authorization_url(
                    metadata["authorization_endpoint"], response_type="code",
                    code_verifier=verifier, nonce=nonce,
                )
        except (requests.RequestException, KeyError, ValueError, TypeError, AttributeError):
            raise HTTPException(502, "OIDC discovery failed", headers=PRIVATE_HEADERS) from None

        login_id = self._put(
            request, LOGIN_COOKIE,
            _PendingLogin(0, state, nonce, verifier, metadata["token_endpoint"], metadata["jwks_uri"]),
            LOGIN_SECONDS, MAX_PENDING_LOGINS,
        )
        response = RedirectResponse(url, status_code=303, headers=PRIVATE_HEADERS)
        _set_cookie(response, LOGIN_COOKIE, login_id, LOGIN_SECONDS)
        return response

    @staticmethod
    def _subject(
        settings: OIDCSettings, pending: _PendingLogin, id_token: str
    ) -> str:
        keys = jwt.PyJWKSet.from_dict(_get_json(pending.jwks_uri))
        header = jwt.get_unverified_header(id_token)
        if header.get("alg") != "RS256" or not isinstance(header.get("kid"), str) or not header["kid"]:
            raise ValueError("Expected an RS256 signing key ID")
        matching_keys = [
            key for key in keys.keys
            if key.key_id == header["kid"] and key.algorithm_name == "RS256"
            and key.public_key_use in (None, "sig")
        ]
        if len(matching_keys) != 1 or getattr(matching_keys[0].key, "key_size", 0) < 2048:
            raise ValueError("Expected one matching RSA signing key of at least 2048 bits")
        claims = jwt.decode(
            id_token, matching_keys[0], algorithms=["RS256"], issuer=settings.issuer,
            audience=settings.client_id,
            options={"require": ["iss", "sub", "aud", "exp", "iat", "nonce"]},
        )
        nonce = claims["nonce"]
        if (
            not isinstance(nonce, str) or not _equal(nonce, pending.nonce)
            or claims["iss"] != settings.issuer
            or claims["aud"] not in (settings.client_id, [settings.client_id])
            or claims.get("azp", settings.client_id) != settings.client_id
        ):
            raise ValueError("Invalid OIDC nonce, audience or authorized party")
        mfa = claims.get(settings.mfa_claim)
        has_mfa = mfa == settings.mfa_value or (
            isinstance(mfa, list) and all(isinstance(value, str) for value in mfa)
            and settings.mfa_value in mfa
        )
        if not has_mfa or claims["sub"] not in settings.allowed_subjects:
            raise ValueError("MFA and an explicitly authorized subject are required")
        return claims["sub"]

    def callback(self, request: Request) -> Response:
        settings = self._settings_for(request)
        pending = self._get(request, LOGIN_COOKIE, _PendingLogin, consume=True)
        query = request.query_params
        states = query.getlist("state")
        codes = query.getlist("code")
        issuers = query.getlist("iss")
        if (
            pending is None
            or len(states) != 1 or not _equal(states[0], pending.state)
            or len(codes) != 1 or not codes[0] or "error" in query
            or (issuers and issuers != [settings.issuer])
            or str(request.url).partition("?")[0] != settings.callback_url
            or request.scope.get("raw_path", CALLBACK_PATH.encode()) != CALLBACK_PATH.encode()
        ):
            raise HTTPException(400, "Invalid OIDC callback", headers=PRIVATE_HEADERS)
        try:
            with self._client(settings) as client:
                token = client.fetch_token(
                    pending.token_endpoint, grant_type="authorization_code", code=codes[0],
                    code_verifier=pending.verifier, timeout=HTTP_TIMEOUT, allow_redirects=False,
                )
            subject = self._subject(settings, pending, token["id_token"])
        except (
            requests.RequestException, OAuthError, OAuth2Error, jwt.PyJWTError,
            KeyError, ValueError, TypeError, AttributeError, OverflowError,
        ):
            raise HTTPException(403, "OIDC sign-in rejected", headers=PRIVATE_HEADERS) from None

        session_id = self._put(
            request, SESSION_COOKIE,
            AdminSession(settings.issuer, subject, secrets.token_urlsafe(32), 0),
            SESSION_SECONDS, MAX_SESSIONS,
        )
        response = RedirectResponse(settings.post_login_path, status_code=303, headers=PRIVATE_HEADERS)
        _set_cookie(response, LOGIN_COOKIE, "", 0)
        _set_cookie(response, SESSION_COOKIE, session_id, SESSION_SECONDS)
        return response

    def require_session(self, request: Request) -> AdminSession:
        """FastAPI dependency for browser admin reads and CSRF-protected writes."""
        settings = self._settings_for(request)
        session = self._get(request, SESSION_COOKIE, AdminSession)
        if (
            session is None or session.issuer != settings.issuer
            or session.subject not in settings.allowed_subjects
        ):
            raise HTTPException(401, "Browser sign-in required", headers=PRIVATE_HEADERS)
        if request.method not in {"GET", "HEAD", "OPTIONS"}:
            origin = _https_origin(settings.callback_url)
            if (
                request.headers.get("origin", origin) != origin
                or not _equal(request.headers.get(CSRF_HEADER, ""), session.csrf_token)
            ):
                raise HTTPException(403, "Invalid CSRF token or origin", headers=PRIVATE_HEADERS)
        return session

    def session(self, request: Request, response: Response) -> dict[str, str]:
        session = self.require_session(request)
        response.headers.update(PRIVATE_HEADERS)
        return {"issuer": session.issuer, "subject": session.subject, "csrf_token": session.csrf_token}

    def logout(self, request: Request) -> Response:
        self.require_session(request)
        self._get(request, SESSION_COOKIE, AdminSession, consume=True)
        response = Response(status_code=204, headers=PRIVATE_HEADERS)
        _set_cookie(response, SESSION_COOKIE, "", 0)
        return response
