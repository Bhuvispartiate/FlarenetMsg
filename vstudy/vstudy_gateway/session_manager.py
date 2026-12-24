"""Persistent session and rotating-token manager for VStudy (admission.saveetha.com)."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import time
from http.cookiejar import Cookie
from pathlib import Path
from typing import Any

import httpx

from vstudy_gateway.config import settings

logger = logging.getLogger("vstudy_gateway.session")

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


class SessionAuthError(RuntimeError):
    """Raised when the portal session is missing, expired, or locked."""

    def __init__(self, message: str, status_code: int = 401, code: str | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.code = code


def decode_jwt_exp(token: str | None) -> float | None:
    """Extract the `exp` claim from a JWT without verifying its signature."""
    if not token or token.count(".") < 2:
        return None
    try:
        payload_b64 = token.split(".")[1]
        padding = "=" * (-len(payload_b64) % 4)
        raw = base64.urlsafe_b64decode(payload_b64 + padding)
        data = json.loads(raw.decode("utf-8"))
        exp = data.get("exp")
        return float(exp) if exp is not None else None
    except Exception:
        return None


def _cookie_dict_to_jar_cookie(c: dict[str, Any]) -> Cookie:
    domain = str(c.get("domain") or "admission.saveetha.com")
    domain_specified = domain.startswith(".")
    expires = c.get("expires")
    if expires is not None:
        try:
            expires_int: int | None = int(float(expires))
            if expires_int <= 0:
                expires_int = None
        except (TypeError, ValueError):
            expires_int = None
    else:
        expires_int = None

    return Cookie(
        version=0,
        name=str(c["name"]),
        value=str(c.get("value", "")),
        port=None,
        port_specified=False,
        domain=domain,
        domain_specified=domain_specified,
        domain_initial_dot=domain.startswith("."),
        path=str(c.get("path") or "/"),
        path_specified=True,
        secure=bool(c.get("secure", True)),
        expires=expires_int,
        discard=expires_int is None,
        comment=None,
        comment_url=None,
        rest={"HttpOnly": None} if c.get("httpOnly") else {},
        rfc2109=False,
    )


def _jar_to_cookie_list(jar: Any) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for c in jar:
        items.append(
            {
                "name": c.name,
                "value": c.value,
                "domain": c.domain,
                "path": c.path,
                "secure": bool(c.secure),
                "httpOnly": "HttpOnly" in (getattr(c, "_rest", None) or {}),
                "expires": c.expires,
            }
        )
    items.sort(key=lambda x: (x["domain"], x["path"], x["name"]))
    return items


class SessionManager:
    """Manages persistent cookies, single-flight token refresh, and authenticated API calls."""

    def __init__(
        self,
        session_path: Path | None = None,
        api_base: str | None = None,
        origin: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.session_path = session_path or settings.session_path
        self.api_base = (api_base or settings.vstudy_api_base).rstrip("/")
        self.origin = (origin or settings.vstudy_origin).rstrip("/")
        self._transport = transport

        self._lock = asyncio.Lock()
        self._refresh_lock = asyncio.Lock()
        self._client: httpx.AsyncClient | None = None

        self._user_agent: str = DEFAULT_USER_AGENT
        self._access_token: str | None = None
        self._access_token_exp: float | None = None
        self._last_refresh_at: float | None = None
        self._user_summary: dict[str, Any] | None = None
        self._needs_relogin: bool = False
        self._last_error: str | None = None
        self._file_mtime: float | None = None
        self._cookie_snapshot: str = "[]"
        self._started_at: float = time.time()

    async def start(self) -> None:
        """Initialize the HTTP client and load any persisted session from Neon or disk."""
        if self._db_session_enabled():
            await asyncio.to_thread(self._bootstrap_session_from_db)
        await self._build_client_from_disk()

    def _db_session_enabled(self) -> bool:
        return (
            self._transport is None
            and settings.vstudy_session_in_db
            and bool(settings.database_url.strip())
        )

    def _bootstrap_session_from_db(self) -> None:
        try:
            import psycopg

            with psycopg.connect(settings.database_url.strip(), autocommit=True, connect_timeout=6) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS vstudy_session (
                            id VARCHAR(32) PRIMARY KEY,
                            payload TEXT NOT NULL,
                            updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                        )
                        """
                    )
                    cur.execute("SELECT payload FROM vstudy_session WHERE id = 'default'")
                    row = cur.fetchone()
                    if row and row[0]:
                        self.session_path.parent.mkdir(parents=True, exist_ok=True)
                        tmp_path = self.session_path.with_suffix(".tmp")
                        tmp_path.write_text(row[0], encoding="utf-8")
                        os.replace(tmp_path, self.session_path)
                        logger.info("Bootstrapped session.json from Neon vstudy_session")
        except Exception as exc:
            logger.warning("Could not bootstrap session from Neon DB: %s", exc)

    def _save_session_to_db(self, raw_json: str) -> None:
        if not self._db_session_enabled():
            return
        try:
            import psycopg

            with psycopg.connect(settings.database_url.strip(), autocommit=True, connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS vstudy_session (
                            id VARCHAR(32) PRIMARY KEY,
                            payload TEXT NOT NULL,
                            updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                        )
                        """
                    )
                    cur.execute(
                        """
                        INSERT INTO vstudy_session (id, payload, updated_at)
                        VALUES ('default', %s, CURRENT_TIMESTAMP)
                        ON CONFLICT (id) DO UPDATE
                        SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at
                        """,
                        (raw_json,),
                    )
        except Exception as exc:
            logger.warning("Failed persisting rotated session to Neon DB: %s", exc)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _default_headers(self) -> dict[str, str]:
        return {
            "User-Agent": self._user_agent,
            "Origin": self.origin,
            "Referer": f"{self.origin}/",
            "Accept": "application/json, text/plain, */*",
        }

    def _new_client(self, cookies: list[dict[str, Any]] | None = None) -> httpx.AsyncClient:
        jar = httpx.Cookies()
        for c in cookies or []:
            if c.get("name"):
                jar.jar.set_cookie(_cookie_dict_to_jar_cookie(c))
        kwargs: dict[str, Any] = {
            "base_url": self.api_base,
            "cookies": jar,
            "headers": self._default_headers(),
            "timeout": httpx.Timeout(30.0, connect=10.0),
            "follow_redirects": True,
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.AsyncClient(**kwargs)

    async def _build_client_from_disk(self) -> None:
        async with self._lock:
            if self._client is not None:
                await self._client.aclose()
                self._client = None

            if not self.session_path.exists():
                self._client = self._new_client([])
                self._access_token = None
                self._access_token_exp = None
                self._user_summary = None
                self._needs_relogin = True
                self._last_error = "No saved session found. Run login first."
                self._file_mtime = None
                self._cookie_snapshot = "[]"
                return

            try:
                stat = self.session_path.stat()
                raw = json.loads(self.session_path.read_text(encoding="utf-8"))
                cookies = raw.get("cookies") or []
                self._user_agent = raw.get("user_agent") or DEFAULT_USER_AGENT
                self._access_token = raw.get("access_token") or None
                self._access_token_exp = decode_jwt_exp(self._access_token)
                self._last_refresh_at = raw.get("last_refresh_at")
                self._user_summary = raw.get("user_summary")
                self._needs_relogin = False
                self._last_error = None
                self._file_mtime = stat.st_mtime
                self._client = self._new_client(cookies)
                self._cookie_snapshot = json.dumps(_jar_to_cookie_list(self._client.cookies.jar))
                logger.info("Loaded session from %s (%d cookies)", self.session_path, len(cookies))
            except Exception as exc:
                logger.exception("Failed to read session file: %s", exc)
                self._client = self._new_client([])
                self._needs_relogin = True
                self._last_error = f"Corrupt session file: {exc}"

    async def reload_if_updated_on_disk(self) -> bool:
        """Hot-reload session.json if an external login script updated it."""
        if not self.session_path.exists():
            return False
        mtime = self.session_path.stat().st_mtime
        if self._file_mtime is None or mtime > self._file_mtime + 1e-6:
            logger.info("Detected updated session file on disk; reloading.")
            await self._build_client_from_disk()
            return True
        return False

    def _persist_locked(self) -> None:
        """Atomically persist current cookies and metadata to disk."""
        if self._client is None:
            return
        self.session_path.parent.mkdir(parents=True, exist_ok=True)
        cookies = _jar_to_cookie_list(self._client.cookies.jar)
        self._cookie_snapshot = json.dumps(cookies)
        payload = {
            "version": 1,
            "api_base": self.api_base,
            "origin": self.origin,
            "user_agent": self._user_agent,
            "access_token": self._access_token,
            "access_token_exp": self._access_token_exp,
            "last_refresh_at": self._last_refresh_at,
            "updated_at": time.time(),
            "user_summary": self._user_summary,
            "cookies": cookies,
        }
        payload_text = json.dumps(payload, indent=2)
        tmp_path = self.session_path.with_suffix(".tmp")
        tmp_path.write_text(payload_text, encoding="utf-8")
        os.replace(tmp_path, self.session_path)
        self._file_mtime = self.session_path.stat().st_mtime
        self._save_session_to_db(payload_text)

    async def import_session_payload(self, raw_payload: dict[str, Any]) -> dict[str, Any]:
        """Replace active session directly from an imported session.json payload."""
        cookies = raw_payload.get("cookies") or []
        if not isinstance(cookies, list) or not cookies:
            raise SessionAuthError("Imported session must include non-empty cookies.", status_code=400, code="INVALID_SESSION")
        async with self._lock:
            if self._client is not None:
                await self._client.aclose()
            self._user_agent = raw_payload.get("user_agent") or self._user_agent or DEFAULT_USER_AGENT
            self._access_token = raw_payload.get("access_token") or None
            self._access_token_exp = decode_jwt_exp(self._access_token)
            self._last_refresh_at = raw_payload.get("last_refresh_at") or (time.time() if self._access_token else None)
            self._user_summary = raw_payload.get("user_summary") or self._user_summary
            self._needs_relogin = False
            self._last_error = None
            self._client = self._new_client(cookies)
            self._persist_locked()
        return self.status()

    async def save_login_session(
        self,
        cookies: list[dict[str, Any]],
        user_agent: str | None = None,
        access_token: str | None = None,
        user_summary: dict[str, Any] | None = None,
    ) -> None:
        """Replace the active session with newly captured browser cookies and persist."""
        async with self._lock:
            if self._client is not None:
                await self._client.aclose()
            self._user_agent = user_agent or self._user_agent or DEFAULT_USER_AGENT
            self._access_token = access_token
            self._access_token_exp = decode_jwt_exp(access_token)
            self._last_refresh_at = time.time() if access_token else None
            self._user_summary = user_summary
            self._needs_relogin = False
            self._last_error = None
            self._client = self._new_client(cookies)
            self._persist_locked()

    def _sync_response_tokens_and_cookies(self, resp: httpx.Response) -> None:
        """Persist any rotated cookies or response token headers immediately."""
        if self._client is None:
            return
        updated = False

        # Support backends that also swap access tokens via response headers.
        for header_name in ("x-access-token", "x-new-access-token", "x-auth-token"):
            val = resp.headers.get(header_name)
            if val and val != self._access_token:
                self._access_token = val
                self._access_token_exp = decode_jwt_exp(val)
                updated = True

        auth_hdr = resp.headers.get("authorization")
        if auth_hdr and auth_hdr.lower().startswith("bearer "):
            bearer = auth_hdr[7:].strip()
            if bearer and bearer != self._access_token:
                self._access_token = bearer
                self._access_token_exp = decode_jwt_exp(bearer)
                updated = True

        current_snapshot = json.dumps(_jar_to_cookie_list(self._client.cookies.jar))
        if current_snapshot != self._cookie_snapshot:
            updated = True

        if updated:
            self._persist_locked()

    def _token_is_fresh(self) -> bool:
        if not self._access_token:
            return False
        now = time.time()
        if self._access_token_exp is not None:
            return (self._access_token_exp - now) > settings.refresh_before_expiry_seconds
        if self._last_refresh_at is not None:
            return (now - self._last_refresh_at) < settings.max_refresh_age_seconds
        return True

    def has_cookies(self) -> bool:
        if self._client is None:
            return False
        return len(list(self._client.cookies.jar)) > 0

    def should_background_refresh(self) -> bool:
        return self.has_cookies() and not self._needs_relogin and not self._token_is_fresh()

    async def update_user_summary(self, user_obj: dict[str, Any]) -> None:
        if not isinstance(user_obj, dict) or not user_obj:
            return
        summary = {
            k: user_obj.get(k)
            for k in ("id", "name", "email", "role", "registerNumber", "regNo", "department")
            if user_obj.get(k) is not None
        }
        if not summary:
            return
        async with self._lock:
            self._user_summary = summary
            self._persist_locked()

    async def refresh_access_token(
        self,
        *,
        with_user: bool = True,
        force: bool = False,
        failed_token: str | None = None,
    ) -> str:
        """Perform a single-flight POST /api/auth/refresh and persist rotated cookies."""
        await self.reload_if_updated_on_disk()

        async with self._refresh_lock:
            # If another waiter already rotated the token after our 401, reuse it.
            if not force and failed_token and self._access_token and self._access_token != failed_token:
                return self._access_token

            if not force and self._token_is_fresh():
                assert self._access_token is not None
                return self._access_token

            if not self.has_cookies():
                self._needs_relogin = True
                self._last_error = "No refresh cookies stored. Run login first."
                raise SessionAuthError(self._last_error, status_code=401, code="NO_COOKIES")

            if self._needs_relogin and not force:
                raise SessionAuthError(
                    self._last_error or "Session expired. Re-login required.",
                    status_code=401,
                    code="AUTH_REQUIRED",
                )

            assert self._client is not None
            path = "/api/auth/refresh?withUser=1" if with_user else "/api/auth/refresh"
            resp = await self._client.post(path, json={})

            if resp.status_code == 423:
                data = _safe_json(resp)
                msg = (data or {}).get("message") or "Account security lock triggered."
                self._needs_relogin = True
                self._last_error = msg
                self._access_token = None
                self._access_token_exp = None
                self._persist_locked()
                raise SessionAuthError(msg, status_code=423, code="SECURITY_LOCK")

            if resp.status_code in (401, 403):
                data = _safe_json(resp)
                msg = (data or {}).get("message") or "Refresh token expired or invalid. Re-login required."
                self._needs_relogin = True
                self._last_error = msg
                self._access_token = None
                self._access_token_exp = None
                self._persist_locked()
                raise SessionAuthError(msg, status_code=resp.status_code, code="REFRESH_REJECTED")

            resp.raise_for_status()
            data = resp.json()
            token = data.get("accessToken")
            if not token:
                raise SessionAuthError("Refresh endpoint did not return accessToken", status_code=502)

            self._access_token = token
            self._access_token_exp = decode_jwt_exp(token)
            self._last_refresh_at = time.time()
            self._needs_relogin = False
            self._last_error = None

            user_obj = data.get("user") or data.get("admissionUser") or data.get("parent") or data.get("busPass")
            if isinstance(user_obj, dict):
                self._user_summary = {
                    k: user_obj.get(k)
                    for k in ("id", "name", "email", "role", "registerNumber", "regNo", "department")
                    if user_obj.get(k) is not None
                } or self._user_summary

            self._sync_response_tokens_and_cookies(resp)
            self._persist_locked()
            logger.info("Refreshed accessToken (exp=%s)", self._access_token_exp)
            return token

    async def ensure_access_token(self) -> str:
        await self.reload_if_updated_on_disk()
        if self._token_is_fresh() and not self._needs_relogin:
            assert self._access_token is not None
            return self._access_token
        return await self.refresh_access_token(with_user=True)

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: Any = None,
        data: Any = None,
        headers: dict[str, str] | None = None,
        retry_on_401: bool = True,
    ) -> httpx.Response:
        """Execute an authenticated request to admission.saveetha.com with auto-refresh on 401."""
        if not path.startswith("/"):
            path = f"/{path}"

        token = await self.ensure_access_token()
        assert self._client is not None

        req_headers = dict(headers or {})
        req_headers["Authorization"] = f"Bearer {token}"

        resp = await self._client.request(
            method.upper(),
            path,
            params=params,
            json=json_body,
            data=data,
            headers=req_headers,
        )
        self._sync_response_tokens_and_cookies(resp)

        if resp.status_code == 423:
            body = _safe_json(resp) or {}
            self._needs_relogin = True
            self._last_error = body.get("message") or "SECURITY_LOCK"
            raise SessionAuthError(self._last_error, status_code=423, code="SECURITY_LOCK")

        if resp.status_code == 401 and retry_on_401:
            logger.info("Received 401 on %s %s; rotating token and retrying once", method, path)
            new_token = await self.refresh_access_token(with_user=False, force=True, failed_token=token)
            req_headers["Authorization"] = f"Bearer {new_token}"
            resp = await self._client.request(
                method.upper(),
                path,
                params=params,
                json=json_body,
                data=data,
                headers=req_headers,
            )
            self._sync_response_tokens_and_cookies(resp)

        return resp

    async def get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        resp = await self.request("GET", path, params=params)
        resp.raise_for_status()
        return resp.json()

    def status(self) -> dict[str, Any]:
        now = time.time()
        exp_in = round(self._access_token_exp - now, 1) if self._access_token_exp else None
        cookie_names = [c.name for c in self._client.cookies.jar] if self._client else []
        return {
            "authenticated": self.has_cookies() and not self._needs_relogin,
            "needs_relogin": self._needs_relogin,
            "last_error": self._last_error,
            "has_access_token": bool(self._access_token),
            "token_expires_in_seconds": exp_in,
            "last_refresh_at": self._last_refresh_at,
            "cookie_count": len(cookie_names),
            "cookie_names": cookie_names,
            "user": self._user_summary,
            "session_file": str(self.session_path),
            "uptime_seconds": round(now - self._started_at, 1),
        }


def _safe_json(resp: httpx.Response) -> dict[str, Any] | None:
    try:
        val = resp.json()
        return val if isinstance(val, dict) else None
    except Exception:
        return None
