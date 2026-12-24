"""Interactive desktop browser login helper using Chrome DevTools Protocol (no webdriver flag)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import socket
import subprocess
import time
from pathlib import Path
from typing import Any

import httpx
import websockets

from vstudy_gateway.config import settings
from vstudy_gateway.session_manager import DEFAULT_USER_AGENT, SessionManager

logger = logging.getLogger("vstudy_gateway.login")

BROWSER_CANDIDATES = [
    os.path.expandvars(r"%ProgramFiles%\Google\Chrome\Application\chrome.exe"),
    os.path.expandvars(r"%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe"),
    os.path.expandvars(r"%LocalAppData%\Google\Chrome\Application\chrome.exe"),
    os.path.expandvars(r"%ProgramFiles%\BraveSoftware\Brave-Browser\Application\brave.exe"),
    os.path.expandvars(r"%LocalAppData%\BraveSoftware\Brave-Browser\Application\brave.exe"),
    os.path.expandvars(r"%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe"),
    os.path.expandvars(r"%ProgramFiles%\Microsoft\Edge\Application\msedge.exe"),
]

LOGGED_IN_PREFIXES = (
    "/dashboard",
    "/parent",
    "/bus-pass",
    "/transport-manager",
)


def find_browser_executable() -> str:
    """Locate an installed Chromium-based browser on Windows."""
    for path in BROWSER_CANDIDATES:
        if path and Path(path).is_file():
            return path
    for cmd in ("chrome", "msedge", "brave"):
        found = shutil.which(cmd)
        if found:
            return found
    raise FileNotFoundError(
        "No Chromium browser (Chrome, Edge, or Brave) found. Install Microsoft Edge or Chrome."
    )


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def _cdp_call(ws_url: str, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    async with websockets.connect(ws_url, max_size=8 * 1024 * 1024) as ws:
        await ws.send(json.dumps({"id": 1, "method": method, "params": params or {}}))
        while True:
            raw = await ws.recv()
            msg = json.loads(raw)
            if msg.get("id") == 1:
                if "error" in msg:
                    raise RuntimeError(f"CDP error for {method}: {msg['error']}")
                return msg.get("result") or {}


def _is_logged_in_url(url: str) -> bool:
    origin = settings.vstudy_origin.rstrip("/")
    if not url.startswith(origin):
        return False
    path = url[len(origin) :].split("?", 1)[0]
    return any(path.startswith(prefix) for prefix in LOGGED_IN_PREFIXES)


def _normalize_cdp_cookie(c: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": c.get("name", ""),
        "value": c.get("value", ""),
        "domain": c.get("domain", ""),
        "path": c.get("path", "/"),
        "secure": bool(c.get("secure", True)),
        "httpOnly": bool(c.get("httpOnly", False)),
        "expires": c.get("expires") if c.get("expires", -1) not in (-1, None) else None,
    }


async def run_interactive_login(
    session_manager: SessionManager | None = None,
    timeout_seconds: int = 300,
) -> dict[str, Any]:
    """Launch a real browser window for the user to sign in, capture cookies, and verify refresh."""
    exe = find_browser_executable()
    port = _find_free_port()
    profile_dir = settings.browser_profile_path
    profile_dir.mkdir(parents=True, exist_ok=True)

    args = [
        exe,
        f"--remote-debugging-port={port}",
        f"--user-data-dir={profile_dir}",
        "--no-first-run",
        "--no-default-browser-check",
        f"--app={settings.vstudy_origin}",
    ]

    logger.info("Launching browser for interactive login: %s", exe)
    proc = subprocess.Popen(
        args,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    browser_ws_url: str | None = None
    user_agent: str = DEFAULT_USER_AGENT
    captured_cookies: list[dict[str, Any]] = []

    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            deadline = time.time() + timeout_seconds

            # Wait for CDP HTTP endpoint to come up
            while time.time() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError("Login browser was closed before login completed.")
                try:
                    ver = await client.get(f"http://127.0.0.1:{port}/json/version")
                    if ver.status_code == 200:
                        info = ver.json()
                        browser_ws_url = info.get("webSocketDebuggerUrl")
                        user_agent = info.get("User-Agent") or DEFAULT_USER_AGENT
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.4)

            if not browser_ws_url:
                raise TimeoutError("Timed out waiting for browser debugging port.")

            # Poll until the user finishes Google OAuth / MFA and lands on dashboard
            logged_in_since: float | None = None
            while time.time() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError("Login browser was closed before session capture finished.")

                try:
                    tabs_resp = await client.get(f"http://127.0.0.1:{port}/json/list")
                    tabs = tabs_resp.json() if tabs_resp.status_code == 200 else []
                except Exception:
                    tabs = []

                on_portal = any(
                    t.get("type") == "page" and _is_logged_in_url(t.get("url", ""))
                    for t in tabs
                )

                if on_portal:
                    if logged_in_since is None:
                        logged_in_since = time.time()
                    # Give the SPA 1.5s to finish initial bootstrap/refresh cookies
                    if time.time() - logged_in_since >= 1.5:
                        res = await _cdp_call(browser_ws_url, "Storage.getCookies")
                        raw_cookies = res.get("cookies") or []
                        saveetha_cookies = [
                            _normalize_cdp_cookie(c)
                            for c in raw_cookies
                            if "saveetha.com" in (c.get("domain") or "")
                        ]
                        has_admission_cookie = any(
                            "admission.saveetha.com" in (c["domain"] or "")
                            or c["domain"].lstrip(".") == "saveetha.com"
                            for c in saveetha_cookies
                        )
                        if has_admission_cookie and saveetha_cookies:
                            captured_cookies = saveetha_cookies
                            break

                await asyncio.sleep(0.75)

            if not captured_cookies:
                raise TimeoutError("Login timed out before VStudy dashboard cookies were detected.")

            # Close browser cleanly BEFORE calling /api/auth/refresh in Python
            # so browser and daemon never race on the rotating refresh token.
            try:
                await _cdp_call(browser_ws_url, "Browser.close")
            except Exception:
                pass
    finally:
        if proc.poll() is None:
            try:
                proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()

    own_manager = session_manager is None
    mgr = session_manager or SessionManager()
    if own_manager:
        await mgr.start()

    try:
        await mgr.save_login_session(captured_cookies, user_agent=user_agent)
        await mgr.refresh_access_token(with_user=True, force=True)
        me_resp = await mgr.request("GET", "/api/auth/me")
        me_data = me_resp.json() if me_resp.status_code == 200 else {}
        user_obj = (
            me_data.get("user")
            or me_data.get("admissionUser")
            or me_data.get("parent")
            or me_data.get("busPass")
            or {}
        )
        if isinstance(user_obj, dict) and user_obj:
            await mgr.update_user_summary(user_obj)
        return mgr.status()
    finally:
        if own_manager:
            await mgr.close()
