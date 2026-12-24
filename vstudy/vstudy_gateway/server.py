"""Lightweight 24x7 FastAPI gateway for VStudy data access by AI agents."""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager, suppress
from typing import Any

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.openapi.docs import get_swagger_ui_html

from vstudy_gateway.config import BASE_DIR, settings
from vstudy_gateway.digests import (
    build_attendance_digest,
    build_courses_digest,
    build_credentials_digest,
    build_curriculum_digest,
    build_fees_digest,
    build_notices_digest,
    build_notifications_digest,
    build_od_digest,
    build_profile_digest,
    build_results_digest,
    build_timetable_digest,
    build_today_digest,
    build_transport_digest,
)
from vstudy_gateway.login_helper import run_interactive_login
from vstudy_gateway.neon_sync import NeonSyncService, collect_all_digests
from vstudy_gateway.session_manager import SessionAuthError, SessionManager

logger = logging.getLogger("vstudy_gateway.server")

session_manager = SessionManager()
neon_sync_service = NeonSyncService(session_manager)
_login_lock = asyncio.Lock()


async def _keepalive_loop(mgr: SessionManager) -> None:
    """Periodically check token expiry and rotate refresh token cleanly in the background."""
    interval = max(15, settings.keepalive_check_interval_seconds)
    while True:
        try:
            await asyncio.sleep(interval)
            await mgr.reload_if_updated_on_disk()
            if mgr.should_background_refresh():
                await mgr.refresh_access_token(with_user=False)
        except asyncio.CancelledError:
            raise
        except SessionAuthError as exc:
            logger.warning("Keep-alive halted (re-login needed): %s", exc)
        except httpx.HTTPStatusError as exc:
            logger.warning("Keep-alive HTTP error %s; will retry later", exc.response.status_code)
        except Exception as exc:
            logger.warning("Keep-alive transient error: %s", exc)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await session_manager.start()
    if session_manager.has_cookies():
        try:
            await session_manager.ensure_access_token()
        except Exception as exc:
            logger.warning("Initial token bootstrap skipped/deferred: %s", exc)

    keepalive_task = asyncio.create_task(_keepalive_loop(session_manager))
    sync_task = (
        asyncio.create_task(neon_sync_service.run_loop())
        if neon_sync_service.enabled
        else None
    )
    try:
        yield
    finally:
        keepalive_task.cancel()
        with suppress(asyncio.CancelledError):
            await keepalive_task
        if sync_task is not None:
            sync_task.cancel()
            with suppress(asyncio.CancelledError):
                await sync_task
        await session_manager.close()


app = FastAPI(
    title="VStudy AI Agent Gateway",
    description=(
        "Lightweight 24x7 local API gateway for vstudy.saveetha.com with persistent "
        "cookie storage and serialized rotating-token refresh."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def require_api_key(
    x_api_key: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
) -> None:
    expected = settings.local_api_key.strip()
    if not expected:
        return
    bearer = ""
    if authorization and authorization.lower().startswith("bearer "):
        bearer = authorization[7:].strip()
    if x_api_key == expected or bearer == expected:
        return
    raise HTTPException(status_code=401, detail="Invalid or missing local API key")


async def _fetch_json(path: str, params: dict[str, Any] | None = None) -> Any:
    try:
        resp = await session_manager.request("GET", path, params=params)
        if resp.status_code >= 400:
            raise HTTPException(
                status_code=resp.status_code,
                detail=_extract_error_detail(resp),
            )
        return resp.json()
    except SessionAuthError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={
                "error": str(exc),
                "code": exc.code or "AUTH_REQUIRED",
                "hint": "Run `python login.py` or POST /auth/login to re-authenticate.",
            },
        ) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Upstream request failed: {exc}") from exc


async def _safe_fetch(path: str, params: dict[str, Any] | None = None) -> Any:
    try:
        return await _fetch_json(path, params=params)
    except HTTPException as exc:
        return {"error": exc.detail, "status_code": exc.status_code}


def _extract_error_detail(resp: httpx.Response) -> Any:
    try:
        return resp.json()
    except Exception:
        return resp.text[:500]


@app.get("/health")
async def health() -> dict[str, Any]:
    st = session_manager.status()
    return {
        "ok": True,
        "authenticated": st["authenticated"],
        "needs_relogin": st["needs_relogin"],
        "token_expires_in_seconds": st["token_expires_in_seconds"],
        "user": st["user"],
        "uptime_seconds": st["uptime_seconds"],
    }


@app.get("/auth/status", dependencies=[Depends(require_api_key)])
async def auth_status() -> dict[str, Any]:
    await session_manager.reload_if_updated_on_disk()
    return session_manager.status()


@app.post("/auth/refresh", dependencies=[Depends(require_api_key)])
async def auth_refresh() -> dict[str, Any]:
    try:
        await session_manager.refresh_access_token(with_user=True, force=True)
        return session_manager.status()
    except SessionAuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Upstream refresh failed: {exc}") from exc


@app.post("/auth/login", dependencies=[Depends(require_api_key)])
async def auth_login(timeout_seconds: int = Query(default=300, ge=30, le=900)) -> dict[str, Any]:
    if _login_lock.locked():
        raise HTTPException(status_code=409, detail="A browser login session is already in progress.")
    async with _login_lock:
        try:
            return await run_interactive_login(
                session_manager=session_manager,
                timeout_seconds=timeout_seconds,
            )
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"Interactive login failed: {exc}") from exc


@app.post("/auth/import-session", dependencies=[Depends(require_api_key)])
async def auth_import_session(payload: dict[str, Any]) -> dict[str, Any]:
    """Import a session.json payload captured from a desktop login into this cloud instance."""
    try:
        st = await session_manager.import_session_payload(payload)
        if neon_sync_service.enabled:
            asyncio.create_task(neon_sync_service.sync_once(force=True))
        return st
    except SessionAuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@app.get("/vstudy/me", dependencies=[Depends(require_api_key)])
async def get_me() -> Any:
    return await _fetch_json("/api/auth/me")


@app.get("/vstudy/overview", dependencies=[Depends(require_api_key)])
async def get_overview() -> dict[str, Any]:
    """Single-call snapshot of student profile, attendance, timetable, fees, notifications, and results."""
    # Ensure token is fresh once before fanning out parallel requests.
    try:
        await session_manager.ensure_access_token()
    except SessionAuthError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={
                "error": str(exc),
                "code": exc.code or "AUTH_REQUIRED",
                "hint": "Run `python login.py` or POST /auth/login to authenticate.",
            },
        ) from exc

    me, attendance, timetable, fees_due, unread_notifications, results = await asyncio.gather(
        _safe_fetch("/api/auth/me"),
        _safe_fetch("/api/course-attendance/my-attendance-summary"),
        _safe_fetch("/api/timetable/me"),
        _safe_fetch("/api/fees/due-count"),
        _safe_fetch("/api/notifications/unread-count"),
        _safe_fetch("/api/lms/course-result/my"),
    )
    return {
        "me": me,
        "attendance_summary": attendance,
        "timetable": timetable,
        "fees_due": fees_due,
        "unread_notifications": unread_notifications,
        "results": results,
    }


@app.get("/vstudy/attendance", dependencies=[Depends(require_api_key)])
async def get_attendance() -> Any:
    return await _fetch_json("/api/course-attendance/my-attendance-summary")


@app.get("/vstudy/timetable", dependencies=[Depends(require_api_key)])
async def get_timetable() -> Any:
    return await _fetch_json("/api/timetable/me")


@app.get("/vstudy/courses", dependencies=[Depends(require_api_key)])
async def get_courses() -> Any:
    return await _fetch_json("/api/course-offering/my-learning-courses")


@app.get("/vstudy/results", dependencies=[Depends(require_api_key)])
async def get_results(analysis: bool = Query(default=False)) -> Any:
    if not analysis:
        return await _fetch_json("/api/lms/course-result/my")
    await session_manager.ensure_access_token()
    results, marks_analysis = await asyncio.gather(
        _safe_fetch("/api/lms/course-result/my"),
        _safe_fetch("/api/lms/course-result/my/marks-analysis"),
    )
    return {"results": results, "marks_analysis": marks_analysis}


@app.get("/vstudy/fees", dependencies=[Depends(require_api_key)])
async def get_fees() -> dict[str, Any]:
    await session_manager.ensure_access_token()
    fees, due_count = await asyncio.gather(
        _safe_fetch("/api/fees"),
        _safe_fetch("/api/fees/due-count"),
    )
    return {"fees": fees, "due_count": due_count}


@app.get("/vstudy/notices", dependencies=[Depends(require_api_key)])
async def get_notices() -> Any:
    return await _fetch_json("/api/notices/feed")


@app.get("/vstudy/notifications", dependencies=[Depends(require_api_key)])
async def get_notifications() -> dict[str, Any]:
    await session_manager.ensure_access_token()
    items, unread = await asyncio.gather(
        _safe_fetch("/api/notifications"),
        _safe_fetch("/api/notifications/unread-count"),
    )
    return {"notifications": items, "unread_count": unread}


@app.get("/vstudy/exams", dependencies=[Depends(require_api_key)])
async def get_exams() -> dict[str, Any]:
    await session_manager.ensure_access_token()
    timetable, arrear_courses, revaluation = await asyncio.gather(
        _safe_fetch("/api/timetable/me"),
        _safe_fetch("/api/lms/arrear-exam/my-courses"),
        _safe_fetch("/api/lms/revaluation/my"),
    )
    exams = timetable.get("exams", []) if isinstance(timetable, dict) else []
    return {
        "exams": exams,
        "arrear_courses": arrear_courses,
        "revaluation": revaluation,
    }


@app.get("/vstudy/digest/course/{course_query}", dependencies=[Depends(require_api_key)])
async def get_course_digest(course_query: str) -> dict[str, Any]:
    """Return a compact, deep digest for a single course matched by code or name."""
    await session_manager.ensure_access_token()
    courses_raw, att_summary = await asyncio.gather(
        _safe_fetch("/api/course-offering/my-learning-courses"),
        _safe_fetch("/api/course-attendance/my-attendance-summary"),
    )
    needle = course_query.strip().lower()
    matched = None
    for c in (courses_raw.get("courses") or []) if isinstance(courses_raw, dict) else []:
        if not isinstance(c, dict):
            continue
        hay = f"{c.get('course_code', '')} {c.get('offering_code', '')} {c.get('course_name', '')}".lower()
        if needle in hay:
            matched = c
            break
    if not matched:
        raise HTTPException(status_code=404, detail=f"Course matching '{course_query}' not found.")

    oid = str(matched["course_offering_id"])
    att_detail, plan_raw, evals_raw = await asyncio.gather(
        _safe_get_or_none(f"/api/course-attendance/course-offerings/{oid}/my-attendance"),
        _safe_get_or_none(f"/api/session-plan/course-offerings/{oid}/student-plan"),
        _safe_get_or_none(f"/api/course-structure/offerings/{oid}/my-evaluations"),
    )
    att_digest = build_attendance_digest(
        att_summary,
        {"courses": [matched]},
        {oid: att_detail} if att_detail else {},
    )
    courses_digest = build_courses_digest(
        {"courses": [matched]},
        {oid: plan_raw} if plan_raw else {},
        evals_raw,
    )
    matched_att = None
    for cyc in att_digest.get("cycles") or []:
        for item in cyc.get("courses") or []:
            if item.get("offering_id") == oid:
                matched_att = item
                break
    return {
        "course": courses_digest["courses"][0] if courses_digest.get("courses") else matched,
        "attendance": matched_att,
        "evaluations": (evals_raw or {}).get("evaluations", []) if isinstance(evals_raw, dict) else [],
    }


async def _safe_get_or_none(path: str) -> Any:
    res = await _safe_fetch(path)
    if isinstance(res, dict) and "error" in res and "status_code" in res:
        return None
    return res


@app.get("/vstudy/digest/{section}", dependencies=[Depends(require_api_key)])
async def get_vstudy_digest(
    section: str,
    bus: str = Query(default=""),
) -> Any:
    """Return compact, AI-optimized portal digests (1-4 KB per section)."""
    sec = section.strip().lower()
    if sec == "academics":
        sec = "attendance"

    await session_manager.ensure_access_token()

    if sec == "health":
        return session_manager.status()
    if sec == "profile":
        me, si, gh, lc = await asyncio.gather(
            _safe_fetch("/api/auth/me"),
            _safe_fetch("/api/lms/course-result/student-info"),
            _safe_fetch("/api/lms/github"),
            _safe_fetch("/api/lms/leetcode"),
        )
        return build_profile_digest(me, si, gh, lc)
    if sec == "timetable":
        return build_timetable_digest(await _safe_fetch("/api/timetable/me"), tz_name=settings.student_timezone)
    if sec == "attendance":
        att, courses = await asyncio.gather(
            _safe_fetch("/api/course-attendance/my-attendance-summary"),
            _safe_fetch("/api/course-offering/my-learning-courses"),
        )
        oids = [
            str(c["course_offering_id"])
            for c in (courses.get("courses") or [])
            if isinstance(c, dict) and c.get("course_offering_id")
        ] if isinstance(courses, dict) else []
        att_details = await asyncio.gather(*[_safe_fetch(f"/api/course-attendance/course-offerings/{oid}/my-attendance") for oid in oids]) if oids else []
        return build_attendance_digest(att, courses, dict(zip(oids, att_details)))
    if sec == "courses":
        courses, unseen = await asyncio.gather(
            _safe_fetch("/api/course-offering/my-learning-courses"),
            _safe_fetch("/api/course-structure/my-evaluations/unseen"),
        )
        oids = [
            str(c["course_offering_id"])
            for c in (courses.get("courses") or [])
            if isinstance(c, dict) and c.get("course_offering_id")
        ] if isinstance(courses, dict) else []
        plans = await asyncio.gather(*[_safe_fetch(f"/api/session-plan/course-offerings/{oid}/student-plan") for oid in oids]) if oids else []
        return build_courses_digest(courses, dict(zip(oids, plans)), unseen)
    if sec == "results":
        res, ma, arrear, reval, block, unseen = await asyncio.gather(
            _safe_fetch("/api/lms/course-result/my"),
            _safe_fetch("/api/lms/course-result/my/marks-analysis"),
            _safe_fetch("/api/lms/arrear-exam/my-courses"),
            _safe_fetch("/api/lms/revaluation/my"),
            _safe_fetch("/api/lms/course-result/my-block-status"),
            _safe_fetch("/api/lms/course-result/my/unseen"),
        )
        return build_results_digest(res, ma, arrear, reval, block, unseen)
    if sec == "fees":
        fees, due, wal, blk = await asyncio.gather(
            _safe_fetch("/api/fees"),
            _safe_fetch("/api/fees/due-count"),
            _safe_fetch("/api/lms/my-wallets"),
            _safe_fetch("/api/fees/my-accounts-block"),
        )
        return build_fees_digest(fees, due, wal, blk)
    if sec == "notices":
        notices, wn = await asyncio.gather(
            _safe_fetch("/api/notices/feed"),
            _safe_fetch("/api/changelog/whats-new"),
        )
        return build_notices_digest(notices, wn)
    if sec == "notifications":
        notifs, unread, chat = await asyncio.gather(
            _safe_fetch("/api/notifications", params={"page": 1, "limit": 25}),
            _safe_fetch("/api/notifications/unread-count"),
            _safe_fetch("/api/chat/unread-count"),
        )
        return build_notifications_digest(notifs, unread, chat)
    if sec == "od":
        od, chk = await asyncio.gather(
            _safe_fetch("/api/student-od/requests"),
            _safe_fetch("/api/student-od/checkin/status"),
        )
        return build_od_digest(od, chk)
    if sec == "transport":
        mb, apps, col, locs = await asyncio.gather(
            _safe_fetch("/api/transport-applications/my-bus"),
            _safe_fetch("/api/transport-applications/my"),
            _safe_fetch("/api/transport-applications/pass-daily-color"),
            _safe_fetch("/api/transport/vehicle-locations"),
        )
        return build_transport_digest(mb, apps, col, locs, bus_query=bus)
    if sec == "credentials":
        certs, hostel, ct = await asyncio.gather(
            _safe_fetch("/api/certificates/mine"),
            _safe_fetch("/api/hostel-applications/my"),
            _safe_fetch("/api/lms/credit-transfer/mine"),
        )
        return build_credentials_digest(certs, hostel, ct)
    if sec == "curriculum":
        si, res, courses = await asyncio.gather(
            _safe_fetch("/api/lms/course-result/student-info"),
            _safe_fetch("/api/lms/course-result/my"),
            _safe_fetch("/api/course-offering/my-learning-courses"),
        )
        reg_raw = None
        if isinstance(si, dict):
            progs = (si.get("data") or {}).get("student", {}).get("programs") or []
            if progs and isinstance(progs[0], dict) and progs[0].get("programRegulationId"):
                reg_raw = await _safe_fetch(f"/api/lms/course-result/regulation/{progs[0]['programRegulationId']}")
        return build_curriculum_digest(si, reg_raw, res, courses)
    if sec in ("today", "all"):
        digests = await collect_all_digests(
            session_manager,
            tz_name=settings.student_timezone,
            include_deep_course_plans=(sec == "all"),
        )
        return digests if sec == "all" else digests["today"]

    raise HTTPException(status_code=404, detail=f"Unknown digest section '{section}'.")


@app.post("/vstudy/sync", dependencies=[Depends(require_api_key)])
async def trigger_neon_sync(force: bool = Query(default=False)) -> dict[str, Any]:
    """Force an immediate Neon Postgres sync cycle."""
    if not neon_sync_service.enabled:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not configured for Neon sync.")
    return await neon_sync_service.sync_once(force=force)


@app.get("/vstudy/od", dependencies=[Depends(require_api_key)])
async def get_od_requests() -> Any:
    return await _fetch_json("/api/student-od/requests")


@app.get(
    "/proxy/{api_path:path}",
    dependencies=[Depends(require_api_key)],
)
async def proxy_api(api_path: str, request: Request) -> Response:
    """Read-only GET proxy forwarding /api/* calls to admission.saveetha.com with live auth."""
    normalized = "/" + api_path.lstrip("/")
    if not normalized.startswith("/api/"):
        raise HTTPException(status_code=400, detail="Only /api/* paths may be proxied.")

    params = dict(request.query_params)
    try:
        upstream = await session_manager.request(
            "GET",
            normalized,
            params=params or None,
        )
    except SessionAuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Upstream request failed: {exc}") from exc

    resp_content_type = upstream.headers.get("content-type", "application/json")
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        media_type=resp_content_type.split(";")[0].strip(),
    )


@app.get("/vstudy/pages", dependencies=[Depends(require_api_key)])
async def get_vstudy_pages(compact: bool = Query(default=False)) -> Any:
    """List every accessible VStudy page and its scraped API endpoints."""
    pages_file = BASE_DIR / "vstudy_pages.json"
    if not pages_file.exists():
        raise HTTPException(status_code=404, detail="vstudy_pages.json not generated yet.")
    pages = json.loads(pages_file.read_text(encoding="utf-8"))
    if compact:
        return [
            {
                "label": p["label"],
                "category": p["category"],
                "url": p["url"],
                "endpoint_count": p["endpoint_count"],
            }
            for p in pages
        ]
    return pages


@app.get("/vstudy/swagger.json", dependencies=[Depends(require_api_key)])
async def get_vstudy_swagger() -> Any:
    """Serve the OpenAPI 3.0.3 Swagger specification for all accessible VStudy APIs."""
    swagger_file = BASE_DIR / "vstudy_swagger.json"
    if not swagger_file.exists():
        raise HTTPException(status_code=404, detail="vstudy_swagger.json not generated yet.")
    return json.loads(swagger_file.read_text(encoding="utf-8"))


@app.get("/vstudy/docs", include_in_schema=False)
async def get_vstudy_docs() -> Response:
    """Interactive Swagger UI for all accessible VStudy portal endpoints."""
    return get_swagger_ui_html(
        openapi_url="/vstudy/swagger.json",
        title="VStudy Accessible APIs — Swagger",
    )


@app.get("/agent/tools", dependencies=[Depends(require_api_key)])
async def agent_tools(request: Request) -> dict[str, Any]:
    """Return tool definitions and endpoint map for WhatsApp AI Agent integration."""
    base = str(request.base_url).rstrip("/")
    return {
        "base_url": base,
        "endpoints": {
            "health": f"{base}/health",
            "overview": f"{base}/vstudy/overview",
            "me": f"{base}/vstudy/me",
            "attendance": f"{base}/vstudy/attendance",
            "timetable": f"{base}/vstudy/timetable",
            "courses": f"{base}/vstudy/courses",
            "results": f"{base}/vstudy/results",
            "fees": f"{base}/vstudy/fees",
            "notices": f"{base}/vstudy/notices",
            "notifications": f"{base}/vstudy/notifications",
            "exams": f"{base}/vstudy/exams",
            "od_requests": f"{base}/vstudy/od",
            "pages": f"{base}/vstudy/pages",
            "vstudy_swagger": f"{base}/vstudy/swagger.json",
            "vstudy_docs": f"{base}/vstudy/docs",
            "digest_today": f"{base}/vstudy/digest/today",
            "digest_section": f"{base}/vstudy/digest/{{section}}",
            "digest_course": f"{base}/vstudy/digest/course/{{course_query}}",
            "neon_sync": f"{base}/vstudy/sync",
            "proxy_example": f"{base}/proxy/api/course-attendance/my-attendance-summary",
        },
        "openai_tools": [
            {
                "type": "function",
                "function": {
                    "name": "get_vstudy_data",
                    "description": "Fetch live student portal data from VStudy (Saveetha).",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "section": {
                                "type": "string",
                                "enum": [
                                    "overview",
                                    "me",
                                    "attendance",
                                    "timetable",
                                    "courses",
                                    "results",
                                    "fees",
                                    "notices",
                                    "notifications",
                                    "exams",
                                    "od",
                                ],
                                "description": "Portal section to query.",
                            }
                        },
                        "required": ["section"],
                    },
                },
            }
        ],
    }
