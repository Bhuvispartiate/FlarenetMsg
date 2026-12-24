"""Neon Postgres snapshot sync and delta event detector for WingMan."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from datetime import datetime, timezone
from typing import Any

import httpx
import psycopg

from vstudy_gateway.config import settings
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
from vstudy_gateway.session_manager import SessionAuthError, SessionManager

logger = logging.getLogger("vstudy_gateway.neon_sync")


def _json_hash(obj: Any) -> tuple[str, str]:
    raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return raw, digest


async def _safe_get(mgr: SessionManager, path: str, params: dict[str, Any] | None = None) -> Any:
    try:
        resp = await mgr.request("GET", path, params=params)
        if resp.status_code >= 400:
            return {"error": resp.text[:300], "status_code": resp.status_code}
        return resp.json()
    except SessionAuthError:
        raise
    except Exception as exc:
        return {"error": str(exc), "status_code": 502}


async def collect_all_digests(
    mgr: SessionManager,
    *,
    tz_name: str = "Asia/Kolkata",
    include_deep_course_plans: bool = True,
) -> dict[str, Any]:
    """Fetch VStudy endpoints once and build all compact AI digests."""
    await mgr.ensure_access_token()

    (
        me,
        student_info,
        github,
        leetcode,
        att_summary,
        timetable_raw,
        courses_raw,
        results_raw,
        marks_analysis_raw,
        arrear_raw,
        reval_raw,
        block_status_raw,
        unseen_results_raw,
        unseen_evals_raw,
        fees_raw,
        due_count_raw,
        wallets_raw,
        accounts_block_raw,
        notices_raw,
        whats_new_raw,
        notifs_raw,
        unread_raw,
        chat_unread_raw,
        od_raw,
        od_checkin_raw,
        my_bus_raw,
        my_bus_apps_raw,
        pass_color_raw,
        vehicle_locs_raw,
        certs_raw,
        hostel_raw,
        credit_transfer_raw,
    ) = await asyncio.gather(
        _safe_get(mgr, "/api/auth/me"),
        _safe_get(mgr, "/api/lms/course-result/student-info"),
        _safe_get(mgr, "/api/lms/github"),
        _safe_get(mgr, "/api/lms/leetcode"),
        _safe_get(mgr, "/api/course-attendance/my-attendance-summary"),
        _safe_get(mgr, "/api/timetable/me"),
        _safe_get(mgr, "/api/course-offering/my-learning-courses"),
        _safe_get(mgr, "/api/lms/course-result/my"),
        _safe_get(mgr, "/api/lms/course-result/my/marks-analysis"),
        _safe_get(mgr, "/api/lms/arrear-exam/my-courses"),
        _safe_get(mgr, "/api/lms/revaluation/my"),
        _safe_get(mgr, "/api/lms/course-result/my-block-status"),
        _safe_get(mgr, "/api/lms/course-result/my/unseen"),
        _safe_get(mgr, "/api/course-structure/my-evaluations/unseen"),
        _safe_get(mgr, "/api/fees"),
        _safe_get(mgr, "/api/fees/due-count"),
        _safe_get(mgr, "/api/lms/my-wallets"),
        _safe_get(mgr, "/api/fees/my-accounts-block"),
        _safe_get(mgr, "/api/notices/feed"),
        _safe_get(mgr, "/api/changelog/whats-new"),
        _safe_get(mgr, "/api/notifications", params={"page": 1, "limit": 25}),
        _safe_get(mgr, "/api/notifications/unread-count"),
        _safe_get(mgr, "/api/chat/unread-count"),
        _safe_get(mgr, "/api/student-od/requests"),
        _safe_get(mgr, "/api/student-od/checkin/status"),
        _safe_get(mgr, "/api/transport-applications/my-bus"),
        _safe_get(mgr, "/api/transport-applications/my"),
        _safe_get(mgr, "/api/transport-applications/pass-daily-color"),
        _safe_get(mgr, "/api/transport/vehicle-locations"),
        _safe_get(mgr, "/api/certificates/mine"),
        _safe_get(mgr, "/api/hostel-applications/my"),
        _safe_get(mgr, "/api/lms/credit-transfer/mine"),
    )

    offering_ids: list[str] = []
    if isinstance(courses_raw, dict):
        for c in courses_raw.get("courses") or []:
            if isinstance(c, dict) and c.get("course_offering_id"):
                offering_ids.append(str(c["course_offering_id"]))

    per_course_att_map: dict[str, Any] = {}
    session_plans_map: dict[str, Any] = {}
    if offering_ids:
        att_tasks = [_safe_get(mgr, f"/api/course-attendance/course-offerings/{oid}/my-attendance") for oid in offering_ids]
        att_results = await asyncio.gather(*att_tasks)
        per_course_att_map = dict(zip(offering_ids, att_results))

        if include_deep_course_plans:
            plan_tasks = [_safe_get(mgr, f"/api/session-plan/course-offerings/{oid}/student-plan") for oid in offering_ids]
            plan_results = await asyncio.gather(*plan_tasks)
            session_plans_map = dict(zip(offering_ids, plan_results))

    regulation_raw: Any = None
    if isinstance(student_info, dict):
        progs = (student_info.get("data") or {}).get("student", {}).get("programs") or []
        if progs and isinstance(progs[0], dict) and progs[0].get("programRegulationId"):
            reg_id = progs[0]["programRegulationId"]
            regulation_raw = await _safe_get(mgr, f"/api/lms/course-result/regulation/{reg_id}")

    profile = build_profile_digest(me, student_info, github, leetcode)
    timetable = build_timetable_digest(timetable_raw, tz_name=tz_name)
    attendance = build_attendance_digest(att_summary, courses_raw, per_course_att_map)
    courses = build_courses_digest(courses_raw, session_plans_map, unseen_evals_raw)
    results = build_results_digest(
        results_raw,
        marks_analysis_raw,
        arrear_raw,
        reval_raw,
        block_status_raw,
        unseen_results_raw,
    )
    curriculum = build_curriculum_digest(student_info, regulation_raw, results_raw, courses_raw)
    fees = build_fees_digest(fees_raw, due_count_raw, wallets_raw, accounts_block_raw)
    notices = build_notices_digest(notices_raw, whats_new_raw)
    notifications = build_notifications_digest(notifs_raw, unread_raw, chat_unread_raw)
    od = build_od_digest(od_raw, od_checkin_raw)
    transport = build_transport_digest(my_bus_raw, my_bus_apps_raw, pass_color_raw, vehicle_locs_raw)
    credentials = build_credentials_digest(certs_raw, hostel_raw, credit_transfer_raw)
    today = build_today_digest(
        profile=profile,
        timetable=timetable,
        attendance=attendance,
        fees=fees,
        notices=notices,
        notifications=notifications,
        od=od,
        transport=transport,
    )

    st = mgr.status()
    health = {
        "authenticated": st["authenticated"],
        "needs_relogin": st["needs_relogin"],
        "last_error": st["last_error"],
        "user": st["user"],
        "synced_at": datetime.now(timezone.utc).isoformat(),
    }

    return {
        "today": today,
        "profile": profile,
        "timetable": timetable,
        "attendance": attendance,
        "courses": courses,
        "curriculum": curriculum,
        "results": results,
        "fees": fees,
        "notices": notices,
        "notifications": notifications,
        "od": od,
        "transport": transport,
        "credentials": credentials,
        "health": health,
    }


def detect_delta_events(
    digests: dict[str, Any],
    prev_state: dict[str, str],
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Compare current digests against persisted sync state and return new events + updated state."""
    is_seeded = prev_state.get("baseline_seeded") == "1"
    events: list[dict[str, Any]] = []
    next_state = dict(prev_state)

    # 1. Notifications (attendance marked, academic alerts, etc.)
    seen_notifs = set(json.loads(prev_state.get("seen_notif_ids", "[]")))
    notif_items = (digests.get("notifications") or {}).get("items") or []
    current_notif_ids = [str(it.get("id")) for it in notif_items if it.get("id")]
    if is_seeded:
        for it in notif_items:
            nid = str(it.get("id") or "")
            if not nid or nid in seen_notifs:
                continue
            ntype = str(it.get("type") or "").upper()
            title = str(it.get("title") or "Portal Notification")
            body = str(it.get("body") or "")
            is_att = "ATTENDANCE" in ntype or "marked absent" in title.lower() or "marked present" in title.lower()
            prio = "HIGH" if "ABSENT" in ntype or "absent" in title.lower() else "NORMAL"
            if is_att or str(it.get("priority") or "").upper() == "HIGH" or not it.get("is_read"):
                events.append({
                    "event_type": "ATTENDANCE_MARKED" if is_att else "PORTAL_NOTIFICATION",
                    "dedupe_key": f"notif:{nid}",
                    "title": title,
                    "body": body,
                    "priority": prio,
                    "payload": it,
                })
    seen_notifs.update(current_notif_ids)
    next_state["seen_notif_ids"] = json.dumps(list(seen_notifs)[-150:])

    # 2. Low-attendance thresholds (< 75% CRITICAL, < 80% WARNING)
    prev_att_risks: dict[str, str] = json.loads(prev_state.get("att_risks", "{}"))
    curr_att_risks: dict[str, str] = {}
    for cyc in (digests.get("attendance") or {}).get("cycles") or []:
        for c in cyc.get("courses") or []:
            code = str(c.get("course_code") or c.get("offering_code") or "")
            risk = str(c.get("risk") or "")
            pct = c.get("attendance_percentage")
            if not code or not risk:
                continue
            curr_att_risks[code] = risk
            if is_seeded and risk in ("CRITICAL", "WARNING") and prev_att_risks.get(code) != risk:
                need = c.get("need_for_80")
                msg_body = (
                    f"{c.get('course_name') or code} is at {pct}% (min 80%). Need {need} consecutive class(es) to reach 80%."
                    if risk == "CRITICAL"
                    else f"{c.get('course_name') or code} is at {pct}% (borderline near 80% minimum)."
                )
                events.append({
                    "event_type": "ATTENDANCE_LOW",
                    "dedupe_key": f"att-low:{code}:{risk}:{c.get('total_sessions')}",
                    "title": f"Low Attendance ({risk}): {code} ({pct}%)",
                    "body": msg_body,
                    "priority": "HIGH" if risk == "CRITICAL" else "NORMAL",
                    "payload": c,
                })
    next_state["att_risks"] = json.dumps(curr_att_risks)

    # 3. Institution Notices
    seen_notices = set(json.loads(prev_state.get("seen_notice_ids", "[]")))
    notice_items = (digests.get("notices") or {}).get("notices") or []
    current_notice_ids = [str(n.get("id")) for n in notice_items if n.get("id")]
    if is_seeded:
        for n in notice_items:
            nid = str(n.get("id") or "")
            if not nid or nid in seen_notices:
                continue
            events.append({
                "event_type": "NEW_NOTICE",
                "dedupe_key": f"notice:{nid}",
                "title": str(n.get("title") or "New College Notice"),
                "body": str(n.get("body") or ""),
                "priority": "NORMAL",
                "payload": n,
            })
    seen_notices.update(current_notice_ids)
    next_state["seen_notice_ids"] = json.dumps(list(seen_notices)[-100:])

    # 4. OD Request Status Changes
    prev_od: dict[str, str] = json.loads(prev_state.get("od_statuses", "{}"))
    curr_od: dict[str, str] = {}
    for req in (digests.get("od") or {}).get("requests") or []:
        oid = str(req.get("id") or "")
        st = str(req.get("status") or "")
        if not oid:
            continue
        curr_od[oid] = st
        if is_seeded and oid in prev_od and prev_od[oid] != st:
            events.append({
                "event_type": "OD_STATUS_CHANGED",
                "dedupe_key": f"od:{oid}:{st}",
                "title": f"OD Request {st} ({req.get('from_date')} to {req.get('to_date')})",
                "body": str(req.get("reason") or ""),
                "priority": "HIGH",
                "payload": req,
            })
    next_state["od_statuses"] = json.dumps(curr_od)

    # 5. Unseen Evaluations / Results
    unseen_evals = (digests.get("courses") or {}).get("unseen_evaluations") or []
    unseen_results = (digests.get("results") or {}).get("unseen_results") or []
    _, eval_hash = _json_hash({"evals": unseen_evals, "results": unseen_results})
    if is_seeded and (unseen_evals or unseen_results) and prev_state.get("unseen_eval_hash") != eval_hash:
        events.append({
            "event_type": "NEW_EVALUATION",
            "dedupe_key": f"unseen-eval:{eval_hash[:24]}",
            "title": "New Evaluation Marks / Result Published",
            "body": f"{len(unseen_evals)} unseen evaluation(s), {len(unseen_results)} unseen result(s).",
            "priority": "HIGH",
            "payload": {"evaluations": unseen_evals[:5], "results": unseen_results[:5]},
        })
    next_state["unseen_eval_hash"] = eval_hash

    # 6. Pending Fees
    seen_fees = set(json.loads(prev_state.get("seen_fee_ids", "[]")))
    pending_fees = (digests.get("fees") or {}).get("pending_fees") or []
    curr_fee_ids = [f"{f.get('id')}:{f.get('status')}:{f.get('due_amount')}" for f in pending_fees if f.get("id")]
    if is_seeded:
        for f in pending_fees:
            fkey = f"{f.get('id')}:{f.get('status')}:{f.get('due_amount')}"
            if f.get("id") and fkey not in seen_fees:
                events.append({
                    "event_type": "FEE_DUE",
                    "dedupe_key": f"fee:{fkey}",
                    "title": f"Fee Due: {f.get('fee_name')} (₹{f.get('due_amount')})",
                    "body": f"Cycle: {f.get('cycle')} | Due: {f.get('due_date') or 'check portal'}",
                    "priority": "NORMAL",
                    "payload": f,
                })
    seen_fees.update(curr_fee_ids)
    next_state["seen_fee_ids"] = json.dumps(list(seen_fees)[-100:])

    next_state["baseline_seeded"] = "1"
    return events, next_state


class NeonSyncService:
    """Syncs compact VStudy digests & delta events to Neon via HTTPS WingMan bridge or direct Postgres."""

    def __init__(self, session_manager: SessionManager) -> None:
        self.mgr = session_manager
        self.db_url = settings.database_url.strip()
        self.wingman_sync_url = self._resolve_sync_url()
        self.enabled = settings.neon_sync_enabled and bool(self.db_url or self.wingman_sync_url)
        self._last_hashes: dict[str, str] = {}
        self._remote_state: dict[str, str] = {}
        self._remote_initialized = False
        self._schema_ready = False
        self._auth_alerted_error: str | None = None

    @staticmethod
    def _resolve_sync_url() -> str:
        explicit = settings.wingman_sync_url.strip()
        if explicit:
            return explicit.rstrip("/")
        wh = settings.wingman_webhook_url.strip().rstrip("/")
        if wh.endswith("/notify"):
            return wh[:-len("/notify")] + "/sync"
        return ""

    @staticmethod
    def _wingman_headers() -> dict[str, str]:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if settings.wingman_api_key.strip():
            headers["apikey"] = settings.wingman_api_key.strip()
        return headers

    def _prepare_diff_payload(
        self,
        digests: dict[str, Any],
        prev_state: dict[str, str],
        force: bool,
    ) -> tuple[dict[str, str], dict[str, str], list[dict[str, Any]], dict[str, str]]:
        events, next_state = detect_delta_events(digests, prev_state)
        sections_to_send: dict[str, str] = {}
        hashes_to_send: dict[str, str] = {}

        for section, data in digests.items():
            raw_json, content_hash = _json_hash(data)
            if section == "health":
                stable_health = {k: v for k, v in data.items() if k != "synced_at"}
                _, compare_hash = _json_hash(stable_health)
            else:
                compare_hash = content_hash

            if not force and self._last_hashes.get(section) == compare_hash:
                continue

            sections_to_send[section] = raw_json
            hashes_to_send[section] = compare_hash

        state_diff = {
            k: v for k, v in next_state.items()
            if prev_state.get(k) != v
        }
        return sections_to_send, hashes_to_send, events, state_diff

    async def _sync_via_https(
        self,
        digests: dict[str, Any],
        force: bool = False,
    ) -> tuple[list[str], int]:
        sync_url = self.wingman_sync_url
        state_url = sync_url + "-state"
        headers = self._wingman_headers()

        async with httpx.AsyncClient(timeout=35.0) as client:
            if not self._remote_initialized:
                st_resp = await client.get(state_url, headers=headers)
                st_resp.raise_for_status()
                st_data = st_resp.json()
                self._last_hashes = dict(st_data.get("hashes") or {})
                self._remote_state = dict(st_data.get("state") or {})
                self._remote_initialized = True

            sections_to_send, hashes_to_send, events, state_diff = self._prepare_diff_payload(
                digests, self._remote_state, force
            )
            if not sections_to_send and not events and not state_diff:
                return [], 0

            api_events = [
                {
                    "event_type": ev["event_type"],
                    "dedupe_key": ev["dedupe_key"],
                    "title": ev["title"],
                    "body": ev["body"],
                    "priority": ev["priority"],
                    "payload": json.dumps(ev["payload"], ensure_ascii=False),
                }
                for ev in events
            ]
            resp = await client.post(
                sync_url,
                headers=headers,
                json={
                    "sections": sections_to_send,
                    "hashes": hashes_to_send,
                    "events": api_events,
                    "state": state_diff,
                },
            )
            resp.raise_for_status()
            res_json = resp.json()

        self._last_hashes.update(hashes_to_send)
        self._remote_state.update(state_diff)
        return list(sections_to_send.keys()), int(res_json.get("events_inserted", 0))

    def _sync_to_db_blocking(
        self,
        digests: dict[str, Any],
        force: bool = False,
    ) -> tuple[list[str], int]:
        changed_sections: list[str] = []
        new_events_count = 0

        with psycopg.connect(self.db_url, autocommit=True, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                if not self._schema_ready:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS vstudy_cache (
                            section VARCHAR(64) PRIMARY KEY,
                            payload TEXT NOT NULL,
                            content_hash VARCHAR(64) NOT NULL,
                            synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                        );
                        CREATE TABLE IF NOT EXISTS vstudy_events (
                            id SERIAL PRIMARY KEY,
                            event_type VARCHAR(48) NOT NULL,
                            dedupe_key VARCHAR(160) UNIQUE NOT NULL,
                            title TEXT NOT NULL,
                            body TEXT NOT NULL,
                            priority VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
                            payload TEXT NOT NULL DEFAULT '{}',
                            notified_at TIMESTAMP,
                            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        );
                        CREATE INDEX IF NOT EXISTS idx_vstudy_events_unnotified
                            ON vstudy_events (notified_at, id);
                        CREATE TABLE IF NOT EXISTS vstudy_sync_state (
                            key VARCHAR(128) PRIMARY KEY,
                            value TEXT NOT NULL,
                            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        );
                        """
                    )
                    cur.execute("SELECT section, content_hash FROM vstudy_cache")
                    for sec, h in cur.fetchall():
                        self._last_hashes[sec] = h
                    self._schema_ready = True

                # Load state for delta detection
                cur.execute("SELECT key, value FROM vstudy_sync_state")
                prev_state = {k: v for k, v in cur.fetchall()}

                sections_to_send, hashes_to_send, events, state_diff = self._prepare_diff_payload(
                    digests, prev_state, force
                )

                now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
                for section, raw_json in sections_to_send.items():
                    compare_hash = hashes_to_send[section]
                    cur.execute(
                        """
                        INSERT INTO vstudy_cache (section, payload, content_hash, synced_at)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (section) DO UPDATE
                        SET payload = EXCLUDED.payload,
                            content_hash = EXCLUDED.content_hash,
                            synced_at = EXCLUDED.synced_at
                        """,
                        (section, raw_json, compare_hash, now_utc),
                    )
                    self._last_hashes[section] = compare_hash
                    changed_sections.append(section)

                for ev in events:
                    cur.execute(
                        """
                        INSERT INTO vstudy_events (event_type, dedupe_key, title, body, priority, payload)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (dedupe_key) DO NOTHING
                        """,
                        (
                            ev["event_type"],
                            ev["dedupe_key"],
                            ev["title"],
                            ev["body"],
                            ev["priority"],
                            json.dumps(ev["payload"], ensure_ascii=False),
                        ),
                    )
                    if cur.rowcount and cur.rowcount > 0:
                        new_events_count += 1

                for k, v in state_diff.items():
                    cur.execute(
                        """
                        INSERT INTO vstudy_sync_state (key, value, updated_at)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (key) DO UPDATE
                        SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
                        """,
                        (k, v, now_utc),
                    )

        return changed_sections, new_events_count

    def _record_auth_expired_blocking(self, err_msg: str) -> bool:
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        bucket = now_utc.strftime("%Y-%m-%d-%H")
        dedupe = f"auth-expired:{bucket}:{hashlib.sha1(err_msg.encode()).hexdigest()[:8]}"
        inserted = False
        with psycopg.connect(self.db_url, autocommit=True, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                health_payload = json.dumps({
                    "authenticated": False,
                    "needs_relogin": True,
                    "last_error": err_msg,
                    "synced_at": datetime.now(timezone.utc).isoformat(),
                })
                cur.execute(
                    """
                    INSERT INTO vstudy_cache (section, payload, content_hash, synced_at)
                    VALUES ('health', %s, %s, %s)
                    ON CONFLICT (section) DO UPDATE
                    SET payload = EXCLUDED.payload, content_hash = EXCLUDED.content_hash, synced_at = EXCLUDED.synced_at
                    """,
                    (health_payload, hashlib.sha256(health_payload.encode()).hexdigest(), now_utc),
                )
                cur.execute(
                    """
                    INSERT INTO vstudy_events (event_type, dedupe_key, title, body, priority, payload)
                    VALUES ('AUTH_EXPIRED', %s, %s, %s, 'HIGH', '{}')
                    ON CONFLICT (dedupe_key) DO NOTHING
                    """,
                    (
                        dedupe,
                        "VStudy Gateway Session Expired",
                        f"{err_msg} Run `python login.py` on your PC to restore VStudy sync.",
                    ),
                )
                inserted = bool(cur.rowcount and cur.rowcount > 0)
        return inserted

    async def _record_auth_expired_https(self, err_msg: str) -> bool:
        now_utc = datetime.now(timezone.utc)
        bucket = now_utc.strftime("%Y-%m-%d-%H")
        dedupe = f"auth-expired:{bucket}:{hashlib.sha1(err_msg.encode()).hexdigest()[:8]}"
        health_payload = json.dumps({
            "authenticated": False,
            "needs_relogin": True,
            "last_error": err_msg,
            "synced_at": now_utc.isoformat(),
        })
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                self.wingman_sync_url,
                headers=self._wingman_headers(),
                json={
                    "sections": {"health": health_payload},
                    "hashes": {"health": hashlib.sha256(health_payload.encode()).hexdigest()},
                    "events": [{
                        "event_type": "AUTH_EXPIRED",
                        "dedupe_key": dedupe,
                        "title": "VStudy Gateway Session Expired",
                        "body": f"{err_msg} Run `python login.py` on your PC to restore VStudy sync.",
                        "priority": "HIGH",
                        "payload": "{}",
                    }],
                    "state": {},
                },
            )
            resp.raise_for_status()
            return int(resp.json().get("events_inserted", 0)) > 0

    async def _push_wingman_webhook(self, reason: str) -> None:
        url = settings.wingman_webhook_url.strip()
        if not url:
            return
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                await client.post(url, json={"source": "vstudy", "reason": reason}, headers=self._wingman_headers())
        except Exception as exc:
            logger.debug("WingMan webhook notify skipped/failed: %s", exc)

    async def sync_once(self, force: bool = False) -> dict[str, Any]:
        if not self.enabled:
            return {"enabled": False, "synced": False}

        try:
            digests = await collect_all_digests(
                self.mgr,
                tz_name=settings.student_timezone,
                include_deep_course_plans=True,
            )
            self._auth_alerted_error = None
            changed: list[str] = []
            new_events = 0
            transport = "none"

            if self.wingman_sync_url:
                try:
                    changed, new_events = await self._sync_via_https(digests, force=force)
                    transport = "https"
                except Exception as https_exc:
                    logger.warning("HTTPS WingMan sync failed (%s); falling back to direct Postgres if configured", https_exc)
                    if not self.db_url:
                        raise

            if transport == "none" and self.db_url:
                changed, new_events = await asyncio.to_thread(self._sync_to_db_blocking, digests, force)
                transport = "postgres"
                if new_events > 0:
                    await self._push_wingman_webhook(f"{new_events} new VStudy event(s)")

            if changed or new_events:
                logger.info("VStudy sync (%s) updated %d section(s) %s, %d new event(s)", transport, len(changed), changed, new_events)
            return {
                "enabled": True,
                "synced": True,
                "transport": transport,
                "changed_sections": changed,
                "new_events": new_events,
            }
        except SessionAuthError as exc:
            err_msg = str(exc)
            if self._auth_alerted_error != err_msg:
                self._auth_alerted_error = err_msg
                try:
                    if self.wingman_sync_url:
                        await self._record_auth_expired_https(err_msg)
                    elif self.db_url:
                        inserted = await asyncio.to_thread(self._record_auth_expired_blocking, err_msg)
                        if inserted:
                            await self._push_wingman_webhook("auth_expired")
                except Exception as db_exc:
                    logger.warning("Failed to record AUTH_EXPIRED event: %s", db_exc)
            return {"enabled": True, "synced": False, "error": err_msg, "needs_relogin": True}

    async def run_loop(self) -> None:
        if not self.enabled:
            logger.info("Neon sync disabled (DATABASE_URL not set).")
            return
        interval = max(30, settings.neon_sync_interval_seconds)
        logger.info("Neon sync loop started (interval=%ss)", interval)
        # Allow co-located WingMan server time to bind before initial sync
        await asyncio.sleep(8)
        while True:
            try:
                await self.sync_once(force=False)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Neon sync cycle error: %s", exc)
            await asyncio.sleep(interval)
