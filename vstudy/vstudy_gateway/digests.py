"""Compact, AI-optimized digest builders for VStudy portal endpoints."""

from __future__ import annotations

import math
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

DAY_NAMES = {
    1: "Monday",
    2: "Tuesday",
    3: "Wednesday",
    4: "Thursday",
    5: "Friday",
    6: "Saturday",
    7: "Sunday",
}


def _safe_dict(val: Any) -> dict[str, Any]:
    return val if isinstance(val, dict) else {}


def _safe_list(val: Any) -> list[Any]:
    return val if isinstance(val, list) else []


def _parse_date(raw: Any) -> date | None:
    if not raw or not isinstance(raw, str):
        return None
    s = raw.strip()[:10]
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def _clip(text: Any, limit: int = 320) -> str:
    if text is None:
        return ""
    s = " ".join(str(text).split())
    if len(s) <= limit:
        return s
    return s[: limit - 1].rstrip() + "…"


def _is_valid_response(data: Any) -> bool:
    if data is None:
        return False
    if isinstance(data, dict) and "error" in data and "status_code" in data and len(data) <= 2:
        return False
    return True


def _compute_bunk_math(present: int, total: int) -> dict[str, Any]:
    if total <= 0:
        return {
            "min_attendance_percentage": 80,
            "can_miss_80": 0,
            "need_for_80": 0,
            "can_miss_85": 0,
            "risk": "NO_CLASSES",
        }
    pct = (present / total) * 100.0
    can_miss_80 = max(0, math.floor(present / 0.80) - total)
    need_for_80 = 0 if pct >= 80.0 else max(0, math.ceil((0.80 * total - present) / 0.20))
    can_miss_85 = max(0, math.floor(present / 0.85) - total)

    if pct < 80.0:
        risk = "CRITICAL"
    elif pct < 85.0:
        risk = "WARNING"
    else:
        risk = "SAFE"

    return {
        "min_attendance_percentage": 80,
        "can_miss_80": can_miss_80,
        "need_for_80": need_for_80,
        "can_miss_85": can_miss_85,
        "risk": risk,
    }


def build_profile_digest(
    me: Any,
    student_info: Any = None,
    github: Any = None,
    leetcode: Any = None,
) -> dict[str, Any]:
    me_d = _safe_dict(me)
    u = _safe_dict(me_d.get("user"))
    st = _safe_dict(u.get("student"))
    si_d = _safe_dict(_safe_dict(student_info).get("data") or student_info)
    si_stu = _safe_dict(si_d.get("student")) if "student" in si_d else si_d

    gh_data = _safe_dict(_safe_dict(github).get("data"))
    lc_data = _safe_dict(_safe_dict(leetcode).get("data"))

    return {
        "name": u.get("name") or si_stu.get("name") or "",
        "roll_number": st.get("rollNumber") or si_stu.get("rollNumber") or "",
        "email": u.get("email") or "",
        "phone": u.get("phoneNumber") or "",
        "role": u.get("role") or "Student",
        "batch": st.get("batch") or si_stu.get("batch") or "",
        "year": st.get("year"),
        "semester": st.get("semester"),
        "program_name": si_stu.get("programName") or "",
        "program_code": si_stu.get("programCode") or "",
        "institution": si_stu.get("institutionName") or "",
        "blood_group": u.get("bloodGroup") or "",
        "dob": u.get("dob") or "",
        "github_linked": bool(gh_data.get("linked")),
        "leetcode_linked": bool(lc_data.get("linked")),
    }


def _resolve_day_classes(slots: list[dict[str, Any]], holidays: list[dict[str, Any]], target_date: date) -> dict[str, Any]:
    holiday_titles: list[str] = []
    for h in holidays:
        hs = _parse_date(h.get("startDate"))
        he = _parse_date(h.get("endDate")) or hs
        if hs and he and hs <= target_date <= he:
            holiday_titles.append(str(h.get("title") or "Holiday"))

    if holiday_titles:
        return {
            "date": target_date.isoformat(),
            "day": target_date.strftime("%A"),
            "is_holiday": True,
            "holidays": holiday_titles,
            "classes": [],
        }

    iso_day = target_date.isoweekday()  # 1=Mon .. 7=Sun
    classes: list[dict[str, Any]] = []

    for slot in slots:
        s_start = _parse_date(slot.get("slotStart"))
        s_end = _parse_date(slot.get("slotEnd"))
        if s_start and target_date < s_start:
            continue
        if s_end and target_date > s_end:
            continue

        c_start = _parse_date(slot.get("cycleStart")) or s_start
        week_num = None
        if c_start:
            # Week 1 starts on the Monday of cycleStart's week
            cycle_monday = c_start - timedelta(days=c_start.isoweekday() - 1)
            delta_days = (target_date - cycle_monday).days
            if delta_days >= 0:
                week_num = (delta_days // 7) + 1

        overrides = _safe_list(slot.get("overrides"))
        day_overrides = [
            o for o in overrides
            if isinstance(o, dict) and o.get("day") == iso_day and (week_num is None or o.get("week") == week_num)
        ]

        windows: list[tuple[str, str]] = []
        if day_overrides:
            # If any non-off override exists for this week/day, use those explicit times; if all are isOff, skip slot.
            for o in day_overrides:
                if not o.get("isOff") and o.get("startTime") and o.get("endTime"):
                    windows.append((str(o["startTime"]), str(o["endTime"])))
        else:
            for sch in _safe_list(slot.get("schedule")):
                if isinstance(sch, dict) and sch.get("day") == iso_day and sch.get("startTime") and sch.get("endTime"):
                    windows.append((str(sch["startTime"]), str(sch["endTime"])))

        if not windows:
            continue

        slot_courses = _safe_list(slot.get("courses"))
        course_summaries = []
        for c in slot_courses:
            if not isinstance(c, dict):
                continue
            course_holidays = _safe_list(c.get("holidays"))
            if target_date.isoformat() in course_holidays:
                continue
            course_summaries.append({
                "course_code": c.get("courseCode") or "",
                "offering_code": c.get("offeringCode") or "",
                "course_name": c.get("courseName") or "",
                "faculty": _safe_list(c.get("faculty")),
            })
        if slot_courses and not course_summaries:
            continue

        for start_t, end_t in windows:
            classes.append({
                "slot": slot.get("name") or slot.get("code") or "",
                "cycle": slot.get("cycleName") or "",
                "start_time": start_t,
                "end_time": end_t,
                "courses": course_summaries,
            })

    classes.sort(key=lambda x: (x["start_time"], x["slot"]))
    return {
        "date": target_date.isoformat(),
        "day": target_date.strftime("%A"),
        "is_holiday": False,
        "holidays": [],
        "classes": classes,
    }


def build_timetable_digest(timetable_raw: Any, tz_name: str = "Asia/Kolkata", now: datetime | None = None) -> dict[str, Any]:
    tt = _safe_dict(timetable_raw)
    if not _is_valid_response(tt):
        return {"error": "timetable unavailable"}

    tz = ZoneInfo(tz_name)
    now_local = now.astimezone(tz) if now else datetime.now(tz)
    today = now_local.date()
    tomorrow = today + timedelta(days=1)

    cycles = [
        {
            "id": c.get("id"),
            "name": c.get("name"),
            "start_date": c.get("startDate"),
            "end_date": c.get("endDate"),
            "active": (_parse_date(c.get("startDate")) or today) <= today <= (_parse_date(c.get("endDate")) or today),
        }
        for c in _safe_list(tt.get("cycles"))
        if isinstance(c, dict)
    ]

    slots = [s for s in _safe_list(tt.get("slots")) if isinstance(s, dict)]
    holidays = [h for h in _safe_list(tt.get("holidays")) if isinstance(h, dict)]

    today_info = _resolve_day_classes(slots, holidays, today)
    tomorrow_info = _resolve_day_classes(slots, holidays, tomorrow)

    # Weekly template grouped by day for active/current slots
    weekly: dict[str, list[dict[str, Any]]] = {d: [] for d in DAY_NAMES.values()}
    for slot in slots:
        s_end = _parse_date(slot.get("slotEnd"))
        if s_end and s_end < today - timedelta(days=7):
            continue
        courses = [
            {
                "course_code": c.get("courseCode") or "",
                "course_name": c.get("courseName") or "",
                "faculty": _safe_list(c.get("faculty")),
            }
            for c in _safe_list(slot.get("courses"))
            if isinstance(c, dict)
        ]
        for sch in _safe_list(slot.get("schedule")):
            if not isinstance(sch, dict):
                continue
            day_label = DAY_NAMES.get(sch.get("day"))
            if not day_label:
                continue
            weekly[day_label].append({
                "slot": slot.get("name") or slot.get("code") or "",
                "cycle": slot.get("cycleName") or "",
                "start_time": sch.get("startTime") or "",
                "end_time": sch.get("endTime") or "",
                "courses": courses,
            })
    for day_label in weekly:
        weekly[day_label].sort(key=lambda x: (x["start_time"], x["slot"]))
    weekly_compact = {k: v for k, v in weekly.items() if v}

    upcoming_holidays = []
    for h in holidays:
        hs = _parse_date(h.get("startDate"))
        if hs and today <= hs <= today + timedelta(days=45):
            upcoming_holidays.append({
                "title": h.get("title") or "Holiday",
                "start_date": h.get("startDate"),
                "end_date": h.get("endDate"),
            })
    upcoming_holidays.sort(key=lambda x: str(x.get("start_date") or ""))

    upcoming_exams = []
    past_recent_exams = []
    for ex in _safe_list(tt.get("exams")):
        if not isinstance(ex, dict):
            continue
        ed = _parse_date(ex.get("date"))
        item = {
            "title": ex.get("title") or "",
            "evaluation_type": ex.get("evaluationType") or "",
            "date": ex.get("date") or "",
            "start_time": ex.get("startTime") or "",
            "end_time": ex.get("endTime") or "",
            "course_code": ex.get("courseCode") or "",
            "course_name": ex.get("courseName") or "",
            "slot": ex.get("slotName") or ex.get("slotCode") or "",
            "cycle": ex.get("cycleName") or "",
        }
        if ed and ed >= today:
            upcoming_exams.append(item)
        elif ed and ed >= today - timedelta(days=14):
            past_recent_exams.append(item)
    upcoming_exams.sort(key=lambda x: (str(x.get("date") or ""), str(x.get("start_time") or "")))

    return {
        "cycles": cycles,
        "today": today_info,
        "tomorrow": tomorrow_info,
        "weekly_schedule": weekly_compact,
        "upcoming_holidays": upcoming_holidays[:10],
        "upcoming_exams": upcoming_exams[:15],
        "recent_exams": past_recent_exams[:5],
    }


def build_attendance_digest(
    att_summary: Any,
    courses_raw: Any = None,
    per_course_att_map: dict[str, Any] | None = None,
) -> dict[str, Any]:
    summary_d = _safe_dict(att_summary)
    if not _is_valid_response(summary_d):
        return {"error": "attendance unavailable"}

    course_meta: dict[str, dict[str, Any]] = {}
    for c in _safe_list(_safe_dict(courses_raw).get("courses")):
        if isinstance(c, dict) and c.get("course_offering_id"):
            course_meta[str(c["course_offering_id"])] = c

    per_course_att_map = per_course_att_map or {}
    cycles_out = []
    at_risk = []
    all_courses = []

    for cyc in _safe_list(summary_d.get("cycles")):
        if not isinstance(cyc, dict):
            continue
        cyc_courses = []
        for c in _safe_list(cyc.get("courses")):
            if not isinstance(c, dict):
                continue
            off_id = str(c.get("course_offering_id") or "")
            meta = course_meta.get(off_id, {})
            detail = _safe_dict(per_course_att_map.get(off_id))
            det_sum = _safe_dict(detail.get("summary"))

            pct = c.get("attendance_percentage")
            if det_sum.get("attendance_percentage") is not None:
                pct = det_sum.get("attendance_percentage")

            total_sessions = det_sum.get("total_sessions")
            present_sessions = det_sum.get("present_sessions")
            absent_sessions = det_sum.get("absent_sessions")

            bunk = {}
            if isinstance(total_sessions, int) and isinstance(present_sessions, int):
                bunk = _compute_bunk_math(present_sessions, total_sessions)
            elif isinstance(pct, (int, float)):
                risk = "CRITICAL" if pct < 80 else ("WARNING" if pct < 85 else "SAFE")
                bunk = {"min_attendance_percentage": 80, "risk": risk}

            recent_logs = []
            for lg in _safe_list(detail.get("logs"))[:4]:
                if isinstance(lg, dict):
                    recent_logs.append({
                        "date": lg.get("session_date") or lg.get("date") or lg.get("marked_at") or "",
                        "status": lg.get("status") or "",
                    })

            entry = {
                "offering_id": off_id,
                "course_code": meta.get("course_code") or c.get("offering_code") or "",
                "offering_code": c.get("offering_code") or meta.get("offering_code") or "",
                "course_name": meta.get("course_name") or "",
                "slot": c.get("slot_name") or "",
                "attendance_percentage": pct,
                "present_sessions": present_sessions,
                "absent_sessions": absent_sessions,
                "total_sessions": total_sessions,
                **bunk,
                "recent_logs": recent_logs,
            }
            cyc_courses.append(entry)
            all_courses.append(entry)
            if entry.get("risk") in ("CRITICAL", "WARNING"):
                at_risk.append(entry)

        cycles_out.append({
            "cycle_id": cyc.get("academic_cycle_id"),
            "cycle_name": cyc.get("academic_cycle_name"),
            "courses": cyc_courses,
        })

    pcts = [float(x["attendance_percentage"]) for x in all_courses if isinstance(x.get("attendance_percentage"), (int, float))]
    overall_avg = round(sum(pcts) / len(pcts), 2) if pcts else None

    return {
        "min_attendance_percentage": 80,
        "overall_average_percentage": overall_avg,
        "course_count": len(all_courses),
        "at_risk_count": len(at_risk),
        "at_risk_courses": at_risk,
        "cycles": cycles_out,
    }


def _compact_session_plan(plan_raw: Any) -> dict[str, Any]:
    plan = _safe_dict(plan_raw)
    sessions = [s for s in _safe_list(plan.get("sessions")) if isinstance(s, dict)]
    completed_items = 0
    total_items = 0
    pending_assignments: list[dict[str, Any]] = []
    upcoming_topics: list[str] = []

    for sess in sessions:
        sess_date = sess.get("date") or ""
        sess_num = sess.get("session_number")
        cov_titles = [
            str(cv.get("sub_topic_title") or cv.get("topic_title") or "")
            for cv in _safe_list(sess.get("coverage"))
            if isinstance(cv, dict)
        ]
        cov_titles = [t for t in cov_titles if t]
        if cov_titles and len(upcoming_topics) < 6:
            upcoming_topics.extend(cov_titles[:2])

        for item in _safe_list(sess.get("items")):
            if not isinstance(item, dict):
                continue
            total_items += 1
            if item.get("completion") is not None:
                completed_items += 1
                continue
            kind = str(item.get("kind") or "")
            mode = str(item.get("response_mode") or "")
            section = str(item.get("section") or "")
            if kind == "assignment" or mode == "submit" or section in ("POST", "IN"):
                if len(pending_assignments) < 6:
                    pending_assignments.append({
                        "session_number": sess_num,
                        "date": sess_date,
                        "section": section,
                        "kind": kind,
                        "label": _clip(item.get("label") or item.get("instruction") or "Task", 140),
                        "instruction": _clip(item.get("instruction") or "", 260),
                    })

    return {
        "session_count": len(sessions),
        "total_items": total_items,
        "completed_items": completed_items,
        "pending_assignments": pending_assignments,
        "sample_topics": list(dict.fromkeys(upcoming_topics))[:6],
    }


def build_courses_digest(
    courses_raw: Any,
    session_plans_map: dict[str, Any] | None = None,
    unseen_evals_raw: Any = None,
) -> dict[str, Any]:
    cd = _safe_dict(courses_raw)
    if not _is_valid_response(cd):
        return {"error": "courses unavailable"}

    session_plans_map = session_plans_map or {}
    courses_out = []
    for c in _safe_list(cd.get("courses")):
        if not isinstance(c, dict):
            continue
        off_id = str(c.get("course_offering_id") or "")
        entry: dict[str, Any] = {
            "offering_id": off_id,
            "course_code": c.get("course_code") or "",
            "offering_code": c.get("offering_code") or "",
            "course_name": c.get("course_name") or "",
            "cycle_name": c.get("academic_cycle_name") or "",
            "offering_type": c.get("offering_type") or "",
            "faculty": _safe_list(c.get("faculty")),
        }
        if off_id in session_plans_map and _is_valid_response(session_plans_map[off_id]):
            entry["plan"] = _compact_session_plan(session_plans_map[off_id])
        courses_out.append(entry)

    unseen_evals = _safe_list(_safe_dict(unseen_evals_raw).get("evaluations"))
    return {
        "courses": courses_out,
        "unseen_evaluations": unseen_evals[:10],
    }


def build_results_digest(
    results_raw: Any,
    marks_analysis_raw: Any = None,
    arrear_raw: Any = None,
    reval_raw: Any = None,
    block_status_raw: Any = None,
    unseen_results_raw: Any = None,
) -> dict[str, Any]:
    rd = _safe_dict(_safe_dict(results_raw).get("data"))
    if not rd:
        return {"error": "results unavailable"}

    totals = _safe_dict(rd.get("totals"))
    terms = []
    for term in _safe_list(rd.get("terms")):
        if not isinstance(term, dict):
            continue
        terms.append({
            "cycle_name": term.get("cycleName") or "",
            "course_count": term.get("courseCount"),
            "credits": term.get("credits"),
            "sgpa": term.get("sgpa"),
            "courses": [
                {
                    "code": c.get("code") or c.get("courseCode") or "",
                    "name": c.get("name") or c.get("courseName") or "",
                    "grade": c.get("grade") or "",
                    "credits": c.get("credits"),
                    "status": c.get("resultStatus") or "",
                }
                for c in _safe_list(term.get("courses"))
                if isinstance(c, dict)
            ],
        })

    recent_assessments = []
    ma_data = _safe_dict(_safe_dict(marks_analysis_raw).get("data"))
    for rec in _safe_list(ma_data.get("records"))[:20]:
        if not isinstance(rec, dict):
            continue
        recent_assessments.append({
            "kind": rec.get("kind") or "",
            "course_code": rec.get("courseCode") or "",
            "course_name": rec.get("courseName") or "",
            "exam_name": rec.get("examName") or "",
            "cycle": rec.get("cycleName") or "",
            "marks": rec.get("marksObtained") if rec.get("marksObtained") is not None else rec.get("marks"),
            "max_marks": rec.get("maxMarks"),
            "percentage": rec.get("percentage"),
        })

    arrear_courses = [
        {
            "code": c.get("courseCode") or "",
            "name": c.get("courseName") or "",
            "credits": c.get("credits"),
            "credits_earned": c.get("creditsEarned"),
            "cycle": c.get("cycleName") or "",
        }
        for c in _safe_list(_safe_dict(arrear_raw).get("courses"))
        if isinstance(c, dict)
    ]

    return {
        "cgpa": totals.get("cgpa"),
        "credits_earned": totals.get("creditsEarned"),
        "credits_required": totals.get("creditsRequired"),
        "core_earned": totals.get("coreEarned"),
        "core_required": totals.get("coreRequired"),
        "elective_earned": totals.get("electiveEarned"),
        "elective_required": totals.get("electiveRequired"),
        "current_enrollment": _safe_list(rd.get("currentEnrollment")),
        "terms": terms,
        "recent_assessments": recent_assessments,
        "arrear_courses": arrear_courses,
        "revaluation_items": _safe_list(_safe_dict(reval_raw).get("items")),
        "unseen_results": _safe_list(_safe_dict(unseen_results_raw).get("results")),
        "block_status": _safe_dict(block_status_raw) if _is_valid_response(block_status_raw) else {},
    }


def build_fees_digest(
    fees_raw: Any,
    due_count_raw: Any,
    wallets_raw: Any = None,
    accounts_block_raw: Any = None,
) -> dict[str, Any]:
    fees_d = _safe_dict(fees_raw)
    due_d = _safe_dict(due_count_raw)
    wal_d = _safe_dict(wallets_raw)

    items = [f for f in _safe_list(fees_d.get("data")) if isinstance(f, dict)]
    pending = []
    paid_count = 0
    for f in items:
        status = str(f.get("status") or "").upper()
        due_amt = f.get("due_amount") or 0
        if status == "PAID" and due_amt == 0:
            paid_count += 1
            continue
        pending.append({
            "id": f.get("id") or "",
            "fee_name": f.get("fee_name") or "",
            "category": f.get("fee_category") or "",
            "cycle": f.get("cycle_name") or "",
            "amount": f.get("amount"),
            "paid_amount": f.get("paid_amount"),
            "due_amount": due_amt,
            "status": status,
            "due_date": str(f.get("due_date") or "")[:10],
        })

    food = _safe_dict(wal_d.get("food"))
    vstay = _safe_dict(wal_d.get("vstay"))
    return {
        "due_count": due_d.get("dueCount", len(pending)),
        "paid_count": paid_count,
        "pending_fees": pending,
        "accounts_block": _safe_dict(accounts_block_raw) if _is_valid_response(accounts_block_raw) else {},
        "wallets": {
            "food_available": bool(food.get("available")),
            "food_balance": food.get("balance"),
            "vstay_available": bool(vstay.get("available")),
            "vstay_error": vstay.get("error"),
        },
    }


def build_notices_digest(notices_raw: Any, whats_new_raw: Any = None) -> dict[str, Any]:
    nd = _safe_dict(notices_raw)
    notices = []
    for n in _safe_list(nd.get("notices"))[:15]:
        if not isinstance(n, dict):
            continue
        atts = [
            {"name": a.get("name") or "attachment", "url": a.get("url") or ""}
            for a in _safe_list(n.get("attachments"))
            if isinstance(a, dict)
        ]
        notices.append({
            "id": str(n.get("id") or ""),
            "title": _clip(n.get("title") or "", 160),
            "body": _clip(n.get("body") or "", 400),
            "author": n.get("author_name") or "",
            "scope": n.get("author_scope") or "",
            "published_at": str(n.get("published_at") or ""),
            "attachments": atts,
        })
    return {
        "count": len(notices),
        "notices": notices,
        "whats_new": _safe_list(_safe_dict(whats_new_raw).get("items"))[:5],
    }


def build_notifications_digest(
    notifs_raw: Any,
    unread_raw: Any = None,
    chat_unread_raw: Any = None,
) -> dict[str, Any]:
    nd = _safe_dict(_safe_dict(notifs_raw).get("data"))
    ur = _safe_dict(_safe_dict(unread_raw).get("data"))
    ch = _safe_dict(_safe_dict(chat_unread_raw).get("data"))

    items = []
    for it in _safe_list(nd.get("items"))[:20]:
        if not isinstance(it, dict):
            continue
        items.append({
            "id": str(it.get("id") or ""),
            "category": it.get("category") or "",
            "title": _clip(it.get("title") or "", 140),
            "body": _clip(it.get("body") or "", 220),
            "type": _safe_dict(it.get("data")).get("type") or "",
            "priority": it.get("priority") or "NORMAL",
            "is_read": bool(it.get("isRead")),
            "created_at": str(it.get("createdAt") or ""),
        })

    return {
        "unread_total": ur.get("total", 0),
        "unread_by_category": _safe_dict(ur.get("byCategory")),
        "chat_unread_count": ch.get("count", 0),
        "items": items,
    }


def build_od_digest(od_raw: Any, checkin_raw: Any = None) -> dict[str, Any]:
    od_d = _safe_dict(od_raw)
    chk_d = _safe_dict(checkin_raw)
    requests = []
    for r in _safe_list(od_d.get("data"))[:12]:
        if not isinstance(r, dict):
            continue
        requests.append({
            "id": str(r.get("id") or ""),
            "from_date": str(r.get("fromDate") or "")[:10],
            "to_date": str(r.get("toDate") or "")[:10],
            "from_time": r.get("fromTime") or "",
            "to_time": r.get("toTime") or "",
            "od_type": r.get("odType") or "",
            "reason": _clip(r.get("reason") or "", 180),
            "status": r.get("status") or "",
            "current_step": r.get("currentStep"),
            "total_steps": r.get("totalSteps"),
            "current_approver": r.get("currentApprover") or "",
            "approved_by": r.get("approvedByName") or "",
            "remarks": _clip(r.get("remarks") or "", 120),
        })

    return {
        "today_checkin": {
            "date": chk_d.get("date") or "",
            "has_approved_od": bool(chk_d.get("hasApprovedOd")),
            "granted": bool(chk_d.get("granted")),
            "periods": _safe_list(chk_d.get("periods")),
        },
        "total": od_d.get("total", len(requests)),
        "requests": requests,
    }


def build_transport_digest(
    my_bus_raw: Any,
    my_apps_raw: Any = None,
    pass_color_raw: Any = None,
    vehicle_locs_raw: Any = None,
    bus_query: str = "",
) -> dict[str, Any]:
    bus_d = _safe_dict(my_bus_raw)
    apps = [a for a in _safe_list(_safe_dict(my_apps_raw).get("data")) if isinstance(a, dict)]
    color_d = _safe_dict(_safe_dict(pass_color_raw).get("data"))

    target_bus = bus_query.strip().lower()
    if not target_bus:
        for cand in (bus_d.get("pickup"), bus_d.get("drop"), bus_d.get("suggested")):
            if isinstance(cand, dict) and (cand.get("bus_number") or cand.get("routeNumber")):
                target_bus = str(cand.get("bus_number") or cand.get("routeNumber")).lower()
                break
        if not target_bus and apps:
            target_bus = str(apps[0].get("routeNumber") or "").lower()

    matched_vehicles = []
    for v in _safe_list(_safe_dict(vehicle_locs_raw).get("items")):
        if not isinstance(v, dict):
            continue
        v_num = str(v.get("vehicle_number") or "").lower()
        b_num = str(v.get("bus_number") or "").lower()
        if target_bus and (target_bus in v_num or target_bus in b_num):
            lat = v.get("latitude")
            lon = v.get("longitude")
            maps_url = f"https://maps.google.com/?q={lat},{lon}" if lat is not None and lon is not None else ""
            matched_vehicles.append({
                "vehicle_number": v.get("vehicle_number"),
                "bus_number": v.get("bus_number"),
                "speed": v.get("speed"),
                "ignition": v.get("ignition"),
                "fix_time_text": v.get("fix_time_text") or v.get("fix_time"),
                "is_stale": v.get("is_stale"),
                "maps_url": maps_url,
            })

    return {
        "message": bus_d.get("message") or "",
        "pickup": bus_d.get("pickup"),
        "drop": bus_d.get("drop"),
        "pass_daily_color": {
            "day": color_d.get("day"),
            "label": color_d.get("label"),
            "color_from": color_d.get("color_from"),
        } if color_d else {},
        "applications": [
            {
                "id": a.get("id"),
                "status": a.get("status"),
                "route_number": a.get("routeNumber"),
                "route_name": a.get("routeName"),
                "stop": a.get("pickup_stop_name") or a.get("drop_stop_name"),
                "valid_from": str(a.get("valid_from") or "")[:10],
                "valid_to": str(a.get("valid_to") or "")[:10],
            }
            for a in apps[:5]
        ],
        "matched_vehicles": matched_vehicles[:3],
    }


def build_credentials_digest(
    certs_raw: Any = None,
    hostel_raw: Any = None,
    credit_transfer_raw: Any = None,
) -> dict[str, Any]:
    cd = _safe_dict(certs_raw)
    hd = _safe_dict(hostel_raw)
    ctd = _safe_dict(credit_transfer_raw)
    return {
        "certificates": _safe_list(cd.get("data"))[:10],
        "online_certificates": _safe_list(cd.get("online"))[:10],
        "hostel_applications": _safe_list(hd.get("data"))[:5],
        "credit_transfers": _safe_list(ctd.get("data") or ctd.get("requests"))[:10],
    }


CURRICULUM_CATEGORY_ORDER = (
    ("PROGRAM_CORE", "Program Core", "programCore"),
    ("PROGRAM_ELECTIVE", "Program Elective", "programElective"),
    ("UNIVERSITY_CORE", "University Core", "universityCore"),
    ("UNIVERSITY_ELECTIVE", "University Elective", "universityElective"),
)


def build_curriculum_digest(
    student_info_raw: Any,
    regulation_raw: Any,
    results_raw: Any,
    courses_raw: Any = None,
) -> dict[str, Any]:
    """Build completed vs. pending course breakdown across Program/University Core & Elective."""
    si_stu = _safe_dict(_safe_dict(_safe_dict(student_info_raw).get("data")).get("student"))
    progs = _safe_list(si_stu.get("programs"))
    prog = _safe_dict(progs[0]) if progs else {}

    reg_data = _safe_dict(_safe_dict(regulation_raw).get("data"))
    res_data = _safe_dict(_safe_dict(results_raw).get("data"))
    totals = _safe_dict(res_data.get("totals"))

    progress_by_key: dict[str, dict[str, Any]] = {}
    for p in _safe_list(res_data.get("progress")):
        if isinstance(p, dict) and p.get("key"):
            progress_by_key[str(p["key"])] = p

    completed_by_code: dict[str, dict[str, Any]] = {}
    completed_by_cat: dict[str, list[dict[str, Any]]] = {k: [] for k, _, _ in CURRICULUM_CATEGORY_ORDER}
    for att in _safe_list(res_data.get("attempts")):
        if not isinstance(att, dict):
            continue
        status = str(att.get("resultStatus") or "").upper()
        if status != "COMPLETED":
            continue
        code = str(att.get("code") or "").strip()
        ctype = str(att.get("type") or "").upper()
        item = {
            "code": code,
            "name": att.get("name") or "",
            "credits": att.get("credits"),
            "grade": att.get("grade") or "",
            "marks": att.get("convertedMarks"),
            "attempt_label": att.get("attemptLabel") or "",
        }
        if code:
            completed_by_code[code.upper()] = item
        if ctype in completed_by_cat:
            completed_by_cat[ctype].append(item)

    enrolled_by_code: dict[str, dict[str, Any]] = {}
    for c in _safe_list(res_data.get("currentEnrollment")):
        if isinstance(c, dict) and c.get("courseCode"):
            code = str(c["courseCode"]).strip().upper()
            enrolled_by_code[code] = {
                "code": code,
                "name": c.get("courseName") or "",
                "cycle": c.get("cycleName") or "",
            }
    for c in _safe_list(_safe_dict(courses_raw).get("courses")):
        if isinstance(c, dict) and c.get("course_code"):
            code = str(c["course_code"]).strip().upper()
            enrolled_by_code.setdefault(code, {
                "code": code,
                "name": c.get("course_name") or "",
                "cycle": c.get("academic_cycle_name") or "",
            })

    cat_reqs = _safe_dict(reg_data.get("categoryRequirements") or prog.get("categoryRequirements"))
    pool_by_cat: dict[str, list[dict[str, Any]]] = {k: [] for k, _, _ in CURRICULUM_CATEGORY_ORDER}
    for rc in _safe_list(reg_data.get("courses")):
        if not isinstance(rc, dict):
            continue
        ctype = str(rc.get("courseType") or "").upper()
        if ctype in pool_by_cat:
            pool_by_cat[ctype].append({
                "code": str(rc.get("courseCode") or "").strip(),
                "name": rc.get("courseName") or "",
                "credits": rc.get("totalCredits"),
            })

    categories: list[dict[str, Any]] = []
    for cat_key, label, prog_key in CURRICULUM_CATEGORY_ORDER:
        prog_entry = progress_by_key.get(prog_key, {})
        completed_list = list(completed_by_cat.get(cat_key, []))
        # Sort completed by code
        completed_list.sort(key=lambda x: str(x.get("code") or ""))

        in_progress_list: list[dict[str, Any]] = []
        pending_list: list[dict[str, Any]] = []
        seen_in_prog: set[str] = set()

        for rc in pool_by_cat.get(cat_key, []):
            code_up = str(rc.get("code") or "").upper()
            if not code_up or code_up in completed_by_code:
                continue
            if code_up in enrolled_by_code:
                seen_in_prog.add(code_up)
                in_progress_list.append({
                    "code": rc["code"],
                    "name": rc["name"],
                    "credits": rc.get("credits"),
                })
            else:
                pending_list.append(rc)

        in_progress_list.sort(key=lambda x: str(x.get("code") or ""))
        pending_list.sort(key=lambda x: str(x.get("code") or ""))

        req_count = cat_reqs.get(cat_key)
        if req_count is None:
            req_count = prog_entry.get("total")
        comp_count = prog_entry.get("completed")
        if comp_count is None:
            comp_count = len(completed_list)
        remaining_required = max(0, int(req_count or 0) - int(comp_count or 0))

        categories.append({
            "key": cat_key,
            "title": label,
            "required_courses": req_count,
            "completed_count": comp_count,
            "in_progress_count": len(in_progress_list),
            "remaining_required": remaining_required,
            "pool_total": len(pool_by_cat.get(cat_key, [])),
            "cgpa": prog_entry.get("cgpa"),
            "completed": completed_list,
            "in_progress": in_progress_list,
            "pending": pending_list,
        })

    return {
        "program_name": reg_data.get("programName") or prog.get("programName") or "",
        "program_code": reg_data.get("programCode") or prog.get("programCode") or "",
        "regulation_year": reg_data.get("regulationYear") or prog.get("regulationYear"),
        "cgpa": totals.get("cgpa"),
        "credits_earned": totals.get("creditsEarned"),
        "credits_required": totals.get("creditsRequired") or reg_data.get("totalCredits"),
        "categories": categories,
    }


def build_today_digest(
    *,
    profile: dict[str, Any],
    timetable: dict[str, Any],
    attendance: dict[str, Any],
    fees: dict[str, Any],
    notices: dict[str, Any],
    notifications: dict[str, Any],
    od: dict[str, Any],
    transport: dict[str, Any],
) -> dict[str, Any]:
    return {
        "student": {
            "name": profile.get("name"),
            "roll_number": profile.get("roll_number"),
            "semester": profile.get("semester"),
        },
        "today": timetable.get("today", {}),
        "tomorrow": timetable.get("tomorrow", {}),
        "upcoming_exams": timetable.get("upcoming_exams", [])[:5],
        "upcoming_holidays": timetable.get("upcoming_holidays", [])[:3],
        "attendance": {
            "min_attendance_percentage": 80,
            "overall_average_percentage": attendance.get("overall_average_percentage"),
            "at_risk_count": attendance.get("at_risk_count", 0),
            "at_risk_courses": [
                {
                    "course_code": c.get("course_code"),
                    "course_name": c.get("course_name"),
                    "percentage": c.get("attendance_percentage"),
                    "risk": c.get("risk"),
                    "need_for_80": c.get("need_for_80"),
                }
                for c in attendance.get("at_risk_courses", [])
            ],
        },
        "fees_due_count": fees.get("due_count", 0),
        "food_wallet_balance": _safe_dict(fees.get("wallets")).get("food_balance"),
        "unread_notifications": notifications.get("unread_total", 0),
        "chat_unread_count": notifications.get("chat_unread_count", 0),
        "today_od": od.get("today_checkin", {}),
        "pass_daily_color": transport.get("pass_daily_color", {}),
        "latest_notices": [
            {"title": n.get("title"), "published_at": n.get("published_at")}
            for n in notices.get("notices", [])[:3]
        ],
    }
