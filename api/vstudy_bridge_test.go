package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestVStudyStoreAndFastCommands(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_vstudy.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	vs, err := NewVStudyStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewVStudyStore failed: %v", err)
	}

	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	loc := time.FixedZone("IST", 5*3600+30*60)

	attPayload, _ := json.Marshal(map[string]interface{}{
		"overall_average_percentage": 82.5,
		"cycles": []map[string]interface{}{
			{
				"cycle_name": "HS1",
				"courses": []map[string]interface{}{
					{
						"offering_id":           "o1",
						"course_code":           "CSA06",
						"course_name":           "Design and Analysis of Algorithms",
						"attendance_percentage": 72.0,
						"present_sessions":      18,
						"total_sessions":        25,
						"risk":                  "CRITICAL",
						"need_for_80":           10,
					},
				},
			},
		},
	})
	if err := vs.UpsertCache(ctx, "attendance", string(attPayload), now); err != nil {
		t.Fatalf("UpsertCache(attendance) failed: %v", err)
	}

	ttPayload, _ := json.Marshal(map[string]interface{}{
		"today": map[string]interface{}{
			"date":       "2026-12-23",
			"day":        "Wednesday",
			"is_holiday": false,
			"classes": []map[string]interface{}{
				{
					"slot":       "SLOT A",
					"start_time": "08:00",
					"end_time":   "11:00",
					"courses": []map[string]interface{}{
						{"course_code": "CSA06", "course_name": "DAA", "faculty": []string{"Prof X"}},
					},
				},
			},
		},
		"tomorrow": map[string]interface{}{
			"date":       "2026-12-24",
			"day":        "Thursday",
			"is_holiday": true,
			"holidays":   []string{"Holiday"},
			"classes":    []interface{}{},
		},
		"upcoming_exams": []map[string]interface{}{
			{"title": "CAT-1", "date": "2026-12-28", "start_time": "09:00", "end_time": "11:00", "course_code": "CSA06", "course_name": "DAA"},
		},
	})
	if err := vs.UpsertCache(ctx, "timetable", string(ttPayload), now); err != nil {
		t.Fatalf("UpsertCache(timetable) failed: %v", err)
	}

	todayPayload, _ := json.Marshal(map[string]interface{}{
		"today": map[string]interface{}{
			"is_holiday": false,
			"classes": []map[string]interface{}{
				{
					"start_time": "08:00",
					"end_time":   "11:00",
					"courses":    []map[string]interface{}{{"course_code": "CSA06"}},
				},
			},
		},
		"attendance": map[string]interface{}{
			"overall_average_percentage": 82.5,
			"at_risk_courses":            []map[string]interface{}{{"course_code": "CSA06", "percentage": 72.0, "risk": "CRITICAL"}},
		},
		"fees_due_count": 2,
	})
	if err := vs.UpsertCache(ctx, "today", string(todayPayload), now); err != nil {
		t.Fatalf("UpsertCache(today) failed: %v", err)
	}

	coursesPayload, _ := json.Marshal(map[string]interface{}{
		"courses": []map[string]interface{}{
			{
				"offering_id": "o1",
				"course_code": "CSA06",
				"course_name": "Design and Analysis of Algorithms",
				"plan": map[string]interface{}{
					"pending_assignments": []map[string]interface{}{
						{"session_number": 1, "date": "2026-12-21", "label": "Assignment 1 - Euclid GCD"},
					},
				},
			},
		},
	})
	if err := vs.UpsertCache(ctx, "courses", string(coursesPayload), now); err != nil {
		t.Fatalf("UpsertCache(courses) failed: %v", err)
	}

	currPayload, _ := json.Marshal(map[string]interface{}{
		"program_name":     "B.Tech - Artificial Intelligence and Data Science",
		"regulation_year":  2025,
		"cgpa":             9.0,
		"credits_earned":   56,
		"credits_required": 192,
		"categories": []map[string]interface{}{
			{
				"key":                "PROGRAM_CORE",
				"title":              "Program Core",
				"required_courses":   27,
				"completed_count":    9,
				"in_progress_count":  2,
				"remaining_required": 18,
				"cgpa":               9.22,
				"completed":          []map[string]interface{}{{"code": "CSA02", "name": "C PROGRAMMING", "grade": "S"}},
				"in_progress":        []map[string]interface{}{{"code": "CSA06", "name": "DAA"}},
				"pending":            []map[string]interface{}{{"code": "CSA09", "name": "PROGRAMMING IN JAVA"}},
			},
		},
	})
	if err := vs.UpsertCache(ctx, "curriculum", string(currPayload), now); err != nil {
		t.Fatalf("UpsertCache(curriculum) failed: %v", err)
	}

	svc := NewVStudyService(vs, nil, loc)
	nowLocal := time.Date(2026, 12, 23, 8, 0, 0, 0, loc)

	reply, ok := svc.TryFastCommand(ctx, "my attendance", nowLocal)
	if !ok || !strings.Contains(reply, "Design and Analysis of Algorithms") || !strings.Contains(reply, "need 10 for 80%") {
		t.Fatalf("unexpected attendance reply (ok=%v):\n%s", ok, reply)
	}

	reply, ok = svc.TryFastCommand(ctx, "program core", nowLocal)
	if !ok || !strings.Contains(reply, "Program Core") || !strings.Contains(reply, "CSA09 PROGRAMMING IN JAVA") {
		t.Fatalf("unexpected curriculum reply (ok=%v):\n%s", ok, reply)
	}

	reply, ok = svc.TryFastCommand(ctx, "today classes", nowLocal)
	if !ok || !strings.Contains(reply, "08:00–11:00") || !strings.Contains(reply, "CSA06") {
		t.Fatalf("unexpected today classes reply (ok=%v):\n%s", ok, reply)
	}

	reply, ok = svc.TryFastCommand(ctx, "assignments", nowLocal)
	if !ok || !strings.Contains(reply, "Assignment 1 - Euclid GCD") {
		t.Fatalf("unexpected assignments reply (ok=%v):\n%s", ok, reply)
	}

	// Complex question should NOT be hijacked by fast command
	if _, handled := svc.TryFastCommand(ctx, "Can I bunk CSA06 today?", nowLocal); handled {
		t.Fatalf("did not expect fast command to hijack reasoning question")
	}

	brief := svc.FormatCollegeBriefingBlock(ctx, nowLocal)
	if !strings.Contains(brief, "College Today (VStudy):") || !strings.Contains(brief, "Pending Fee Dues: *2*") {
		t.Fatalf("unexpected college briefing block:\n%s", brief)
	}

	// Verify event insertion, dedupe, and notification marking
	id1, err := vs.InsertEvent(ctx, VStudyEvent{
		EventType: "NEW_NOTICE",
		DedupeKey: "notice:abc",
		Title:     "Exam Schedule Released",
		Body:      "Check portal",
		Priority:  "NORMAL",
		Payload:   "{}",
	})
	if err != nil || id1 <= 0 {
		t.Fatalf("InsertEvent failed: id=%d err=%v", id1, err)
	}
	// Duplicate dedupe_key should be ignored
	_, _ = vs.InsertEvent(ctx, VStudyEvent{
		EventType: "NEW_NOTICE",
		DedupeKey: "notice:abc",
		Title:     "Exam Schedule Released",
		Body:      "Check portal",
		Priority:  "NORMAL",
		Payload:   "{}",
	})
	pending, err := vs.ListEvents(ctx, true, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("expected 1 pending event, got %d (err=%v)", len(pending), err)
	}
	if err := vs.MarkEventNotified(ctx, id1); err != nil {
		t.Fatalf("MarkEventNotified failed: %v", err)
	}
	pendingAfter, _ := vs.ListEvents(ctx, true, 10)
	if len(pendingAfter) != 0 {
		t.Fatalf("expected 0 pending events after notify, got %d", len(pendingAfter))
	}

	// Verify course slice & MCP tool
	mcpSvc := &MCPService{vstudy: svc}
	out, isErr := mcpSvc.executeTool(ctx, "query_vstudy", map[string]interface{}{"section": "course", "query": "CSA06"}, true)
	if isErr || !strings.Contains(out, "Assignment 1 - Euclid GCD") || !strings.Contains(out, "72") {
		t.Fatalf("unexpected MCP query_vstudy output (isErr=%v):\n%s", isErr, out)
	}

	// Verify HTTPS remote sync payload application
	secCnt, evCnt, err := vs.ApplyRemoteSync(ctx, VStudyRemoteSyncPayload{
		Sections: map[string]string{"health": `{"authenticated":true}`},
		Hashes:   map[string]string{"health": "hash123"},
		Events: []VStudyEvent{
			{EventType: "NEW_NOTICE", DedupeKey: "notice:remote-1", Title: "Remote Sync Notice", Body: "Works over 443", Priority: "NORMAL"},
		},
		State: map[string]string{"baseline_seeded": "1"},
	})
	if err != nil || secCnt != 1 || evCnt != 1 {
		t.Fatalf("ApplyRemoteSync failed: sec=%d ev=%d err=%v", secCnt, evCnt, err)
	}
	hashes, err := vs.ListCacheHashes(ctx)
	if err != nil || hashes["health"] != "hash123" {
		t.Fatalf("unexpected ListCacheHashes: %#v err=%v", hashes, err)
	}
	st, err := vs.GetSyncState(ctx)
	if err != nil || st["baseline_seeded"] != "1" {
		t.Fatalf("unexpected GetSyncState: %#v err=%v", st, err)
	}
}
