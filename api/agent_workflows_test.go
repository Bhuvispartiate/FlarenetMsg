package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMathEvaluatorAndWorkflowScheduleExpressions(t *testing.T) {
	if got := evaluateMathQuery("sum: 37k, 15k, 9k"); !strings.Contains(got, "61000") {
		t.Fatalf("expected sum 61000, got %q", got)
	}
	if got := evaluateMathQuery("37k + 15k + 9k == 51k"); !strings.Contains(got, "equal=false") || !strings.Contains(got, "diff=10000") {
		t.Fatalf("expected discrepancy diff=10000, got %q", got)
	}
	if got := evaluateMathQuery("25% * 80000"); !strings.Contains(got, "20000") {
		t.Fatalf("expected 20000, got %q", got)
	}

	ist := time.FixedZone("IST", 5*3600+30*60)
	friEvening := time.Date(2026, 12, 25, 20, 0, 0, 0, ist) // Friday 8:00 PM
	wd := computeNextWorkflowRun("WEEKDAYS 09:00", "", 0, friEvening, ist)
	if wd == nil || wd.Weekday() != time.Monday || wd.Hour() != 9 {
		t.Fatalf("expected WEEKDAYS 09:00 from Friday 8 PM to jump to Monday 9 AM, got %v", wd)
	}
	ev := computeNextWorkflowRun("EVERY 90m", "", 0, friEvening, ist)
	if ev == nil || ev.Sub(friEvening) != 90*time.Minute {
		t.Fatalf("expected EVERY 90m (+90m), got %v", ev)
	}
}

func TestPromiseWithoutActionGuard(t *testing.T) {
	if !needsActionConsistencyRetry("Ping me once Tharun replies", &AIActionResponse{Reply: "Standing by — I'll ping you the moment he replies."}) {
		t.Fatalf("expected promise-without-action reply to trigger retry")
	}
	if needsActionConsistencyRetry("Ping me once Tharun replies", &AIActionResponse{
		Reply:   "Standing by — I'll ping you the moment he replies.",
		Actions: []AIAction{{Type: "create_workflow", Title: "Tharun watch", Goal: "Notify Bhuvi"}},
	}) {
		t.Fatalf("did not expect retry when create_workflow action is present")
	}
	if needsActionConsistencyRetry("Good morning", &AIActionResponse{Reply: "Morning Bhuvi! Ready when you are."}) {
		t.Fatalf("did not expect retry on normal non-promise conversation")
	}
}

func TestReActToolLoopAndMultiStepWorkflowExecution(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_agent_workflows.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	aStore, _ := NewAssistantStore(im.db, im.isSQLite)
	tStore, _ := NewTeamStore(im.db, im.isSQLite)
	wStore, err := NewWorkflowStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewWorkflowStore failed: %v", err)
	}

	ctx := context.Background()
	_, _, _ = aStore.UpsertMemoryNote(ctx, CompanyMemoryPhone, "PROJECT", "RyskMen Budget", "finance, ryskmen", "Total budget is 51k INR.")

	callStep := 0
	mockAI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callStep++
		w.Header().Set("Content-Type", "application/json")

		var payloadStr string
		var bodyMap map[string]interface{}
		_ = json.NewDecoder(r.Body).Decode(&bodyMap)
		if msgs, ok := bodyMap["messages"].([]interface{}); ok && len(msgs) > 1 {
			if last, ok := msgs[len(msgs)-1].(map[string]interface{}); ok {
				payloadStr, _ = last["content"].(string)
			}
		}

		switch callStep {
		case 1:
			// Turn 1 of ReAct: agent requests deterministic math + memory search before judging!
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"choices": []map[string]interface{}{{
					"message": map[string]string{"content": `{"reply":"","tool_calls":[{"tool":"calculate","query":"37k + 15k + 9k == 51k"},{"tool":"search_memory","query":"RyskMen","scope":"company"}]}`},
				}},
			})
		case 2:
			// Turn 2 of ReAct: verify observations arrived cleanly!
			if !strings.Contains(payloadStr, "diff=10000") || !strings.Contains(payloadStr, "Total budget is 51k") {
				t.Fatalf("expected tool observations in step 2 prompt, got:\n%s", payloadStr)
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"choices": []map[string]interface{}{{
					"message": map[string]string{"content": `{"reply":"Hold on — 37k + 15k + 9k = 61k, which is 10k over the 51k RyskMen budget.","actions":[]}`},
				}},
			})
		case 3:
			// Workflow Run #1 (Aswath replies first): update state_json silently, stay ACTIVE!
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"choices": []map[string]interface{}{{
					"message": map[string]string{"content": `{"reply":"","actions":[{"type":"update_workflow","id":1,"status":"ACTIVE","content":"{\"aswath\":\"RyskMen Phase 2\"}"}]}`},
				}},
			})
		default:
			// Workflow Run #2 (Tharun replies second): condition met! Consolidate, notify owner, complete workflow!
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"choices": []map[string]interface{}{{
					"message": map[string]string{"content": `{"reply":"","actions":[{"type":"notify_owner","content":"Consolidated Team Update:\n• Aswath: RyskMen Phase 2\n• Tharun: Cashoverflow live"},{"type":"add_note","scope":"company","note_type":"PROJECT","title":"Team Sync Summary","content":"Aswath on RyskMen Phase 2; Tharun completed Cashoverflow."},{"type":"update_workflow","id":1,"status":"COMPLETED","content":"{\"aswath\":\"RyskMen Phase 2\",\"tharun\":\"Cashoverflow live\"}"}]}`},
				}},
			})
		}
	}))
	defer mockAI.Close()

	cfg := LoadAssistantConfigFromEnv()
	cfg.AIProvider = "custom"
	cfg.CustomAIURL = mockAI.URL
	cfg.CustomAIKey = "test-key"
	cfg.CustomAIModel = "test-model"

	svc := NewAssistantService(im, aStore, cfg)
	svc.SetTeam(tStore)
	svc.SetWorkflows(wStore)

	// 1. Test ReAct Loop (Step 1 tool calls -> Step 2 verified reply)
	res, err := svc.runAgentLoop(ctx, FlarenetOwnerPhone, true, AIContextPayload{
		NowLocal: "2026-12-26 21:55:00 +05:30 (Saturday)", Timezone: "Asia/Kolkata",
		SpeakerPhone: FlarenetOwnerPhone, SpeakerName: "Bhuvanesh H", IsOwner: true,
		UserMessage: "RyskMen 51k: Aswath 37k, Bhuvi 15k, Company 9k",
	}, 4)
	if err != nil || res == nil || !strings.Contains(res.Reply, "10k over") {
		t.Fatalf("unexpected ReAct loop output: res=%#v err=%v", res, err)
	}

	// 2. Test Programmable Multi-Party Aggregator Workflow (Aswath then Tharun)
	wfID, err := wStore.CreateWorkflow(ctx, AgentWorkflow{
		OwnerPhone:    FlarenetOwnerPhone,
		OwnerName:     "Bhuvanesh H",
		Name:          "Consolidate Team Status",
		TriggerType:   "TEAM_REPLY",
		TriggerFilter: "Aswath,Tharun",
		Condition:     "Both Aswath and Tharun have replied",
		Goal:          "Save partial replies to state_json; once both are collected, send consolidated report to Bhuvi and mark COMPLETED.",
	})
	if err != nil || wfID != 1 {
		t.Fatalf("CreateWorkflow failed: id=%d err=%v", wfID, err)
	}

	// Simulate Run #1 (Aswath replies)
	wf, _ := wStore.GetWorkflowByID(ctx, wfID)
	svc.executeWorkflowRun(ctx, nil, *wf, "Event=TEAM_REPLY | Speaker=Aswath S | Message=\"RyskMen Phase 2\"")
	wfAfter1, _ := wStore.GetWorkflowByID(ctx, wfID)
	if wfAfter1.Status != "ACTIVE" || !strings.Contains(wfAfter1.StateJSON, "RyskMen Phase 2") {
		t.Fatalf("expected workflow to stay ACTIVE with partial state after Run #1, got %#v", wfAfter1)
	}

	// Simulate Run #2 (Tharun replies)
	svc.executeWorkflowRun(ctx, nil, *wfAfter1, "Event=TEAM_REPLY | Speaker=Tharun Kumar | Message=\"Cashoverflow live\"")
	wfAfter2, _ := wStore.GetWorkflowByID(ctx, wfID)
	if wfAfter2.Status != "COMPLETED" || wfAfter2.RunCount != 2 {
		t.Fatalf("expected workflow COMPLETED after Run #2, got %#v", wfAfter2)
	}

	bhuviHist, _ := aStore.GetRecentHistory(ctx, FlarenetOwnerPhone, 10)
	foundReport := false
	for _, h := range bhuviHist {
		if strings.Contains(h.Content, "Consolidated Team Update") {
			foundReport = true
		}
	}
	if !foundReport {
		t.Fatalf("expected consolidated workflow report delivered to owner history, got %#v", bhuviHist)
	}
}
