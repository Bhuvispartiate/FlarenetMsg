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

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

func TestFlarenetTeamRosterAndInterComms(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_team_cdo.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	aStore, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}
	tStore, err := NewTeamStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewTeamStore failed: %v", err)
	}

	cfg := LoadAssistantConfigFromEnv()
	if cfg.DailyBriefingEnabled {
		t.Fatalf("expected DailyBriefingEnabled to default to false")
	}
	for _, wantPhone := range []string{"919360406137", "917094925601", "919840532597", "916382932327", "919042923927"} {
		if _, ok := cfg.AllowedSet[wantPhone]; !ok {
			t.Fatalf("expected Flarenet partner %s to be allowlisted", wantPhone)
		}
	}

	if !IsFlarenetOwner("919360406137") || IsFlarenetOwner("917094925601") {
		t.Fatalf("owner check mismatch")
	}
	if m := ResolveTeamMember("rohit"); m == nil || m.Role != "Director of Technology" {
		t.Fatalf("unexpected ResolveTeamMember('rohit'): %#v", m)
	}
	if m := ResolveTeamMember("Project Manager"); m == nil || m.Name != "Tharun Kumar" {
		t.Fatalf("unexpected ResolveTeamMember('Project Manager'): %#v", m)
	}

	svc := NewAssistantService(im, aStore, cfg)
	svc.SetTeam(tStore)

	ctx := context.Background()
	loc := time.FixedZone("IST", 5*3600+30*60)
	nowLocal := time.Date(2026, 12, 25, 10, 0, 0, 0, loc)

	// 1. Test queued team message delivery & read marking
	deliverLater := false
	receipts := svc.applyActionsWithContext(ctx, "917094925601", nowLocal, nil, nil, nil, nil, nil, []AIAction{
		{
			Type:       "leave_team_message",
			TitleMatch: "Rohit",
			Content:    "Check RyskMen API deployment before 5 PM.",
			DeliverNow: &deliverLater,
		},
		{
			Type:     "add_note",
			Scope:    "company",
			NoteType: "PROJECT",
			Title:    "RyskMen Account",
			Content:  "RyskMen total budget is 51,000 INR.",
		},
		{
			Type:       "assign_team_task",
			TitleMatch: "Tharun",
			Title:      "Follow up with Narayana Industries",
			DueDate:    "2026-12-26",
		},
	})
	if len(receipts) != 3 {
		t.Fatalf("expected 3 receipts, got %#v", receipts)
	}

	unread, err := tStore.ListUnreadFor(ctx, "919840532597")
	if err != nil || len(unread) != 1 || unread[0].FromName != "Aswath S" {
		t.Fatalf("unexpected unread for Rohit: %#v err=%v", unread, err)
	}

	// Saying "hi" when unread team messages exist must NOT be swallowed by canned greeting
	if _, handled := svc.tryZeroCostNaturalAction(ctx, "919840532597", "hi", nowLocal); handled {
		t.Fatalf("expected 'hi' with unread team messages to fall through to full CDO delivery")
	}

	// Shared company note is visible under CompanyMemoryPhone
	compNotes, err := aStore.ListRecentNotes(ctx, CompanyMemoryPhone, 10)
	if err != nil || len(compNotes) != 1 || !strings.Contains(compNotes[0].Content, "51,000") {
		t.Fatalf("unexpected shared company notes: %#v err=%v", compNotes, err)
	}

	// Assigned task appears under Tharun's phone
	tharunTasks, err := aStore.ListOpenTasks(ctx, "919042923927")
	if err != nil || len(tharunTasks) != 1 || !strings.Contains(tharunTasks[0].Title, "Assigned by Aswath S") {
		t.Fatalf("unexpected Tharun tasks: %#v err=%v", tharunTasks, err)
	}
}

func TestShiftRecentlyFiredReminderTargetsFiredNotUnrelated(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_fired_shift.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	aStore, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}

	cfg := LoadAssistantConfigFromEnv()
	svc := NewAssistantService(im, aStore, cfg)
	ctx := context.Background()
	loc := time.FixedZone("IST", 5*3600+30*60)
	phone := "919360406137"

	// #1: Future unrelated reminder
	tomorrow := time.Date(2026, 12, 26, 9, 0, 0, 0, loc)
	id1, _, err := aStore.CreateSchedule(ctx, CreateScheduleParams{
		Phone:    phone,
		Title:    "Prepare for Narayana Industries Industrial Visit",
		RemindAt: tomorrow,
	})
	if err != nil {
		t.Fatalf("CreateSchedule #1 failed: %v", err)
	}

	// #2: Reminder that just fired at 10:00 AM and transitioned to DONE
	firedTime := time.Date(2026, 12, 25, 10, 0, 0, 0, loc)
	id2, _, err := aStore.CreateSchedule(ctx, CreateScheduleParams{
		Phone:    phone,
		Title:    "Check with Ponneri TN Labour Office regd ECS Creation",
		RemindAt: firedTime,
	})
	if err != nil {
		t.Fatalf("CreateSchedule #2 failed: %v", err)
	}
	due, err := aStore.GetDueReminders(ctx, firedTime.Add(1*time.Minute))
	if err != nil || len(due) != 1 || due[0].ID != id2 {
		t.Fatalf("expected #2 to be due, got %#v err=%v", due, err)
	}
	if err := aStore.AdvanceReminderAfterSend(ctx, due[0], firedTime, reminderRepeatInterval, loc); err != nil {
		t.Fatalf("AdvanceReminderAfterSend failed: %v", err)
	}

	active, _ := aStore.ListActiveReminders(ctx, phone)
	recentFired, err := aStore.ListRecentlyNotifiedReminders(ctx, phone, firedTime.Add(-1*time.Hour))
	if err != nil || len(recentFired) != 1 || recentFired[0].ID != id2 {
		t.Fatalf("expected recently fired #2, got %#v err=%v", recentFired, err)
	}

	// User says "Shift that to 11 o clock" without repeating title or ID
	receipts := svc.applyActionsWithContext(ctx, phone, firedTime.Add(1*time.Minute), active, recentFired, nil, nil, nil, []AIAction{
		{
			Type:      "alter_item",
			Target:    "reminder",
			LocalTime: "2026-12-25 11:00",
		},
	})
	if len(receipts) != 1 || !strings.Contains(receipts[0], "#2") {
		t.Fatalf("expected #2 to be shifted (not #%d), got receipts: %#v", id1, receipts)
	}

	activeAfter, _ := aStore.ListActiveReminders(ctx, phone)
	if len(activeAfter) != 2 {
		t.Fatalf("expected #2 to be reactivated alongside #1 (2 active), got %d", len(activeAfter))
	}
}

func TestCloudflareNvidiaRoundRobinAndDisableGemini(t *testing.T) {
	var hits []string
	var cfFailOnce bool

	nvidiaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits = append(hits, "nvidia")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"choices": []map[string]interface{}{
				{"message": map[string]string{"content": `<think>checking numbers</think>{"reply":"from-nvidia"}`}},
			},
		})
	}))
	defer nvidiaSrv.Close()

	cfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cf-secret-token" {
			http.Error(w, "missing token", http.StatusUnauthorized)
			return
		}
		if cfFailOnce {
			cfFailOnce = false
			http.Error(w, "cloudflare overloaded", http.StatusServiceUnavailable)
			return
		}
		hits = append(hits, "cloudflare")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"choices": []map[string]interface{}{
				{"message": map[string]string{"content": "```json\n{\"reply\":\"from-cloudflare\"}\n```"}},
			},
		})
	}))
	defer cfSrv.Close()

	geminiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits = append(hits, "gemini")
		http.Error(w, "gemini should be disabled", http.StatusInternalServerError)
	}))
	defer geminiSrv.Close()

	client := NewAIClient("round_robin", "", "", []string{"fake-gemini-key"}, "", "", "", time.UTC)
	client.geminiBaseURL = geminiSrv.URL
	client.SetDisableGemini(true)
	client.ConfigureCustomOpenAI(nvidiaSrv.URL, "nv-key", "nvidia/test-model")
	client.ConfigureCloudflare("acct-123", "cf-secret-token", "@cf/meta/llama-3.3-70b-instruct-fp8-fast", cfSrv.URL)

	if client.hasProvider("gemini") {
		t.Fatalf("expected gemini provider to be disabled")
	}
	if !client.hasProvider("cloudflare") || !client.hasProvider("custom") {
		t.Fatalf("expected both custom (nvidia) and cloudflare providers enabled")
	}

	ctx := context.Background()
	for i := 0; i < 4; i++ {
		raw, err := client.AnalyzeJSON(ctx, "sys", "usr")
		if err != nil {
			t.Fatalf("turn %d failed: %v", i, err)
		}
		if i%2 == 0 && !strings.Contains(raw, "from-nvidia") {
			t.Fatalf("turn %d expected nvidia response, got %s", i, raw)
		}
		if i%2 == 1 && !strings.Contains(raw, "from-cloudflare") {
			t.Fatalf("turn %d expected cloudflare response, got %s", i, raw)
		}
	}

	want := []string{"nvidia", "cloudflare", "nvidia", "cloudflare"}
	if strings.Join(hits, ",") != strings.Join(want, ",") {
		t.Fatalf("expected alternating hits %v, got %v", want, hits)
	}

	// Next turn (index 4 -> starts on nvidia, turn 5 -> starts on cloudflare and fails over to nvidia)
	hits = nil
	_, err := client.AnalyzeJSON(ctx, "sys", "usr")
	if err != nil {
		t.Fatalf("turn 4 failed: %v", err)
	}
	cfFailOnce = true
	raw, err := client.AnalyzeJSON(ctx, "sys", "usr")
	if err != nil || !strings.Contains(raw, "from-nvidia") {
		t.Fatalf("expected failover from cloudflare to nvidia, got raw=%q err=%v", raw, err)
	}
	for _, h := range hits {
		if h == "gemini" {
			t.Fatalf("gemini was unexpectedly called while disabled: %v", hits)
		}
	}
}

func TestLoadAssistantConfigDisablesGeminiForRoundRobin(t *testing.T) {
	t.Setenv("AI_PROVIDER", "round_robin")
	t.Setenv("DISABLE_GEMINI", "")
	t.Setenv("GEMINI_API_KEYS", "ignored-key")
	t.Setenv("CF_ACCOUNT_ID", "acct-xyz")
	t.Setenv("CF_API_TOKEN", "tok-xyz")
	t.Setenv("CF_AI_MODEL", "@cf/meta/llama-3.3-70b-instruct-fp8-fast")
	t.Setenv("CUSTOM_AI_URL", "https://integrate.api.nvidia.com/v1/chat/completions")
	t.Setenv("CUSTOM_AI_KEY", "nv-xyz")
	t.Setenv("CUSTOM_AI_MODEL", "nvidia/test")

	cfg := LoadAssistantConfigFromEnv()
	if !cfg.DisableGemini {
		t.Fatalf("expected DisableGemini=true when AI_PROVIDER=round_robin")
	}
	if cfg.CloudflareAccountID != "acct-xyz" || cfg.CloudflareAPIToken != "tok-xyz" {
		t.Fatalf("expected Cloudflare config loaded, got %+v", cfg)
	}
}

func TestEphemeralUnwrapTeamFormattingAndPartnerVisibility(t *testing.T) {
	// 1. Disappearing/ephemeral message unwrapping
	ephemeral := &waProto.Message{
		EphemeralMessage: &waProto.FutureProofMessage{
			Message: &waProto.Message{
				ExtendedTextMessage: &waProto.ExtendedTextMessage{
					Text: proto.String("Any updates on carls work?"),
				},
			},
		},
	}
	kind, txt := classifyMessage(ephemeral)
	if kind != kindText || txt != "Any updates on carls work?" {
		t.Fatalf("expected unwrapped ephemeral text, got kind=%v txt=%q", kind, txt)
	}

	// 2. Natural outbound team formatting (no robotic banner when sender/WingMan is named)
	natural := formatOutboundTeamMessage("Bhuvanesh H", "NORMAL", "Hey Vishal — WingMan here, quick update on Carl's work.")
	if strings.Contains(natural, "Message from Bhuvanesh H") || natural != "Hey Vishal — WingMan here, quick update on Carl's work." {
		t.Fatalf("unexpected formatted message: %q", natural)
	}
	plainRelay := formatOutboundTeamMessage("Aswath S", "NORMAL", "Push the build before 5 PM.")
	if !strings.HasPrefix(plainRelay, "💬 *From Aswath S:*") {
		t.Fatalf("expected short From attribution for unattributed relay, got %q", plainRelay)
	}

	// 3. Cross-partner visibility for Managing Director
	dbPath := filepath.Join(t.TempDir(), "test_partner_vis.db")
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

	ctx := context.Background()
	_ = aStore.AppendChatTurn(ctx, "916382932327", "Any updates on carls work?", "Checking with Tharun right now.")
	_, _ = tStore.LeaveMessage(ctx, TeamMessage{
		FromPhone: "919360406137", FromName: "Bhuvanesh H", FromRole: "Managing Director",
		ToPhone: "919042923927", ToName: "Tharun Kumar", ToRole: "Project Manager",
		Message: "Status on Carl's project?", Status: "DELIVERED",
	})

	partnerTurns, err := aStore.GetRecentPartnerTurns(ctx, FlarenetOwnerPhone, 10)
	if err != nil || len(partnerTurns) != 2 || partnerTurns[0].PartnerName != "Vishal Nayagam" {
		t.Fatalf("expected Vishal partner turns visible to owner, got %#v err=%v", partnerTurns, err)
	}
	allTeam, err := tStore.ListRecentAll(ctx, 10)
	if err != nil || len(allTeam) != 1 || allTeam[0].ToName != "Tharun Kumar" {
		t.Fatalf("expected ListRecentAll to include Tharun message, got %#v err=%v", allTeam, err)
	}
}

func TestUseCaseTieredPriorityAndRoundRobin(t *testing.T) {
	var seen []string

	makeServer := func(tag string, failModel string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Model string `json:"model"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			seen = append(seen, tag+":"+req.Model)
			if req.Model == failModel {
				http.Error(w, "throttled", http.StatusTooManyRequests)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"choices": []map[string]interface{}{
					{"message": map[string]string{"content": `{"reply":"ok","actions":[]}`}},
				},
			})
		}))
	}

	nvSrv := makeServer("nv", "nv-fast-1")
	defer nvSrv.Close()
	cfSrv := makeServer("cf", "cf-reason-1")
	defer cfSrv.Close()

	client := NewAIClient("round_robin", "", "", nil, "", "", "", time.UTC)
	client.SetDisableGemini(true)
	client.ConfigureCustomOpenAI(nvSrv.URL, "nv-k", "nv-general")
	client.SetCustomModelTiers("nv-fast-1,nv-fast-2", "nv-reason-1,nv-reason-2")
	client.ConfigureCloudflare("acct", "cf-k", "cf-general", cfSrv.URL)
	client.SetCloudflareModelTiers("cf-fast-1,cf-fast-2", "cf-reason-1,cf-reason-2")

	ctx := context.Background()

	// Turn 0 (Fast): NVIDIA primary tries nv-fast-1 (429) -> falls back to Priority #2 nv-fast-2
	if _, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-25 19:00", Timezone: "Asia/Kolkata", UserMessage: "remind me", DeepReasoning: false}); err != nil {
		t.Fatalf("turn 0 failed: %v", err)
	}
	// Turn 1 (Fast): Round-Robin switches to Cloudflare Fast -> cf-fast-1
	if _, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-25 19:00", Timezone: "Asia/Kolkata", UserMessage: "list reminders", DeepReasoning: false}); err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	// Turn 2 (Reasoning): Round-Robin switches to NVIDIA Reasoning -> nv-reason-1
	if _, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-25 19:00", Timezone: "Asia/Kolkata", UserMessage: "Check split math?", DeepReasoning: true}); err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	// Turn 3 (Reasoning): Round-Robin switches to Cloudflare Reasoning -> tries cf-reason-1 (429) -> falls back to Priority #2 cf-reason-2
	if _, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-25 19:00", Timezone: "Asia/Kolkata", UserMessage: "Strategy advice?", DeepReasoning: true}); err != nil {
		t.Fatalf("turn 3 failed: %v", err)
	}

	want := []string{
		"nv:nv-fast-1",
		"nv:nv-fast-2",
		"cf:cf-fast-1",
		"nv:nv-reason-1",
		"cf:cf-reason-1",
		"cf:cf-reason-2",
	}
	if strings.Join(seen, ",") != strings.Join(want, ",") {
		t.Fatalf("expected tiered priority + round-robin sequence %v, got %v", want, seen)
	}

	// Verify LoadAssistantConfigFromEnv auto-populates verified tiers
	t.Setenv("AI_PROVIDER", "round_robin")
	t.Setenv("CF_ACCOUNT_ID", "acct-1")
	t.Setenv("CF_API_TOKEN", "tok-1")
	t.Setenv("CF_AI_FAST_MODEL", "")
	t.Setenv("CF_AI_REASONING_MODEL", "")
	t.Setenv("CUSTOM_AI_URL", "https://integrate.api.nvidia.com/v1/chat/completions")
	t.Setenv("CUSTOM_AI_FAST_MODEL", "")
	t.Setenv("CUSTOM_AI_REASONING_MODEL", "")
	cfg := LoadAssistantConfigFromEnv()
	if !strings.Contains(cfg.CloudflareFastModel, "@cf/qwen/qwen3.8-27b") || !strings.Contains(cfg.CloudflareReasoningModel, "@cf/openai/gpt-oss-120b") {
		t.Fatalf("expected auto-populated Cloudflare tiers, got fast=%q reason=%q", cfg.CloudflareFastModel, cfg.CloudflareReasoningModel)
	}
	if !strings.Contains(cfg.CustomAIFastModel, "nemotron-3-nano-omni") || !strings.Contains(cfg.CustomAIReasoningModel, "nemotron-3.5-super-vl-120b") {
		t.Fatalf("expected auto-populated NVIDIA tiers, got fast=%q reason=%q", cfg.CustomAIFastModel, cfg.CustomAIReasoningModel)
	}
}

func TestTeamWatchersAutoTriggerApprovalAndRetroactiveCatch(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_watchers.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	aStore, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}
	tStore, err := NewTeamStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewTeamStore failed: %v", err)
	}

	cfg := LoadAssistantConfigFromEnv()
	svc := NewAssistantService(im, aStore, cfg)
	svc.SetTeam(tStore)

	ctx := context.Background()
	loc := time.FixedZone("IST", 5*3600+30*60)
	nowLocal := time.Date(2026, 12, 26, 20, 30, 0, 0, loc)
	bhuvi := "919360406137"
	aswath := "917094925601"
	tharun := "919042923927"
	vishal := "916382932327"

	// 1. Bhuvi sends outreach to Aswath & Tharun, then says "Ping me after their reply" without explicit AI action.
	_, _ = tStore.LeaveMessage(ctx, TeamMessage{
		FromPhone: bhuvi, FromName: "Bhuvanesh H", FromRole: "Managing Director",
		ToPhone: aswath, ToName: "Aswath S", ToRole: "Director of Operations",
		Message: "What are you currently working on?", Status: "DELIVERED",
	})
	_, _ = tStore.LeaveMessage(ctx, TeamMessage{
		FromPhone: bhuvi, FromName: "Bhuvanesh H", FromRole: "Managing Director",
		ToPhone: tharun, ToName: "Tharun Kumar", ToRole: "Project Manager",
		Message: "What are you currently working on?", Status: "DELIVERED",
	})

	autoReceipts := svc.ensureWatchersFromTurn(ctx, bhuvi, nowLocal, "Ping me after their reply", nil)
	if len(autoReceipts) != 2 {
		t.Fatalf("expected 2 auto-watchers (Aswath & Tharun), got %#v", autoReceipts)
	}
	if !tStore.HasPendingWatchers() {
		t.Fatalf("expected HasPendingWatchers()=true")
	}

	// 2. Aswath replies -> deterministic trigger notifies Bhuvi immediately.
	svc.triggerTeamWatchersOnReply(ctx, nil, aswath, "Currently working on the Ryskmen's phase 2 updates!", "Got it", nowLocal.Add(30*time.Minute))

	bhuviHist, err := aStore.GetRecentHistory(ctx, bhuvi, 10)
	if err != nil || len(bhuviHist) == 0 || !strings.Contains(bhuviHist[len(bhuviHist)-1].Content, "Reply from Aswath S") {
		t.Fatalf("expected Bhuvi to receive deterministic watcher alert, got %#v err=%v", bhuviHist, err)
	}

	// 3. Vishal watcher with require_approval=true and forward_to="all" -> Vishal replies -> Bhuvi says "yes" -> broadcasts to team!
	reqApp := true
	wReceipts := svc.createWatchersForAction(ctx, bhuvi, nowLocal, AIAction{
		Type:            "watch_team_reply",
		TitleMatch:      "Vishal",
		Title:           "Narayana Industries GMeet timing",
		ForwardTo:       "all",
		RequireApproval: &reqApp,
	})
	if len(wReceipts) != 1 || !strings.Contains(wReceipts[0], "Vishal Nayagam") {
		t.Fatalf("expected Vishal watcher receipt, got %#v", wReceipts)
	}

	svc.triggerTeamWatchersOnReply(ctx, nil, vishal, "Confirmed Monday 4:00 PM IST.", "Noted", nowLocal.Add(10*time.Minute))
	awaiting, err := tStore.GetLatestAwaitingApprovalWatcher(ctx, bhuvi, 0)
	if err != nil || awaiting == nil || awaiting.Status != "AWAITING_APPROVAL" {
		t.Fatalf("expected awaiting approval watcher, got %#v err=%v", awaiting, err)
	}

	reply, handled := svc.tryHandlePendingSendApproval(ctx, nil, bhuvi, "yess")
	if !handled || !strings.Contains(reply, "Approved") {
		t.Fatalf("expected 'yess' to approve watcher broadcast, got handled=%v reply=%q", handled, reply)
	}

	// 4. Retroactive check: Rohit already replied after outreach, then Bhuvi asks "Ping me when Rohit replies" -> caught immediately!
	rohit := "919840532597"
	_, _ = tStore.LeaveMessage(ctx, TeamMessage{
		FromPhone: bhuvi, FromName: "Bhuvanesh H", FromRole: "Managing Director",
		ToPhone: rohit, ToName: "Rohit L", ToRole: "Director of Technology",
		Message: "AuditOne status?", Status: "DELIVERED",
	})
	_ = aStore.AppendChatTurn(ctx, rohit, "AuditOne build pushed and verified!", "Noted, Rohit.")

	retro := svc.createWatchersForAction(ctx, bhuvi, nowLocal, AIAction{
		Type:       "watch_team_reply",
		TitleMatch: "Rohit",
		Title:      "AuditOne status",
	})
	if len(retro) != 1 || !strings.Contains(retro[0], "Already replied (Rohit L") {
		t.Fatalf("expected retroactive catch for Rohit reply, got %#v", retro)
	}
}
