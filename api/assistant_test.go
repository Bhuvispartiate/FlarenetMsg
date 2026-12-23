package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

func TestNormalizePhoneAndAllowlist(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"+91 93604 06137", "919360406137"},
		{"09360406137", "919360406137"},
		{"9360406137", "919360406137"},
		{"919360406137@s.whatsapp.net", "919360406137"},
	}
	for _, tc := range cases {
		if got := normalizePhone(tc.in); got != tc.want {
			t.Fatalf("normalizePhone(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	list, set := parseAllowedPhones("+91 93604 06137, 9360406137")
	if len(list) != 1 || list[0] != "919360406137" {
		t.Fatalf("unexpected deduped list: %#v", list)
	}
	if _, ok := set["919360406137"]; !ok {
		t.Fatalf("expected 919360406137 in allowlist set")
	}
}

func TestClassifyMessage(t *testing.T) {
	kind, txt := classifyMessage(&waProto.Message{Conversation: proto.String("  Remind me at 6pm  ")})
	if kind != kindText || txt != "Remind me at 6pm" {
		t.Fatalf("unexpected conversation result: kind=%v txt=%q", kind, txt)
	}

	kind, txt = classifyMessage(&waProto.Message{
		ExtendedTextMessage: &waProto.ExtendedTextMessage{Text: proto.String("Hello")},
	})
	if kind != kindText || txt != "Hello" {
		t.Fatalf("unexpected extended text result: kind=%v txt=%q", kind, txt)
	}

	kind, _ = classifyMessage(&waProto.Message{ReactionMessage: &waProto.ReactionMessage{}})
	if kind != kindIgnore {
		t.Fatalf("expected reaction to be ignored, got %v", kind)
	}

	kind, _ = classifyMessage(&waProto.Message{StickerMessage: &waProto.StickerMessage{}})
	if kind != kindIgnore {
		t.Fatalf("expected sticker to be ignored, got %v", kind)
	}

	kind, _ = classifyMessage(&waProto.Message{AudioMessage: &waProto.AudioMessage{}})
	if kind != kindUnsupportedMedia {
		t.Fatalf("expected audio to be unsupported media, got %v", kind)
	}

	kind, _ = classifyMessage(&waProto.Message{ImageMessage: &waProto.ImageMessage{}})
	if kind != kindUnsupportedMedia {
		t.Fatalf("expected image to be unsupported media, got %v", kind)
	}
}

func TestIsExactAckText(t *testing.T) {
	for _, s := range []string{"done", "OK", "okay!", "Okayy", "okkk", "doneee", "Finished", "  Got it. ", "ack"} {
		if !isExactAckText(s) {
			t.Fatalf("expected %q to be treated as exact ack", s)
		}
	}
	for _, s := range []string{"done later", "ok remind me at 5pm", "not done"} {
		if isExactAckText(s) {
			t.Fatalf("did not expect %q to be treated as exact ack", s)
		}
	}
}

func TestParseAIActionResponse(t *testing.T) {
	raw := "```json\n{\"reply\": \"Reminder set for 6:00 PM.\", \"actions\": [{\"type\": \"create_reminder\", \"title\": \"Call client\", \"remind_at\": \"2026-12-17T18:00:00+05:30\"}]}\n```"
	res, err := parseAIActionResponse(raw)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Reply != "Reminder set for 6:00 PM." || len(res.Actions) != 1 || res.Actions[0].Type != "create_reminder" {
		t.Fatalf("unexpected parsed struct: %#v", res)
	}
}

func TestRetryWithBackoff(t *testing.T) {
	attempts := 0
	val, err := retryWithBackoff(context.Background(), []time.Duration{1 * time.Millisecond, 1 * time.Millisecond}, func() (string, error) {
		attempts++
		if attempts < 3 {
			return "", &retriableAIError{err: errors.New("rate limited")}
		}
		return "ok", nil
	})
	if err != nil || val != "ok" || attempts != 3 {
		t.Fatalf("unexpected retry outcome: val=%q err=%v attempts=%d", val, err, attempts)
	}
}

func TestFormatDailyBriefing(t *testing.T) {
	loc := time.FixedZone("IST", 5*3600+30*60)
	now := time.Date(2026, 12, 18, 8, 0, 0, 0, loc)

	emptyMsg := formatDailyBriefing(now, nil, nil, nil, loc)
	if !strings.Contains(emptyMsg, "All clear today") {
		t.Fatalf("expected all-clear message, got: %s", emptyMsg)
	}

	popMsg := formatDailyBriefing(
		now,
		[]Reminder{{ID: 1, Title: "Standup", RemindAt: time.Date(2026, 12, 18, 10, 30, 0, 0, loc)}},
		[]Task{{ID: 2, Title: "Send proposal", DueDate: "2026-12-18"}},
		[]Note{{ID: 3, Content: "API key rotation next week"}},
		loc,
	)
	for _, want := range []string{"10:30 AM — Standup", "Send proposal", "API key rotation next week"} {
		if !strings.Contains(popMsg, want) {
			t.Fatalf("missing %q in briefing:\n%s", want, popMsg)
		}
	}
}

func TestOllamaClientCallAndProviderOrder(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		var req map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode req: %v", err)
		}
		if req["model"] != "llama3:latest" || req["format"] != "json" {
			t.Fatalf("unexpected ollama request payload: %#v", req)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"message":{"content":"{\"reply\":\"*Noted!* Reminder set.\",\"actions\":[{\"type\":\"add_note\",\"content\":\"Test note\"}]}"}}`))
	}))
	defer srv.Close()

	loc := time.FixedZone("IST", 5*3600+30*60)
	client := NewAIClient("ollama", srv.URL, "llama3:latest", []string{"gem-key"}, "", "", "", loc)
	order := client.providerOrder()
	if len(order) != 2 || order[0] != "ollama" || order[1] != "gemini" {
		t.Fatalf("unexpected provider order: %#v", order)
	}

	resp, err := client.Analyze(context.Background(), AIContextPayload{
		NowLocal:    "2026-12-17 22:30:00 +05:30 (Thursday)",
		Timezone:    "Asia/Kolkata",
		UserMessage: "Save a note: Test note",
	})
	if err != nil {
		t.Fatalf("Analyze failed: %v", err)
	}
	if resp.Reply != "*Noted!* Reminder set." || len(resp.Actions) != 1 || resp.Actions[0].Type != "add_note" {
		t.Fatalf("unexpected Analyze response: %#v", resp)
	}
}

func TestSQLiteInstanceManagerAndAssistantStore(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_flarenet.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager(sqlite) failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	store, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore(sqlite) failed: %v", err)
	}

	ctx := context.Background()
	phone := "919360406137"
	now := time.Now().UTC().Truncate(time.Second)

	// Chat memory
	if err := store.AppendChatTurn(ctx, phone, "Hi", "Hello! How can I help?"); err != nil {
		t.Fatalf("AppendChatTurn failed: %v", err)
	}
	hist, err := store.GetRecentHistory(ctx, phone, 10)
	if err != nil || len(hist) != 2 {
		t.Fatalf("GetRecentHistory failed: len=%d err=%v", len(hist), err)
	}

	// Urgent reminder (MaxRepeats=3): create -> due -> advance -> ack
	remID, _, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:      phone,
		Title:      "Join meeting",
		ItemType:   "MEETING",
		RemindAt:   now.Add(-1 * time.Minute),
		MaxRepeats: 3,
	})
	if err != nil || remID <= 0 {
		t.Fatalf("CreateSchedule failed: id=%d err=%v", remID, err)
	}
	if !store.HasDueReminderCached(now) {
		t.Fatalf("expected HasDueReminderCached=true")
	}
	due, err := store.GetDueReminders(ctx, now)
	if err != nil || len(due) != 1 {
		t.Fatalf("GetDueReminders failed: len=%d err=%v", len(due), err)
	}
	if err := store.AdvanceReminderAfterSend(ctx, due[0], now, 5*time.Minute, time.UTC); err != nil {
		t.Fatalf("AdvanceReminderAfterSend failed: %v", err)
	}
	acked, err := store.AcknowledgeNotifyingReminders(ctx, phone, time.UTC)
	if err != nil || len(acked) != 1 {
		t.Fatalf("AcknowledgeNotifyingReminders failed: len=%d err=%v", len(acked), err)
	}
	if store.HasDueReminderCached(now.Add(10 * time.Minute)) {
		t.Fatalf("expected no cached due reminders after ack")
	}

	// Tasks & Notes & Briefing Meta
	taskID, err := store.AddTask(ctx, phone, "Review contract", "2026-12-18")
	if err != nil || taskID <= 0 {
		t.Fatalf("AddTask failed: %v", err)
	}
	if err := store.CompleteTask(ctx, phone, 0, "contract"); err != nil {
		t.Fatalf("CompleteTask failed: %v", err)
	}
	openTasks, err := store.ListOpenTasks(ctx, phone)
	if err != nil || len(openTasks) != 0 {
		t.Fatalf("expected 0 open tasks, got %d (err=%v)", len(openTasks), err)
	}

	if _, err := store.AddNote(ctx, phone, "Remember gate code 4421"); err != nil {
		t.Fatalf("AddNote failed: %v", err)
	}
	notes, err := store.ListRecentNotes(ctx, phone, 5)
	if err != nil || len(notes) != 1 {
		t.Fatalf("ListRecentNotes failed: %v", err)
	}

	if err := store.SetLastBriefingDate(ctx, "2026-12-18"); err != nil {
		t.Fatalf("SetLastBriefingDate failed: %v", err)
	}
	if store.LastBriefingDate() != "2026-12-18" {
		t.Fatalf("unexpected LastBriefingDate: %q", store.LastBriefingDate())
	}

	// Verify LoadInstances does not deadlock with SQLite single-connection pool
	if _, err := im.db.Exec(`INSERT INTO wa_instances (name, jid, api_key) VALUES ('WingMan', '917806906137:2@s.whatsapp.net', 'WingMan-AI')`); err != nil {
		t.Fatalf("insert wa_instances failed: %v", err)
	}
	if err := im.LoadInstances(); err != nil {
		t.Fatalf("LoadInstances failed: %v", err)
	}

	// Verify UpdateReminder and UpdateTask
	rem2ID, err := store.CreateReminder(ctx, phone, "Meeting with Priyal", now.Add(2*time.Hour))
	if err != nil {
		t.Fatalf("CreateReminder 2 failed: %v", err)
	}
	newAt := now.Add(1 * time.Hour)
	if err := store.UpdateReminder(ctx, phone, rem2ID, "Meeting with Priyal (1:00 PM)", &newAt); err != nil {
		t.Fatalf("UpdateReminder failed: %v", err)
	}
	active, err := store.ListActiveReminders(ctx, phone)
	if err != nil || len(active) != 1 || active[0].Title != "Meeting with Priyal (1:00 PM)" {
		t.Fatalf("unexpected active reminders after update: %#v (err=%v)", active, err)
	}

	t2ID, err := store.AddTask(ctx, phone, "Draft deck", "2026-12-18")
	if err != nil {
		t.Fatalf("AddTask 2 failed: %v", err)
	}
	if err := store.UpdateTask(ctx, phone, t2ID, "Finalize deck", "2026-12-19"); err != nil {
		t.Fatalf("UpdateTask failed: %v", err)
	}
	tasksAfter, err := store.ListOpenTasks(ctx, phone)
	if err != nil || len(tasksAfter) != 1 || tasksAfter[0].Title != "Finalize deck" || tasksAfter[0].DueDate != "2026-12-19" {
		t.Fatalf("unexpected tasks after update: %#v (err=%v)", tasksAfter, err)
	}
}

func TestPromptFormatAvoidsLeakSyntax(t *testing.T) {
	loc := time.FixedZone("IST", 5*3600+30*60)
	prompt := buildAssistantUserPrompt(AIContextPayload{
		NowLocal:    "2026-12-17 22:50:00 +05:30 (Thursday)",
		Timezone:    "Asia/Kolkata",
		UserMessage: "Thank you",
		Reminders: []Reminder{
			{ID: 1, Title: "Meeting with Priyal (1:00 PM)", RemindAt: time.Date(2026, 12, 18, 12, 30, 0, 0, loc), Status: "PENDING", RepeatCount: 0},
		},
	}, loc)

	if strings.Contains(prompt, "repeats=0") || strings.Contains(prompt, "| at ") {
		t.Fatalf("prompt should not contain raw debug pipe/repeats syntax:\n%s", prompt)
	}
	if !strings.Contains(prompt, "<current_database_state>") {
		t.Fatalf("expected current_database_state wrapper in prompt:\n%s", prompt)
	}
}

func TestConsistencyRetryAndReminderResolvers(t *testing.T) {
	if !needsActionConsistencyRetry("Add 2 tasks", &AIActionResponse{Reply: "I've added two client projects.", Actions: nil}) {
		t.Fatalf("expected consistency retry when reply claims action with empty actions[]")
	}
	if needsActionConsistencyRetry("List my timetable", &AIActionResponse{Reply: "Here is your timetable.", Actions: nil}) {
		t.Fatalf("did not expect retry for list query")
	}
	if needsActionConsistencyRetry("Add task", &AIActionResponse{Reply: "Added.", Actions: []AIAction{{Type: "add_task", Title: "Test"}}}) {
		t.Fatalf("did not expect retry when actions[] is non-empty")
	}

	loc := time.FixedZone("IST", 5*3600+30*60)
	nowLocal := time.Date(2026, 12, 19, 10, 30, 0, 0, loc)

	tDelay, err := resolveActionReminderTime(AIAction{DelayMinutes: 20}, nowLocal, loc)
	if err != nil || !tDelay.Equal(nowLocal.Add(20*time.Minute)) {
		t.Fatalf("unexpected delay_minutes resolution: %v (err=%v)", tDelay, err)
	}

	tLocal, err := resolveActionReminderTime(AIAction{LocalTime: "2026-12-19 14:15"}, nowLocal, loc)
	if err != nil || tLocal.Hour() != 14 || tLocal.Minute() != 15 {
		t.Fatalf("unexpected local_time resolution: %v (err=%v)", tLocal, err)
	}

	active := []Reminder{
		{ID: 7, Title: "Meeting with Priyal (1:00 PM)"},
		{ID: 8, Title: "Phase-1 Delivery"},
		{ID: 9, Title: "Meeting with Priyal duplicate"},
	}
	if ids := resolveTargetReminderIDs(AIAction{ID: 0, TitleMatch: "priyal"}, active); len(ids) != 2 || ids[0] != 7 || ids[1] != 9 {
		t.Fatalf("expected [7, 9] via multi-match title_match, got %#v", ids)
	}
	if id := resolveTargetReminderID(AIAction{ID: 0}, active[1:2]); id != 8 {
		t.Fatalf("expected id 8 via single-item fallback, got %d", id)
	}
}

func TestScheduleOrListQueryAndFormatter(t *testing.T) {
	for _, q := range []string{"List my Schedule for Today", "What's my timetable?", "Show my tasks", "list my reminders"} {
		if !isScheduleOrListQuery(q) {
			t.Fatalf("expected %q to match schedule/list query", q)
		}
	}
	for _, nonQ := range []string{"Schedule a meeting at 2:30 PM", "Add task for today", "I don't need reminder for CybeRisk"} {
		if isScheduleOrListQuery(nonQ) {
			t.Fatalf("did not expect %q to match schedule/list query", nonQ)
		}
	}

	loc := time.FixedZone("IST", 5*3600+30*60)
	now := time.Date(2026, 12, 19, 10, 50, 0, 0, loc)
	reminders := []Reminder{
		{ID: 1, Title: "Meeting @ 2:30 PM IST", RemindAt: time.Date(2026, 12, 19, 14, 0, 0, 0, loc)},
		{ID: 2, Title: "Tomorrow review", RemindAt: time.Date(2026, 12, 20, 14, 15, 0, 0, loc)},
	}
	tasks := []Task{{ID: 2, Title: "Finish Phase-1 of CybeRisk - RAMS", DueDate: "2026-12-19"}}

	todayOnly := formatScheduleSummary(now, reminders, tasks, nil, loc, false)
	if strings.Contains(todayOnly, "Tomorrow review") || strings.Contains(todayOnly, "Upcoming Reminders") {
		t.Fatalf("today-only schedule should exclude future-day reminders:\n%s", todayOnly)
	}
	for _, want := range []string{"2:00 PM — Meeting @ 2:30 PM IST", "Finish Phase-1 of CybeRisk - RAMS"} {
		if !strings.Contains(todayOnly, want) {
			t.Fatalf("missing %q in today-only schedule:\n%s", want, todayOnly)
		}
	}

	withUpcoming := formatScheduleSummary(now, reminders, tasks, nil, loc, true)
	if !strings.Contains(withUpcoming, "Tomorrow review") {
		t.Fatalf("expected upcoming reminder when includeUpcoming=true:\n%s", withUpcoming)
	}
}

func TestCasualSocialMessageOmitsState(t *testing.T) {
	for _, s := range []string{"Superb", "Thank you!", "Heyyy", "Awesome 👍", "ok"} {
		if !isCasualSocialMessage(s) {
			t.Fatalf("expected %q to be treated as casual social message", s)
		}
	}
	for _, s := range []string{"Yes at 12:30 pm", "List my Schedule for Today", "Remind me in 5 mins"} {
		if isCasualSocialMessage(s) {
			t.Fatalf("did not expect %q to be treated as casual social message", s)
		}
	}

	loc := time.FixedZone("IST", 5*3600+30*60)
	prompt := buildAssistantUserPrompt(AIContextPayload{
		NowLocal:    "2026-12-19 10:55:00 +05:30 (Saturday)",
		Timezone:    "Asia/Kolkata",
		UserMessage: "Superb",
		OmitState:   true,
		Reminders:   []Reminder{{ID: 1, Title: "Secret reminder", RemindAt: time.Now()}},
	}, loc)
	if strings.Contains(prompt, "Secret reminder") || strings.Contains(prompt, "<current_database_state>") {
		t.Fatalf("expected database state to be omitted for casual message:\n%s", prompt)
	}
}

func TestSkillMarkdownLoaderAndPrompt(t *testing.T) {
	svc := &AssistantService{
		cfg: AssistantConfig{SkillFile: "../WINGMAN_SKILL.md"},
	}
	skill := svc.loadSkillMarkdown()
	if !strings.Contains(skill, "WingMan") || !strings.Contains(skill, "Humanizer") {
		t.Fatalf("expected WINGMAN_SKILL.md to load cleanly, got len=%d", len(skill))
	}
	sys := buildAssistantSystemPrompt(skill, "Your name is WingMan.")
	if !strings.Contains(sys, "<executive_skill_playbook>") || !strings.Contains(sys, "Core Capabilities & Workflows") {
		t.Fatalf("expected skill playbook in system prompt")
	}
}

func TestGeminiRoundRobinRotationAndFailover(t *testing.T) {
	var usedKeys []string
	failFirst := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k := r.Header.Get("x-goog-api-key")
		usedKeys = append(usedKeys, k)
		if failFirst && k == "key-1" {
			failFirst = false
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":429,"message":"quota exceeded"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"reply\":\"All set.\",\"actions\":[]}"}]}}]}`))
	}))
	defer srv.Close()

	loc := time.FixedZone("IST", 5*3600+30*60)
	client := NewAIClient("gemini", "", "", []string{"key-1,key-2", "key-3", "key-4", "key-2"}, "gemini-2.5-flash", "", "", loc)
	client.geminiBaseURL = srv.URL

	if client.GeminiKeyCount() != 4 {
		t.Fatalf("expected 4 deduplicated keys, got %d", client.GeminiKeyCount())
	}

	// Call 1 starts at key-1 -> 429 -> immediately rotates to key-2 and succeeds
	// Calls 2,3,4,5 advance round-robin starting positions
	for i := 0; i < 5; i++ {
		resp, err := client.Analyze(context.Background(), AIContextPayload{
			NowLocal:    "2026-12-21 22:45:00 +05:30 (Monday)",
			Timezone:    "Asia/Kolkata",
			UserMessage: "Hi",
		})
		if err != nil || resp.Reply != "All set." {
			t.Fatalf("Analyze call %d failed: resp=%#v err=%v", i, resp, err)
		}
	}

	want := []string{"key-1", "key-2", "key-2", "key-3", "key-4", "key-1"}
	if len(usedKeys) != len(want) {
		t.Fatalf("expected key sequence %v, got %v", want, usedKeys)
	}
	for i := range want {
		if usedKeys[i] != want[i] {
			t.Fatalf("at index %d: got %q, want %q (full=%v)", i, usedKeys[i], want[i], usedKeys)
		}
	}
}

func TestHealthEndpoint(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dbPath := filepath.Join(t.TempDir(), "health_test.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	store, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}
	svc := NewAssistantService(im, store, AssistantConfig{
		AIProvider:    "gemini",
		GeminiAPIKeys: []string{"k1", "k2", "k3", "k4"},
		GeminiModel:   "gemini-2.5-flash",
		Location:      time.UTC,
	})

	r := gin.New()
	h := buildHealthHandler(time.Now().Add(-5*time.Minute), im, svc)
	r.GET("/health", h)
	r.HEAD("/health", h)

	// HEAD /health
	wHead := httptest.NewRecorder()
	r.ServeHTTP(wHead, httptest.NewRequest(http.MethodHead, "/health", nil))
	if wHead.Code != http.StatusOK {
		t.Fatalf("HEAD /health returned %d", wHead.Code)
	}

	// GET /health?db=1
	wGet := httptest.NewRecorder()
	r.ServeHTTP(wGet, httptest.NewRequest(http.MethodGet, "/health?db=1", nil))
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET /health?db=1 returned %d: %s", wGet.Code, wGet.Body.String())
	}
	var body map[string]interface{}
	if err := json.Unmarshal(wGet.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid health JSON: %v", err)
	}
	if body["status"] != "ok" || body["db_ok"] != true || body["db_driver"] != "sqlite" {
		t.Fatalf("unexpected health body: %#v", body)
	}
	aiMap := body["ai"].(map[string]interface{})
	if int(aiMap["gemini_keys"].(float64)) != 4 {
		t.Fatalf("expected gemini_keys=4, got %#v", aiMap)
	}
}

func TestScheduleCreateAlterDeleteMuteRecurrenceAndStaleExpiry(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "features_test.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	store, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}

	loc := time.FixedZone("IST", 5*3600+30*60)
	ctx := context.Background()
	phone := "919360406137"
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, loc)

	// 1. Create schedule with From & To + deduplication + overlap detection
	from1 := time.Date(2026, 12, 22, 14, 0, 0, 0, loc)
	to1 := time.Date(2026, 12, 22, 15, 0, 0, 0, loc)
	id1, conflicts, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:        phone,
		Title:        "Design Review",
		ItemType:     "MEETING",
		ScheduleFrom: &from1,
		ScheduleTo:   &to1,
		RemindAt:     from1.Add(-15 * time.Minute),
	})
	if err != nil || id1 <= 0 || len(conflicts) != 0 {
		t.Fatalf("CreateSchedule 1 failed: id=%d conflicts=%d err=%v", id1, len(conflicts), err)
	}

	// Duplicate guard returns existing id
	dupID, _, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:    phone,
		Title:    "Design Review",
		RemindAt: from1.Add(-14 * time.Minute),
	})
	if err != nil || dupID != id1 {
		t.Fatalf("expected deduplication to return id=%d, got %d (err=%v)", id1, dupID, err)
	}

	// Overlapping meeting detects conflict
	from2 := time.Date(2026, 12, 22, 14, 30, 0, 0, loc)
	to2 := time.Date(2026, 12, 22, 15, 30, 0, 0, loc)
	id2, conflicts2, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:        phone,
		Title:        "Client Call",
		ItemType:     "MEETING",
		ScheduleFrom: &from2,
		ScheduleTo:   &to2,
		RemindAt:     from2.Add(-15 * time.Minute),
	})
	if err != nil || id2 <= 0 || len(conflicts2) != 1 || conflicts2[0].ID != id1 {
		t.Fatalf("expected overlap conflict with #%d, got %#v (err=%v)", id1, conflicts2, err)
	}

	// 2. Alter schedule (status, type, title)
	if err := store.AlterReminder(ctx, phone, id2, AlterReminderParams{
		Title:  "Client Sync",
		Status: "IN_PROGRESS",
	}); err != nil {
		t.Fatalf("AlterReminder failed: %v", err)
	}

	// 3. Mute item (from, to) & global DND
	muteFrom := time.Date(2026, 12, 22, 13, 0, 0, 0, loc)
	muteTo := time.Date(2026, 12, 22, 16, 0, 0, 0, loc)
	if err := store.MuteReminder(ctx, phone, id1, muteFrom, muteTo); err != nil {
		t.Fatalf("MuteReminder failed: %v", err)
	}
	active, _ := store.ListActiveReminders(ctx, phone)
	if len(active) != 2 || !isWithinMuteWindow(active[0].MutedFrom, active[0].MutedTo, from1) {
		t.Fatalf("expected muted window on #%d", id1)
	}
	if err := store.SetGlobalDND(ctx, phone, muteFrom, muteTo); err != nil {
		t.Fatalf("SetGlobalDND failed: %v", err)
	}
	if !store.IsGlobalDNDActive(phone, from1) {
		t.Fatalf("expected global DND active")
	}

	// 4. Single-date reminder fires ONCE (MaxRepeats=1) and marks DONE (no 3x repeat)
	singleID, _, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:    phone,
		Title:    "One-time ping",
		RemindAt: now.Add(-1 * time.Minute),
	})
	if err != nil {
		t.Fatalf("CreateSchedule single failed: %v", err)
	}
	due, _ := store.GetDueReminders(ctx, now)
	if len(due) != 1 || due[0].ID != singleID {
		t.Fatalf("expected single due reminder #%d, got %#v", singleID, due)
	}
	if err := store.AdvanceReminderAfterSend(ctx, due[0], now, 5*time.Minute, loc); err != nil {
		t.Fatalf("AdvanceReminderAfterSend single failed: %v", err)
	}
	dueAfter, _ := store.GetDueReminders(ctx, now.Add(10*time.Minute))
	if len(dueAfter) != 0 {
		t.Fatalf("single-shot reminder should NOT repeat, got %#v", dueAfter)
	}

	// 5. Daily recurring reminder advances to next day automatically (zero AI calls)
	dailyFrom := time.Date(2026, 12, 22, 8, 30, 0, 0, loc)
	dailyID, _, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:        phone,
		Title:        "Daily Standup",
		ItemType:     "HABIT",
		ScheduleFrom: &dailyFrom,
		RemindAt:     dailyFrom,
		Recurrence:   "DAILY",
	})
	if err != nil {
		t.Fatalf("CreateSchedule daily failed: %v", err)
	}
	dueDaily, _ := store.GetDueReminders(ctx, now)
	if len(dueDaily) != 1 || dueDaily[0].ID != dailyID {
		t.Fatalf("expected daily due reminder #%d, got %#v", dailyID, dueDaily)
	}
	if err := store.AdvanceReminderAfterSend(ctx, dueDaily[0], now, 5*time.Minute, loc); err != nil {
		t.Fatalf("AdvanceReminderAfterSend daily failed: %v", err)
	}
	remList, _ := store.ListActiveReminders(ctx, phone)
	foundNextDay := false
	for _, r := range remList {
		if r.ID == dailyID && r.RemindAt.In(loc).Day() == 23 {
			foundNextDay = true
		}
	}
	if !foundNextDay {
		t.Fatalf("expected daily reminder #%d to advance to Dec 23", dailyID)
	}

	// 6. Stale one-time reminder (>2h old) expires automatically instead of firing days late
	zombieID, _, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:    phone,
		Title:    "Old missed meeting",
		RemindAt: now.Add(-10 * time.Hour),
	})
	if err != nil {
		t.Fatalf("CreateSchedule zombie failed: %v", err)
	}
	expiredCount, err := store.ExpireStaleReminders(ctx, now, 2*time.Hour, loc)
	if err != nil || expiredCount != 1 {
		t.Fatalf("expected 1 expired stale reminder, got %d (err=%v)", expiredCount, err)
	}
	_ = zombieID

	// 7. Delete reminder & task
	if err := store.DeleteReminder(ctx, phone, id2); err != nil {
		t.Fatalf("DeleteReminder failed: %v", err)
	}
	tID, err := store.CreateTask(ctx, phone, "Client deliverable", "TASK", "2026-12-22", "IN_PROGRESS", "NONE", nil, nil)
	if err != nil || tID <= 0 {
		t.Fatalf("CreateTask failed: %v", err)
	}
	if err := store.DeleteTask(ctx, phone, tID); err != nil {
		t.Fatalf("DeleteTask failed: %v", err)
	}
}

func TestZeroCostNaturalActionsAndGeminiThinkingZero(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "zerocost_test.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	store, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}

	loc := time.FixedZone("IST", 5*3600+30*60)
	svc := NewAssistantService(im, store, AssistantConfig{
		Location: loc,
		Debounce: 0,
	})
	ctx := context.Background()
	phone := "919360406137"
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, loc)

	// Casual greeting & ack handled at 0 API cost
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "Heyyy", now); !ok || reply == "" {
		t.Fatalf("expected zero-cost greeting reply, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "Thanks!", now); !ok || reply != "Anytime." {
		t.Fatalf("expected zero-cost thanks reply, got ok=%v reply=%q", ok, reply)
	}

	// Natural #ID actions: snooze, mute, unmute, done, delete, dnd
	remID, _, err := store.CreateSchedule(ctx, CreateScheduleParams{
		Phone:    phone,
		Title:    "Sync with Priyal",
		RemindAt: now.Add(30 * time.Minute),
	})
	if err != nil {
		t.Fatalf("CreateSchedule failed: %v", err)
	}

	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "find Priyal", now); !ok || !strings.Contains(reply, "Sync with Priyal") {
		t.Fatalf("expected zero-cost find match, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "snooze #1 for 20 minutes", now); !ok || !strings.Contains(reply, "Snoozed #1") {
		t.Fatalf("expected zero-cost snooze, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "mute #1 for 2 hours", now); !ok || !strings.Contains(reply, "Muted #1") {
		t.Fatalf("expected zero-cost mute, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "unmute #1", now); !ok || !strings.Contains(reply, "Unmuted #1") {
		t.Fatalf("expected zero-cost unmute, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "dnd for 1 hour", now); !ok || !strings.Contains(reply, "Focus DND") {
		t.Fatalf("expected zero-cost dnd, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "dnd off", now); !ok || !strings.Contains(reply, "cleared") {
		t.Fatalf("expected zero-cost dnd off, got ok=%v reply=%q", ok, reply)
	}
	if reply, ok := svc.tryZeroCostNaturalAction(ctx, phone, "delete #1", now); !ok || !strings.Contains(reply, "Removed #1") {
		t.Fatalf("expected zero-cost delete, got ok=%v reply=%q", ok, reply)
	}
	_ = remID

	// Complex natural-language scheduling must still go to AI
	if _, ok := svc.tryZeroCostNaturalAction(ctx, phone, "Schedule meeting tomorrow 2:30 PM to 3:30 PM", now); ok {
		t.Fatalf("complex scheduling should fall through to AI, not fast-path")
	}

	// Verify thinkingBudget: 0 is sent for gemini-2.5-flash
	var capturedThinking float64 = -1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]interface{}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gc := body["generationConfig"].(map[string]interface{})
		tc := gc["thinkingConfig"].(map[string]interface{})
		capturedThinking = tc["thinkingBudget"].(float64)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"reply\":\"Scheduled.\",\"actions\":[]}"}]}}]}`))
	}))
	defer srv.Close()

	client := NewAIClient("gemini", "", "", []string{"k1"}, "gemini-2.5-flash", "", "", loc)
	client.geminiBaseURL = srv.URL
	if _, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-22 10:00", Timezone: "Asia/Kolkata", UserMessage: "Schedule meeting"}); err != nil {
		t.Fatalf("Analyze failed: %v", err)
	}
	if capturedThinking != 0 {
		t.Fatalf("expected thinkingBudget=0 for gemini-2.5-flash, got %v", capturedThinking)
	}
}

func TestGeminiCooldownOn403(t *testing.T) {
	var hits []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k := r.Header.Get("x-goog-api-key")
		hits = append(hits, k)
		if k == "dead-key" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"status":"PERMISSION_DENIED"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"reply\":\"Hi!\",\"actions\":[]}"}]}}]}`))
	}))
	defer srv.Close()

	loc := time.FixedZone("IST", 5*3600+30*60)
	client := NewAIClient("gemini", "", "", []string{"dead-key", "good-key"}, "gemini-3.5-flash-lite", "", "", loc)
	client.geminiBaseURL = srv.URL

	for i := 0; i < 3; i++ {
		if _, err := client.Analyze(context.Background(), AIContextPayload{NowLocal: "2026-12-21 23:25", Timezone: "Asia/Kolkata", UserMessage: "Hi"}); err != nil {
			t.Fatalf("Analyze %d failed: %v", i, err)
		}
	}

	deadHits := 0
	for _, h := range hits {
		if h == "dead-key" {
			deadHits++
		}
	}
	if deadHits != 1 {
		t.Fatalf("expected dead-key to be cooled down after 1st 403 (hits=%v)", hits)
	}
}

func TestMemoryRecallUpdateAndDeepHistory(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "memory_test.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	store, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}

	ctx := context.Background()
	phone := "919360406137"
	loc := time.FixedZone("IST", 5*3600+30*60)

	// Turn 1 discusses CybeRisk pricing, followed by 24 unrelated turns (50 total messages > old 40 cap).
	if err := store.AppendChatTurn(ctx, phone, "Let's set CybeRisk pricing to $2,500/month", "Got it, $2,500/month for CybeRisk."); err != nil {
		t.Fatalf("AppendChatTurn initial failed: %v", err)
	}
	for i := 0; i < 24; i++ {
		if err := store.AppendChatTurn(ctx, phone, "Unrelated check-in", "All good."); err != nil {
			t.Fatalf("AppendChatTurn %d failed: %v", i, err)
		}
	}

	allHist, err := store.GetRecentHistory(ctx, phone, 100)
	if err != nil || len(allHist) != 50 {
		t.Fatalf("expected 50 retained messages, got %d (err=%v)", len(allHist), err)
	}

	oldNoteID, err := store.AddNote(ctx, phone, "CybeRisk retainer is $2,500/month")
	if err != nil {
		t.Fatalf("AddNote old failed: %v", err)
	}
	recentNoteID, err := store.AddNote(ctx, phone, "Preferred coffee is black americano")
	if err != nil {
		t.Fatalf("AddNote recent failed: %v", err)
	}

	svc := NewAssistantService(im, store, AssistantConfig{Location: loc})
	receipts := svc.applyActions(ctx, phone, time.Now().In(loc), nil, nil, []Note{{ID: oldNoteID, Content: "CybeRisk retainer is $2,500/month"}}, []AIAction{
		{Type: "update_note", ID: oldNoteID, Content: "CybeRisk retainer is $3,000/month starting Q1"},
	})
	if len(receipts) != 1 || !strings.Contains(receipts[0], "Updated memory") {
		t.Fatalf("unexpected update_note receipts: %#v", receipts)
	}

	recalledNotes, recalledHist, err := store.RecallRelevantMemory(ctx, phone, "What was the CybeRisk retainer pricing?", map[int64]bool{recentNoteID: true}, 20, 5, 5)
	if err != nil {
		t.Fatalf("RecallRelevantMemory failed: %v", err)
	}
	if len(recalledNotes) != 1 || !strings.Contains(recalledNotes[0].Content, "$3,000/month") {
		t.Fatalf("expected updated CybeRisk note in recall, got %#v", recalledNotes)
	}
	if len(recalledHist) < 1 || !strings.Contains(recalledHist[0].Content, "CybeRisk") {
		t.Fatalf("expected older CybeRisk chat turn in recall, got %#v", recalledHist)
	}

	prompt := buildAssistantUserPrompt(AIContextPayload{
		NowLocal:        "2026-12-23 09:00:00 +05:30 (Wednesday)",
		Timezone:        "Asia/Kolkata",
		UserMessage:     "Remind me what we decided for CybeRisk",
		History:         allHist[len(allHist)-4:],
		RecentNotes:     []Note{{ID: recentNoteID, Content: "Preferred coffee is black americano"}},
		RecalledNotes:   recalledNotes,
		RecalledHistory: recalledHist,
	}, loc)
	for _, want := range []string{"<recalled_memory>", "Relevant Older Memory Notes:", "Relevant Past Discussion Snippets:", "$3,000/month"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("missing %q in prompt:\n%s", want, prompt)
		}
	}
}

func TestDiscussionQueriesReachAI(t *testing.T) {
	for _, q := range []string{
		"What is our plan for launching the beta?",
		"What did we discuss about CybeRisk notes?",
		"Should I change my pricing strategy today?",
		"Remember that I prefer morning deep work blocks",
	} {
		if isScheduleOrListQuery(q) {
			t.Fatalf("conversational/memory message %q should go to AI, not schedule fast-path", q)
		}
	}
	for _, listQ := range []string{"List my Schedule for Today", "Show my notes", "What are my tasks?"} {
		if !isScheduleOrListQuery(listQ) {
			t.Fatalf("expected %q to still match schedule/list fast-path", listQ)
		}
	}

	sys := buildAssistantSystemPrompt("", "")
	for _, want := range []string{"second brain", "update_note", "add_note", "session_summary", "note_type"} {
		if !strings.Contains(sys, want) {
			t.Fatalf("expected %q in system prompt", want)
		}
	}
}

func TestOKFStructuredMemoryAndSystem1System2Routing(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "okf_routing_test.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	store, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewAssistantStore failed: %v", err)
	}

	ctx := context.Background()
	phone := "919360406137"
	loc := time.FixedZone("IST", 5*3600+30*60)

	// Upsert OKF note twice with same title updates in place instead of duplicating.
	id1, updated1, err := store.UpsertMemoryNote(ctx, phone, "PROJECT", "CybeRisk Retainer", "cyberisk, pricing", "Initial quote $2,500/month")
	if err != nil || updated1 || id1 <= 0 {
		t.Fatalf("expected initial insert, got id=%d updated=%v err=%v", id1, updated1, err)
	}
	id2, updated2, err := store.UpsertMemoryNote(ctx, phone, "PROJECT", "cyberisk retainer", "cyberisk, pricing, q1", "Finalized at $3,000/month")
	if err != nil || !updated2 || id2 != id1 {
		t.Fatalf("expected in-place update on matching title, got id=%d (want %d) updated=%v err=%v", id2, id1, updated2, err)
	}

	if err := store.SetSessionSummary(ctx, phone, "Aligned on CybeRisk Q1 retainer at $3,000/month."); err != nil {
		t.Fatalf("SetSessionSummary failed: %v", err)
	}
	sum, err := store.GetSessionSummary(ctx, phone)
	if err != nil || !strings.Contains(sum, "$3,000/month") {
		t.Fatalf("unexpected session summary: %q (err=%v)", sum, err)
	}

	idx, err := store.ListMemoryIndex(ctx, phone, 50)
	if err != nil || len(idx) != 1 || idx[0].NoteType != "PROJECT" || !strings.EqualFold(idx[0].Title, "CybeRisk Retainer") {
		t.Fatalf("unexpected OKF memory index: %#v (err=%v)", idx, err)
	}

	prompt := buildAssistantUserPrompt(AIContextPayload{
		NowLocal:       "2026-12-23 09:00:00 +05:30 (Wednesday)",
		Timezone:       "Asia/Kolkata",
		UserMessage:    "How should we structure the SLA?",
		SessionSummary: sum,
		MemoryIndex:    idx,
		RecentNotes:    []Note{{ID: id1, NoteType: "PROJECT", Title: "CybeRisk Retainer", Tags: "cyberisk, pricing, q1", Content: "Finalized at $3,000/month"}},
	}, loc)
	for _, want := range []string{"Memory Index (OKF Concepts):", "#1 [PROJECT] CybeRisk Retainer", "Session Summary:", "Aligned on CybeRisk"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("missing %q in prompt:\n%s", want, prompt)
		}
	}

	// Verify System-1 vs System-2 local intent routing.
	if requiresDeepReasoning("Remind me at 6pm to call Raj") {
		t.Fatalf("simple reminder should route to fast System-1 model")
	}
	if !requiresDeepReasoning("Should I launch CybeRisk as a monthly retainer or project-based pricing?") {
		t.Fatalf("strategy question should route to System-2 reasoning model")
	}

	// Verify AIClient calls reasoning model on DeepReasoning=true and falls back to fast model on error.
	var hitPaths []string
	failReasoning := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitPaths = append(hitPaths, r.URL.Path)
		if failReasoning && strings.Contains(r.URL.Path, "gemini-3.5-flash:") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":404,"message":"not found"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"reply\":\"Here is a sharp breakdown.\",\"session_summary\":\"Discussed SLA options.\",\"actions\":[]}"}]}}]}`))
	}))
	defer srv.Close()

	client := NewAIClient("gemini", "", "", []string{"k1"}, "gemini-3.5-flash-lite", "", "", loc)
	client.SetGeminiReasoningModel("gemini-3.5-flash")
	client.geminiBaseURL = srv.URL

	// Case 1: DeepReasoning=true tries gemini-3.5-flash, falls back to gemini-3.5-flash-lite on 404.
	resp, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 09:00", Timezone: "Asia/Kolkata", UserMessage: "How should we price this?", DeepReasoning: true})
	if err != nil || resp.SessionSummary != "Discussed SLA options." {
		t.Fatalf("expected fallback success with session_summary, got resp=%#v err=%v", resp, err)
	}
	if len(hitPaths) != 2 || !strings.Contains(hitPaths[0], "gemini-3.5-flash:") || !strings.Contains(hitPaths[1], "gemini-3.5-flash-lite:") {
		t.Fatalf("unexpected fallback model sequence: %v", hitPaths)
	}

	// Case 2: DeepReasoning=true succeeds directly on reasoning model when available.
	hitPaths = nil
	failReasoning = false
	if _, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 09:00", Timezone: "Asia/Kolkata", UserMessage: "How should we price this?", DeepReasoning: true}); err != nil {
		t.Fatalf("reasoning model call failed: %v", err)
	}
	if len(hitPaths) != 1 || !strings.Contains(hitPaths[0], "gemini-3.5-flash:") {
		t.Fatalf("expected single call to reasoning model, got %v", hitPaths)
	}
}

func TestReadOnlyMainAccountAndMCPServer(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dbPath := filepath.Join(t.TempDir(), "readonly_mcp_test.db")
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
	mStore, err := NewMonitorStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewMonitorStore failed: %v", err)
	}
	hub := NewInboxHub()
	loc := time.FixedZone("IST", 5*3600+30*60)
	svc := NewAssistantService(im, aStore, AssistantConfig{
		AllowedPhones: []string{"919360406137"},
		Location:      loc,
	})
	mon := NewMonitorService(mStore, hub, im, svc)
	im.monitor = mon
	svc.SetMonitor(mon)

	im.EnsureReadOnlyInstance("Bhuvi", "ro-secret-key")
	bhuviWM := im.GetInstance("Bhuvi")
	if bhuviWM == nil || !bhuviWM.IsReadOnly() {
		t.Fatalf("expected Bhuvi instance to be strictly read-only")
	}
	if _, err := bhuviWM.SendTextMessage("919360406137", "should fail"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("expected SendTextMessage on read-only Bhuvi to fail, got err=%v", err)
	}
	if got := svc.findConnectedInstance(); got != nil {
		t.Fatalf("expected findConnectedInstance to skip read-only instance")
	}

	ctx := context.Background()
	msg1 := InboxMessage{
		InstanceName: "Bhuvi",
		MessageID:    "wa-msg-101",
		ChatJID:      "919876543210@s.whatsapp.net",
		SenderJID:    "919876543210@s.whatsapp.net",
		SenderPhone:  "919876543210",
		SenderName:   "Priyal",
		MessageType:  "text",
		Body:         "Urgent: need the CybeRisk invoice today",
		Timestamp:    time.Now().UTC(),
	}
	id1, inserted, err := mStore.SaveInboxMessage(ctx, msg1)
	if err != nil || !inserted || id1 <= 0 {
		t.Fatalf("SaveInboxMessage failed: id=%d inserted=%v err=%v", id1, inserted, err)
	}
	// Duplicate message_id is ignored safely.
	_, dupInserted, err := mStore.SaveInboxMessage(ctx, msg1)
	if err != nil || dupInserted {
		t.Fatalf("expected duplicate message to be skipped, inserted=%v err=%v", dupInserted, err)
	}

	// Rule matching & smart urgent detection
	ruleID, err := mStore.AddRule(ctx, MonitorRule{
		InstanceName:    "Bhuvi",
		RuleType:        "KEYWORD",
		Pattern:         "invoice",
		Action:          "ALERT_AND_REMIND",
		RemindDelayMins: 20,
	})
	if err != nil || ruleID <= 0 {
		t.Fatalf("AddRule failed: id=%d err=%v", ruleID, err)
	}
	matched, reason, delay := mon.matchAlertTrigger(ctx, msg1)
	if !matched || !strings.Contains(reason, "invoice") || delay != 20 {
		t.Fatalf("expected rule match with 20m delay, got matched=%v reason=%q delay=%d", matched, reason, delay)
	}

	// AuthMiddleware: read-only key can read inbox & status, CANNOT send or mutate rules.
	r := gin.New()
	apiGroup := r.Group("/api/v1")
	apiGroup.Use(AuthMiddleware("admin-global-key", im))
	apiGroup.GET("/instances/:name/status", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	apiGroup.POST("/instances/:name/send/text", func(c *gin.Context) {
		if wm := im.GetInstance(c.Param("name")); wm != nil && wm.IsReadOnly() {
			c.JSON(http.StatusForbidden, gin.H{"error": "read-only"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	apiGroup.GET("/inbox/messages", func(c *gin.Context) {
		msgs, _ := mStore.ListInboxMessages(c.Request.Context(), InboxFilter{InstanceName: c.GetString("auth_readonly_instance"), Limit: 10})
		c.JSON(http.StatusOK, gin.H{"data": msgs})
	})
	apiGroup.POST("/monitor/rules", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })

	mcpSvc := &MCPService{
		db:             im.db,
		isSQLite:       im.isSQLite,
		monitorStore:   mStore,
		assistantStore: aStore,
		hub:            hub,
		im:             im,
		assistant:      svc,
		defaultInst:    "Bhuvi",
	}
	r.POST("/mcp", AuthMiddleware("admin-global-key", im), BuildHTTPMCPHandler(mcpSvc))

	// 1. Read-only key GET /api/v1/inbox/messages -> 200
	reqInbox := httptest.NewRequest(http.MethodGet, "/api/v1/inbox/messages", nil)
	reqInbox.Header.Set("apikey", "ro-secret-key")
	wInbox := httptest.NewRecorder()
	r.ServeHTTP(wInbox, reqInbox)
	if wInbox.Code != http.StatusOK || !strings.Contains(wInbox.Body.String(), "CybeRisk invoice") {
		t.Fatalf("expected 200 with saved message, got code=%d body=%s", wInbox.Code, wInbox.Body.String())
	}

	// 2. Read-only key POST /api/v1/instances/Bhuvi/send/text -> 403
	reqSendRO := httptest.NewRequest(http.MethodPost, "/api/v1/instances/Bhuvi/send/text", strings.NewReader(`{"phone":"919360406137","message":"hi"}`))
	reqSendRO.Header.Set("apikey", "ro-secret-key")
	wSendRO := httptest.NewRecorder()
	r.ServeHTTP(wSendRO, reqSendRO)
	if wSendRO.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for read-only key send attempt, got %d", wSendRO.Code)
	}

	// 3. Even global admin key POST /api/v1/instances/Bhuvi/send/text -> 403
	reqSendAdmin := httptest.NewRequest(http.MethodPost, "/api/v1/instances/Bhuvi/send/text", strings.NewReader(`{"phone":"919360406137","message":"hi"}`))
	reqSendAdmin.Header.Set("apikey", "admin-global-key")
	wSendAdmin := httptest.NewRecorder()
	r.ServeHTTP(wSendAdmin, reqSendAdmin)
	if wSendAdmin.Code != http.StatusForbidden {
		t.Fatalf("expected 403 even for admin key sending on read-only Bhuvi, got %d", wSendAdmin.Code)
	}

	// 4. Read-only key POST /api/v1/monitor/rules -> 403
	reqRuleRO := httptest.NewRequest(http.MethodPost, "/api/v1/monitor/rules", strings.NewReader(`{}`))
	reqRuleRO.Header.Set("apikey", "ro-secret-key")
	wRuleRO := httptest.NewRecorder()
	r.ServeHTTP(wRuleRO, reqRuleRO)
	if wRuleRO.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for read-only key rule write, got %d", wRuleRO.Code)
	}

	// 5. MCP HTTP tool call: watch_realtime_messages receives real-time InboxHub publish!
	go func() {
		time.Sleep(40 * time.Millisecond)
		msg2 := msg1
		msg2.ID = 2
		msg2.MessageID = "wa-msg-102"
		msg2.Body = "Live realtime message!"
		hub.Publish(msg2)
	}()
	watchBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"watch_realtime_messages","arguments":{"instance":"Bhuvi","timeout_seconds":2}}}`
	reqWatch := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(watchBody))
	reqWatch.Header.Set("apikey", "ro-secret-key")
	wWatch := httptest.NewRecorder()
	r.ServeHTTP(wWatch, reqWatch)
	if wWatch.Code != http.StatusOK || !strings.Contains(wWatch.Body.String(), "Live realtime message!") {
		t.Fatalf("expected real-time MCP watch result, got code=%d body=%s", wWatch.Code, wWatch.Body.String())
	}

	// 6. Read-only key cannot invoke send_wingman_alert via MCP, while admin key can create_wingman_reminder.
	sendAlertBody := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"send_wingman_alert","arguments":{"message":"hi"}}}`
	reqAlertRO := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(sendAlertBody))
	reqAlertRO.Header.Set("apikey", "ro-secret-key")
	wAlertRO := httptest.NewRecorder()
	r.ServeHTTP(wAlertRO, reqAlertRO)
	if !strings.Contains(wAlertRO.Body.String(), `"isError":true`) {
		t.Fatalf("expected isError:true for read-only caller calling send_wingman_alert, got %s", wAlertRO.Body.String())
	}

	remBody := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"create_wingman_reminder","arguments":{"title":"Reply to Priyal","delay_minutes":10}}}`
	reqRemAdmin := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(remBody))
	reqRemAdmin.Header.Set("apikey", "admin-global-key")
	wRemAdmin := httptest.NewRecorder()
	r.ServeHTTP(wRemAdmin, reqRemAdmin)
	if wRemAdmin.Code != http.StatusOK || !strings.Contains(wRemAdmin.Body.String(), "scheduled") {
		t.Fatalf("expected create_wingman_reminder success, got code=%d body=%s", wRemAdmin.Code, wRemAdmin.Body.String())
	}
}

func TestResolveDatabaseConfigPostgresPooler(t *testing.T) {
	drv, dsn, isSQLite := resolveDatabaseConfig("postgresql://user:pass@ep-aged-thunder-pooler.c-5.aws.neon.tech/neondb?sslmode=require")
	if drv != "pgx" || isSQLite {
		t.Fatalf("expected pgx non-sqlite, got drv=%q isSQLite=%v", drv, isSQLite)
	}
	if !strings.Contains(dsn, "default_query_exec_mode=simple_protocol") {
		t.Fatalf("expected simple_protocol in pooled DSN, got %q", dsn)
	}

	drv2, dsn2, isSQLite2 := resolveDatabaseConfig("sqlite://./flarenet.db")
	if drv2 != "sqlite" || !isSQLite2 || !strings.Contains(dsn2, "journal_mode(WAL)") {
		t.Fatalf("unexpected sqlite config: drv=%q isSQLite=%v dsn=%q", drv2, isSQLite2, dsn2)
	}
}

func TestMultiModelAndOpenRouterFallback(t *testing.T) {
	loc := time.FixedZone("IST", 5*3600+30*60)
	ctx := context.Background()

	// 1. Gemini multi-model fallback: primary 429 -> falls back to gemini-3.1-flash-lite.
	var gemHits []string
	gemSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gemHits = append(gemHits, r.URL.Path)
		if strings.Contains(r.URL.Path, "gemini-3.5-flash-lite:") {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":429,"message":"rate limit"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"reply\":\"Backup Gemini worked.\",\"actions\":[]}"}]}}]}`))
	}))
	defer gemSrv.Close()

	c1 := NewAIClient("gemini", "", "", []string{"k1"}, "gemini-3.5-flash-lite", "", "", loc)
	c1.geminiBaseURL = gemSrv.URL
	c1.SetGeminiFallbackModels([]string{"gemini-3.1-flash-lite", "gemini-flash-lite-latest"})
	resp1, err := c1.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 10:00", Timezone: "Asia/Kolkata", UserMessage: "Hi"})
	if err != nil || resp1.Reply != "Backup Gemini worked." {
		t.Fatalf("expected Gemini multi-model fallback success, got resp=%#v err=%v", resp1, err)
	}
	if len(gemHits) < 2 || !strings.Contains(gemHits[len(gemHits)-1], "gemini-3.1-flash-lite:") {
		t.Fatalf("expected fallback to gemini-3.1-flash-lite, hits=%v", gemHits)
	}

	// 2. Cross-provider failover: Gemini 503 -> OpenRouter (:free) retries without response_format on 400 and wraps prose.
	deadGem := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":503,"message":"unavailable"}}`))
	}))
	defer deadGem.Close()

	orAttempts := 0
	orSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orAttempts++
		var req map[string]interface{}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if _, hasRF := req["response_format"]; hasRF {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"response_format not supported"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"Sure, here is the JSON:\n{\"reply\":\"OpenRouter saved the day.\",\"actions\":[]}"}}]}`))
	}))
	defer orSrv.Close()

	c2 := NewAIClient("gemini", "", "", []string{"k1"}, "gemini-3.5-flash-lite", "", "", loc)
	c2.geminiBaseURL = deadGem.URL
	c2.SetGeminiFallbackModels(nil)
	c2.ConfigureOpenRouter([]string{"or-key-1"}, "openrouter/free")
	c2.openrouterBaseURL = orSrv.URL

	resp2, err := c2.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 10:00", Timezone: "Asia/Kolkata", UserMessage: "Help me brainstorm"})
	if err != nil || resp2.Reply != "OpenRouter saved the day." || orAttempts != 2 {
		t.Fatalf("expected OpenRouter failover success (2 attempts), got resp=%#v err=%v attempts=%d", resp2, err, orAttempts)
	}
}

func TestCustomMultiModelRoundRobinAndGeminiFallback(t *testing.T) {
	loc := time.FixedZone("IST", 5*3600+30*60)
	ctx := context.Background()

	var customModelsHit []string
	failAllCustom := false
	customSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]interface{}
		_ = json.NewDecoder(r.Body).Decode(&req)
		m, _ := req["model"].(string)
		customModelsHit = append(customModelsHit, m)
		if failAllCustom {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"down"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"{\"reply\":\"From ` + m + `\",\"actions\":[]}"}}]}`))
	}))
	defer customSrv.Close()

	gemFallbackHit := false
	gemSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gemFallbackHit = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"reply\":\"Gemini fallback worked.\",\"actions\":[]}"}]}}]}`))
	}))
	defer gemSrv.Close()

	client := NewAIClient("nvidia", "", "", []string{"gem-k1"}, "gemini-3.5-flash-lite", "", "", loc)
	client.geminiBaseURL = gemSrv.URL
	client.SetGeminiFallbackModels(nil)
	client.ConfigureCustomOpenAI(customSrv.URL, "nvapi-test", "nvidia/nemotron-3.5-super-vl-120b-a12b,nvidia/nemotron-3.5-lightning-30b-a3b")

	order := client.providerOrder()
	if len(order) != 2 || order[0] != "custom" || order[1] != "gemini" {
		t.Fatalf("expected [custom gemini] provider order, got %v", order)
	}

	// Call 1 & Call 2 alternate across the two NVIDIA models in round-robin.
	r1, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 10:20", Timezone: "Asia/Kolkata", UserMessage: "Hi"})
	if err != nil {
		t.Fatalf("call 1 failed: %v", err)
	}
	r2, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 10:20", Timezone: "Asia/Kolkata", UserMessage: "Hi"})
	if err != nil {
		t.Fatalf("call 2 failed: %v", err)
	}
	if len(customModelsHit) != 2 || customModelsHit[0] == customModelsHit[1] || r1.Reply == r2.Reply {
		t.Fatalf("expected round-robin across 2 NVIDIA models, hits=%v replies=(%q, %q)", customModelsHit, r1.Reply, r2.Reply)
	}

	// When both NVIDIA models fail, it falls back cleanly to Gemini.
	failAllCustom = true
	r3, err := client.Analyze(ctx, AIContextPayload{NowLocal: "2026-12-23 10:20", Timezone: "Asia/Kolkata", UserMessage: "Hi"})
	if err != nil || !gemFallbackHit || r3.Reply != "Gemini fallback worked." {
		t.Fatalf("expected Gemini fallback when NVIDIA fails, got resp=%#v gemHit=%v err=%v", r3, gemFallbackHit, err)
	}
}

func TestMonitorIgnoresOwnWingManAlertsNoLoop(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "noloop_test.db")
	im, err := NewInstanceManager("sqlite://" + dbPath)
	if err != nil {
		t.Fatalf("NewInstanceManager failed: %v", err)
	}
	defer func() {
		_ = im.container.Close()
		_ = im.db.Close()
	}()

	mStore, err := NewMonitorStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewMonitorStore failed: %v", err)
	}
	im.mu.Lock()
	im.instances["WingMan"] = &WhatsAppManager{
		instanceName: "WingMan",
		connectedJID: "917806906137:2@s.whatsapp.net",
		im:           im,
	}
	im.mu.Unlock()

	mon := NewMonitorService(mStore, NewInboxHub(), im, nil)
	if !mon.isOwnInstanceOrEcho("917806906137", "Got it — payment recorded.") {
		t.Fatalf("expected WingMan's own connected phone to be ignored so alert loops cannot happen")
	}
	if !mon.isOwnInstanceOrEcho("919999999999", "🔔 *Bhuvi Alert (DM)*\nFrom: *917806906137*\npayment") {
		t.Fatalf("expected alert echo body to be ignored")
	}
	if mon.isOwnInstanceOrEcho("919876543210", "Urgent: please send the payment invoice") {
		t.Fatalf("did not expect real external sender to be ignored")
	}
}

func TestMainAccountConversationsLabelsAndMandatorySendApproval(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "convo_labels_approval.db")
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
	mStore, err := NewMonitorStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewMonitorStore failed: %v", err)
	}

	// Mock AI server for auto-labeling chats from prior conversation
	labelSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"label\":\"Team\",\"priority\":\"HIGH\",\"tags\":\"engineering, deploy\",\"summary\":\"Engineering deployment & sprint coordination group\"}"}]}}]}`))
	}))
	defer labelSrv.Close()

	loc := time.FixedZone("IST", 5*3600+30*60)
	svc := NewAssistantService(im, aStore, AssistantConfig{
		AllowedPhones: []string{"919360406137"},
		AIProvider:    "gemini",
		GeminiAPIKeys: []string{"test-key"},
		GeminiModel:   "gemini-3.5-flash-lite",
		Location:      loc,
	})
	svc.ai.geminiBaseURL = labelSrv.URL
	mon := NewMonitorService(mStore, NewInboxHub(), im, svc)
	im.monitor = mon
	svc.SetMonitor(mon)
	im.EnsureReadOnlyInstance("Bhuvi", "ro-key")

	ctx := context.Background()
	now := time.Now().UTC()

	// Seed Main Account conversations: 1 group (R-CRQ) and 1 DM (Priyal)
	_, _, _ = mStore.SaveInboxMessage(ctx, InboxMessage{
		InstanceName: "Bhuvi", MessageID: "g1", ChatJID: "120363406485985417@g.us", ChatName: "R-CRQ™",
		SenderPhone: "919111111111", SenderName: "Gokul", IsGroup: true, MessageType: "text",
		Body: "Deploy build pushed to staging", Timestamp: now.Add(-10 * time.Minute),
	})
	_, _, _ = mStore.SaveInboxMessage(ctx, InboxMessage{
		InstanceName: "Bhuvi", MessageID: "g2", ChatJID: "120363406485985417@g.us", ChatName: "R-CRQ™",
		SenderPhone: "919222222222", SenderName: "Kamal", IsGroup: true, MessageType: "text",
		Body: "Check the CI logs before prod", Timestamp: now.Add(-8 * time.Minute),
	})
	_, _, _ = mStore.SaveInboxMessage(ctx, InboxMessage{
		InstanceName: "Bhuvi", MessageID: "d1", ChatJID: "919876543210@s.whatsapp.net", ChatName: "Priyal",
		SenderPhone: "919876543210", SenderName: "Priyal", IsGroup: false, MessageType: "text",
		Body: "Can we finalize the CybeRisk security audit scope?", Timestamp: now.Add(-5 * time.Minute),
	})

	// 1. Read conversation by group name at any time
	convo, chatMeta, err := mStore.GetChatConversation(ctx, "Bhuvi", "R-CRQ", 10)
	if err != nil || chatMeta == nil || len(convo) != 2 || convo[0].Body != "Deploy build pushed to staging" {
		t.Fatalf("expected R-CRQ conversation thread, got len=%d meta=%#v err=%v", len(convo), chatMeta, err)
	}

	// 2. Auto-label chats based on previous conversation
	labeled, err := mon.AutoLabelChats(ctx, "Bhuvi", "R-CRQ", 5)
	if err != nil || len(labeled) != 1 || labeled[0].Label != "Team" || labeled[0].Priority != "HIGH" {
		t.Fatalf("expected auto-label Team/HIGH for R-CRQ, got %#v (err=%v)", labeled, err)
	}

	// Manual set_chat_label action via WingMan
	labelReceipts := svc.applyActions(ctx, "919360406137", now.In(loc), nil, nil, nil, []AIAction{
		{Type: "set_chat_label", TitleMatch: "Priyal", ItemType: "Client", Priority: "HIGH", Tags: "cyberisk, audit", Content: "Security audit client contact"},
	})
	if len(labelReceipts) != 1 || !strings.Contains(labelReceipts[0], "Client") {
		t.Fatalf("unexpected set_chat_label receipts: %#v", labelReceipts)
	}

	// Verify prompt exposes both <main_account_chats> and <main_account_inbox>
	chatsDir, _ := mStore.ListChatLabels(ctx, "Bhuvi", "", 20)
	prompt := buildAssistantUserPrompt(AIContextPayload{
		NowLocal:      "2026-12-23 18:10:00 +05:30 (Wednesday)",
		Timezone:      "Asia/Kolkata",
		UserMessage:   "What did Priyal say?",
		ChatDirectory: chatsDir,
		RecentInbox:   convo,
	}, loc)
	for _, want := range []string{"<main_account_chats>", "[GROUP | Team | HIGH", "R-CRQ™", "<main_account_inbox>", "Deploy build pushed to staging"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("missing %q in prompt:\n%s", want, prompt)
		}
	}

	// 3. Propose outbound message -> resolves Priyal -> requires mandatory user approval
	propReceipts := svc.applyActions(ctx, "919360406137", now.In(loc), nil, nil, nil, []AIAction{
		{Type: "propose_outbound_message", TitleMatch: "Priyal", Content: "Hi Priyal, let's lock the CybeRisk audit scope tomorrow at 11 AM.", Reason: "Schedule confirmation"},
	})
	if len(propReceipts) != 1 || !strings.Contains(propReceipts[0], "Approval required") || !strings.Contains(propReceipts[0], "919876543210") {
		t.Fatalf("unexpected propose_outbound_message receipts: %#v", propReceipts)
	}

	// Plain "ok" must NOT accidentally send third-party message!
	if _, handled := svc.tryHandlePendingSendApproval(ctx, nil, "919360406137", "ok"); handled {
		t.Fatalf("plain 'ok' must never approve a third-party outbound message")
	}

	// Explicit reject cancels pending #1
	rejReply, handled := svc.tryHandlePendingSendApproval(ctx, nil, "919360406137", "reject #1")
	if !handled || !strings.Contains(rejReply, "Cancelled") {
		t.Fatalf("expected reject #1 to cancel pending message, got handled=%v reply=%q", handled, rejReply)
	}

	// Explicit approve #2 passes approval gate (and refuses read-only Bhuvi since WingMan isn't connected in unit test)
	ps2, err := mStore.CreatePendingSend(ctx, "919360406137", "919876543210", "Priyal", "Confirmed for 11 AM.", "Follow-up")
	if err != nil || ps2.ID != 2 {
		t.Fatalf("CreatePendingSend 2 failed: %#v err=%v", ps2, err)
	}
	appReply, handled := svc.tryHandlePendingSendApproval(ctx, nil, "919360406137", "approve #2")
	if !handled || !strings.Contains(appReply, "WingMan sender instance is not connected") {
		t.Fatalf("expected approve #2 to reach WingMan sender guard, got handled=%v reply=%q", handled, appReply)
	}

	// MCP send_wingman_alert refuses third-party numbers without propose_wingman_message approval
	mcpSvc := &MCPService{monitorStore: mStore, assistantStore: aStore, im: im, assistant: svc, defaultInst: "Bhuvi"}
	alertRes, isErr := mcpSvc.executeTool(ctx, "send_wingman_alert", map[string]interface{}{"phone": "919876543210", "message": "unapproved"}, false)
	if !isErr || !strings.Contains(alertRes, "propose_wingman_message") {
		t.Fatalf("expected send_wingman_alert to block third-party send without approval, got isErr=%v res=%q", isErr, alertRes)
	}
}

func TestContinuous24x7ContextAnalyzerAndIsFromMeCapture(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "continuous_context_24x7.db")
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
	mStore, err := NewMonitorStore(im.db, im.isSQLite)
	if err != nil {
		t.Fatalf("NewMonitorStore failed: %v", err)
	}

	aiCalls := 0
	ctxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiCalls++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"{\"label\":\"Client\",\"priority\":\"HIGH\",\"tags\":\"acme, contract, renewal\",\"summary\":\"Acme renewal & Q1 rollout discussion\",\"context_digest\":\"Acme confirmed $5k Q1 renewal; Owner promised final PDF by Friday.\",\"memory_facts\":[{\"note_type\":\"PROJECT\",\"title\":\"Acme Q1 Renewal\",\"tags\":\"acme, contract\",\"content\":\"Acme confirmed $5,000 Q1 renewal; Owner (Bhuvi) is sending the final PDF by Friday.\"}]}"}]}}]}`))
	}))
	defer ctxSrv.Close()

	loc := time.FixedZone("IST", 5*3600+30*60)
	svc := NewAssistantService(im, aStore, AssistantConfig{
		AllowedPhones: []string{"919360406137"},
		AIProvider:    "gemini",
		GeminiAPIKeys: []string{"test-key"},
		GeminiModel:   "gemini-3.5-flash-lite",
		Location:      loc,
	})
	svc.ai.geminiBaseURL = ctxSrv.URL

	im.mu.Lock()
	im.instances["Bhuvi"] = &WhatsAppManager{
		instanceName: "Bhuvi",
		connectedJID: "919360406137:1@s.whatsapp.net",
		readOnly:     true,
		im:           im,
	}
	im.instances["WingMan"] = &WhatsAppManager{
		instanceName: "WingMan",
		connectedJID: "917806906137:2@s.whatsapp.net",
		readOnly:     false,
		im:           im,
	}
	im.mu.Unlock()

	mon := NewMonitorService(mStore, NewInboxHub(), im, svc)
	im.monitor = mon
	svc.SetMonitor(mon)

	// 1. Bhuvi's own IsFromMe replies to external contacts must NOT be blocked by isOwnInstanceOrEcho,
	//    while WingMan's messages and direct WingMan chat JIDs remain ignored to prevent loops.
	if mon.isOwnInstanceOrEcho("919360406137", "Sure, I will send the Acme PDF by Friday.") {
		t.Fatalf("expected read-only Main Account Bhuvi replies (IsFromMe) to be captured, not ignored")
	}
	if !mon.isOwnInstanceOrEcho("917806906137", "Any WingMan bot reply") {
		t.Fatalf("expected WingMan bot instance messages to remain ignored")
	}
	if !mon.isBotChatJID("917806906137@s.whatsapp.net") || mon.isBotChatJID("919555000111@s.whatsapp.net") {
		t.Fatalf("expected isBotChatJID to match only WingMan JID")
	}

	ctx := context.Background()
	now := time.Now().UTC()
	_, _, _ = mStore.SaveInboxMessage(ctx, InboxMessage{
		InstanceName: "Bhuvi", MessageID: "c1", ChatJID: "919555000111@s.whatsapp.net", ChatName: "Acme CEO",
		SenderPhone: "919555000111", SenderName: "Arjun", IsFromMe: false, MessageType: "text",
		Body: "Let's lock the $5k Q1 renewal today.", Timestamp: now.Add(-4 * time.Minute),
	})
	id2, _, _ := mStore.SaveInboxMessage(ctx, InboxMessage{
		InstanceName: "Bhuvi", MessageID: "c2", ChatJID: "919555000111@s.whatsapp.net", ChatName: "Acme CEO",
		SenderPhone: "919360406137", SenderName: "Bhuvi", IsFromMe: true, MessageType: "text",
		Body: "Agreed — sending the final PDF by Friday.", Timestamp: now.Add(-2 * time.Minute),
	})

	// 2. Startup / continuous pending analysis processes backlog once and records last_analyzed_msg_id
	analyzed, err := mon.AnalyzeAllPending(ctx, "Bhuvi", 10)
	if err != nil || len(analyzed) != 1 {
		t.Fatalf("expected 1 analyzed chat, got %d err=%v", len(analyzed), err)
	}
	if analyzed[0].LastAnalyzedMsgID != id2 || !strings.Contains(analyzed[0].ContextDigest, "$5k Q1 renewal") {
		t.Fatalf("unexpected analyzed label/digest: %#v", analyzed[0])
	}

	// Verify durable fact synced to OKF ai_notes memory
	notes, err := aStore.ListMemoryIndex(ctx, "919360406137", 10)
	if err != nil || len(notes) != 1 || notes[0].Title != "Acme Q1 Renewal" {
		t.Fatalf("expected OKF memory note synced from conversation analysis, got %#v err=%v", notes, err)
	}

	// 3. Re-running AnalyzeAllPending when no new messages exist skips redundant LLM calls
	analyzedAgain, err := mon.AnalyzeAllPending(ctx, "Bhuvi", 10)
	if err != nil || len(analyzedAgain) != 0 || aiCalls != 1 {
		t.Fatalf("expected 0 pending chats and 1 total AI call, got pending=%d aiCalls=%d err=%v", len(analyzedAgain), aiCalls, err)
	}

	// 4. Verify <main_account_chats> prompt and MCP get_all_conversation_context expose ContextDigest
	chatsDir, _ := mStore.ListChatLabels(ctx, "Bhuvi", "", 20)
	prompt := buildAssistantUserPrompt(AIContextPayload{ChatDirectory: chatsDir}, loc)
	if !strings.Contains(prompt, "Context: Acme confirmed $5k Q1 renewal") {
		t.Fatalf("expected <main_account_chats> prompt to include ContextDigest:\n%s", prompt)
	}
	mcpSvc := &MCPService{monitorStore: mStore, assistantStore: aStore, im: im, assistant: svc, defaultInst: "Bhuvi"}
	mcpRes, isErr := mcpSvc.executeTool(ctx, "get_all_conversation_context", map[string]interface{}{"chat": "Acme"}, true)
	if isErr || !strings.Contains(mcpRes, "Acme confirmed $5k Q1 renewal") {
		t.Fatalf("expected MCP get_all_conversation_context to return digest, got isErr=%v res=%q", isErr, mcpRes)
	}
}
