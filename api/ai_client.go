package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type AIAction struct {
	Type         string `json:"type"`
	Target       string `json:"target,omitempty"` // reminder | task | note | schedule
	ID           int64  `json:"id,omitempty"`
	Title        string `json:"title,omitempty"`
	Content      string `json:"content,omitempty"`
	ItemType     string `json:"item_type,omitempty"`     // MEETING | TASK | REMINDER | HABIT | FOLLOWUP
	Status       string `json:"status,omitempty"`        // PENDING | IN_PROGRESS | COMPLETED | CANCELLED
	Recurrence   string `json:"recurrence,omitempty"`    // NONE | DAILY | WEEKDAYS | WEEKLY | MONTHLY
	ScheduleFrom string `json:"schedule_from,omitempty"` // YYYY-MM-DD HH:MM
	ScheduleTo   string `json:"schedule_to,omitempty"`   // YYYY-MM-DD HH:MM
	LocalTime    string `json:"local_time,omitempty"`    // alert time YYYY-MM-DD HH:MM
	DelayMinutes int    `json:"delay_minutes,omitempty"`
	RemindAt     string `json:"remind_at,omitempty"`
	MuteFrom     string `json:"mute_from,omitempty"` // YYYY-MM-DD HH:MM
	MuteTo       string `json:"mute_to,omitempty"`   // YYYY-MM-DD HH:MM
	Minutes      int    `json:"minutes,omitempty"`
	Urgent       bool   `json:"urgent,omitempty"` // true = repeat 3x every 5m until ack
	DueDate      string `json:"due_date,omitempty"`
	TitleMatch   string `json:"title_match,omitempty"`
}

type AIActionResponse struct {
	Reply   string     `json:"reply"`
	Actions []AIAction `json:"actions"`
}

type AIContextPayload struct {
	NowLocal        string
	Timezone        string
	UserMessage     string
	CorrectiveNote  string
	OmitState       bool
	History         []ChatMessage
	RecalledHistory []ChatMessage
	Reminders       []Reminder
	OpenTasks       []Task
	RecentNotes     []Note
	RecalledNotes   []Note
	SkillMarkdown   string
	CustomPersona   string
}

type AIClient struct {
	httpClient    *http.Client
	provider      string // auto, ollama, gemini, groq
	ollamaURL     string
	ollamaModel   string
	geminiKeys    []string
	geminiRR      uint64
	geminiCoolMu  sync.RWMutex
	geminiCoolTil map[string]time.Time
	geminiModel   string
	geminiBaseURL string
	groqKey       string
	groqModel     string
	loc           *time.Location
}

func parseAPIKeyList(values ...string) []string {
	seen := make(map[string]struct{})
	var keys []string
	for _, raw := range values {
		fields := strings.FieldsFunc(raw, func(r rune) bool {
			return r == ',' || r == '\n' || r == '\r' || r == ';'
		})
		for _, k := range fields {
			k = strings.TrimSpace(k)
			if k == "" {
				continue
			}
			if _, exists := seen[k]; !exists {
				seen[k] = struct{}{}
				keys = append(keys, k)
			}
		}
	}
	return keys
}

func NewAIClient(provider, ollamaURL, ollamaModel string, geminiKeys []string, geminiModel, groqKey, groqModel string, loc *time.Location) *AIClient {
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" {
		provider = "auto"
	}
	if strings.TrimSpace(ollamaModel) == "" {
		ollamaModel = "llama3:latest"
	}
	if strings.TrimSpace(geminiModel) == "" {
		geminiModel = "gemini-3.5-flash-lite"
	}
	if strings.TrimSpace(groqModel) == "" {
		groqModel = "llama-3.3-70b-versatile"
	}
	if loc == nil {
		loc = time.UTC
	}
	return &AIClient{
		httpClient:    &http.Client{Timeout: 90 * time.Second},
		provider:      provider,
		ollamaURL:     strings.TrimRight(strings.TrimSpace(ollamaURL), "/"),
		ollamaModel:   strings.TrimSpace(ollamaModel),
		geminiKeys:    parseAPIKeyList(geminiKeys...),
		geminiCoolTil: make(map[string]time.Time),
		geminiModel:   strings.TrimSpace(geminiModel),
		geminiBaseURL: "https://generativelanguage.googleapis.com",
		groqKey:       strings.TrimSpace(groqKey),
		groqModel:     strings.TrimSpace(groqModel),
		loc:           loc,
	}
}

func (c *AIClient) IsConfigured() bool {
	return c.ollamaURL != "" || len(c.geminiKeys) > 0 || c.groqKey != ""
}

func (c *AIClient) GeminiKeyCount() int {
	return len(c.geminiKeys)
}

func (c *AIClient) providerOrder() []string {
	switch c.provider {
	case "ollama":
		return c.appendFallbacks([]string{"ollama"})
	case "gemini":
		return c.appendFallbacks([]string{"gemini"})
	case "groq":
		return c.appendFallbacks([]string{"groq"})
	default: // auto: prefer Gemini when keys exist, otherwise Ollama/Groq
		var order []string
		if len(c.geminiKeys) > 0 {
			order = append(order, "gemini")
		}
		if c.ollamaURL != "" {
			order = append(order, "ollama")
		}
		if c.groqKey != "" {
			order = append(order, "groq")
		}
		return order
	}
}

func (c *AIClient) appendFallbacks(primary []string) []string {
	seen := map[string]bool{}
	var order []string
	for _, p := range primary {
		if c.hasProvider(p) && !seen[p] {
			seen[p] = true
			order = append(order, p)
		}
	}
	for _, p := range []string{"gemini", "groq", "ollama"} {
		if c.hasProvider(p) && !seen[p] {
			seen[p] = true
			order = append(order, p)
		}
	}
	return order
}

func (c *AIClient) hasProvider(p string) bool {
	switch p {
	case "ollama":
		return c.ollamaURL != ""
	case "gemini":
		return len(c.geminiKeys) > 0
	case "groq":
		return c.groqKey != ""
	default:
		return false
	}
}

func (c *AIClient) Analyze(ctx context.Context, payload AIContextPayload) (*AIActionResponse, error) {
	if !c.IsConfigured() {
		return nil, errors.New("no AI provider configured (set GEMINI_API_KEYS, GROQ_API_KEY, or OLLAMA_URL)")
	}

	systemPrompt := buildAssistantSystemPrompt(payload.SkillMarkdown, payload.CustomPersona)
	userPrompt := buildAssistantUserPrompt(payload, c.loc)

	var lastErr error
	for _, p := range c.providerOrder() {
		var resp *AIActionResponse
		var err error
		switch p {
		case "ollama":
			resp, err = retryWithBackoff(ctx, []time.Duration{1 * time.Second}, func() (*AIActionResponse, error) {
				return c.callOllama(ctx, systemPrompt, userPrompt)
			})
		case "gemini":
			resp, err = c.callGeminiRoundRobin(ctx, systemPrompt, userPrompt)
		case "groq":
			resp, err = retryWithBackoff(ctx, []time.Duration{1 * time.Second}, func() (*AIActionResponse, error) {
				return c.callGroq(ctx, systemPrompt, userPrompt)
			})
		}
		if err == nil {
			return resp, nil
		}
		lastErr = err
		fmt.Printf("[AI] Provider %s failed: %v\n", p, err)
	}

	if lastErr == nil {
		lastErr = errors.New("no eligible AI provider available")
	}
	return nil, lastErr
}

func retryWithBackoff[T any](ctx context.Context, waits []time.Duration, fn func() (T, error)) (T, error) {
	var zero T
	res, err := fn()
	if err == nil {
		return res, nil
	}
	var retriable *retriableAIError
	if !errors.As(err, &retriable) {
		return zero, err
	}

	for _, w := range waits {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After(w):
		}
		res, err = fn()
		if err == nil {
			return res, nil
		}
		if !errors.As(err, &retriable) {
			return zero, err
		}
	}
	return zero, err
}

type retriableAIError struct {
	err error
}

func (e *retriableAIError) Error() string { return e.err.Error() }
func (e *retriableAIError) Unwrap() error { return e.err }

func isRetriableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= 500
}

func (c *AIClient) callOllama(ctx context.Context, systemPrompt, userPrompt string) (*AIActionResponse, error) {
	url := c.ollamaURL + "/api/chat"

	reqBody := map[string]interface{}{
		"model":  c.ollamaModel,
		"stream": false,
		"format": "json",
		"options": map[string]interface{}{
			"temperature": 0.15,
		},
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &retriableAIError{err: err}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("ollama HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		if isRetriableStatus(resp.StatusCode) {
			return nil, &retriableAIError{err: err}
		}
		return nil, err
	}

	var parsed struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("ollama decode error: %w", err)
	}
	if strings.TrimSpace(parsed.Message.Content) == "" {
		return nil, errors.New("ollama returned empty message content")
	}

	return parseAIActionResponse(parsed.Message.Content)
}

func (c *AIClient) isKeyCooledDown(key string, now time.Time) bool {
	c.geminiCoolMu.RLock()
	until, ok := c.geminiCoolTil[key]
	c.geminiCoolMu.RUnlock()
	return ok && now.Before(until)
}

func (c *AIClient) cooldownKey(key string, d time.Duration) {
	c.geminiCoolMu.Lock()
	c.geminiCoolTil[key] = time.Now().Add(d)
	c.geminiCoolMu.Unlock()
}

func (c *AIClient) callGeminiRoundRobin(ctx context.Context, systemPrompt, userPrompt string) (*AIActionResponse, error) {
	n := len(c.geminiKeys)
	if n == 0 {
		return nil, errors.New("no Gemini API keys configured")
	}

	now := time.Now()
	start := int((atomic.AddUint64(&c.geminiRR, 1) - 1) % uint64(n))
	var lastErr error
	sawRetriable := false
	attempted := 0

	for i := 0; i < n; i++ {
		idx := (start + i) % n
		key := c.geminiKeys[idx]
		if c.isKeyCooledDown(key, now) {
			continue
		}
		attempted++
		resp, err := c.callGeminiWithKey(ctx, key, systemPrompt, userPrompt)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		var retriable *retriableAIError
		if errors.As(err, &retriable) {
			sawRetriable = true
		} else if strings.Contains(err.Error(), "HTTP 403") || strings.Contains(err.Error(), "HTTP 401") {
			c.cooldownKey(key, 30*time.Minute)
		}
		fmt.Printf("[AI] Gemini key #%d/%d failed (%v), rotating...\n", idx+1, n, err)
	}

	// If all keys were cooled down, try the full pool once anyway.
	if attempted == 0 {
		for i := 0; i < n; i++ {
			idx := (start + i) % n
			resp, err := c.callGeminiWithKey(ctx, c.geminiKeys[idx], systemPrompt, userPrompt)
			if err == nil {
				return resp, nil
			}
			lastErr = err
		}
	}

	if sawRetriable {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(1500 * time.Millisecond):
		}
		idx := int((atomic.AddUint64(&c.geminiRR, 1) - 1) % uint64(n))
		if resp, err := c.callGeminiWithKey(ctx, c.geminiKeys[idx], systemPrompt, userPrompt); err == nil {
			return resp, nil
		} else {
			lastErr = err
		}
	}

	return nil, lastErr
}

func (c *AIClient) callGeminiWithKey(ctx context.Context, apiKey, systemPrompt, userPrompt string) (*AIActionResponse, error) {
	base := strings.TrimRight(c.geminiBaseURL, "/")
	if base == "" {
		base = "https://generativelanguage.googleapis.com"
	}
	url := fmt.Sprintf("%s/v1beta/models/%s:generateContent", base, c.geminiModel)

	genCfg := map[string]interface{}{
		"temperature":      0.35,
		"maxOutputTokens":  2048,
		"responseMimeType": "application/json",
	}
	if strings.Contains(strings.ToLower(c.geminiModel), "2.5") {
		genCfg["thinkingConfig"] = map[string]interface{}{
			"thinkingBudget": 0,
		}
	}

	reqBody := map[string]interface{}{
		"systemInstruction": map[string]interface{}{
			"parts": []map[string]string{{"text": systemPrompt}},
		},
		"contents": []map[string]interface{}{
			{
				"role":  "user",
				"parts": []map[string]string{{"text": userPrompt}},
			},
		},
		"generationConfig": genCfg,
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", apiKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &retriableAIError{err: err}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("gemini HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		if isRetriableStatus(resp.StatusCode) {
			return nil, &retriableAIError{err: err}
		}
		return nil, err
	}

	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("gemini decode error: %w", err)
	}
	if len(parsed.Candidates) == 0 || len(parsed.Candidates[0].Content.Parts) == 0 {
		return nil, errors.New("gemini returned empty candidates")
	}

	return parseAIActionResponse(parsed.Candidates[0].Content.Parts[0].Text)
}

func (c *AIClient) callGroq(ctx context.Context, systemPrompt, userPrompt string) (*AIActionResponse, error) {
	url := "https://api.groq.com/openai/v1/chat/completions"

	reqBody := map[string]interface{}{
		"model":       c.groqModel,
		"temperature": 0.3,
		"response_format": map[string]string{
			"type": "json_object",
		},
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.groqKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &retriableAIError{err: err}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("groq HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		if isRetriableStatus(resp.StatusCode) {
			return nil, &retriableAIError{err: err}
		}
		return nil, err
	}

	var parsed struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("groq decode error: %w", err)
	}
	if len(parsed.Choices) == 0 {
		return nil, errors.New("groq returned empty choices")
	}

	return parseAIActionResponse(parsed.Choices[0].Message.Content)
}

func parseAIActionResponse(raw string) (*AIActionResponse, error) {
	cleaned := strings.TrimSpace(raw)
	if strings.HasPrefix(cleaned, "```") {
		cleaned = strings.TrimPrefix(cleaned, "```json")
		cleaned = strings.TrimPrefix(cleaned, "```")
		cleaned = strings.TrimSuffix(cleaned, "```")
		cleaned = strings.TrimSpace(cleaned)
	}

	var out AIActionResponse
	if err := json.Unmarshal([]byte(cleaned), &out); err != nil {
		return nil, fmt.Errorf("invalid AI JSON (%w): %s", err, cleaned)
	}
	out.Reply = strings.TrimSpace(out.Reply)
	if out.Reply == "" {
		out.Reply = "Done."
	}
	return &out, nil
}

func buildAssistantSystemPrompt(skillMarkdown, customPersona string) string {
	base := `You are WingMan, a sharp, reliable personal AI assistant, thinking partner, and persistent second brain communicating inside WhatsApp (text-only).
You are not only for schedules and reminders—the user discusses ideas, work, projects, decisions, preferences, personal thoughts, and general questions with you and relies on your long-term memory.

Strict truthfulness & style rules:
- Be natural, human, and adaptive: keep quick confirmations brief (1 short sentence), and give thoughtful, structured, substantive responses when discussing ideas, plans, problems, or questions. Use WhatsApp formatting (*bold*, _italic_, "• " bullets) cleanly; never use # headings or markdown tables.
- NEVER claim you saved, created, altered, deleted, completed, or muted anything unless you emit the corresponding action object in "actions".
- NEVER echo raw internal XML tags or labels like "id=", "alert_at=", "due=" verbatim unless presenting clean human bullets (e.g. "#3 • 2:00 PM – 3:00 PM — Design Review").
- NEVER fabricate past discussions, memories, dates, or IDs not present in Recent Conversation, Memory Notes, or Recalled Past Context.
- On casual/social turns (e.g. "Hey", "Superb", "Awesome", "Thank you", "Ok"), reply in 1 short sentence WITHOUT repeating saved items or robotic filler.

Memory & Discussion Capabilities:
- Long-Term Memory ("add_note", "update_note", "delete_item" target "note"):
  * Proactively save durable facts, preferences, decisions, people/project context, goals, and takeaways worth remembering beyond the current chat via "add_note" (concise, self-contained statements)—and whenever the user says "remember...", "note that...", or shares important context.
  * When previously saved facts or decisions change, update the existing note via "update_note" (or "alter_item" with "target": "note", "id", "content") instead of creating duplicates.
  * For pure brainstorming, advice, Q&A, or general discussion where nothing needs to be persisted or scheduled, engage naturally and return "actions": [].

Scheduling & Task Capabilities:
- Distinguish Tasks vs Timed Schedules/Reminders:
  * "add_task": deliverables/EOD work without a specific alert time (can include optional "item_type", "status", "due_date", "schedule_from", "schedule_to", "recurrence").
  * "create_schedule" / "create_reminder": timed events or alerts with "schedule_from" (and optional "schedule_to"), "local_time" (alert time; defaults to 15m before "schedule_from" for MEETING, or exact time for REMINDER/HABIT), "item_type" (MEETING|REMINDER|HABIT|FOLLOWUP), "recurrence" (NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY), and "urgent" (only true if user asks for repeating/persistent alerts; default false = 1 clean alert).
- Use "alter_item" to modify any existing schedule/reminder/task/note (title, content, time, from/to, status=IN_PROGRESS|COMPLETED|CANCELLED, item_type, recurrence).
- Use "delete_item" (or "cancel_reminder" / "delete_task" / "delete_note") when the user asks to remove/delete/cancel an item by id or title_match.
- Use "mute_item" (with id/title_match + mute_from & mute_to, or minutes) to mute a specific item, "unmute_item" to unmute it, and "mute_all" / "unmute_all" for Focus/DND mode.

You MUST respond with valid JSON matching this schema:
{
  "reply": "string — natural WhatsApp message for the user",
  "actions": [
    // Memory:
    // {"type": "add_note", "content": "concise self-contained fact, preference, decision, or context"}
    // {"type": "update_note", "id": 12, "title_match": "optional", "content": "updated full fact"}
    // Create Schedule / Reminder / Task:
    // {"type": "create_schedule", "title": "...", "item_type": "MEETING|REMINDER|HABIT|FOLLOWUP", "status": "PENDING", "schedule_from": "YYYY-MM-DD HH:MM", "schedule_to": "optional YYYY-MM-DD HH:MM", "local_time": "optional alert YYYY-MM-DD HH:MM", "recurrence": "NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY", "urgent": false}
    // {"type": "create_reminder", "title": "...", "local_time": "YYYY-MM-DD HH:MM", "delay_minutes": 0, "recurrence": "NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY", "urgent": false}
    // {"type": "add_task", "title": "...", "item_type": "TASK|FOLLOWUP|HABIT", "status": "PENDING|IN_PROGRESS", "due_date": "YYYY-MM-DD or empty", "schedule_from": "optional", "schedule_to": "optional", "recurrence": "NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY"}
    // Alter:
    // {"type": "alter_item", "target": "reminder|task|note", "id": 12, "title_match": "optional", "title": "optional", "content": "optional for note", "item_type": "optional", "status": "optional PENDING|IN_PROGRESS|COMPLETED|CANCELLED", "schedule_from": "optional", "schedule_to": "optional", "local_time": "optional", "recurrence": "optional", "due_date": "optional"}
    // {"type": "snooze_reminder", "id": 12, "title_match": "optional", "minutes": 15}
    // {"type": "complete_task", "id": 5, "title_match": "optional"}
    // Delete:
    // {"type": "delete_item", "target": "reminder|task|note", "id": 12, "title_match": "optional"}
    // {"type": "clear_all_reminders"}
    // {"type": "dismiss_active_reminders"}
    // Mute:
    // {"type": "mute_item", "target": "reminder|task", "id": 12, "title_match": "optional", "mute_from": "YYYY-MM-DD HH:MM", "mute_to": "YYYY-MM-DD HH:MM", "minutes": 0}
    // {"type": "unmute_item", "target": "reminder|task", "id": 12, "title_match": "optional"}
    // {"type": "mute_all", "mute_from": "optional", "mute_to": "optional", "minutes": 0}
    // {"type": "unmute_all"}
  ]
}

Critical rules:
- Use 24-hour local times ("YYYY-MM-DD HH:MM") relative to Current Local Time (or "delay_minutes" / "minutes"). Never schedule a new non-recurring item in the past.
- For daily/fixed everyday reminders (e.g. "every day at 8 AM", "daily standup 10:00-10:15"), set "recurrence": "DAILY" (or "WEEKDAYS" for Mon-Fri).

Examples:
User: "We decided to price the CybeRisk retainer at $2,500/month and Priyal leads security audits."
{"reply": "Got it — locked into memory that *CybeRisk* retainer pricing is *$2,500/month* and *Priyal* leads security audits. Want to map out the proposal terms next?", "actions": [{"type": "add_note", "content": "CybeRisk retainer pricing is $2,500/month; Priyal leads security audits."}]}

User: "Should I launch the beta to 10 users first or go public?"
{"reply": "Start with *10 users* for 1–2 weeks:\n• Faster feedback loops without noisy support load\n• You can fix onboarding friction before public launch\n• Early adopters give sharper testimonials\n\nWho are the first 3–5 people you'd invite?", "actions": []}

User: "Schedule design review tomorrow 2:30 PM to 3:30 PM, type Meeting" (Now: 2026-12-21 22:55)
{"reply": "Scheduled *Design review* tomorrow *2:30 PM – 3:30 PM* with a *2:15 PM* reminder.", "actions": [{"type": "create_schedule", "title": "Design review", "item_type": "MEETING", "status": "PENDING", "schedule_from": "2026-12-22 14:30", "schedule_to": "2026-12-22 15:30", "local_time": "2026-12-22 14:15"}]}

User: "Remind me every day at 8:30 AM to review client emails"
{"reply": "Set a *daily* reminder at *8:30 AM* to review client emails.", "actions": [{"type": "create_reminder", "title": "Review client emails", "item_type": "HABIT", "local_time": "2026-12-22 08:30", "recurrence": "DAILY"}]}

User: "Mute #4 from tomorrow 9 AM to 6 PM"
{"reply": "Muted #4 from tomorrow 9:00 AM to 6:00 PM.", "actions": [{"type": "mute_item", "target": "reminder", "id": 4, "mute_from": "2026-12-22 09:00", "mute_to": "2026-12-22 18:00"}]}

User: "Change #2 status to In Progress"
{"reply": "Updated #2 to *In Progress*.", "actions": [{"type": "alter_item", "target": "task", "id": 2, "status": "IN_PROGRESS"}]}`

	var b strings.Builder
	b.WriteString(base)
	if strings.TrimSpace(skillMarkdown) != "" {
		b.WriteString("\n\n<executive_skill_playbook>\n")
		b.WriteString(strings.TrimSpace(skillMarkdown))
		b.WriteString("\n</executive_skill_playbook>")
	}
	if strings.TrimSpace(customPersona) != "" {
		b.WriteString("\n\nAdditional persona instructions:\n")
		b.WriteString(strings.TrimSpace(customPersona))
	}
	return b.String()
}

func buildAssistantUserPrompt(p AIContextPayload, loc *time.Location) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Current Local Time: %s (%s)\n\n", p.NowLocal, p.Timezone)

	if !p.OmitState {
		b.WriteString("<current_database_state>\n")
		b.WriteString("Active Schedules & Reminders:\n")
		if len(p.Reminders) == 0 {
			b.WriteString("  (none)\n")
		} else {
			for _, r := range p.Reminders {
				window := r.RemindAt.In(loc).Format("2006-01-02 15:04")
				if r.ScheduleFrom != nil {
					window = r.ScheduleFrom.In(loc).Format("2006-01-02 15:04")
					if r.ScheduleTo != nil {
						window += " -> " + r.ScheduleTo.In(loc).Format("15:04")
					}
					window += " (alert " + r.RemindAt.In(loc).Format("15:04") + ")"
				}
				muted := ""
				if r.MutedFrom != nil && r.MutedTo != nil {
					muted = fmt.Sprintf(", muted=%s..%s", r.MutedFrom.In(loc).Format("01-02 15:04"), r.MutedTo.In(loc).Format("01-02 15:04"))
				}
				fmt.Fprintf(&b, "  - id=%d, type=%s, status=%s, recurrence=%s, title=%q, time=%s%s\n",
					r.ID, r.ItemType, r.Status, r.Recurrence, r.Title, window, muted)
			}
		}

		b.WriteString("Open Tasks:\n")
		if len(p.OpenTasks) == 0 {
			b.WriteString("  (none)\n")
		} else {
			for _, t := range p.OpenTasks {
				extra := ""
				if t.DueDate != "" {
					extra += ", due=" + t.DueDate
				}
				if t.Recurrence != "" && t.Recurrence != "NONE" {
					extra += ", recurrence=" + t.Recurrence
				}
				if t.MutedFrom != nil && t.MutedTo != nil {
					extra += fmt.Sprintf(", muted=%s..%s", t.MutedFrom.In(loc).Format("01-02 15:04"), t.MutedTo.In(loc).Format("01-02 15:04"))
				}
				fmt.Fprintf(&b, "  - id=%d, type=%s, status=%s, title=%q%s\n", t.ID, t.ItemType, t.Status, t.Title, extra)
			}
		}

		b.WriteString("Memory Notes:\n")
		if len(p.RecentNotes) == 0 {
			b.WriteString("  (none)\n")
		} else {
			for _, n := range p.RecentNotes {
				dateTag := ""
				if !n.CreatedAt.IsZero() {
					dateTag = fmt.Sprintf(" (%s)", n.CreatedAt.In(loc).Format("2006-01-02"))
				}
				fmt.Fprintf(&b, "  - id=%d%s, content=%q\n", n.ID, dateTag, n.Content)
			}
		}
		b.WriteString("</current_database_state>\n\n")
	}

	if !p.OmitState && (len(p.RecalledNotes) > 0 || len(p.RecalledHistory) > 0) {
		b.WriteString("<recalled_memory>\n")
		if len(p.RecalledNotes) > 0 {
			b.WriteString("Relevant Older Memory Notes:\n")
			for _, n := range p.RecalledNotes {
				dateTag := ""
				if !n.CreatedAt.IsZero() {
					dateTag = fmt.Sprintf(" (%s)", n.CreatedAt.In(loc).Format("2006-01-02"))
				}
				fmt.Fprintf(&b, "  - id=%d%s, content=%q\n", n.ID, dateTag, n.Content)
			}
		}
		if len(p.RecalledHistory) > 0 {
			b.WriteString("Relevant Past Discussion Snippets:\n")
			for _, h := range p.RecalledHistory {
				dateTag := ""
				if !h.CreatedAt.IsZero() {
					dateTag = fmt.Sprintf("[%s] ", h.CreatedAt.In(loc).Format("2006-01-02 15:04"))
				}
				fmt.Fprintf(&b, "  %s%s: %s\n", dateTag, strings.ToUpper(h.Role), h.Content)
			}
		}
		b.WriteString("</recalled_memory>\n\n")
	}

	b.WriteString("Recent Conversation:\n")
	if len(p.History) == 0 {
		b.WriteString("(no prior messages)\n")
	} else {
		for _, h := range p.History {
			fmt.Fprintf(&b, "%s: %s\n", strings.ToUpper(h.Role), h.Content)
		}
	}

	fmt.Fprintf(&b, "\nNew User Message:\n%s\n", p.UserMessage)
	if strings.TrimSpace(p.CorrectiveNote) != "" {
		fmt.Fprintf(&b, "\nIMPORTANT CORRECTION:\n%s\n", p.CorrectiveNote)
	}
	return b.String()
}
