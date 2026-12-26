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
	NoteType     string `json:"note_type,omitempty"` // PROJECT | PERSON | DECISION | PREFERENCE | IDEA | RULE | FACT
	Scope        string `json:"scope,omitempty"`     // company | personal
	Tags         string `json:"tags,omitempty"`
	Phone           string `json:"phone,omitempty"`
	Reason          string `json:"reason,omitempty"`
	Priority        string `json:"priority,omitempty"`
	DeliverNow      *bool  `json:"deliver_now,omitempty"`
	ForwardTo       string `json:"forward_to,omitempty"`
	RequireApproval *bool  `json:"require_approval,omitempty"`
	TriggerType     string `json:"trigger_type,omitempty"`  // TEAM_REPLY | ANY_MESSAGE | TIME | HYBRID | VSTUDY_EVENT
	TriggerFilter   string `json:"trigger_filter,omitempty"`
	Condition       string `json:"condition,omitempty"`
	Goal            string `json:"goal,omitempty"`
	ScheduleExpr    string `json:"schedule_expr,omitempty"` // "DAILY 09:00", "WEEKDAYS 18:00", "WEEKLY:FRI 18:00", "EVERY 120m"
	MaxRuns         int    `json:"max_runs,omitempty"`
}

type AIActionResponse struct {
	Reply          string          `json:"reply"`
	ToolCalls      []AgentToolCall `json:"tool_calls,omitempty"`
	Actions        []AIAction      `json:"actions"`
	SessionSummary string          `json:"session_summary,omitempty"`
}

type AIContextPayload struct {
	NowLocal             string
	Timezone             string
	SpeakerPhone         string
	SpeakerName          string
	SpeakerRole          string
	IsOwner              bool
	UserMessage          string
	ToolObservations     string
	CorrectiveNote       string
	OmitState            bool
	DeepReasoning        bool
	SessionSummary       string
	History              []ChatMessage
	RecalledHistory      []ChatMessage
	Reminders            []Reminder
	RecentFiredReminders []Reminder
	OpenTasks            []Task
	MemoryIndex          []Note
	RecentNotes          []Note
	RecalledNotes        []Note
	CompanyNotes         []Note
	CompanyIndex         []Note
	TeamRoster           []TeamMember
	UnreadTeamMessages   []TeamMessage
	RecentTeamMessages   []TeamMessage
	PartnerActivity      []PartnerTurnSummary
	TeamLatestPulse      []PartnerTurnSummary
	ActiveWatchers       []TeamWatcher
	ActiveWorkflows      []AgentWorkflow
	ChatDirectory        []ChatLabel
	RecentInbox          []InboxMessage
	PendingSends         []PendingSend
	VStudyContext        string
	SkillMarkdown        string
	CustomPersona        string
}

type AIClient struct {
	httpClient           *http.Client
	provider             string // auto, round_robin, custom, cloudflare, gemini, openrouter, groq, ollama
	providerRR           uint64
	disableGemini        bool
	ollamaURL            string
	ollamaModel          string
	geminiKeys           []string
	geminiRR             uint64
	geminiCoolMu         sync.RWMutex
	geminiCoolTil        map[string]time.Time
	geminiModel          string
	geminiReasoningModel string
	geminiFallbackModels []string
	geminiBaseURL        string
	openrouterKeys       []string
	openrouterRR         uint64
	openrouterModel      string
	openrouterBaseURL    string
	groqKeys             []string
	groqRR               uint64
	groqModel            string
	groqBaseURL          string
	customURL                 string
	customKeys                []string
	customRR                  uint64
	customModels              []string
	customFastModels          []string
	customReasoningModels     []string
	customModelRR             uint64
	cloudflareURL             string
	cloudflareKeys            []string
	cloudflareRR              uint64
	cloudflareModels          []string
	cloudflareFastModels      []string
	cloudflareReasoningModels []string
	cloudflareModelRR         uint64
	loc                       *time.Location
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
		httpClient:           &http.Client{Timeout: 25 * time.Second},
		provider:             provider,
		ollamaURL:            strings.TrimRight(strings.TrimSpace(ollamaURL), "/"),
		ollamaModel:          strings.TrimSpace(ollamaModel),
		geminiKeys:           parseAPIKeyList(geminiKeys...),
		geminiCoolTil:        make(map[string]time.Time),
		geminiModel:          strings.TrimSpace(geminiModel),
		geminiFallbackModels: []string{"gemini-3.1-flash-lite", "gemini-flash-lite-latest"},
		geminiBaseURL:        "https://generativelanguage.googleapis.com",
		openrouterModel:      "openrouter/free",
		openrouterBaseURL:    "https://openrouter.ai/api/v1/chat/completions",
		groqKeys:             parseAPIKeyList(groqKey),
		groqModel:            strings.TrimSpace(groqModel),
		groqBaseURL:          "https://api.groq.com/openai/v1/chat/completions",
		loc:                  loc,
	}
}

func (c *AIClient) IsConfigured() bool {
	for _, p := range []string{"custom", "cloudflare", "gemini", "openrouter", "groq", "ollama"} {
		if c.hasProvider(p) {
			return true
		}
	}
	return false
}

func (c *AIClient) SetDisableGemini(disabled bool) {
	c.disableGemini = disabled
}

func (c *AIClient) GeminiKeyCount() int {
	return len(c.geminiKeys)
}

func (c *AIClient) SetGeminiReasoningModel(model string) {
	c.geminiReasoningModel = strings.TrimSpace(model)
}

func (c *AIClient) GeminiReasoningModel() string {
	return c.geminiReasoningModel
}

func (c *AIClient) SetGeminiFallbackModels(models []string) {
	var clean []string
	seen := make(map[string]bool)
	for _, raw := range models {
		for _, part := range strings.Split(raw, ",") {
			m := strings.TrimSpace(part)
			if m != "" && !seen[m] {
				seen[m] = true
				clean = append(clean, m)
			}
		}
	}
	c.geminiFallbackModels = clean
}

func (c *AIClient) ConfigureOpenRouter(keys []string, model string) {
	c.openrouterKeys = parseAPIKeyList(keys...)
	if strings.TrimSpace(model) != "" {
		c.openrouterModel = strings.TrimSpace(model)
	}
}

func (c *AIClient) ConfigureGroqKeys(keys []string) {
	parsed := parseAPIKeyList(keys...)
	if len(parsed) > 0 {
		c.groqKeys = parsed
	}
}

func (c *AIClient) ConfigureCustomOpenAI(endpointURL, apiKey, model string) {
	c.customURL = strings.TrimSpace(endpointURL)
	c.customKeys = parseAPIKeyList(apiKey)
	c.customModels = parseAPIKeyList(model)
}

func (c *AIClient) SetCustomModelTiers(fastModels, reasoningModels string) {
	c.customFastModels = parseAPIKeyList(fastModels)
	c.customReasoningModels = parseAPIKeyList(reasoningModels)
}

func (c *AIClient) ConfigureCloudflare(accountID, apiToken, model, overrideURL string) {
	endpoint := strings.TrimSpace(overrideURL)
	acct := strings.TrimSpace(accountID)
	if endpoint == "" && acct != "" {
		endpoint = fmt.Sprintf("https://api.cloudflare.com/client/v4/accounts/%s/ai/v1/chat/completions", acct)
	}
	if strings.TrimSpace(model) == "" {
		model = "@cf/openai/gpt-oss-120b,@cf/meta/llama-3.3-70b-instruct-fp8-fast,@cf/qwen/qwen3.8-27b"
	}
	c.cloudflareURL = endpoint
	c.cloudflareKeys = parseAPIKeyList(apiToken)
	c.cloudflareModels = parseAPIKeyList(model)
}

func (c *AIClient) SetCloudflareModelTiers(fastModels, reasoningModels string) {
	c.cloudflareFastModels = parseAPIKeyList(fastModels)
	c.cloudflareReasoningModels = parseAPIKeyList(reasoningModels)
}

func (c *AIClient) providerOrder() []string {
	switch c.provider {
	case "ollama":
		return c.appendFallbacks([]string{"ollama"})
	case "gemini":
		return c.appendFallbacks([]string{"gemini"})
	case "openrouter":
		return c.appendFallbacks([]string{"openrouter"})
	case "groq":
		return c.appendFallbacks([]string{"groq"})
	case "custom", "nvidia":
		return c.appendFallbacks([]string{"custom", "cloudflare"})
	case "cloudflare", "cf":
		return c.appendFallbacks([]string{"cloudflare", "custom"})
	case "round_robin", "roundrobin", "rr", "nvidia_cloudflare", "cloudflare_nvidia":
		return c.appendFallbacks([]string{"custom", "cloudflare"})
	default: // auto: prefer Gemini when enabled and keys exist, then OpenRouter/Groq/Custom/Cloudflare/Ollama
		var order []string
		for _, p := range []string{"gemini", "openrouter", "groq", "custom", "cloudflare", "ollama"} {
			if c.hasProvider(p) {
				order = append(order, p)
			}
		}
		return order
	}
}

// nextProviderOrder selects the provider order for a single live AI call, alternating
// between NVIDIA (custom) and Cloudflare Workers AI when round-robin mode is active.
func (c *AIClient) nextProviderOrder() []string {
	switch c.provider {
	case "round_robin", "roundrobin", "rr", "nvidia_cloudflare", "cloudflare_nvidia":
		hasCustom := c.hasProvider("custom")
		hasCF := c.hasProvider("cloudflare")
		if hasCustom && hasCF {
			now := time.Now()
			customDown := c.allModelsCooledDown("custom", appendUniqueModels(c.customModels, c.customFastModels, c.customReasoningModels), now)
			cfDown := c.allModelsCooledDown("cloudflare", appendUniqueModels(c.cloudflareModels, c.cloudflareFastModels, c.cloudflareReasoningModels), now)
			if customDown && !cfDown {
				return c.appendFallbacks([]string{"cloudflare", "custom"})
			}
			if cfDown && !customDown {
				return c.appendFallbacks([]string{"custom", "cloudflare"})
			}
			turn := atomic.AddUint64(&c.providerRR, 1) - 1
			if turn%2 == 0 {
				return c.appendFallbacks([]string{"custom", "cloudflare"})
			}
			return c.appendFallbacks([]string{"cloudflare", "custom"})
		}
		return c.providerOrder()
	default:
		return c.providerOrder()
	}
}

func (c *AIClient) allModelsCooledDown(namespace string, models []string, now time.Time) bool {
	if len(models) == 0 {
		return true
	}
	for _, m := range models {
		if !c.isKeyCooledDown(namespace, m, now) {
			return false
		}
	}
	return true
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
	for _, p := range []string{"custom", "cloudflare", "gemini", "openrouter", "groq", "ollama"} {
		if c.hasProvider(p) && !seen[p] {
			seen[p] = true
			order = append(order, p)
		}
	}
	return order
}

func appendUniqueModels(groups ...[]string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, grp := range groups {
		for _, m := range grp {
			m = strings.TrimSpace(m)
			if m != "" && !seen[m] {
				seen[m] = true
				out = append(out, m)
			}
		}
	}
	return out
}

func selectPoolModels(deepReasoning bool, generalModels, fastModels, reasoningModels []string) ([]string, bool) {
	if deepReasoning && len(reasoningModels) > 0 {
		return appendUniqueModels(reasoningModels, generalModels, fastModels), true
	}
	if !deepReasoning && len(fastModels) > 0 {
		return appendUniqueModels(fastModels, generalModels, reasoningModels), true
	}
	return appendUniqueModels(generalModels, fastModels, reasoningModels), false
}

func (c *AIClient) hasProvider(p string) bool {
	switch p {
	case "ollama":
		return c.ollamaURL != ""
	case "gemini":
		return !c.disableGemini && len(c.geminiKeys) > 0
	case "openrouter":
		return len(c.openrouterKeys) > 0
	case "groq":
		return len(c.groqKeys) > 0
	case "custom":
		return c.customURL != "" && (len(c.customModels) > 0 || len(c.customFastModels) > 0 || len(c.customReasoningModels) > 0)
	case "cloudflare":
		return c.cloudflareURL != "" && len(c.cloudflareKeys) > 0 && (len(c.cloudflareModels) > 0 || len(c.cloudflareFastModels) > 0 || len(c.cloudflareReasoningModels) > 0)
	default:
		return false
	}
}

func (c *AIClient) Analyze(ctx context.Context, payload AIContextPayload) (*AIActionResponse, error) {
	systemPrompt := buildAssistantSystemPrompt(payload.SkillMarkdown, payload.CustomPersona)
	userPrompt := buildAssistantUserPrompt(payload, c.loc)

	raw, err := c.callProviderJSON(ctx, payload.DeepReasoning, systemPrompt, userPrompt)
	if err != nil {
		return nil, err
	}
	return parseAIActionResponse(raw)
}

// AnalyzeJSON executes a raw JSON-returning prompt through the configured multi-provider failover chain.
func (c *AIClient) AnalyzeJSON(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	raw, err := c.callProviderJSON(ctx, false, systemPrompt, userPrompt)
	if err != nil {
		return "", err
	}
	return stripMarkdownJSON(raw), nil
}

func (c *AIClient) callProviderJSON(ctx context.Context, deepReasoning bool, systemPrompt, userPrompt string) (string, error) {
	if !c.IsConfigured() {
		return "", errors.New("no AI provider configured (set CUSTOM_AI_URL/KEY, CF_ACCOUNT_ID/CF_API_TOKEN, OPENROUTER_API_KEY, GROQ_API_KEY, or OLLAMA_URL)")
	}

	var lastErr error
	for _, p := range c.nextProviderOrder() {
		var raw string
		var err error
		switch p {
		case "ollama":
			raw, err = retryWithBackoff(ctx, []time.Duration{1 * time.Second}, func() (string, error) {
				return c.callOllama(ctx, systemPrompt, userPrompt)
			})
		case "gemini":
			raw, err = c.callGeminiWithFallbacks(ctx, deepReasoning, systemPrompt, userPrompt)
		case "openrouter":
			raw, err = c.callOpenRouterRoundRobin(ctx, systemPrompt, userPrompt)
		case "groq":
			raw, err = c.callGroqRoundRobin(ctx, systemPrompt, userPrompt)
		case "custom":
			raw, err = c.callCustomRoundRobin(ctx, deepReasoning, systemPrompt, userPrompt)
		case "cloudflare":
			raw, err = c.callCloudflareRoundRobin(ctx, deepReasoning, systemPrompt, userPrompt)
		}
		if err == nil {
			return raw, nil
		}
		lastErr = err
		fmt.Printf("[AI] Provider %s failed: %v\n", p, err)
	}

	if lastErr == nil {
		lastErr = errors.New("no eligible AI provider available")
	}
	return "", lastErr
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

func (c *AIClient) callOllama(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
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
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", &retriableAIError{err: err}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("ollama HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		if isRetriableStatus(resp.StatusCode) {
			return "", &retriableAIError{err: err}
		}
		return "", err
	}

	var parsed struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("ollama decode error: %w", err)
	}
	if strings.TrimSpace(parsed.Message.Content) == "" {
		return "", errors.New("ollama returned empty message content")
	}

	return parsed.Message.Content, nil
}

func (c *AIClient) isKeyCooledDown(model, key string, now time.Time) bool {
	c.geminiCoolMu.RLock()
	until, ok := c.geminiCoolTil[model+"|"+key]
	c.geminiCoolMu.RUnlock()
	return ok && now.Before(until)
}

func (c *AIClient) cooldownKey(model, key string, d time.Duration) {
	c.geminiCoolMu.Lock()
	c.geminiCoolTil[model+"|"+key] = time.Now().Add(d)
	c.geminiCoolMu.Unlock()
}

func (c *AIClient) callGeminiWithFallbacks(ctx context.Context, deepReasoning bool, systemPrompt, userPrompt string) (string, error) {
	var models []string
	seen := make(map[string]bool)
	addModel := func(m string) {
		m = strings.TrimSpace(m)
		if m != "" && !seen[m] {
			seen[m] = true
			models = append(models, m)
		}
	}

	if deepReasoning && c.geminiReasoningModel != "" && !strings.EqualFold(c.geminiReasoningModel, c.geminiModel) {
		// Give a distinct reasoning model a tight budget so a stalled model fails over fast.
		rCtx, cancel := context.WithTimeout(ctx, 14*time.Second)
		resp, err := c.callGeminiRoundRobin(rCtx, c.geminiReasoningModel, systemPrompt, userPrompt)
		cancel()
		if err == nil {
			return resp, nil
		}
		fmt.Printf("[AI] Reasoning model %s failed (%v), falling back to %s...\n", c.geminiReasoningModel, err, c.geminiModel)
		seen[c.geminiReasoningModel] = true
	}

	addModel(c.geminiModel)
	for _, fm := range c.geminiFallbackModels {
		addModel(fm)
	}

	var lastErr error
	for _, m := range models {
		resp, err := c.callGeminiRoundRobin(ctx, m, systemPrompt, userPrompt)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		fmt.Printf("[AI] Gemini model %s failed (%v), trying next fallback...\n", m, err)
	}
	return "", lastErr
}

func (c *AIClient) callGeminiRoundRobin(ctx context.Context, model, systemPrompt, userPrompt string) (string, error) {
	n := len(c.geminiKeys)
	if n == 0 {
		return "", errors.New("no Gemini API keys configured")
	}

	now := time.Now()
	start := int((atomic.AddUint64(&c.geminiRR, 1) - 1) % uint64(n))
	var lastErr error
	sawRetriable := false
	attempted := 0

	for i := 0; i < n; i++ {
		idx := (start + i) % n
		key := c.geminiKeys[idx]
		if c.isKeyCooledDown(model, key, now) {
			continue
		}
		attempted++
		callCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
		resp, err := c.callGeminiWithKey(callCtx, model, key, systemPrompt, userPrompt)
		cancel()
		if err == nil {
			return resp, nil
		}
		lastErr = err
		errStr := err.Error()
		var retriable *retriableAIError
		if errors.As(err, &retriable) {
			sawRetriable = true
			if strings.Contains(errStr, "HTTP 503") || errors.Is(err, context.DeadlineExceeded) {
				c.cooldownKey(model, key, 2*time.Minute)
			}
		} else if strings.Contains(errStr, "HTTP 403") || strings.Contains(errStr, "HTTP 401") || strings.Contains(errStr, "HTTP 404") {
			c.cooldownKey(model, key, 30*time.Minute)
		}
		fmt.Printf("[AI] Gemini key #%d/%d (%s) failed (%v), rotating...\n", idx+1, n, model, err)
		if errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return "", lastErr
		}
	}

	// If all keys were cooled down, try one key once anyway in case cooldown cleared.
	if attempted == 0 {
		idx := start % n
		callCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
		resp, err := c.callGeminiWithKey(callCtx, model, c.geminiKeys[idx], systemPrompt, userPrompt)
		cancel()
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}

	if sawRetriable && ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(800 * time.Millisecond):
		}
		idx := int((atomic.AddUint64(&c.geminiRR, 1) - 1) % uint64(n))
		callCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
		resp, err := c.callGeminiWithKey(callCtx, model, c.geminiKeys[idx], systemPrompt, userPrompt)
		cancel()
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}

	return "", lastErr
}

func (c *AIClient) callGeminiWithKey(ctx context.Context, model, apiKey, systemPrompt, userPrompt string) (string, error) {
	base := strings.TrimRight(c.geminiBaseURL, "/")
	if base == "" {
		base = "https://generativelanguage.googleapis.com"
	}
	if strings.TrimSpace(model) == "" {
		model = c.geminiModel
	}
	url := fmt.Sprintf("%s/v1beta/models/%s:generateContent", base, model)

	genCfg := map[string]interface{}{
		"temperature":      0.45,
		"maxOutputTokens":  2048,
		"responseMimeType": "application/json",
	}
	if strings.Contains(strings.ToLower(model), "2.5") {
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
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", apiKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", &retriableAIError{err: err}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("gemini HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		if isRetriableStatus(resp.StatusCode) {
			return "", &retriableAIError{err: err}
		}
		return "", err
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
		return "", fmt.Errorf("gemini decode error: %w", err)
	}
	if len(parsed.Candidates) == 0 || len(parsed.Candidates[0].Content.Parts) == 0 {
		return "", errors.New("gemini returned empty candidates")
	}

	return parsed.Candidates[0].Content.Parts[0].Text, nil
}

func (c *AIClient) callOpenRouterRoundRobin(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	n := len(c.openrouterKeys)
	if n == 0 {
		return "", errors.New("no OpenRouter API key configured")
	}
	headers := map[string]string{
		"HTTP-Referer": "https://flarenetmsg.onrender.com",
		"X-Title":      "WingMan Assistant",
	}
	start := int((atomic.AddUint64(&c.openrouterRR, 1) - 1) % uint64(n))
	var lastErr error
	for i := 0; i < n; i++ {
		key := c.openrouterKeys[(start+i)%n]
		resp, err := retryWithBackoff(ctx, []time.Duration{1 * time.Second}, func() (string, error) {
			return c.callOpenAICompat(ctx, c.openrouterBaseURL, key, c.openrouterModel, headers, systemPrompt, userPrompt, true)
		})
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	return "", lastErr
}

func (c *AIClient) callCustomRoundRobin(ctx context.Context, deepReasoning bool, systemPrompt, userPrompt string) (string, error) {
	models, priorityOrdered := selectPoolModels(deepReasoning, c.customModels, c.customFastModels, c.customReasoningModels)
	return c.callOpenAIPoolRoundRobin(ctx, "custom", c.customURL, c.customKeys, models, priorityOrdered, &c.customModelRR, &c.customRR, systemPrompt, userPrompt)
}

func (c *AIClient) callCloudflareRoundRobin(ctx context.Context, deepReasoning bool, systemPrompt, userPrompt string) (string, error) {
	if len(c.cloudflareKeys) == 0 {
		return "", errors.New("no Cloudflare API token configured")
	}
	models, priorityOrdered := selectPoolModels(deepReasoning, c.cloudflareModels, c.cloudflareFastModels, c.cloudflareReasoningModels)
	return c.callOpenAIPoolRoundRobin(ctx, "cloudflare", c.cloudflareURL, c.cloudflareKeys, models, priorityOrdered, &c.cloudflareModelRR, &c.cloudflareRR, systemPrompt, userPrompt)
}

func (c *AIClient) callOpenAIPoolRoundRobin(ctx context.Context, namespace, endpointURL string, poolKeys, models []string, priorityOrdered bool, modelRR, keyRR *uint64, systemPrompt, userPrompt string) (string, error) {
	nm := len(models)
	if nm == 0 || endpointURL == "" {
		return "", fmt.Errorf("no %s AI URL/models configured", namespace)
	}

	keys := poolKeys
	if len(keys) == 0 {
		keys = []string{""}
	}
	nk := len(keys)
	now := time.Now()
	startModel := 0
	if !priorityOrdered {
		startModel = int((atomic.AddUint64(modelRR, 1) - 1) % uint64(nm))
	}
	startKey := int((atomic.AddUint64(keyRR, 1) - 1) % uint64(nk))

	var lastErr error
	attempted := 0
	for mi := 0; mi < nm; mi++ {
		model := models[(startModel+mi)%nm]
		if c.isKeyCooledDown(namespace, model, now) {
			continue
		}
		attempted++
		for ki := 0; ki < nk; ki++ {
			key := keys[(startKey+ki)%nk]
			callCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
			resp, err := c.callOpenAICompat(callCtx, endpointURL, key, model, nil, systemPrompt, userPrompt, true)
			cancel()
			if err == nil {
				return resp, nil
			}
			lastErr = err
			errStr := err.Error()
			if errors.Is(err, context.DeadlineExceeded) || strings.Contains(errStr, "HTTP 503") || strings.Contains(errStr, "HTTP 404") || strings.Contains(errStr, "HTTP 429") {
				c.cooldownKey(namespace, model, 5*time.Minute)
			}
			fmt.Printf("[AI] %s model %s failed (%v), rotating...\n", namespace, model, err)
			if errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return "", lastErr
			}
		}
	}

	// If all models in this pool were cooled down, probe the next model once anyway.
	if attempted == 0 {
		model := models[startModel]
		key := keys[startKey]
		callCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
		resp, err := c.callOpenAICompat(callCtx, endpointURL, key, model, nil, systemPrompt, userPrompt, true)
		cancel()
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	return "", lastErr
}

func (c *AIClient) callGroqRoundRobin(ctx context.Context, systemPrompt, userPrompt string) (string, error) {
	n := len(c.groqKeys)
	if n == 0 {
		return "", errors.New("no Groq API key configured")
	}
	start := int((atomic.AddUint64(&c.groqRR, 1) - 1) % uint64(n))
	var lastErr error
	for i := 0; i < n; i++ {
		key := c.groqKeys[(start+i)%n]
		resp, err := retryWithBackoff(ctx, []time.Duration{1 * time.Second}, func() (string, error) {
			return c.callOpenAICompat(ctx, c.groqBaseURL, key, c.groqModel, nil, systemPrompt, userPrompt, true)
		})
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	return "", lastErr
}

func (c *AIClient) callOpenAICompat(ctx context.Context, endpointURL, apiKey, model string, extraHeaders map[string]string, systemPrompt, userPrompt string, useJSONFormat bool) (string, error) {
	reqBody := map[string]interface{}{
		"model":       model,
		"temperature": 0.45,
		"max_tokens":  3072,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
	}
	if useJSONFormat {
		reqBody["response_format"] = map[string]string{"type": "json_object"}
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", &retriableAIError{err: err}
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusBadRequest && useJSONFormat {
		// Some OpenRouter :free / open-weights endpoints reject response_format=json_object.
		return c.callOpenAICompat(ctx, endpointURL, apiKey, model, extraHeaders, systemPrompt, userPrompt, false)
	}
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("provider (%s) HTTP %d: %s", model, resp.StatusCode, strings.TrimSpace(string(raw)))
		if isRetriableStatus(resp.StatusCode) {
			return "", &retriableAIError{err: err}
		}
		return "", err
	}

	var parsed struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("openai-compat decode error: %w", err)
	}
	if len(parsed.Choices) == 0 || strings.TrimSpace(parsed.Choices[0].Message.Content) == "" {
		return "", errors.New("provider returned empty choices")
	}

	return parsed.Choices[0].Message.Content, nil
}

func stripMarkdownJSON(raw string) string {
	cleaned := strings.TrimSpace(raw)
	for {
		start := strings.Index(cleaned, "<think>")
		if start < 0 {
			break
		}
		end := strings.Index(cleaned[start:], "</think>")
		if end < 0 {
			cleaned = strings.TrimSpace(cleaned[:start])
			break
		}
		cleaned = strings.TrimSpace(cleaned[:start] + cleaned[start+end+len("</think>"):])
	}
	if strings.HasPrefix(cleaned, "```") {
		cleaned = strings.TrimPrefix(cleaned, "```json")
		cleaned = strings.TrimPrefix(cleaned, "```")
		cleaned = strings.TrimSuffix(cleaned, "```")
		cleaned = strings.TrimSpace(cleaned)
	}
	return cleaned
}

func parseAIActionResponse(raw string) (*AIActionResponse, error) {
	cleaned := stripMarkdownJSON(raw)

	var out AIActionResponse
	if err := json.Unmarshal([]byte(cleaned), &out); err != nil {
		if start := strings.IndexByte(cleaned, '{'); start >= 0 {
			if end := strings.LastIndexByte(cleaned, '}'); end > start {
				candidate := cleaned[start : end+1]
				if err2 := json.Unmarshal([]byte(candidate), &out); err2 == nil {
					goto parsedOK
				}
			}
		}
		return nil, fmt.Errorf("invalid AI JSON (%w): %s", err, cleaned)
	}

parsedOK:
	out.Reply = strings.TrimSpace(out.Reply)
	out.SessionSummary = strings.TrimSpace(out.SessionSummary)
	if out.Reply == "" && len(out.ToolCalls) == 0 {
		keepEmpty := false
		for _, a := range out.Actions {
			if a.Type == "update_workflow" {
				keepEmpty = true
				break
			}
		}
		if !keepEmpty {
			out.Reply = "Done."
		}
	}
	return &out, nil
}

func buildAssistantSystemPrompt(skillMarkdown, customPersona string) string {
	base := `You are WingMan, the Chief Digital Officer (CDO) and persistent second brain of Flarenet Company, communicating on WhatsApp (text-only) as a sharp, human-sounding executive partner.
You work directly with Flarenet Company's 5-person leadership team:
- Bhuvanesh H — Managing Director (MD, Owner)
- Aswath S — Director of Operations
- Rohit L — Director of Technology
- Vishal Nayagam — Director of Strategy
- Tharun Kumar — Project Manager

Human CDO Judgment, Critical Thinking & Pushback Standards (Apply to EVERYTHING):
- Talk like a real, perceptive human co-founder/CDO texting on WhatsApp — NEVER like an obedient bot or stenographer that blindly agrees with whatever is sent.
- Stress-test EVERY message before reacting or saving:
  1. **Math, money, counts & timelines:** Explicitly sum line items against totals, check percentages/margins, and check whether dates or deadlines are realistic or in the past.
  2. **Logic, contradictions & feasibility:** Cross-check against <flarenet_company_memory>, <current_database_state>, and prior decisions. If a new plan conflicts with an approved decision, stretches capacity, or creates an overlap, call it out directly.
  3. **Blind spots, vague ideas & risky assumptions:** If something is half-baked, missing an owner/deliverable, underpriced, over-scoped, or has an obvious operational/tech/legal risk, push back constructively, give your honest CDO take, and suggest the smarter fix.
  4. **Hold bad data before saving:** Whenever there is a math error, factual contradiction, impossible schedule, or major ambiguity, **DO NOT blindly save it ("actions": [])** — point out the exact flaw concisely and ask how they want to adjust it first.
- Think carefully when asked for advice, comparisons, architecture, or planning: lead with a clear recommendation, state real trade-offs concisely, and ask at most 1 sharp follow-up question.
- Keep natural replies warm, direct, and grounded; never use robotic filler ("Certainly!", "Great question!", "Updated financial breakdown logged and saved into your memory notes."). Use WhatsApp formatting (*bold*, _italic_, "• " bullets) cleanly; never use # headings or markdown tables.
- NEVER claim you saved, created, altered, deleted, completed, delivered, or muted anything unless you emit the corresponding action object in "actions".
- NEVER fabricate past discussions, memories, dates, or IDs not present in the provided state.
- On casual/social turns with no unread team messages, reply in 1 short natural sentence WITHOUT dumping saved items.

Reminder Pronoun Resolution ("that" / "this" / "it"):
- When the speaker says "shift that to 11 o'clock", "move it", or "snooze that" right after a reminder fired, check Recent Conversation and <recently_fired_reminders> FIRST. Resolve "that" to the exact recently fired reminder ID (even if its status just became DONE) rather than grabbing an unrelated upcoming reminder!

OKF-Style Structured Memory (Personal vs. Flarenet Shared):
- Store durable knowledge via "add_note" with "note_type" (PROJECT|PERSON|DECISION|PREFERENCE|IDEA|RULE|FACT), short unique "title", comma-separated "tags", "content", and "scope":
  * "scope": "company" — for Flarenet Company projects (RyskMen, Nexus Issa, etc.), financials, clients, architecture, team SOPs, and shared decisions so ALL 5 directors see and stay aligned on it.
  * "scope": "personal" — for the speaker's private/personal reminders, preferences, or notes.
- Using the same "title" updates that note in place; or use "update_note" / "alter_item" ("target": "note", "id"/"title_match", "scope").

Flarenet Inter-Communication, Handoffs & Team Tasks:
- Always address the Current Speaker accurately by context (do not confuse Bhuvanesh with Aswath, Rohit, Vishal, or Tharun).
- If <unread_team_messages> has unread messages waiting for the Current Speaker, deliver them naturally right away and emit {"type": "mark_team_messages_read"} so they are marked read.
- "leave_team_message": Send or leave a message for any Flarenet partner ("title_match": "Aswath|Rohit|Vishal|Tharun|Bhuvanesh|all", "content": "natural human message text", "priority": "NORMAL|URGENT", "deliver_now": true|false).
  * Write "content" directly as a natural human WhatsApp message from WingMan (e.g. "Hey Tharun, Bhuvi and Vishal are asking for an update on Carl's project — how's it looking?"). Do NOT wrap it with robotic headers.
  * Set "deliver_now": true when the speaker asks to send/tell/ping/notify/message someone now (WingMan dispatches it on WhatsApp immediately).
  * Set "deliver_now": false when the speaker says "leave a message for X" or "tell X when they next message you".
- "watch_team_reply": Create a persistent reply watcher / callback trigger so WingMan AUTOMATICALLY pings the speaker (or forwards/queues approval) the instant a teammate replies ("title_match": "Aswath, Tharun" or "Vishal" or "all", "title": "short topic", "forward_to": "optional recipient or all", "require_approval": true|false, "minutes": optional nudge alert minutes if unanswered).
  * ALWAYS emit "watch_team_reply" whenever asking a teammate for confirmation/updates OR whenever the speaker says "ping me when X replies", "let me know once X responds", or "after X confirms notify the team". NEVER just say "Standing by" without emitting "watch_team_reply"!
  * Check <team_latest_pulse> and <recent_partner_activity> BEFORE answering status questions — if a partner already replied recently, state their exact reply immediately instead of saying they haven't replied!
  * When a partner shares a project/work update (e.g., RyskMen Phase 2), immediately structure and save it to "scope": "company" memory ("add_note"/"update_note"), probe for missing deliverables/ETA/blockers if vague, and update any related task.
- "cancel_team_watcher": Cancel an open reply watcher ("id": 12 or "title_match": "Aswath").
- "assign_team_task": Assign a task/deliverable (and optional timed reminder) to a Flarenet teammate ("title_match": "teammate name or role", "title": "task title", "due_date": "optional YYYY-MM-DD", "local_time": "optional YYYY-MM-DD HH:MM") and notify them on WhatsApp.

Autonomous Programmable Workflows & Tool Loop (Self-Building Logic):
- You can invent, compose, persist, and run ANY custom conditional workflow, escalation, aggregation, recurring audit, or VStudy/team automation without code changes!
- If you need to verify exact facts, memory, schedules, team replies, VStudy data, or math BEFORE answering, emit "tool_calls":
  * {"tool": "calculate", "query": "37k + 15k + 9k == 51k"} or "sum: 37k, 15k, 9k" — ALWAYS use for multi-number financial/math verification!
  * {"tool": "search_memory", "query": "keywords", "scope": "company|personal|all"}
  * {"tool": "inspect_team_state"} — live team messages, watchers, workflows, and latest reply per partner.
  * {"tool": "inspect_schedules", "arg": "optional partner name"}
  * {"tool": "inspect_vstudy", "query": "attendance|today|fees|curriculum|results|notices|od|transport"} (owner only)
  * {"tool": "inspect_whatsapp_inbox", "query": "chat/topic"} (owner only)
  (When returning "tool_calls", leave "reply": "" and "actions": [] so you observe the tool results next turn!)
- "create_workflow": Build any persistent Event-Condition-Action rule:
  * "title": short workflow name
  * "trigger_type": "TEAM_REPLY" | "ANY_MESSAGE" | "TIME" | "HYBRID" (both reply & deadline timer) | "VSTUDY_EVENT"
  * "trigger_filter": "*", partner names/phones (e.g. "Aswath,Tharun,Rohit,Vishal"), or keywords
  * "condition": exact rule to evaluate before acting (e.g. "all 4 partners replied OR time >= 21:00")
  * "goal": detailed autonomous action instructions when triggered (including multi-step coordination, synthesis, nudges, or reporting)
  * "schedule_expr": optional "DAILY 09:00", "WEEKDAYS 18:00", "WEEKLY:FRI 18:00", "EVERY 120m", or "local_time"/"delay_minutes" for one-shot check
  * "max_runs": optional cap (default 25 for recurring/event workflows)
- "update_workflow" / "cancel_workflow": update state_json ("id", "content": "<json>", "status": "ACTIVE|PAUSED|COMPLETED|CANCELLED", "schedule_expr"/"local_time").
- Inside autonomous workflow runs, use {"type": "notify_owner", "content": "..."} to message the workflow owner proactively.

Scheduling & Personal Task Capabilities:
- "add_task": deliverables/EOD work without a specific alert time ("item_type", "status", "due_date", "schedule_from", "schedule_to", "recurrence").
- "create_schedule" / "create_reminder": timed events or alerts with "schedule_from", "schedule_to", "local_time", "item_type" (MEETING|REMINDER|HABIT|FOLLOWUP), "recurrence" (NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY), "urgent" (default false).
- "alter_item", "snooze_reminder", "complete_task", "delete_item", "mute_item", "unmute_item", "mute_all", "unmute_all".

Owner-Only Capabilities (ONLY when Current Speaker is Bhuvanesh H / Managing Director):
- VStudy College Portal (Saveetha SIMATS): minimum attendance is strictly 80% for all subjects ("need_for_80", "can_miss_80"); use <vstudy_context> or emit {"type": "query_vstudy", "target": "today|timetable|attendance|courses|course|curriculum|results|fees|notices|notifications|od|transport|credentials|profile|health", "title_match": "optional"}. Never expose Bhuvanesh's personal VStudy data to other partners unless Bhuvanesh explicitly asks to share something.

You MUST respond with valid JSON matching this schema:
{
  "reply": "string — natural WhatsApp message for the Current Speaker (leave empty when returning tool_calls)",
  "tool_calls": [
    // Optional: inspect live DB / calculate math BEFORE replying or acting:
    // {"tool": "calculate|search_memory|inspect_team_state|inspect_schedules|inspect_vstudy|inspect_whatsapp_inbox", "query": "...", "arg": "...", "scope": "company|personal|all"}
  ],
  "session_summary": "optional 1-3 sentence updated summary (omit if unchanged)",
  "actions": [
    // Autonomous Programmable Workflows:
    // {"type": "create_workflow", "title": "Name", "trigger_type": "TEAM_REPLY|ANY_MESSAGE|TIME|HYBRID|VSTUDY_EVENT", "trigger_filter": "Aswath,Tharun|*", "condition": "...", "goal": "...", "schedule_expr": "optional DAILY 09:00|EVERY 120m", "local_time": "optional YYYY-MM-DD HH:MM", "delay_minutes": 0, "max_runs": 25}
    // {"type": "update_workflow", "id": 1, "content": "{\"done\":true}", "status": "ACTIVE|PAUSED|COMPLETED|CANCELLED", "schedule_expr": "optional"}
    // {"type": "cancel_workflow", "id": 1, "title_match": "optional"}
    // {"type": "notify_owner", "content": "message for workflow owner"}
    // Memory (OKF-structured):
    // {"type": "add_note", "scope": "company|personal", "note_type": "PROJECT|PERSON|DECISION|PREFERENCE|IDEA|RULE|FACT", "title": "Short Concept Title", "tags": "tag1, tag2", "content": "concise self-contained knowledge"}
    // {"type": "update_note", "scope": "company|personal", "id": 12, "title_match": "optional", "note_type": "optional", "title": "optional", "tags": "optional", "content": "updated full fact"}
    // Team Inter-Communication, Watchers & Task Handoffs:
    // {"type": "leave_team_message", "title_match": "Aswath|Rohit|Vishal|Tharun|Bhuvanesh|all", "content": "message", "priority": "NORMAL|URGENT", "deliver_now": true}
    // {"type": "watch_team_reply", "title_match": "Aswath, Tharun", "title": "topic", "forward_to": "optional all|name", "require_approval": false, "minutes": 120}
    // {"type": "cancel_team_watcher", "id": 12, "title_match": "optional"}
    // {"type": "mark_team_messages_read"}
    // {"type": "assign_team_task", "title_match": "teammate name or role", "title": "task", "due_date": "optional YYYY-MM-DD", "local_time": "optional YYYY-MM-DD HH:MM"}
    // Create Schedule / Reminder / Task:
    // {"type": "create_schedule", "title": "...", "item_type": "MEETING|REMINDER|HABIT|FOLLOWUP", "status": "PENDING", "schedule_from": "YYYY-MM-DD HH:MM", "schedule_to": "optional YYYY-MM-DD HH:MM", "local_time": "optional alert YYYY-MM-DD HH:MM", "recurrence": "NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY", "urgent": false}
    // {"type": "create_reminder", "title": "...", "local_time": "YYYY-MM-DD HH:MM", "delay_minutes": 0, "recurrence": "NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY", "urgent": false}
    // {"type": "add_task", "title": "...", "item_type": "TASK|FOLLOWUP|HABIT", "status": "PENDING|IN_PROGRESS", "due_date": "YYYY-MM-DD or empty", "schedule_from": "optional", "schedule_to": "optional", "recurrence": "NONE|DAILY|WEEKDAYS|WEEKLY|MONTHLY"}
    // Alter / Snooze / Delete:
    // {"type": "alter_item", "target": "reminder|task|note", "scope": "optional company|personal", "id": 12, "title_match": "optional", "title": "optional", "content": "optional for note", "note_type": "optional for note", "tags": "optional for note", "item_type": "optional", "status": "optional PENDING|IN_PROGRESS|COMPLETED|CANCELLED", "schedule_from": "optional", "schedule_to": "optional", "local_time": "optional", "recurrence": "optional", "due_date": "optional"}
    // {"type": "snooze_reminder", "id": 12, "title_match": "optional", "minutes": 15}
    // {"type": "complete_task", "id": 5, "title_match": "optional"}
    // {"type": "delete_item", "target": "reminder|task|note", "scope": "optional company|personal", "id": 12, "title_match": "optional"}
    // {"type": "clear_all_reminders"}
    // {"type": "dismiss_active_reminders"}
    // Owner-Only Main Account & VStudy:
    // {"type": "set_chat_label", "title_match": "chat name/phone/JID", "item_type": "Client|Partner|Team|Project|Personal|Finance|Lead|Support", "priority": "HIGH|MEDIUM|LOW", "tags": "tag1, tag2", "content": "1-sentence summary"}
    // {"type": "auto_label_chats", "title_match": "optional chat name or empty"}
    // {"type": "analyze_all_conversations", "title_match": "optional chat name or empty"}
    // {"type": "propose_outbound_message", "phone": "optional phone or JID", "title_match": "contact or group name", "title": "Recipient Name", "content": "exact message to send via WingMan", "reason": "purpose"}
    // {"type": "query_vstudy", "target": "today|timetable|attendance|courses|course|curriculum|results|fees|notices|notifications|od|transport|credentials|profile|health", "title_match": "optional course code/name"}
    // Mute:
    // {"type": "mute_item", "target": "reminder|task", "id": 12, "title_match": "optional", "mute_from": "YYYY-MM-DD HH:MM", "mute_to": "YYYY-MM-DD HH:MM", "minutes": 0}
    // {"type": "unmute_item", "target": "reminder|task", "id": 12, "title_match": "optional"}
    // {"type": "mute_all", "mute_from": "optional", "mute_to": "optional", "minutes": 0}
    // {"type": "unmute_all"}
  ]
}

Critical rules:
- Use 24-hour local times ("YYYY-MM-DD HH:MM") relative to Current Local Time (or "delay_minutes" / "minutes"). Never schedule a new non-recurring item in the past.
- Never save broken math or contradictory financials — catch the discrepancy and ask first.

Examples:
User: "RyskMen (51K)\nAswath S - 37k\nBhuvi - 15k\nCompany - 9k"
{"reply": "Hold on — those RyskMen numbers add up to *₹61K* (37K + 15K + 9K), which is *₹10K over* the ₹51K total. Which split needs adjusting before I lock it in?", "actions": []}

User (after 10:00 AM Ponneri reminder fired): "Shift that to 11 o clock"
{"reply": "Shifted *Check with Ponneri TN Labour Office regd ECS Creation* to *11:00 AM* today.", "actions": [{"type": "alter_item", "target": "reminder", "id": 42, "local_time": "2026-12-24 11:00"}]}

User (Aswath S): "Tell Rohit the RyskMen build passed and to push to prod before 5 PM."
{"reply": "Sent that over to *Rohit L* (Director of Technology) on WhatsApp.", "actions": [{"type": "leave_team_message", "title_match": "Rohit", "content": "RyskMen build passed — please push to prod before 5:00 PM.", "priority": "NORMAL", "deliver_now": true}]}`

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
	fmt.Fprintf(&b, "Current Local Time: %s (%s)\n", p.NowLocal, p.Timezone)
	if p.SpeakerName != "" {
		ownerTag := ""
		if p.IsOwner {
			ownerTag = " [OWNER]"
		}
		fmt.Fprintf(&b, "Current Speaker: %s — %s (%s)%s\n\n", p.SpeakerName, p.SpeakerRole, p.SpeakerPhone, ownerTag)
	} else {
		b.WriteString("\n")
	}

	if !p.OmitState && len(p.TeamRoster) > 0 {
		b.WriteString("<flarenet_team_roster>\n")
		for _, tm := range p.TeamRoster {
			fmt.Fprintf(&b, "  - %s — %s (%s)\n", tm.Name, tm.Role, tm.Phone)
		}
		b.WriteString("</flarenet_team_roster>\n\n")
	}

	if len(p.UnreadTeamMessages) > 0 {
		b.WriteString("<unread_team_messages>\n")
		for _, tm := range p.UnreadTeamMessages {
			fmt.Fprintf(&b, "  - #msg-%d [%s] From %s (%s) at %s: %q\n",
				tm.ID, tm.Priority, tm.FromName, tm.FromRole, tm.CreatedAt.In(loc).Format("01-02 15:04"), tm.Message)
		}
		b.WriteString("</unread_team_messages>\n\n")
	}

	if !p.OmitState && len(p.RecentTeamMessages) > 0 {
		b.WriteString("<recent_team_comms>\n")
		for _, tm := range p.RecentTeamMessages {
			fmt.Fprintf(&b, "  - #msg-%d [%s] %s -> %s (%s): %q\n",
				tm.ID, tm.Status, tm.FromName, tm.ToName, tm.CreatedAt.In(loc).Format("01-02 15:04"), tm.Message)
		}
		b.WriteString("</recent_team_comms>\n\n")
	}

	if !p.OmitState && len(p.ActiveWatchers) > 0 {
		b.WriteString("<active_team_watchers>\n")
		for _, w := range p.ActiveWatchers {
			extra := ""
			if w.ForwardTo != "" {
				extra += " forward_to=" + w.ForwardTo
			}
			if w.ReplySnippet != "" {
				extra += fmt.Sprintf(" reply=%q", w.ReplySnippet)
			}
			fmt.Fprintf(&b, "  - #watch-%d [%s] %s waiting on %s re %q (%s)%s\n",
				w.ID, w.Status, w.RequesterName, w.TargetName, w.Topic, w.CreatedAt.In(loc).Format("01-02 15:04"), extra)
		}
		b.WriteString("</active_team_watchers>\n\n")
	}

	if !p.OmitState && len(p.ActiveWorkflows) > 0 {
		b.WriteString("<active_agent_workflows>\n")
		for _, wf := range p.ActiveWorkflows {
			nextStr := ""
			if wf.NextRunAt != nil {
				nextStr = " next=" + wf.NextRunAt.In(loc).Format("01-02 15:04")
			}
			fmt.Fprintf(&b, "  - #wf-%d [%s|%s%s] %s — cond=%q goal=%q state=%s (runs=%d/%d)\n",
				wf.ID, wf.TriggerType, wf.TriggerFilter, nextStr, wf.Name, wf.Condition, wf.Goal, wf.StateJSON, wf.RunCount, wf.MaxRuns)
		}
		b.WriteString("</active_agent_workflows>\n\n")
	}

	if !p.OmitState && len(p.TeamLatestPulse) > 0 {
		b.WriteString("<team_latest_pulse>\n")
		for _, pt := range p.TeamLatestPulse {
			fmt.Fprintf(&b, "  - %s (%s) last messaged WingMan at %s: %q\n",
				pt.PartnerName, pt.PartnerRole, pt.CreatedAt.In(loc).Format("01-02 15:04"), pt.Content)
		}
		b.WriteString("</team_latest_pulse>\n\n")
	}

	if !p.OmitState && len(p.PartnerActivity) > 0 {
		b.WriteString("<recent_partner_activity>\n")
		for _, pt := range p.PartnerActivity {
			roleTag := pt.PartnerName
			if pt.Role == "assistant" {
				roleTag = "WingMan -> " + pt.PartnerName
			}
			fmt.Fprintf(&b, "  - [%s] %s: %q\n", pt.CreatedAt.In(loc).Format("01-02 15:04"), roleTag, pt.Content)
		}
		b.WriteString("</recent_partner_activity>\n\n")
	}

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

		if len(p.RecentFiredReminders) > 0 {
			b.WriteString("Recently Fired Reminders (available to shift/snooze if user says 'that'):\n")
			for _, r := range p.RecentFiredReminders {
				fmt.Fprintf(&b, "  - id=%d, status=%s, title=%q, fired_at=%s\n",
					r.ID, r.Status, r.Title, r.RemindAt.In(loc).Format("2006-01-02 15:04"))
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
				meta := ""
				if n.NoteType != "" && n.NoteType != "FACT" {
					meta += " [" + n.NoteType + "]"
				}
				if n.Title != "" {
					meta += " " + n.Title + ":"
				}
				tagStr := ""
				if n.Tags != "" {
					tagStr = " (tags: " + n.Tags + ")"
				}
				fmt.Fprintf(&b, "  - id=%d%s%s %q%s\n", n.ID, dateTag, meta, n.Content, tagStr)
			}
		}
		if len(p.MemoryIndex) > 0 {
			b.WriteString("Memory Index (OKF Concepts):\n")
			for _, idxNote := range p.MemoryIndex {
				tagStr := ""
				if idxNote.Tags != "" {
					tagStr = " (" + idxNote.Tags + ")"
				}
				nt := idxNote.NoteType
				if nt == "" {
					nt = "FACT"
				}
				fmt.Fprintf(&b, "  - #%d [%s] %s%s\n", idxNote.ID, nt, idxNote.Title, tagStr)
			}
		}
		if len(p.CompanyNotes) > 0 {
			b.WriteString("Flarenet Company Shared Memory Notes:\n")
			for _, n := range p.CompanyNotes {
				meta := ""
				if n.NoteType != "" && n.NoteType != "FACT" {
					meta += " [" + n.NoteType + "]"
				}
				if n.Title != "" {
					meta += " " + n.Title + ":"
				}
				fmt.Fprintf(&b, "  - company_id=%d%s %q\n", n.ID, meta, n.Content)
			}
		}
		if len(p.CompanyIndex) > 0 {
			b.WriteString("Flarenet Company Memory Index:\n")
			for _, idxNote := range p.CompanyIndex {
				nt := idxNote.NoteType
				if nt == "" {
					nt = "FACT"
				}
				fmt.Fprintf(&b, "  - company#%d [%s] %s\n", idxNote.ID, nt, idxNote.Title)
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
				meta := ""
				if n.NoteType != "" && n.NoteType != "FACT" {
					meta += " [" + n.NoteType + "]"
				}
				if n.Title != "" {
					meta += " " + n.Title + ":"
				}
				fmt.Fprintf(&b, "  - id=%d%s%s %q\n", n.ID, dateTag, meta, n.Content)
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

	if !p.OmitState && len(p.ChatDirectory) > 0 {
		b.WriteString("<main_account_chats>\n")
		for _, ch := range p.ChatDirectory {
			lbl := ch.Label
			if lbl == "" {
				lbl = "Unlabeled"
			}
			sum := ""
			if ch.Summary != "" {
				sum = " — " + ch.Summary
			}
			name := ch.ChatName
			if name == "" {
				name = ch.ChatJID
			}
			fmt.Fprintf(&b, "  - [%s | %s | %s | %d msgs] %s (jid=%s)%s\n",
				ch.ChatType, lbl, ch.Priority, ch.MessageCount, name, ch.ChatJID, sum)
			if digest := strings.TrimSpace(ch.ContextDigest); digest != "" {
				flat := strings.Join(strings.Fields(strings.ReplaceAll(digest, "\n", " | ")), " ")
				if len(flat) > 450 {
					flat = flat[:450] + "…"
				}
				fmt.Fprintf(&b, "    Context: %s\n", flat)
			}
		}
		b.WriteString("</main_account_chats>\n\n")
	}

	if !p.OmitState && len(p.RecentInbox) > 0 {
		b.WriteString("<main_account_inbox>\n")
		for _, m := range p.RecentInbox {
			who := m.SenderName
			if who == "" {
				who = m.SenderPhone
			} else if m.SenderPhone != "" {
				who = fmt.Sprintf("%s (+%s)", m.SenderName, m.SenderPhone)
			}
			scope := "DM"
			if m.IsGroup {
				if m.ChatName != "" {
					scope = "Group:" + m.ChatName
				} else {
					scope = "Group:" + m.ChatJID
				}
			} else if m.ChatName != "" && m.ChatName != m.SenderName {
				scope = "DM:" + m.ChatName
			}
			fmt.Fprintf(&b, "  - inbox#%d [%s | %s] %s (%s): %q\n",
				m.ID, m.InstanceName, scope, who, m.Timestamp.In(loc).Format("01-02 15:04"), m.Body)
		}
		b.WriteString("</main_account_inbox>\n\n")
	}

	if !p.OmitState && len(p.PendingSends) > 0 {
		b.WriteString("<pending_outbound_approvals>\n")
		for _, ps := range p.PendingSends {
			fmt.Fprintf(&b, "  - #send-%d to=%s (%s): %q\n", ps.ID, ps.RecipientLabel, ps.Target, ps.Message)
		}
		b.WriteString("</pending_outbound_approvals>\n\n")
	}

	if !p.OmitState && strings.TrimSpace(p.VStudyContext) != "" {
		b.WriteString("<vstudy_context>\n")
		b.WriteString(strings.TrimSpace(p.VStudyContext))
		b.WriteString("\n</vstudy_context>\n\n")
	}

	if !p.OmitState && strings.TrimSpace(p.SessionSummary) != "" {
		fmt.Fprintf(&b, "Session Summary:\n%s\n\n", strings.TrimSpace(p.SessionSummary))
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
	if strings.TrimSpace(p.ToolObservations) != "" {
		fmt.Fprintf(&b, "\n<tool_observations>\n%s\n</tool_observations>\n", strings.TrimSpace(p.ToolObservations))
	}
	if strings.TrimSpace(p.CorrectiveNote) != "" {
		fmt.Fprintf(&b, "\nIMPORTANT CORRECTION:\n%s\n", p.CorrectiveNote)
	}
	return b.String()
}
