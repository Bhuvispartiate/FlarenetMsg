package main

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const (
	reminderRepeatInterval = 5 * time.Minute
	urgentReminderRepeats  = 3
	staleReminderCutoff    = 2 * time.Hour
	maxOfflineMessageAge   = 30 * time.Minute
	defaultDebounce        = time.Duration(0)
)

type AssistantConfig struct {
	AllowedPhones        []string
	AllowedSet           map[string]struct{}
	InstanceName         string
	TimezoneName         string
	Location             *time.Location
	DailyBriefingEnabled bool
	MainMonitorEnabled   bool
	BriefingHour         int
	BriefingMinute       int
	SystemPersona      string
	SkillFile          string
	Debounce           time.Duration
	AIProvider           string
	DisableGemini        bool
	OllamaURL            string
	OllamaModel          string
	GeminiAPIKeys        []string
	GeminiModel          string
	GeminiReasoningModel string
	GeminiFallbackModels []string
	OpenRouterKeys       []string
	OpenRouterModel      string
	GroqAPIKeys          []string
	GroqModel            string
	CustomAIURL               string
	CustomAIKey               string
	CustomAIModel             string
	CustomAIFastModel         string
	CustomAIReasoningModel    string
	CloudflareAccountID       string
	CloudflareAPIURL          string
	CloudflareAPIToken        string
	CloudflareAIModel         string
	CloudflareFastModel       string
	CloudflareReasoningModel  string
}

func LoadAssistantConfigFromEnv() AssistantConfig {
	tzName := strings.TrimSpace(os.Getenv("APP_TIMEZONE"))
	if tzName == "" {
		tzName = "Asia/Kolkata"
	}
	loc, err := time.LoadLocation(tzName)
	if err != nil {
		fmt.Printf("[AI] Invalid APP_TIMEZONE '%s', falling back to UTC+05:30: %v\n", tzName, err)
		loc = time.FixedZone("IST", 5*3600+30*60)
	}

	bHour, bMin := parseHourMinute(os.Getenv("DAILY_BRIEFING_TIME"), 8, 0)

	debounce := defaultDebounce
	if rawMs := strings.TrimSpace(os.Getenv("ASSISTANT_DEBOUNCE_MS")); rawMs != "" {
		if ms, err := strconv.Atoi(rawMs); err == nil && ms >= 0 {
			debounce = time.Duration(ms) * time.Millisecond
		}
	}

	allowedList, allowedSet := parseAllowedPhones(os.Getenv("ALLOWED_SENDER_PHONES"))
	if !strings.EqualFold(strings.TrimSpace(os.Getenv("DISABLE_DEFAULT_TEAM")), "true") {
		for _, tm := range FlarenetDefaultRoster {
			if _, exists := allowedSet[tm.Phone]; !exists {
				allowedSet[tm.Phone] = struct{}{}
				allowedList = append(allowedList, tm.Phone)
			}
		}
	}
	dailyBriefingEnabled := strings.EqualFold(strings.TrimSpace(os.Getenv("DAILY_BRIEFING_ENABLED")), "true")
	mainMonitorEnabled := strings.EqualFold(strings.TrimSpace(os.Getenv("MAIN_ACCOUNT_MONITOR_ENABLED")), "true")

	reasoningModel := strings.TrimSpace(os.Getenv("GEMINI_REASONING_MODEL"))
	if reasoningModel == "" {
		reasoningModel = "gemini-3.5-flash-lite"
	}

	var fallbackModels []string
	if rawFB := strings.TrimSpace(os.Getenv("GEMINI_FALLBACK_MODELS")); rawFB != "" {
		fallbackModels = parseAPIKeyList(rawFB)
	} else {
		fallbackModels = []string{"gemini-3.1-flash-lite", "gemini-flash-lite-latest"}
	}

	aiProvider := strings.TrimSpace(os.Getenv("AI_PROVIDER"))
	disableGeminiRaw := strings.TrimSpace(os.Getenv("DISABLE_GEMINI"))
	disableGemini := strings.EqualFold(disableGeminiRaw, "true")
	if disableGeminiRaw == "" {
		switch strings.ToLower(aiProvider) {
		case "round_robin", "roundrobin", "rr", "nvidia_cloudflare", "cloudflare_nvidia", "nvidia", "cloudflare", "cf":
			disableGemini = true
		}
	}

	cfModel := strings.TrimSpace(os.Getenv("CF_AI_MODELS"))
	if cfModel == "" {
		cfModel = strings.TrimSpace(os.Getenv("CF_AI_MODEL"))
	}
	cfToken := strings.TrimSpace(os.Getenv("CF_API_TOKENS"))
	if cfToken == "" {
		cfToken = strings.TrimSpace(os.Getenv("CF_API_TOKEN"))
	}
	cfFast := strings.TrimSpace(os.Getenv("CF_AI_FAST_MODEL"))
	cfReason := strings.TrimSpace(os.Getenv("CF_AI_REASONING_MODEL"))
	if cfToken != "" {
		if cfFast == "" {
			cfFast = "@cf/qwen/qwen3.8-27b,@cf/zai-org/glm-4.7-flash,@cf/mistralai/mistral-small-3.1-24b-instruct,@cf/meta/llama-4-scout-17b-16e-instruct,@cf/openai/gpt-oss-20b"
		}
		if cfReason == "" {
			cfReason = "@cf/openai/gpt-oss-120b,@cf/meta/llama-3.3-70b-instruct-fp8-fast,@cf/google/gemma-4-26b-a4b-it,@cf/qwen/qwen3.8-27b"
		}
	}

	customURL := strings.TrimSpace(os.Getenv("CUSTOM_AI_URL"))
	customModel := strings.TrimSpace(os.Getenv("CUSTOM_AI_MODEL"))
	customFast := strings.TrimSpace(os.Getenv("CUSTOM_AI_FAST_MODEL"))
	customReason := strings.TrimSpace(os.Getenv("CUSTOM_AI_REASONING_MODEL"))
	if strings.Contains(strings.ToLower(customURL), "nvidia.com") {
		if customModel == "" {
			customModel = "nvidia/nemotron-3.5-super-vl-120b-a12b,nvidia/nemotron-3.5-lightning-30b-a3b,nvidia/nemotron-3-nano-omni-30b-a3b-reasoning"
		}
		if customFast == "" {
			customFast = "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning,nvidia/nemotron-3.5-lightning-30b-a3b"
		}
		if customReason == "" {
			customReason = "nvidia/nemotron-3.5-super-vl-120b-a12b,nvidia/nemotron-3.5-lightning-30b-a3b,nvidia/nemotron-3-nano-omni-30b-a3b-reasoning"
		}
	}

	return AssistantConfig{
		AllowedPhones:            allowedList,
		AllowedSet:               allowedSet,
		InstanceName:             strings.TrimSpace(os.Getenv("ASSISTANT_INSTANCE_NAME")),
		TimezoneName:             tzName,
		Location:                 loc,
		DailyBriefingEnabled:     dailyBriefingEnabled,
		MainMonitorEnabled:       mainMonitorEnabled,
		BriefingHour:             bHour,
		BriefingMinute:           bMin,
		SystemPersona:            strings.TrimSpace(os.Getenv("ASSISTANT_SYSTEM_PROMPT")),
		SkillFile:                strings.TrimSpace(os.Getenv("ASSISTANT_SKILL_FILE")),
		Debounce:                 debounce,
		AIProvider:               aiProvider,
		DisableGemini:            disableGemini,
		OllamaURL:                strings.TrimSpace(os.Getenv("OLLAMA_URL")),
		OllamaModel:              strings.TrimSpace(os.Getenv("OLLAMA_MODEL")),
		GeminiAPIKeys:            parseAPIKeyList(os.Getenv("GEMINI_API_KEYS"), os.Getenv("GEMINI_API_KEY")),
		GeminiModel:              strings.TrimSpace(os.Getenv("GEMINI_MODEL")),
		GeminiReasoningModel:     reasoningModel,
		GeminiFallbackModels:     fallbackModels,
		OpenRouterKeys:           parseAPIKeyList(os.Getenv("OPENROUTER_API_KEYS"), os.Getenv("OPENROUTER_API_KEY")),
		OpenRouterModel:          strings.TrimSpace(os.Getenv("OPENROUTER_MODEL")),
		GroqAPIKeys:              parseAPIKeyList(os.Getenv("GROQ_API_KEYS"), os.Getenv("GROQ_API_KEY")),
		GroqModel:                strings.TrimSpace(os.Getenv("GROQ_MODEL")),
		CustomAIURL:              customURL,
		CustomAIKey:              strings.TrimSpace(os.Getenv("CUSTOM_AI_KEY")),
		CustomAIModel:            customModel,
		CustomAIFastModel:        customFast,
		CustomAIReasoningModel:   customReason,
		CloudflareAccountID:      strings.TrimSpace(os.Getenv("CF_ACCOUNT_ID")),
		CloudflareAPIURL:         strings.TrimSpace(os.Getenv("CF_AI_URL")),
		CloudflareAPIToken:       cfToken,
		CloudflareAIModel:        cfModel,
		CloudflareFastModel:      cfFast,
		CloudflareReasoningModel: cfReason,
	}
}

func parseHourMinute(raw string, defH, defM int) (int, int) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defH, defM
	}
	parts := strings.Split(raw, ":")
	if len(parts) != 2 {
		return defH, defM
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return defH, defM
	}
	return h, m
}

func parseAllowedPhones(raw string) ([]string, map[string]struct{}) {
	set := make(map[string]struct{})
	var list []string
	for _, part := range strings.Split(raw, ",") {
		norm := normalizePhone(part)
		if norm == "" {
			continue
		}
		if _, exists := set[norm]; !exists {
			set[norm] = struct{}{}
			list = append(list, norm)
		}
	}
	return list, set
}

type messageBatch struct {
	wm    *WhatsAppManager
	lines []string
	timer *time.Timer
}

type AssistantService struct {
	cfg       AssistantConfig
	store     *AssistantStore
	ai        *AIClient
	im        *InstanceManager
	monitor   *MonitorService
	vstudy    *VStudyService
	team      *TeamStore
	workflows *WorkflowStore

	mu      sync.Mutex
	batches map[string]*messageBatch

	skillMu      sync.RWMutex
	skillModTime time.Time
	skillContent string
}

func (a *AssistantService) SetMonitor(m *MonitorService) {
	a.monitor = m
}

func (a *AssistantService) SetVStudy(v *VStudyService) {
	a.vstudy = v
}

func (a *AssistantService) SetTeam(t *TeamStore) {
	a.team = t
}

func (a *AssistantService) SetWorkflows(w *WorkflowStore) {
	a.workflows = w
}

func NewAssistantService(im *InstanceManager, store *AssistantStore, cfg AssistantConfig) *AssistantService {
	ai := NewAIClient(cfg.AIProvider, cfg.OllamaURL, cfg.OllamaModel, cfg.GeminiAPIKeys, cfg.GeminiModel, "", cfg.GroqModel, cfg.Location)
	if cfg.DisableGemini {
		ai.SetDisableGemini(true)
	}
	if cfg.GeminiReasoningModel != "" {
		ai.SetGeminiReasoningModel(cfg.GeminiReasoningModel)
	}
	if len(cfg.GeminiFallbackModels) > 0 {
		ai.SetGeminiFallbackModels(cfg.GeminiFallbackModels)
	}
	if len(cfg.OpenRouterKeys) > 0 {
		ai.ConfigureOpenRouter(cfg.OpenRouterKeys, cfg.OpenRouterModel)
	}
	if len(cfg.GroqAPIKeys) > 0 {
		ai.ConfigureGroqKeys(cfg.GroqAPIKeys)
	}
	if cfg.CustomAIURL != "" && (cfg.CustomAIModel != "" || cfg.CustomAIFastModel != "" || cfg.CustomAIReasoningModel != "") {
		ai.ConfigureCustomOpenAI(cfg.CustomAIURL, cfg.CustomAIKey, cfg.CustomAIModel)
		ai.SetCustomModelTiers(cfg.CustomAIFastModel, cfg.CustomAIReasoningModel)
	}
	if cfg.CloudflareAPIToken != "" && (cfg.CloudflareAccountID != "" || cfg.CloudflareAPIURL != "") {
		ai.ConfigureCloudflare(cfg.CloudflareAccountID, cfg.CloudflareAPIToken, cfg.CloudflareAIModel, cfg.CloudflareAPIURL)
		ai.SetCloudflareModelTiers(cfg.CloudflareFastModel, cfg.CloudflareReasoningModel)
	}
	if len(cfg.AllowedPhones) == 0 {
		fmt.Println("[AI] WARN: ALLOWED_SENDER_PHONES is empty — incoming messages will not trigger AI replies.")
	} else {
		fmt.Printf("[AI] Assistant allowlist loaded (%d phone(s)), timezone=%s, briefing=%02d:%02d\n",
			len(cfg.AllowedPhones), cfg.TimezoneName, cfg.BriefingHour, cfg.BriefingMinute)
	}
	if !ai.IsConfigured() {
		fmt.Println("[AI] WARN: No CUSTOM_AI_URL/KEY, CF_ACCOUNT_ID/CF_API_TOKEN, OPENROUTER_API_KEY, GROQ_API_KEY, or OLLAMA_URL configured yet.")
	} else {
		fmt.Printf("[AI] Provider order: %v (gemini_disabled=%v, custom_models=%v, cloudflare_models=%v, openrouter_keys=%d, groq_keys=%d, ollama=%s)\n",
			ai.providerOrder(), ai.disableGemini, ai.customModels, ai.cloudflareModels, len(cfg.OpenRouterKeys), len(cfg.GroqAPIKeys), cfg.OllamaModel)
	}

	svc := &AssistantService{
		cfg:     cfg,
		store:   store,
		ai:      ai,
		im:      im,
		batches: make(map[string]*messageBatch),
	}
	if skill := svc.loadSkillMarkdown(); skill != "" {
		fmt.Printf("[AI] Loaded executive skill playbook (%d bytes)\n", len(skill))
	}
	return svc
}

func (a *AssistantService) loadSkillMarkdown() string {
	candidates := []string{}
	if a.cfg.SkillFile != "" {
		candidates = append(candidates, a.cfg.SkillFile)
	}
	candidates = append(candidates, "WINGMAN_SKILL.md", "../WINGMAN_SKILL.md")

	for _, path := range candidates {
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			continue
		}
		a.skillMu.RLock()
		if !a.skillModTime.IsZero() && info.ModTime().Equal(a.skillModTime) && a.skillContent != "" {
			cached := a.skillContent
			a.skillMu.RUnlock()
			return cached
		}
		a.skillMu.RUnlock()

		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		text := strings.TrimSpace(string(raw))
		a.skillMu.Lock()
		a.skillModTime = info.ModTime()
		a.skillContent = text
		a.skillMu.Unlock()
		return text
	}
	return ""
}

type incomingKind int

const (
	kindIgnore incomingKind = iota
	kindText
	kindUnsupportedMedia
)

// unwrapWhatsAppMessage unwraps disappearing/ephemeral, view-once, edited, or
// caption wrappers so downstream extractors inspect the underlying message.
func unwrapWhatsAppMessage(msg *waProto.Message) *waProto.Message {
	for i := 0; i < 6 && msg != nil; i++ {
		switch {
		case msg.GetEphemeralMessage() != nil && msg.GetEphemeralMessage().GetMessage() != nil:
			msg = msg.GetEphemeralMessage().GetMessage()
		case msg.GetViewOnceMessage() != nil && msg.GetViewOnceMessage().GetMessage() != nil:
			msg = msg.GetViewOnceMessage().GetMessage()
		case msg.GetViewOnceMessageV2() != nil && msg.GetViewOnceMessageV2().GetMessage() != nil:
			msg = msg.GetViewOnceMessageV2().GetMessage()
		case msg.GetViewOnceMessageV2Extension() != nil && msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
			msg = msg.GetViewOnceMessageV2Extension().GetMessage()
		case msg.GetDocumentWithCaptionMessage() != nil && msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
			msg = msg.GetDocumentWithCaptionMessage().GetMessage()
		case msg.GetEditedMessage() != nil && msg.GetEditedMessage().GetMessage() != nil:
			msg = msg.GetEditedMessage().GetMessage()
		case msg.GetDeviceSentMessage() != nil && msg.GetDeviceSentMessage().GetMessage() != nil:
			msg = msg.GetDeviceSentMessage().GetMessage()
		default:
			return msg
		}
	}
	return msg
}

func classifyMessage(msg *waProto.Message) (incomingKind, string) {
	msg = unwrapWhatsAppMessage(msg)
	if msg == nil {
		return kindIgnore, ""
	}
	if text := strings.TrimSpace(msg.GetConversation()); text != "" {
		return kindText, text
	}
	if ext := msg.GetExtendedTextMessage(); ext != nil {
		if text := strings.TrimSpace(ext.GetText()); text != "" {
			return kindText, text
		}
	}
	if msg.GetReactionMessage() != nil || msg.GetStickerMessage() != nil ||
		msg.GetProtocolMessage() != nil || msg.GetSenderKeyDistributionMessage() != nil ||
		msg.GetPollUpdateMessage() != nil {
		return kindIgnore, ""
	}
	if msg.GetAudioMessage() != nil || msg.GetImageMessage() != nil ||
		msg.GetVideoMessage() != nil || msg.GetDocumentMessage() != nil ||
		msg.GetLocationMessage() != nil || msg.GetContactMessage() != nil {
		return kindUnsupportedMedia, ""
	}
	return kindIgnore, ""
}

func collapseTrailingRepeats(word string) string {
	runes := []rune(word)
	if len(runes) <= 1 {
		return word
	}
	last := runes[len(runes)-1]
	i := len(runes) - 1
	for i > 0 && runes[i-1] == last {
		i--
	}
	return string(runes[:i+1])
}

func isExactAckText(text string) bool {
	cleaned := strings.TrimSpace(strings.ToLower(text))
	cleaned = strings.TrimRight(cleaned, ".!?,")
	switch cleaned {
	case "done", "ok", "okay", "got it", "ack", "noted", "finished", "completed", "stop":
		return true
	}
	collapsed := collapseTrailingRepeats(cleaned)
	switch collapsed {
	case "done", "ok", "okay", "yess", "yes":
		return collapsed != "yess"
	default:
		return false
	}
}

func (a *AssistantService) isInstanceAllowed(instanceName string) bool {
	if a.cfg.InstanceName == "" {
		return true
	}
	return strings.EqualFold(a.cfg.InstanceName, instanceName)
}

func (a *AssistantService) resolveSenderPhone(wm *WhatsAppManager, info types.MessageInfo) string {
	candidates := []types.JID{info.Sender, info.SenderAlt}
	if !info.IsGroup && !info.Chat.IsEmpty() {
		candidates = append(candidates, info.Chat)
	}
	for _, jid := range candidates {
		if jid.IsEmpty() {
			continue
		}
		if jid.Server == types.DefaultUserServer && jid.User != "" {
			return normalizePhone(jid.User)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, jid := range candidates {
		if jid.IsEmpty() || jid.Server != types.HiddenUserServer {
			continue
		}
		if wm != nil && wm.client != nil && wm.client.Store != nil && wm.client.Store.LIDs != nil {
			if pn, err := wm.client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() && pn.User != "" {
				return normalizePhone(pn.User)
			}
		}
		if wm != nil && wm.im != nil && wm.im.db != nil && jid.User != "" {
			var pn string
			if err := wm.im.db.QueryRowContext(ctx, `SELECT pn FROM whatsmeow_lid_map WHERE lid = $1 LIMIT 1`, jid.User).Scan(&pn); err == nil && strings.TrimSpace(pn) != "" {
				return normalizePhone(pn)
			}
		}
	}
	return ""
}

func (a *AssistantService) HandleIncomingMessage(wm *WhatsAppManager, evt *events.Message) {
	if a == nil || evt == nil || wm == nil {
		return
	}
	if wm.IsReadOnly() {
		return
	}
	if !a.isInstanceAllowed(wm.instanceName) {
		return
	}
	if evt.Info.IsFromMe || evt.Info.IsGroup || evt.Info.Chat.Server == types.BroadcastServer {
		return
	}
	if len(a.cfg.AllowedSet) == 0 {
		return
	}
	if !evt.Info.Timestamp.IsZero() && time.Since(evt.Info.Timestamp) > maxOfflineMessageAge {
		fmt.Printf("[AI] Ignored stale offline message (age=%s, sender=%s, chat=%s)\n",
			time.Since(evt.Info.Timestamp).Truncate(time.Second), evt.Info.Sender.String(), evt.Info.Chat.String())
		return
	}

	senderPhone := a.resolveSenderPhone(wm, evt.Info)
	if senderPhone == "" {
		fmt.Printf("[AI] Could not resolve phone for sender=%s alt=%s chat=%s push=%q\n",
			evt.Info.Sender.String(), evt.Info.SenderAlt.String(), evt.Info.Chat.String(), evt.Info.PushName)
		return
	}
	if _, ok := a.cfg.AllowedSet[senderPhone]; !ok {
		fmt.Printf("[AI] Ignored message from non-allowlisted number: %s\n", senderPhone)
		return
	}

	kind, text := classifyMessage(evt.Message)
	if kind == kindIgnore {
		fmt.Printf("[AI] Ignored non-text/wrapper message from %s (sender=%s)\n", senderPhone, evt.Info.Sender.String())
	}
	switch kind {
	case kindIgnore:
		return
	case kindUnsupportedMedia:
		_, _ = wm.SendTextMessage(senderPhone, "Text-only assistant — please type your request.")
		return
	case kindText:
		lowerCmd := strings.TrimSpace(strings.ToLower(text))
		if lowerCmd == "clear chat history" || lowerCmd == "reset memory" {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := a.store.ClearChatHistory(ctx, senderPhone)
			cancel()
			if err == nil {
				_, _ = wm.SendTextMessage(senderPhone, "✓ Cleared conversation memory.")
				return
			}
		}
		if isExactAckText(text) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			acked, err := a.store.AcknowledgeNotifyingReminders(ctx, senderPhone, a.cfg.Location)
			cancel()
			if err == nil && len(acked) > 0 {
				var titles []string
				for _, r := range acked {
					titles = append(titles, "• "+r.Title)
				}
				_, _ = wm.SendTextMessage(senderPhone, fmt.Sprintf("✓ Marked as done:\n%s", strings.Join(titles, "\n")))
				return
			}
		}
		a.enqueueDebouncedMessage(wm, senderPhone, text)
	}
}

func (a *AssistantService) enqueueDebouncedMessage(wm *WhatsAppManager, phone, text string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.cfg.Debounce <= 0 {
		go a.processTurn(wm, phone, text)
		return
	}

	batch, exists := a.batches[phone]
	if exists && batch.timer != nil {
		batch.timer.Stop()
		batch.lines = append(batch.lines, text)
		batch.wm = wm
	} else {
		batch = &messageBatch{
			wm:    wm,
			lines: []string{text},
		}
		a.batches[phone] = batch
	}

	batch.timer = time.AfterFunc(a.cfg.Debounce, func() {
		a.mu.Lock()
		b, ok := a.batches[phone]
		if !ok {
			a.mu.Unlock()
			return
		}
		combined := strings.Join(b.lines, "\n")
		targetWM := b.wm
		delete(a.batches, phone)
		a.mu.Unlock()

		a.processTurn(targetWM, phone, combined)
	})
}

func (a *AssistantService) sendTyping(wm *WhatsAppManager, phone string, composing bool) {
	if wm == nil || wm.client == nil || !wm.client.IsConnected() {
		return
	}
	jid := types.NewJID(normalizePhone(phone), types.DefaultUserServer)
	state := types.ChatPresencePaused
	if composing {
		state = types.ChatPresenceComposing
	}
	_ = wm.client.SendChatPresence(context.Background(), jid, state, types.ChatPresenceMediaText)
}

func (a *AssistantService) processTurn(wm *WhatsAppManager, phone, userText string) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()

	nowLocal := time.Now().In(a.cfg.Location)
	if reply, handled := a.tryHandlePendingSendApproval(ctx, wm, phone, userText); handled {
		fmt.Printf("[AI] Handled pending outbound approval for %s\n", phone)
		if _, err := wm.SendTextMessage(phone, reply); err != nil {
			fmt.Printf("[AI] Failed to send approval confirmation to %s: %v\n", phone, err)
		}
		return
	}

	if reply, handled := a.tryZeroCostNaturalAction(ctx, phone, userText, nowLocal); handled {
		fmt.Printf("[AI] Zero-quota fast reply for %s\n", phone)
		if _, err := wm.SendTextMessage(phone, reply); err != nil {
			fmt.Printf("[AI] Failed to send fast reply to %s: %v\n", phone, err)
		}
		return
	}

	isOwner := !isNonOwnerPartner(phone) && (IsFlarenetOwner(phone) || len(a.cfg.AllowedPhones) == 0 || phone == a.cfg.AllowedPhones[0])
	if isOwner && a.vstudy != nil {
		if reply, handled := a.vstudy.TryFastCommand(ctx, userText, nowLocal); handled {
			fmt.Printf("[AI] Zero-quota VStudy reply for %s\n", phone)
			if _, err := wm.SendTextMessage(phone, reply); err != nil {
				fmt.Printf("[AI] Failed to send VStudy fast reply to %s: %v\n", phone, err)
			}
			return
		}
	}

	if !a.ai.IsConfigured() {
		_, _ = wm.SendTextMessage(phone, "⚠️ AI is not configured yet. Please set GEMINI_API_KEYS, OPENROUTER_API_KEY, GROQ_API_KEY, CUSTOM_AI_URL, or OLLAMA_URL in .env.")
		return
	}

	a.sendTyping(wm, phone, true)
	defer a.sendTyping(wm, phone, false)

	const recentHistoryLimit = 20
	history, err := a.store.GetRecentHistory(ctx, phone, recentHistoryLimit)
	if err != nil {
		fmt.Printf("[AI] History load warning: %v\n", err)
	}
	reminders, err := a.store.ListActiveReminders(ctx, phone)
	if err != nil {
		fmt.Printf("[AI] Reminders load warning: %v\n", err)
	}
	recentFired, _ := a.store.ListRecentlyNotifiedReminders(ctx, phone, nowLocal.Add(-2*time.Hour))
	tasks, err := a.store.ListOpenTasks(ctx, phone)
	if err != nil {
		fmt.Printf("[AI] Tasks load warning: %v\n", err)
	}
	notes, err := a.store.ListRecentNotes(ctx, phone, 15)
	if err != nil {
		fmt.Printf("[AI] Notes load warning: %v\n", err)
	}
	companyNotes, _ := a.store.ListRecentNotes(ctx, CompanyMemoryPhone, 20)

	if isScheduleOrListQuery(userText) {
		fmt.Printf("[AI] Direct schedule/list reply for %s...\n", phone)
		includeUpcoming := !strings.Contains(strings.ToLower(userText), "today")
		reply := formatScheduleSummary(nowLocal, reminders, tasks, notes, a.cfg.Location, includeUpcoming)
		if _, err := wm.SendTextMessage(phone, reply); err != nil {
			fmt.Printf("[AI] Failed to send reply to %s: %v\n", phone, err)
		}
		return
	}

	fmt.Printf("[AI] Processing message from %s via instance '%s'...\n", phone, wm.instanceName)
	omitState := isCasualSocialMessage(userText)
	deepReasoning := !omitState && (requiresDeepReasoning(userText) || strings.Contains(userText, "\n"))
	var recalledNotes []Note
	var recalledCompanyNotes []Note
	var recalledHistory []ChatMessage
	var memoryIndex []Note
	var companyIndex []Note
	var unreadTeam []TeamMessage
	var recentTeam []TeamMessage
	var activeWatchers []TeamWatcher
	var partnerActivity []PartnerTurnSummary
	var teamLatestPulse []PartnerTurnSummary
	var chatDirectory []ChatLabel
	var recentInbox []InboxMessage
	var pendingSends []PendingSend
	var sessionSummary string
	if a.team != nil {
		unreadTeam, _ = a.team.ListUnreadFor(ctx, phone)
		if !omitState {
			activeWatchers, _ = a.team.ListWatchersForParticipant(ctx, phone, isOwner, 20)
			if isOwner {
				recentTeam, _ = a.team.ListRecentAll(ctx, 20)
				partnerActivity, _ = a.store.GetRecentPartnerTurns(ctx, phone, 16)
				teamLatestPulse, _ = a.store.GetLatestMessagePerPartner(ctx, phone)
			} else {
				recentTeam, _ = a.team.ListRecentFor(ctx, phone, 12)
			}
		}
	}
	if !omitState {
		excludeIDs := make(map[int64]bool, len(notes))
		for _, n := range notes {
			excludeIDs[n.ID] = true
		}
		recalledNotes, recalledHistory, err = a.store.RecallRelevantMemory(ctx, phone, userText, excludeIDs, recentHistoryLimit, 10, 8)
		if err != nil {
			fmt.Printf("[AI] Memory recall warning: %v\n", err)
		}
		excludeComp := make(map[int64]bool, len(companyNotes))
		for _, n := range companyNotes {
			excludeComp[n.ID] = true
		}
		recalledCompanyNotes, _, _ = a.store.RecallRelevantMemory(ctx, CompanyMemoryPhone, userText, excludeComp, 0, 10, 0)
		memoryIndex, _ = a.store.ListMemoryIndex(ctx, phone, 60)
		companyIndex, _ = a.store.ListMemoryIndex(ctx, CompanyMemoryPhone, 60)
		sessionSummary, _ = a.store.GetSessionSummary(ctx, phone)
		if isOwner && a.cfg.MainMonitorEnabled && a.monitor != nil && a.monitor.store != nil {
			mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if mainInst == "" {
				mainInst = "Bhuvi"
			}
			chatDirectory, _ = a.monitor.store.ListChatLabels(ctx, mainInst, "", 40)
			pendingSends, _ = a.monitor.store.ListPendingSends(ctx, phone)

			// Pull full conversation if user names a specific chat/group/contact, plus keyword-matched messages.
			seenInbox := make(map[int64]bool)
			addInbox := func(items []InboxMessage) {
				for _, m := range items {
					if !seenInbox[m.ID] {
						seenInbox[m.ID] = true
						recentInbox = append(recentInbox, m)
					}
				}
			}
			lowerText := strings.ToLower(userText)
			for _, ch := range chatDirectory {
				name := strings.ToLower(strings.TrimSpace(ch.ChatName))
				if name != "" && len(name) >= 3 && strings.Contains(lowerText, name) {
					if thread, _, err := a.monitor.store.GetChatConversation(ctx, mainInst, ch.ChatJID, 25); err == nil {
						addInbox(thread)
					}
				}
			}
			if searched, err := a.monitor.store.SearchRelevantInboxMessages(ctx, mainInst, userText, 18); err == nil {
				addInbox(searched)
			}
			if len(recentInbox) < 10 {
				if latest, err := a.monitor.store.ListInboxMessages(ctx, InboxFilter{InstanceName: mainInst, Limit: 12}); err == nil {
					addInbox(latest)
				}
			}
		}
	}

	var vstudyContext string
	if isOwner && !omitState && a.vstudy != nil {
		vstudyContext = a.preloadVStudyContext(ctx, userText)
	}

	speakerName := "Bhuvanesh H"
	speakerRole := "Managing Director"
	if m := ResolveTeamMember(phone); m != nil {
		speakerName = m.Name
		speakerRole = m.Role
	} else if !isOwner {
		speakerName = phone
		speakerRole = "Partner"
	}

	var activeWorkflows []AgentWorkflow
	if a.workflows != nil && !omitState {
		activeWorkflows, _ = a.workflows.ListActiveWorkflows(ctx, phone, isOwner, 20)
	}

	mergedCompanyNotes := append(companyNotes, recalledCompanyNotes...)
	payload := AIContextPayload{
		NowLocal:             nowLocal.Format("2006-01-02 15:04:05 -07:00 (Monday)"),
		Timezone:             a.cfg.TimezoneName,
		SpeakerPhone:         phone,
		SpeakerName:          speakerName,
		SpeakerRole:          speakerRole,
		IsOwner:              isOwner,
		UserMessage:          userText,
		OmitState:            omitState,
		DeepReasoning:        deepReasoning,
		SessionSummary:       sessionSummary,
		History:              history,
		RecalledHistory:      recalledHistory,
		Reminders:            reminders,
		RecentFiredReminders: recentFired,
		OpenTasks:            tasks,
		MemoryIndex:          memoryIndex,
		RecentNotes:          notes,
		RecalledNotes:        recalledNotes,
		CompanyNotes:         mergedCompanyNotes,
		CompanyIndex:         companyIndex,
		TeamRoster:           FlarenetDefaultRoster,
		UnreadTeamMessages:   unreadTeam,
		RecentTeamMessages:   recentTeam,
		PartnerActivity:      partnerActivity,
		TeamLatestPulse:      teamLatestPulse,
		ActiveWatchers:       activeWatchers,
		ActiveWorkflows:      activeWorkflows,
		ChatDirectory:        chatDirectory,
		RecentInbox:          recentInbox,
		PendingSends:         pendingSends,
		VStudyContext:        vstudyContext,
		SkillMarkdown:        a.loadSkillMarkdown(),
		CustomPersona:        a.cfg.SystemPersona,
	}
	res, err := a.runAgentLoop(ctx, phone, isOwner, payload, 4)
	if err != nil {
		fmt.Printf("[AI] Analyze failed: %v\n", err)
		_, _ = wm.SendTextMessage(phone, "⚠️ All configured AI providers hit rate limits or timed out. Please retry in a moment (offline commands like \"list my schedule\", \"find <topic>\", \"done #id\" still work instantly).")
		return
	}

	if isOwner && a.vstudy != nil && hasVStudyQueryAction(res.Actions) {
		if vctx := a.resolveVStudyQueryContext(ctx, res.Actions); vctx != "" {
			payload.VStudyContext = vctx
			payload.CorrectiveNote = "You now have the requested live-synced <vstudy_context>. Answer the user's question directly and accurately (and emit any needed schedule/reminder/task/note actions, without repeating query_vstudy)."
			if followRes, followErr := a.runAgentLoop(ctx, phone, isOwner, payload, 3); followErr == nil && followRes != nil {
				res = followRes
			}
		}
	}

	if needsActionConsistencyRetry(userText, res) {
		fmt.Printf("[AI] Reply claimed an action or future promise with empty actions[]; retrying once for %s\n", phone)
		payload.CorrectiveNote = "Your previous JSON claimed you saved, scheduled, updated, completed an item, OR promised future monitoring/follow-up/notification, while 'actions' was empty []. You MUST emit concrete actions ('create_workflow', 'watch_team_reply', 'create_reminder', etc.) so your promise actually executes autonomously!"
		if retryRes, retryErr := a.runAgentLoop(ctx, phone, isOwner, payload, 2); retryErr == nil && retryRes != nil {
			res = retryRes
		}
	}

	allNotes := make([]Note, 0, len(notes)+len(recalledNotes)+len(memoryIndex))
	allNotes = append(allNotes, notes...)
	allNotes = append(allNotes, recalledNotes...)
	allNotes = append(allNotes, memoryIndex...)
	allCompanyNotes := make([]Note, 0, len(mergedCompanyNotes)+len(companyIndex))
	allCompanyNotes = append(allCompanyNotes, mergedCompanyNotes...)
	allCompanyNotes = append(allCompanyNotes, companyIndex...)
	receipts := a.applyActionsWithContext(ctx, phone, nowLocal, reminders, recentFired, tasks, allNotes, allCompanyNotes, res.Actions)
	if watchReceipts := a.ensureWatchersFromTurn(ctx, phone, nowLocal, userText, res.Actions); len(watchReceipts) > 0 {
		receipts = append(receipts, watchReceipts...)
	}
	if a.team != nil && len(unreadTeam) > 0 {
		var unreadIDs []int64
		for _, um := range unreadTeam {
			unreadIDs = append(unreadIDs, um.ID)
		}
		_ = a.team.MarkReadFor(ctx, phone, unreadIDs)
	}
	if res.SessionSummary != "" {
		_ = a.store.SetSessionSummary(ctx, phone, res.SessionSummary)
	}
	if len(res.Actions) == 0 && strings.HasSuffix(strings.TrimSpace(res.Reply), ":") {
		includeUpcoming := !strings.Contains(strings.ToLower(userText), "today")
		res.Reply = formatScheduleSummary(nowLocal, reminders, tasks, notes, a.cfg.Location, includeUpcoming)
	}
	finalReply := formatReplyWithReceipts(res.Reply, receipts)

	// Store only res.Reply in chat history so internal receipt lines are not echoed by future LLM turns.
	if err := a.store.AppendChatTurn(ctx, phone, userText, res.Reply); err != nil {
		fmt.Printf("[AI] Chat history save warning: %v\n", err)
	}

	// Deterministically fire any waiting team reply watchers targeting this speaker.
	a.triggerTeamWatchersOnReply(ctx, wm, phone, userText, res.Reply, nowLocal)
	// Evaluate any general-purpose AI-created workflows listening for team/incoming messages.
	if isNonOwnerPartner(phone) {
		a.evaluateWorkflowTriggersForEvent(ctx, wm, []string{"TEAM_REPLY", "HYBRID", "ANY_MESSAGE"}, phone, userText)
	} else {
		a.evaluateWorkflowTriggersForEvent(ctx, wm, []string{"ANY_MESSAGE"}, phone, userText)
	}

	if _, err := wm.SendTextMessage(phone, finalReply); err != nil {
		fmt.Printf("[AI] Failed to send reply to %s: %v\n", phone, err)
	}
}

func needsActionConsistencyRetry(userText string, res *AIActionResponse) bool {
	if res == nil || len(res.Actions) > 0 {
		return false
	}
	u := strings.ToLower(strings.TrimSpace(userText))
	if strings.HasPrefix(u, "list") || strings.Contains(u, "timetable") || strings.HasPrefix(u, "what ") || strings.HasPrefix(u, "show ") {
		return false
	}
	r := strings.ToLower(res.Reply)
	claimPhrases := []string{
		"reminder set",
		"i'll remind you",
		"i will remind you",
		"i've added",
		"i have added",
		"added both",
		"added two",
		"meeting scheduled",
		"i've scheduled",
		"i have scheduled",
		"i've updated",
		"i have updated",
		"marked your",
		"marked as",
		"you've completed",
		"i've cancelled",
		"i've canceled",
		"i've noted",
		// Promises of future monitoring/follow-up that MUST be backed by an executable watcher/workflow:
		"standing by",
		"i'll ping you",
		"i will ping you",
		"i'll notify you",
		"i will notify you",
		"i'll let you know",
		"i'll follow up",
		"i will follow up",
		"i'll check back",
		"i'll monitor",
		"the moment he replies",
		"the moment she replies",
		"the moment they reply",
	}
	for _, p := range claimPhrases {
		if strings.Contains(r, p) {
			return true
		}
	}
	return false
}

func formatReplyWithReceipts(reply string, receipts []string) string {
	reply = strings.TrimSpace(reply)
	if len(receipts) == 0 {
		return reply
	}
	return reply + "\n\n" + strings.Join(receipts, "\n")
}

func resolveActionReminderTime(act AIAction, nowLocal time.Time, loc *time.Location) (time.Time, error) {
	if act.DelayMinutes > 0 {
		return nowLocal.Add(time.Duration(act.DelayMinutes) * time.Minute), nil
	}
	if strings.TrimSpace(act.LocalTime) != "" {
		return parseFlexibleTime(act.LocalTime, loc)
	}
	if strings.TrimSpace(act.RemindAt) != "" {
		return parseFlexibleTime(act.RemindAt, loc)
	}
	if strings.TrimSpace(act.ScheduleFrom) != "" {
		fromT, err := parseFlexibleTime(act.ScheduleFrom, loc)
		if err != nil {
			return time.Time{}, err
		}
		if strings.EqualFold(strings.TrimSpace(act.ItemType), "MEETING") && fromT.Sub(nowLocal) > 20*time.Minute {
			return fromT.Add(-15 * time.Minute), nil
		}
		return fromT, nil
	}
	return time.Time{}, fmt.Errorf("missing reminder time")
}

func resolveTargetTaskIDs(act AIAction, openTasks []Task) []int64 {
	if act.ID > 0 {
		return []int64{act.ID}
	}
	needle := strings.ToLower(strings.TrimSpace(act.TitleMatch))
	if needle == "" {
		needle = strings.ToLower(strings.TrimSpace(act.Title))
	}
	if needle != "" {
		var ids []int64
		for _, t := range openTasks {
			if strings.Contains(strings.ToLower(t.Title), needle) {
				ids = append(ids, t.ID)
			}
		}
		if len(ids) > 0 {
			return ids
		}
	}
	return nil
}

func parseMuteRange(act AIAction, nowLocal time.Time, loc *time.Location) (time.Time, time.Time, error) {
	if act.Minutes > 0 {
		return nowLocal, nowLocal.Add(time.Duration(act.Minutes) * time.Minute), nil
	}
	fromT := nowLocal
	if strings.TrimSpace(act.MuteFrom) != "" {
		t, err := parseFlexibleTime(act.MuteFrom, loc)
		if err != nil {
			return time.Time{}, time.Time{}, err
		}
		fromT = t
	}
	if strings.TrimSpace(act.MuteTo) == "" {
		return fromT, fromT.Add(1 * time.Hour), nil
	}
	toT, err := parseFlexibleTime(act.MuteTo, loc)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !toT.After(fromT) {
		return time.Time{}, time.Time{}, fmt.Errorf("mute_to must be after mute_from")
	}
	return fromT, toT, nil
}

func resolveTargetReminderIDs(act AIAction, active []Reminder) []int64 {
	if act.ID > 0 {
		return []int64{act.ID}
	}
	needle := strings.ToLower(strings.TrimSpace(act.TitleMatch))
	if needle == "" {
		needle = strings.ToLower(strings.TrimSpace(act.Title))
	}
	if needle != "" {
		var ids []int64
		for _, r := range active {
			if strings.Contains(strings.ToLower(r.Title), needle) {
				ids = append(ids, r.ID)
			}
		}
		if len(ids) > 0 {
			return ids
		}
	}
	if len(active) == 1 {
		return []int64{active[0].ID}
	}
	return nil
}

func resolveTargetReminderID(act AIAction, active []Reminder) int64 {
	ids := resolveTargetReminderIDs(act, active)
	if len(ids) == 0 {
		return 0
	}
	return ids[0]
}

func reminderTitleByID(id int64, active []Reminder) string {
	for _, r := range active {
		if r.ID == id {
			return r.Title
		}
	}
	return ""
}

func resolveTargetNoteID(act AIAction, notes []Note) int64 {
	if act.ID > 0 {
		return act.ID
	}
	needle := strings.ToLower(strings.TrimSpace(act.TitleMatch))
	if needle == "" {
		needle = strings.ToLower(strings.TrimSpace(act.Title))
	}
	if needle != "" {
		for _, n := range notes {
			if strings.Contains(strings.ToLower(n.Title), needle) || strings.Contains(strings.ToLower(n.Content), needle) {
				return n.ID
			}
		}
	}
	return 0
}

func (a *AssistantService) applyActions(ctx context.Context, phone string, nowLocal time.Time, activeReminders []Reminder, openTasks []Task, recentNotes []Note, actions []AIAction) []string {
	return a.applyActionsWithContext(ctx, phone, nowLocal, activeReminders, nil, openTasks, recentNotes, nil, actions)
}

func resolveNoteTargetOwner(act AIAction, personalPhone string, personalNotes, companyNotes []Note) (string, int64) {
	scope := strings.ToLower(strings.TrimSpace(act.Scope))
	if scope == "company" || scope == "team" || scope == "shared" || scope == "flarenet" {
		return CompanyMemoryPhone, resolveTargetNoteID(act, companyNotes)
	}
	if scope == "personal" {
		return personalPhone, resolveTargetNoteID(act, personalNotes)
	}
	if id := resolveTargetNoteID(act, personalNotes); id > 0 {
		// If explicit ID wasn't in personal notes, check companyNotes too
		if act.ID > 0 {
			for _, n := range personalNotes {
				if n.ID == act.ID {
					return personalPhone, id
				}
			}
			for _, n := range companyNotes {
				if n.ID == act.ID {
					return CompanyMemoryPhone, act.ID
				}
			}
		}
		return personalPhone, id
	}
	if cid := resolveTargetNoteID(act, companyNotes); cid > 0 {
		return CompanyMemoryPhone, cid
	}
	return personalPhone, act.ID
}

func resolveReminderWithFiredFallback(act AIAction, activeReminders, recentFired []Reminder) int64 {
	if act.ID > 0 {
		return act.ID
	}
	if strings.TrimSpace(act.TitleMatch) != "" || strings.TrimSpace(act.Title) != "" {
		if id := resolveTargetReminderID(act, activeReminders); id > 0 {
			return id
		}
		if id := resolveTargetReminderID(act, recentFired); id > 0 {
			return id
		}
	}
	if len(recentFired) > 0 {
		return recentFired[0].ID
	}
	return resolveTargetReminderID(act, activeReminders)
}

func (a *AssistantService) applyActionsWithContext(ctx context.Context, phone string, nowLocal time.Time, activeReminders, recentFired []Reminder, openTasks []Task, recentNotes, companyNotes []Note, actions []AIAction) []string {
	var receipts []string
	for _, act := range actions {
		fmt.Printf("[AI] Action for %s: type=%s target=%s id=%d\n", phone, act.Type, act.Target, act.ID)
		switch act.Type {
		case "create_schedule", "create_reminder":
			if strings.TrimSpace(act.Title) == "" {
				continue
			}
			remindAt, err := resolveActionReminderTime(act, nowLocal, a.cfg.Location)
			if err != nil {
				fmt.Printf("[AI] Invalid reminder time (from=%q local_time=%q remind_at=%q): %v\n", act.ScheduleFrom, act.LocalTime, act.RemindAt, err)
				continue
			}
			rec := normalizeRecurrence(act.Recurrence)
			if rec == "NONE" && remindAt.Before(nowLocal.Add(-2*time.Minute)) {
				fmt.Printf("[AI] Rejected past reminder time %s for %q\n", remindAt.Format(time.RFC3339), act.Title)
				receipts = append(receipts, fmt.Sprintf("⚠️ _Skipped past time (%s) for \"%s\"_", remindAt.In(a.cfg.Location).Format("02 Jan, 3:04 PM"), act.Title))
				continue
			}

			var fromPtr, toPtr *time.Time
			if strings.TrimSpace(act.ScheduleFrom) != "" {
				if ft, err := parseFlexibleTime(act.ScheduleFrom, a.cfg.Location); err == nil {
					fromPtr = &ft
				}
			}
			if strings.TrimSpace(act.ScheduleTo) != "" {
				if tt, err := parseFlexibleTime(act.ScheduleTo, a.cfg.Location); err == nil {
					toPtr = &tt
				}
			}

			itemType := act.ItemType
			if itemType == "" {
				if act.Type == "create_schedule" || fromPtr != nil {
					itemType = "MEETING"
				} else {
					itemType = "REMINDER"
				}
			}
			maxRepeats := 1
			if act.Urgent {
				maxRepeats = urgentReminderRepeats
			}

			id, conflicts, err := a.store.CreateSchedule(ctx, CreateScheduleParams{
				Phone:        phone,
				Title:        act.Title,
				ItemType:     itemType,
				ScheduleFrom: fromPtr,
				ScheduleTo:   toPtr,
				RemindAt:     remindAt,
				Recurrence:   rec,
				Status:       act.Status,
				MaxRepeats:   maxRepeats,
			})
			if err != nil {
				fmt.Printf("[AI] CreateSchedule error: %v\n", err)
				continue
			}
			recBadge := ""
			if rec != "NONE" {
				recBadge = " [" + strings.ToLower(rec) + "]"
			}
			receipts = append(receipts, fmt.Sprintf("✓ _#%d [%s]%s: %s (%s)_", id, normalizeItemType(itemType, "REMINDER"), recBadge, strings.TrimSpace(act.Title), remindAt.In(a.cfg.Location).Format("02 Jan, 3:04 PM")))
			if len(conflicts) > 0 {
				receipts = append(receipts, fmt.Sprintf("⚠️ _Schedule overlap with #%d: %s_", conflicts[0].ID, conflicts[0].Title))
			}

		case "alter_item", "update_reminder":
			target := strings.ToLower(strings.TrimSpace(act.Target))
			if target == "note" {
				noteOwner, noteID := resolveNoteTargetOwner(act, phone, recentNotes, companyNotes)
				newContent := strings.TrimSpace(act.Content)
				if noteID > 0 && (newContent != "" || strings.TrimSpace(act.Title) != "" || strings.TrimSpace(act.Tags) != "" || strings.TrimSpace(act.NoteType) != "") {
					if err := a.store.UpdateMemoryNote(ctx, noteOwner, noteID, act.NoteType, act.Title, act.Tags, newContent); err == nil {
						receipts = append(receipts, fmt.Sprintf("✓ _Updated memory #%d_", noteID))
					}
				}
				continue
			}
			isTask := target == "task"
			if target == "" && act.ID <= 0 && len(resolveTargetReminderIDs(act, activeReminders)) == 0 && len(recentFired) == 0 && len(resolveTargetTaskIDs(act, openTasks)) > 0 {
				isTask = true
			}
			if isTask {
				ids := resolveTargetTaskIDs(act, openTasks)
				if len(ids) == 0 && act.ID > 0 {
					ids = []int64{act.ID}
				}
				var fromPtr, toPtr *time.Time
				if strings.TrimSpace(act.ScheduleFrom) != "" {
					if ft, err := parseFlexibleTime(act.ScheduleFrom, a.cfg.Location); err == nil {
						fromPtr = &ft
					}
				}
				if strings.TrimSpace(act.ScheduleTo) != "" {
					if tt, err := parseFlexibleTime(act.ScheduleTo, a.cfg.Location); err == nil {
						toPtr = &tt
					}
				}
				for _, tid := range ids {
					if err := a.store.AlterTask(ctx, phone, tid, AlterTaskParams{
						Title:        act.Title,
						ItemType:     act.ItemType,
						DueDate:      act.DueDate,
						Status:       act.Status,
						Recurrence:   act.Recurrence,
						ScheduleFrom: fromPtr,
						ScheduleTo:   toPtr,
					}); err == nil {
						receipts = append(receipts, fmt.Sprintf("✓ _Updated task #%d_", tid))
					}
				}
				continue
			}

			targetID := resolveReminderWithFiredFallback(act, activeReminders, recentFired)
			if targetID <= 0 {
				continue
			}
			var parsedRemind, fromPtr, toPtr *time.Time
			if act.DelayMinutes > 0 || strings.TrimSpace(act.LocalTime) != "" || strings.TrimSpace(act.RemindAt) != "" || strings.TrimSpace(act.ScheduleFrom) != "" {
				if t, err := resolveActionReminderTime(act, nowLocal, a.cfg.Location); err == nil && !t.Before(nowLocal.Add(-2*time.Minute)) {
					parsedRemind = &t
				}
			}
			if strings.TrimSpace(act.ScheduleFrom) != "" {
				if ft, err := parseFlexibleTime(act.ScheduleFrom, a.cfg.Location); err == nil {
					fromPtr = &ft
				}
			}
			if strings.TrimSpace(act.ScheduleTo) != "" {
				if tt, err := parseFlexibleTime(act.ScheduleTo, a.cfg.Location); err == nil {
					toPtr = &tt
				}
			}
			if err := a.store.AlterReminder(ctx, phone, targetID, AlterReminderParams{
				Title:        act.Title,
				ItemType:     act.ItemType,
				Status:       act.Status,
				ScheduleFrom: fromPtr,
				ScheduleTo:   toPtr,
				RemindAt:     parsedRemind,
				Recurrence:   act.Recurrence,
			}); err == nil {
				receipts = append(receipts, fmt.Sprintf("✓ _Updated #%d_", targetID))
			}

		case "delete_item":
			target := strings.ToLower(strings.TrimSpace(act.Target))
			switch target {
			case "task":
				for _, tid := range resolveTargetTaskIDs(act, openTasks) {
					if err := a.store.DeleteTask(ctx, phone, tid); err == nil {
						receipts = append(receipts, fmt.Sprintf("✓ _Deleted task #%d_", tid))
					}
				}
			case "note":
				noteOwner, noteID := resolveNoteTargetOwner(act, phone, recentNotes, companyNotes)
				if noteID > 0 {
					if err := a.store.DeleteNote(ctx, noteOwner, noteID); err == nil {
						receipts = append(receipts, fmt.Sprintf("✓ _Deleted note #%d_", noteID))
					}
				}
			default:
				remIDs := resolveTargetReminderIDs(act, activeReminders)
				for _, rid := range remIDs {
					if err := a.store.DeleteReminder(ctx, phone, rid); err == nil {
						receipts = append(receipts, fmt.Sprintf("✓ _Removed #%d_", rid))
					}
				}
				if len(remIDs) == 0 && target == "" {
					for _, tid := range resolveTargetTaskIDs(act, openTasks) {
						if err := a.store.DeleteTask(ctx, phone, tid); err == nil {
							receipts = append(receipts, fmt.Sprintf("✓ _Deleted task #%d_", tid))
						}
					}
				}
			}

		case "mute_item":
			fromT, toT, err := parseMuteRange(act, nowLocal, a.cfg.Location)
			if err != nil {
				fmt.Printf("[AI] Invalid mute window: %v\n", err)
				continue
			}
			target := strings.ToLower(strings.TrimSpace(act.Target))
			if target == "task" {
				for _, tid := range resolveTargetTaskIDs(act, openTasks) {
					if err := a.store.MuteTask(ctx, phone, tid, fromT, toT); err == nil {
						receipts = append(receipts, fmt.Sprintf("🔇 _Muted task #%d until %s_", tid, toT.In(a.cfg.Location).Format("02 Jan, 3:04 PM")))
					}
				}
			} else {
				for _, rid := range resolveTargetReminderIDs(act, activeReminders) {
					if err := a.store.MuteReminder(ctx, phone, rid, fromT, toT); err == nil {
						receipts = append(receipts, fmt.Sprintf("🔇 _Muted #%d (%s – %s)_", rid, fromT.In(a.cfg.Location).Format("02 Jan 3:04 PM"), toT.In(a.cfg.Location).Format("02 Jan 3:04 PM")))
					}
				}
			}

		case "unmute_item":
			if strings.ToLower(strings.TrimSpace(act.Target)) == "task" {
				for _, tid := range resolveTargetTaskIDs(act, openTasks) {
					_ = a.store.UnmuteTask(ctx, phone, tid)
					receipts = append(receipts, fmt.Sprintf("🔔 _Unmuted task #%d_", tid))
				}
			} else {
				for _, rid := range resolveTargetReminderIDs(act, activeReminders) {
					_ = a.store.UnmuteReminder(ctx, phone, rid)
					receipts = append(receipts, fmt.Sprintf("🔔 _Unmuted #%d_", rid))
				}
			}

		case "mute_all":
			fromT, toT, err := parseMuteRange(act, nowLocal, a.cfg.Location)
			if err == nil {
				if err := a.store.SetGlobalDND(ctx, phone, fromT, toT); err == nil {
					receipts = append(receipts, fmt.Sprintf("🔕 _Focus DND active (%s – %s)_", fromT.In(a.cfg.Location).Format("02 Jan 3:04 PM"), toT.In(a.cfg.Location).Format("02 Jan 3:04 PM")))
				}
			}

		case "unmute_all":
			if err := a.store.ClearGlobalDND(ctx, phone); err == nil {
				receipts = append(receipts, "🔔 _Focus DND cleared_")
			}

		case "snooze_reminder":
			mins := act.Minutes
			if mins <= 0 {
				mins = 15
			}
			targetID := resolveReminderWithFiredFallback(act, activeReminders, recentFired)
			if targetID > 0 {
				until := nowLocal.Add(time.Duration(mins) * time.Minute)
				if err := a.store.SnoozeReminder(ctx, phone, targetID, until); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Snoozed #%d until %s_", targetID, until.In(a.cfg.Location).Format("3:04 PM")))
				}
			}

		case "cancel_reminder":
			for _, id := range resolveTargetReminderIDs(act, activeReminders) {
				if err := a.store.CancelReminder(ctx, phone, id); err == nil {
					title := reminderTitleByID(id, activeReminders)
					if title != "" {
						receipts = append(receipts, fmt.Sprintf("✓ _Removed #%d: %s_", id, title))
					} else {
						receipts = append(receipts, fmt.Sprintf("✓ _Removed #%d_", id))
					}
				}
			}

		case "clear_all_reminders":
			if count, err := a.store.CancelAllReminders(ctx, phone); err == nil && count > 0 {
				receipts = append(receipts, fmt.Sprintf("✓ _Removed %d reminder(s)_", count))
			}

		case "dismiss_active_reminders":
			if acked, err := a.store.AcknowledgeNotifyingReminders(ctx, phone, a.cfg.Location); err == nil && len(acked) > 0 {
				receipts = append(receipts, fmt.Sprintf("✓ _Cleared %d active reminder(s)_", len(acked)))
			}

		case "add_task":
			if strings.TrimSpace(act.Title) != "" {
				var fromPtr, toPtr *time.Time
				if strings.TrimSpace(act.ScheduleFrom) != "" {
					if ft, err := parseFlexibleTime(act.ScheduleFrom, a.cfg.Location); err == nil {
						fromPtr = &ft
					}
				}
				if strings.TrimSpace(act.ScheduleTo) != "" {
					if tt, err := parseFlexibleTime(act.ScheduleTo, a.cfg.Location); err == nil {
						toPtr = &tt
					}
				}
				if id, err := a.store.CreateTask(ctx, phone, act.Title, act.ItemType, act.DueDate, act.Status, act.Recurrence, fromPtr, toPtr); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Task #%d added: %s_", id, strings.TrimSpace(act.Title)))
				}
			}

		case "update_task":
			if act.ID > 0 {
				if err := a.store.UpdateTask(ctx, phone, act.ID, act.Title, act.DueDate); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Updated task #%d_", act.ID))
				}
			}

		case "complete_task":
			if err := a.store.CompleteTask(ctx, phone, act.ID, act.TitleMatch); err == nil {
				receipts = append(receipts, "✓ _Task marked complete_")
			}

		case "delete_task":
			if act.ID > 0 {
				if err := a.store.DeleteTask(ctx, phone, act.ID); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Removed task #%d_", act.ID))
				}
			}

		case "add_note":
			if strings.TrimSpace(act.Content) != "" {
				noteOwner := phone
				scopeBadge := ""
				if strings.EqualFold(strings.TrimSpace(act.Scope), "company") || strings.EqualFold(strings.TrimSpace(act.Scope), "team") {
					noteOwner = CompanyMemoryPhone
					scopeBadge = " [Flarenet]"
				}
				if id, updated, err := a.store.UpsertMemoryNote(ctx, noteOwner, act.NoteType, act.Title, act.Tags, act.Content); err == nil {
					if updated {
						receipts = append(receipts, fmt.Sprintf("✓ _Updated%s memory (#%d)_", scopeBadge, id))
					} else {
						receipts = append(receipts, fmt.Sprintf("✓ _Saved%s to memory (#%d)_", scopeBadge, id))
					}
				}
			}

		case "update_note":
			noteOwner, noteID := resolveNoteTargetOwner(act, phone, recentNotes, companyNotes)
			newContent := strings.TrimSpace(act.Content)
			if noteID > 0 && (newContent != "" || strings.TrimSpace(act.Title) != "" || strings.TrimSpace(act.Tags) != "" || strings.TrimSpace(act.NoteType) != "") {
				if err := a.store.UpdateMemoryNote(ctx, noteOwner, noteID, act.NoteType, act.Title, act.Tags, newContent); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Updated memory #%d_", noteID))
				}
			}

		case "delete_note":
			noteOwner, noteID := resolveNoteTargetOwner(act, phone, recentNotes, companyNotes)
			if noteID > 0 {
				if err := a.store.DeleteNote(ctx, noteOwner, noteID); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Removed note #%d_", noteID))
				}
			}

		case "leave_team_message":
			if a.team != nil && strings.TrimSpace(act.Content) != "" {
				senderName := "Bhuvanesh H"
				senderRole := "Managing Director"
				if sm := ResolveTeamMember(phone); sm != nil {
					senderName = sm.Name
					senderRole = sm.Role
				}
				targetQuery := strings.TrimSpace(act.TitleMatch)
				if targetQuery == "" {
					targetQuery = strings.TrimSpace(act.Phone)
				}
				if targetQuery == "" {
					targetQuery = strings.TrimSpace(act.Title)
				}
				deliverNow := strings.EqualFold(strings.TrimSpace(act.Priority), "URGENT")
				if act.DeliverNow != nil {
					deliverNow = *act.DeliverNow
				}

				var targets []TeamMember
				if strings.EqualFold(targetQuery, "all") || strings.EqualFold(targetQuery, "team") || strings.EqualFold(targetQuery, "everyone") {
					for _, tm := range FlarenetDefaultRoster {
						if tm.Phone != phone {
							targets = append(targets, tm)
						}
					}
				} else if tm := ResolveTeamMember(targetQuery); tm != nil {
					targets = append(targets, *tm)
				}

				if len(targets) == 0 {
					receipts = append(receipts, "⚠️ _Could not match team member — specify Bhuvanesh, Aswath, Rohit, Vishal, Tharun, or all._")
					continue
				}

				wingmanWM := a.findConnectedInstance()
				for _, tm := range targets {
					status := "UNREAD"
					msgID, err := a.team.LeaveMessage(ctx, TeamMessage{
						FromPhone:  phone,
						FromName:   senderName,
						FromRole:   senderRole,
						ToPhone:    tm.Phone,
						ToName:     tm.Name,
						ToRole:     tm.Role,
						Message:    act.Content,
						Priority:   act.Priority,
						DeliverNow: deliverNow,
						Status:     status,
					})
					if err != nil {
						continue
					}
					if deliverNow && wingmanWM != nil && !wingmanWM.IsReadOnly() {
						outText := formatOutboundTeamMessage(senderName, act.Priority, act.Content)
						if _, sendErr := wingmanWM.SendTextMessage(tm.Phone, outText); sendErr == nil {
							_ = a.team.MarkDelivered(ctx, msgID)
							_ = a.store.AppendAssistantNotification(ctx, tm.Phone, outText)
							receipts = append(receipts, fmt.Sprintf("📨 _Sent to *%s* (#msg-%d)_", tm.Name, msgID))
							continue
						}
					}
					receipts = append(receipts, fmt.Sprintf("📌 _Left message #msg-%d for *%s*_", msgID, tm.Name))
				}
			}

		case "mark_team_messages_read":
			if a.team != nil {
				var ids []int64
				if act.ID > 0 {
					ids = []int64{act.ID}
				}
				_ = a.team.MarkReadFor(ctx, phone, ids)
			}

		case "assign_team_task":
			if strings.TrimSpace(act.Title) != "" {
				senderName := "Bhuvanesh H"
				if sm := ResolveTeamMember(phone); sm != nil {
					senderName = sm.Name
				}
				targetQuery := strings.TrimSpace(act.TitleMatch)
				if targetQuery == "" {
					targetQuery = strings.TrimSpace(act.Phone)
				}
				tm := ResolveTeamMember(targetQuery)
				if tm == nil {
					receipts = append(receipts, "⚠️ _Could not match Flarenet teammate for task assignment._")
					continue
				}
				taskTitle := fmt.Sprintf("%s [Assigned by %s]", strings.TrimSpace(act.Title), senderName)
				tid, err := a.store.CreateTask(ctx, tm.Phone, taskTitle, "TASK", act.DueDate, "PENDING", act.Recurrence, nil, nil)
				if err == nil {
					if strings.TrimSpace(act.LocalTime) != "" || strings.TrimSpace(act.RemindAt) != "" || act.DelayMinutes > 0 {
						if rTime, rErr := resolveActionReminderTime(act, nowLocal, a.cfg.Location); rErr == nil && !rTime.Before(nowLocal.Add(-2*time.Minute)) {
							_, _, _ = a.store.CreateSchedule(ctx, CreateScheduleParams{
								Phone:      tm.Phone,
								Title:      taskTitle,
								ItemType:   "REMINDER",
								RemindAt:   rTime,
								Recurrence: normalizeRecurrence(act.Recurrence),
								Status:     "PENDING",
								MaxRepeats: 1,
							})
						}
					}
					if wingmanWM := a.findConnectedInstance(); wingmanWM != nil && !wingmanWM.IsReadOnly() && tm.Phone != phone {
						dueNote := ""
						if strings.TrimSpace(act.DueDate) != "" {
							dueNote = " (due " + strings.TrimSpace(act.DueDate) + ")"
						}
						notifyText := fmt.Sprintf("📋 *New Flarenet Task (#%d) from %s:*\n%s%s", tid, senderName, strings.TrimSpace(act.Title), dueNote)
						if _, sendErr := wingmanWM.SendTextMessage(tm.Phone, notifyText); sendErr == nil {
							_ = a.store.AppendAssistantNotification(ctx, tm.Phone, notifyText)
						}
					}
					receipts = append(receipts, fmt.Sprintf("📋 _Assigned task #%d to *%s*_", tid, tm.Name))
				}
			}

		case "add_alert_rule":
			if a.monitor != nil && a.monitor.store != nil {
				if id, err := a.monitor.store.AddRule(ctx, MonitorRule{
					InstanceName:    "Bhuvi",
					RuleType:        act.ItemType,
					Pattern:         act.TitleMatch,
					Action:          act.Status,
					RemindDelayMins: act.Minutes,
				}); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Monitor alert rule #%d added_", id))
				}
			}

		case "delete_alert_rule":
			if a.monitor != nil && a.monitor.store != nil && act.ID > 0 {
				if err := a.monitor.store.DeleteRule(ctx, act.ID); err == nil {
					receipts = append(receipts, fmt.Sprintf("✓ _Deleted monitor alert rule #%d_", act.ID))
				}
			}

		case "set_chat_label":
			if a.monitor != nil && a.monitor.store != nil {
				mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
				if mainInst == "" {
					mainInst = "Bhuvi"
				}
				query := strings.TrimSpace(act.TitleMatch)
				if query == "" {
					query = strings.TrimSpace(act.Title)
				}
				chat, _ := a.monitor.store.FindMatchingChat(ctx, mainInst, query)
				chatJID := ""
				chatName := query
				chatType := ""
				if chat != nil {
					chatJID = chat.ChatJID
					chatName = chat.ChatName
					chatType = chat.ChatType
				} else if strings.Contains(query, "@") {
					chatJID = query
				}
				if chatJID != "" {
					label := strings.TrimSpace(act.ItemType)
					if label == "" {
						label = strings.TrimSpace(act.NoteType)
					}
					prio := strings.TrimSpace(act.Priority)
					if prio == "" {
						prio = strings.TrimSpace(act.Status)
					}
					if err := a.monitor.store.SetChatLabel(ctx, ChatLabel{
						InstanceName: mainInst,
						ChatJID:      chatJID,
						ChatName:     chatName,
						ChatType:     chatType,
						Label:        label,
						Priority:     prio,
						Tags:         act.Tags,
						Summary:      act.Content,
						AutoLabeled:  false,
					}); err == nil {
						receipts = append(receipts, fmt.Sprintf("🏷️ _Labeled *%s* as *%s* (%s)_", chatName, label, normalizeChatPriority(prio)))
					}
				}
			}

		case "auto_label_chats":
			if a.monitor != nil {
				mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
				if mainInst == "" {
					mainInst = "Bhuvi"
				}
				labeled, err := a.monitor.AutoLabelChats(ctx, mainInst, act.TitleMatch, 10)
				if err == nil && len(labeled) > 0 {
					for _, l := range labeled {
						name := l.ChatName
						if name == "" {
							name = l.ChatJID
						}
						receipts = append(receipts, fmt.Sprintf("🏷️ _%s → *%s* (%s)_", name, l.Label, l.Priority))
					}
				}
			}

		case "analyze_all_conversations":
			if a.monitor != nil {
				mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
				if mainInst == "" {
					mainInst = "Bhuvi"
				}
				if strings.TrimSpace(act.TitleMatch) != "" {
					if lbl, err := a.monitor.AnalyzeChatContext(ctx, mainInst, act.TitleMatch); err == nil && lbl != nil {
						name := lbl.ChatName
						if name == "" {
							name = lbl.ChatJID
						}
						receipts = append(receipts, fmt.Sprintf("🧠 _Analyzed *%s* (*%s* | %s)_", name, lbl.Label, lbl.Priority))
					}
				} else if analyzed, err := a.monitor.AnalyzeAllPending(ctx, mainInst, 10); err == nil {
					if len(analyzed) > 0 {
						receipts = append(receipts, fmt.Sprintf("🧠 _Updated rolling context & memory for %d Main Account conversation(s)_", len(analyzed)))
					} else {
						receipts = append(receipts, "🧠 _All Main Account conversations are already up to date_")
					}
				}
			}

		case "propose_outbound_message":
			if a.monitor != nil && a.monitor.store != nil && strings.TrimSpace(act.Content) != "" {
				mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
				if mainInst == "" {
					mainInst = "Bhuvi"
				}
				candidate := strings.TrimSpace(act.Phone)
				if candidate == "" {
					candidate = strings.TrimSpace(act.TitleMatch)
				}
				if candidate == "" {
					candidate = strings.TrimSpace(act.Target)
				}
				target, resolvedLabel := a.monitor.store.ResolveRecipientTarget(ctx, mainInst, candidate)
				if target == "" && candidate != "" && strings.Contains(candidate, "@") {
					target = candidate
				}
				disp := strings.TrimSpace(act.Title)
				if disp == "" {
					disp = resolvedLabel
				}
				if target != "" {
					if ps, err := a.monitor.store.CreatePendingSend(ctx, phone, target, disp, act.Content, act.Reason); err == nil {
						receipts = append(receipts, fmt.Sprintf("📤 _Approval required (*#send-%d*) → *%s* (%s): reply *approve #%d* to send via WingMan, or *reject #%d* to cancel._", ps.ID, ps.RecipientLabel, ps.Target, ps.ID, ps.ID))
					}
				} else {
					receipts = append(receipts, "⚠️ _Could not resolve recipient phone/JID — ask for the number first._")
				}
			}

		case "watch_team_reply":
			if wr := a.createWatchersForAction(ctx, phone, nowLocal, act); len(wr) > 0 {
				receipts = append(receipts, wr...)
			}

		case "cancel_team_watcher", "resolve_team_watcher":
			if a.team != nil {
				status := strings.ToUpper(strings.TrimSpace(act.Status))
				if status == "" {
					status = "CANCELLED"
				}
				if act.ID > 0 {
					if err := a.team.ResolveWatcher(ctx, act.ID, status); err == nil {
						receipts = append(receipts, fmt.Sprintf("✓ _Closed watcher #watch-%d_", act.ID))
					}
				} else if tm := ResolveTeamMember(firstNonEmpty(act.TitleMatch, act.Title)); tm != nil {
					if ws, err := a.team.ListWaitingWatchersForTarget(ctx, tm.Phone); err == nil {
						for _, w := range ws {
							if w.RequesterPhone == phone {
								_ = a.team.ResolveWatcher(ctx, w.ID, status)
								receipts = append(receipts, fmt.Sprintf("✓ _Closed watcher #watch-%d (%s)_", w.ID, tm.Name))
							}
						}
					}
				}
			}

		case "create_workflow":
			if a.workflows != nil && (strings.TrimSpace(act.Goal) != "" || strings.TrimSpace(act.Content) != "") {
				ownerName := "Bhuvanesh H"
				if rm := ResolveTeamMember(phone); rm != nil {
					ownerName = rm.Name
				}
				nextRun := computeNextWorkflowRun(act.ScheduleExpr, firstNonEmpty(act.LocalTime, act.RemindAt), act.DelayMinutes, nowLocal, a.cfg.Location)
				wfName := firstNonEmpty(act.Title, act.TitleMatch, "Autonomous Workflow")
				trigType := firstNonEmpty(act.TriggerType, act.Target)
				if trigType == "" {
					if nextRun != nil && firstNonEmpty(act.TitleMatch, act.TriggerFilter) == "" {
						trigType = "TIME"
					} else if nextRun != nil {
						trigType = "HYBRID"
					} else {
						trigType = "TEAM_REPLY"
					}
				}
				wfID, wErr := a.workflows.CreateWorkflow(ctx, AgentWorkflow{
					OwnerPhone:    phone,
					OwnerName:     ownerName,
					Name:          wfName,
					TriggerType:   trigType,
					TriggerFilter: firstNonEmpty(act.TriggerFilter, act.TitleMatch, "*"),
					Condition:     strings.TrimSpace(act.Condition),
					Goal:          firstNonEmpty(act.Goal, act.Content),
					ScheduleExpr:  strings.TrimSpace(act.ScheduleExpr),
					NextRunAt:     nextRun,
					MaxRuns:       act.MaxRuns,
				})
				if wErr == nil {
					receipts = append(receipts, fmt.Sprintf("⚙️ _Created workflow *%s* (#wf-%d | %s)_", wfName, wfID, normalizeWorkflowTrigger(trigType)))
				}
			}

		case "cancel_workflow", "pause_workflow", "complete_workflow":
			if a.workflows != nil {
				st := "CANCELLED"
				if act.Type == "pause_workflow" {
					st = "PAUSED"
				} else if act.Type == "complete_workflow" {
					st = "COMPLETED"
				} else if strings.TrimSpace(act.Status) != "" {
					st = act.Status
				}
				if cnt, err := a.workflows.UpdateWorkflowStatus(ctx, phone, act.ID, firstNonEmpty(act.TitleMatch, act.Title), st); err == nil && cnt > 0 {
					receipts = append(receipts, fmt.Sprintf("✓ _Updated %d workflow(s) to %s_", cnt, st))
				}
			}
		}
	}
	return receipts
}

func parseFlexibleTime(raw string, loc *time.Location) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	layouts := []string{
		time.RFC3339,
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
	}
	for _, layout := range layouts {
		if layout == time.RFC3339 {
			if t, err := time.Parse(layout, raw); err == nil {
				return t, nil
			}
		} else {
			if t, err := time.ParseInLocation(layout, raw, loc); err == nil {
				return t, nil
			}
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized timestamp: %s", raw)
}

func (a *AssistantService) findConnectedInstance() *WhatsAppManager {
	if a.cfg.InstanceName != "" {
		wm := a.im.GetInstance(a.cfg.InstanceName)
		if wm != nil && !wm.IsReadOnly() && wm.client != nil && wm.client.IsConnected() {
			return wm
		}
		return nil
	}

	a.im.mu.RLock()
	defer a.im.mu.RUnlock()
	for _, wm := range a.im.instances {
		if wm != nil && !wm.IsReadOnly() && wm.client != nil && wm.client.IsConnected() {
			return wm
		}
	}
	return nil
}

// RunScheduler checks cached reminder deadlines and daily briefing schedule every 15s
// without querying Postgres while idle.
func (a *AssistantService) RunScheduler(ctx context.Context) {
	// Clean up stale one-time alerts missed while offline before the first tick.
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	if expired, err := a.store.ExpireStaleReminders(qCtx, time.Now(), staleReminderCutoff, a.cfg.Location); err == nil && expired > 0 {
		fmt.Printf("[AI] Expired/fast-forwarded %d stale reminder(s) on startup\n", expired)
	}
	cancel()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	a.schedulerTick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.schedulerTick(ctx)
		}
	}
}

func (a *AssistantService) schedulerTick(ctx context.Context) {
	now := time.Now()
	if a.store.HasDueReminderCached(now) {
		a.dispatchDueReminders(ctx, now)
	}
	if a.team != nil && a.team.ShouldPollWatchers(now) {
		a.checkTeamWatchers(ctx, now)
	}
	if a.workflows != nil && a.workflows.HasDueWorkflow(now) {
		a.checkDueWorkflows(ctx, now)
	}
	a.maybeSendDailyBriefing(ctx, now)
}

func (a *AssistantService) dispatchDueReminders(ctx context.Context, now time.Time) {
	wm := a.findConnectedInstance()
	if wm == nil {
		return
	}

	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, _ = a.store.ExpireStaleReminders(qCtx, now, staleReminderCutoff, a.cfg.Location)

	due, err := a.store.GetDueReminders(qCtx, now)
	if err != nil {
		fmt.Printf("[AI] Failed to load due reminders: %v\n", err)
		return
	}

	for _, r := range due {
		if a.store.IsGlobalDNDActive(r.SenderPhone, now) || isWithinMuteWindow(r.MutedFrom, r.MutedTo, now) {
			fmt.Printf("[AI] Suppressed muted reminder #%d (%s)\n", r.ID, r.Title)
			if err := a.store.finishCycleOrRecurrence(qCtx, r, now.UTC(), a.cfg.Location, false); err != nil {
				fmt.Printf("[AI] Muted reminder advance failed (id=%d): %v\n", r.ID, err)
			}
			continue
		}

		schedLabel := r.RemindAt.In(a.cfg.Location).Format("3:04 PM")
		var msg string
		if r.MaxRepeats <= 1 {
			msg = fmt.Sprintf("⏰ *Reminder* (#%d) — %s\n%s", r.ID, schedLabel, r.Title)
		} else {
			attempt := r.RepeatCount + 1
			if attempt >= r.MaxRepeats {
				msg = fmt.Sprintf("⏰ *Final Reminder* (#%d, %d/%d) — %s\n%s", r.ID, attempt, r.MaxRepeats, schedLabel, r.Title)
			} else {
				msg = fmt.Sprintf("⏰ *Reminder* (#%d, %d/%d) — %s\n%s\n\n_Reply \"done\" or \"ok\" to stop repeats._", r.ID, attempt, r.MaxRepeats, schedLabel, r.Title)
			}
		}

		if _, err := wm.SendTextMessage(r.SenderPhone, msg); err != nil {
			fmt.Printf("[AI] Reminder send failed (id=%d): %v\n", r.ID, err)
			continue
		}
		_ = a.store.AppendAssistantNotification(qCtx, r.SenderPhone, msg)
		if err := a.store.AdvanceReminderAfterSend(qCtx, r, now, reminderRepeatInterval, a.cfg.Location); err != nil {
			fmt.Printf("[AI] Reminder update failed (id=%d): %v\n", r.ID, err)
		}
	}
}

func (a *AssistantService) maybeSendDailyBriefing(ctx context.Context, now time.Time) {
	if !a.cfg.DailyBriefingEnabled || len(a.cfg.AllowedPhones) == 0 {
		return
	}
	nowLocal := now.In(a.cfg.Location)
	todayStr := nowLocal.Format("2006-01-02")
	if a.store.LastBriefingDate() == todayStr {
		return
	}

	target := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), a.cfg.BriefingHour, a.cfg.BriefingMinute, 0, 0, a.cfg.Location)
	if nowLocal.Before(target) {
		return
	}

	// Avoid sending a stale "Good morning" briefing if the server first boots hours after briefing time.
	if nowLocal.Sub(target) > 2*time.Hour {
		qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = a.store.SetLastBriefingDate(qCtx, todayStr)
		cancel()
		return
	}

	wm := a.findConnectedInstance()
	if wm == nil {
		return
	}

	primaryPhone := a.cfg.AllowedPhones[0]
	if a.store.IsGlobalDNDActive(primaryPhone, now) {
		return
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	reminders, _ := a.store.ListActiveReminders(qCtx, primaryPhone)
	tasks, _ := a.store.ListOpenTasks(qCtx, primaryPhone)
	notes, _ := a.store.ListRecentNotes(qCtx, primaryPhone, 5)

	msg := formatDailyBriefing(nowLocal, reminders, tasks, notes, a.cfg.Location)
	if a.vstudy != nil {
		if collegeBlock := a.vstudy.FormatCollegeBriefingBlock(qCtx, nowLocal); collegeBlock != "" {
			msg += "\n\n" + collegeBlock
		}
		go a.vstudy.DispatchPendingEvents(context.Background())
	}
	if _, err := wm.SendTextMessage(primaryPhone, msg); err != nil {
		fmt.Printf("[AI] Daily briefing send failed: %v\n", err)
		return
	}
	_ = a.store.SetLastBriefingDate(qCtx, todayStr)
}

var (
	reFastDelete = regexp.MustCompile(`^(?:delete|remove|cancel)\s+(?:task\s+|reminder\s+|note\s+|item\s+)?#?(\d+)$`)
	reFastDone   = regexp.MustCompile(`^(?:done|complete|completed|finish|finished)\s+(?:task\s+|reminder\s+|item\s+)?#?(\d+)$`)
	reFastSnooze = regexp.MustCompile(`^snooze\s+(?:reminder\s+)?#?(\d+)(?:\s+(?:for\s+)?(\d+)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)?)?$`)
	reFastMute   = regexp.MustCompile(`^mute\s+(?:task\s+|reminder\s+|item\s+)?#?(\d+)\s+(?:for\s+)?(\d+)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)$`)
	reFastUnmute = regexp.MustCompile(`^unmute\s+(?:task\s+|reminder\s+|item\s+)?#?(\d+)$`)
	reFastDND    = regexp.MustCompile(`^(?:mute\s+all|dnd|do\s+not\s+disturb)\s+(?:for\s+)?(\d+)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)$`)
)

func parseUnitMinutes(n int, unit string) int {
	if strings.HasPrefix(strings.ToLower(unit), "h") {
		return n * 60
	}
	return n
}

// tryZeroCostNaturalAction executes unambiguous casual greetings, list queries, searches,
// and direct #ID actions in plain English without consuming any AI API quota.
func (a *AssistantService) tryZeroCostNaturalAction(ctx context.Context, phone, text string, nowLocal time.Time) (string, bool) {
	trimmed := strings.TrimSpace(text)
	lower := strings.TrimSpace(strings.ToLower(trimmed))
	cleaned := strings.Trim(lower, ".!?,👍🙏😊🔥✨ ")
	collapsed := collapseTrailingRepeats(cleaned)

	if a.team != nil && (cleaned == "team messages" || cleaned == "check messages" || cleaned == "my messages" || cleaned == "any messages" || cleaned == "messages") {
		msgs, err := a.team.ListRecentFor(ctx, phone, 10)
		if err == nil {
			_ = a.team.MarkReadFor(ctx, phone, nil)
			return FormatTeamInboxSummary(msgs, a.cfg.Location), true
		}
	}

	var unreadTeam []TeamMessage
	if a.team != nil {
		unreadTeam, _ = a.team.ListUnreadFor(ctx, phone)
	}

	switch collapsed {
	case "hi", "hey", "hello":
		if len(unreadTeam) > 0 {
			return "", false
		}
		if m := ResolveTeamMember(phone); m != nil {
			first := strings.Fields(m.Name)[0]
			return fmt.Sprintf("Hey %s — what's on your mind?", first), true
		}
		return "Hey! What's on your plate?", true
	case "good morning":
		if len(unreadTeam) > 0 {
			return "", false
		}
		return "Morning! What are we tackling today?", true
	case "good afternoon", "good evening":
		if len(unreadTeam) > 0 {
			return "", false
		}
		return "Hey! How's it going?", true
	case "good night":
		return "Good night! Everything is tracked for tomorrow.", true
	case "thanks", "thank you", "thx", "ty":
		return "Anytime.", true
	case "superb", "awesome", "great", "nice", "cool", "perfect", "amazing":
		return "Glad to hear it!", true
	case "ok", "okay", "done", "got it", "noted":
		return "Noted.", true
	}

	if cleaned == "unmute all" || cleaned == "dnd off" || cleaned == "turn off dnd" || cleaned == "clear dnd" {
		_ = a.store.ClearGlobalDND(ctx, phone)
		return "🔔 Focus DND cleared.", true
	}

	if strings.HasPrefix(lower, "find ") || strings.HasPrefix(lower, "search ") {
		q := strings.TrimSpace(trimmed[strings.IndexByte(trimmed, ' ')+1:])
		if q != "" && len(q) <= 50 {
			mr, mt, mn, err := a.store.SearchItems(ctx, phone, q)
			if err == nil {
				if len(mr) == 0 && len(mt) == 0 && len(mn) == 0 {
					return fmt.Sprintf("No active items matching *%s*.", q), true
				}
				return formatScheduleSummary(nowLocal, mr, mt, mn, a.cfg.Location, true), true
			}
		}
	}

	if m := reFastDelete.FindStringSubmatch(cleaned); len(m) == 2 {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		if id > 0 {
			if strings.Contains(cleaned, "note") {
				if err := a.store.DeleteNote(ctx, phone, id); err == nil {
					return fmt.Sprintf("✓ Deleted note #%d.", id), true
				}
			}
			if strings.Contains(cleaned, "task") {
				if err := a.store.DeleteTask(ctx, phone, id); err == nil {
					return fmt.Sprintf("✓ Deleted task #%d.", id), true
				}
			}
			if err := a.store.DeleteReminder(ctx, phone, id); err == nil {
				return fmt.Sprintf("✓ Removed #%d.", id), true
			}
			if err := a.store.DeleteTask(ctx, phone, id); err == nil {
				return fmt.Sprintf("✓ Deleted task #%d.", id), true
			}
			return fmt.Sprintf("Item #%d not found.", id), true
		}
	}

	if m := reFastDone.FindStringSubmatch(cleaned); len(m) == 2 {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		if id > 0 {
			if strings.Contains(cleaned, "task") {
				if err := a.store.CompleteTask(ctx, phone, id, ""); err == nil {
					return fmt.Sprintf("✓ Marked task #%d done.", id), true
				}
			}
			if err := a.store.CompleteReminder(ctx, phone, id, a.cfg.Location); err == nil {
				return fmt.Sprintf("✓ Marked #%d done.", id), true
			}
			if err := a.store.CompleteTask(ctx, phone, id, ""); err == nil {
				return fmt.Sprintf("✓ Marked task #%d done.", id), true
			}
			return fmt.Sprintf("Item #%d not found.", id), true
		}
	}

	if m := reFastSnooze.FindStringSubmatch(cleaned); len(m) >= 2 {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		mins := 15
		if len(m) >= 3 && m[2] != "" {
			if v, err := strconv.Atoi(m[2]); err == nil && v > 0 {
				mins = parseUnitMinutes(v, m[3])
			}
		}
		if id > 0 && mins > 0 {
			until := nowLocal.Add(time.Duration(mins) * time.Minute)
			if err := a.store.SnoozeReminder(ctx, phone, id, until); err != nil {
				return fmt.Sprintf("Reminder #%d not found.", id), true
			}
			return fmt.Sprintf("✓ Snoozed #%d until *%s*.", id, until.Format("3:04 PM")), true
		}
	}

	if m := reFastMute.FindStringSubmatch(cleaned); len(m) == 4 {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		v, _ := strconv.Atoi(m[2])
		mins := parseUnitMinutes(v, m[3])
		if id > 0 && mins > 0 {
			until := nowLocal.Add(time.Duration(mins) * time.Minute)
			if strings.Contains(cleaned, "task") {
				if err := a.store.MuteTask(ctx, phone, id, nowLocal, until); err == nil {
					return fmt.Sprintf("🔇 Muted task #%d until *%s*.", id, until.Format("02 Jan, 3:04 PM")), true
				}
			}
			if err := a.store.MuteReminder(ctx, phone, id, nowLocal, until); err == nil {
				return fmt.Sprintf("🔇 Muted #%d until *%s*.", id, until.Format("02 Jan, 3:04 PM")), true
			}
			if err := a.store.MuteTask(ctx, phone, id, nowLocal, until); err == nil {
				return fmt.Sprintf("🔇 Muted task #%d until *%s*.", id, until.Format("02 Jan, 3:04 PM")), true
			}
			return fmt.Sprintf("Item #%d not found.", id), true
		}
	}

	if m := reFastUnmute.FindStringSubmatch(cleaned); len(m) == 2 {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		if id > 0 {
			_ = a.store.UnmuteReminder(ctx, phone, id)
			_ = a.store.UnmuteTask(ctx, phone, id)
			return fmt.Sprintf("🔔 Unmuted #%d.", id), true
		}
	}

	if m := reFastDND.FindStringSubmatch(cleaned); len(m) == 3 {
		v, _ := strconv.Atoi(m[1])
		mins := parseUnitMinutes(v, m[2])
		if mins > 0 {
			until := nowLocal.Add(time.Duration(mins) * time.Minute)
			if err := a.store.SetGlobalDND(ctx, phone, nowLocal, until); err == nil {
				return fmt.Sprintf("🔕 Focus DND active until *%s*.", until.Format("02 Jan, 3:04 PM")), true
			}
		}
	}

	return "", false
}

func isCasualSocialMessage(text string) bool {
	cleaned := strings.TrimSpace(strings.ToLower(text))
	cleaned = strings.Trim(cleaned, ".!?,👍🙏😊🔥✨ ")
	if cleaned == "" || len(cleaned) > 32 {
		return false
	}
	collapsed := collapseTrailingRepeats(cleaned)
	casualPhrases := map[string]bool{
		"hi": true, "hey": true, "hello": true, "hii": true,
		"superb": true, "awesome": true, "great": true, "nice": true,
		"cool": true, "perfect": true, "good": true, "amazing": true,
		"thanks": true, "thank you": true, "thx": true, "ty": true,
		"ok": true, "okay": true, "got it": true, "noted": true,
		"yes": true, "yep": true, "yup": true, "no": true, "nope": true,
		"how are you": true, "good morning": true, "good afternoon": true,
		"good evening": true, "good night": true,
	}
	return casualPhrases[cleaned] || casualPhrases[collapsed]
}

var (
	reApproveSend = regexp.MustCompile(`^(?:approve(?:\s+(?:send|watch))?|yess?|confirm(?:\s+(?:send|watch))?|send\s+it)(?:\s+#?(?:send-?|watch-?)?(\d+))?$`)
	reApproveID   = regexp.MustCompile(`^(?:send|approve)\s+#?(?:send-?|watch-?)?(\d+)$`)
	reRejectSend  = regexp.MustCompile(`^(?:reject(?:\s+(?:send|watch))?|decline(?:\s+(?:send|watch))?|cancel(?:\s+(?:send|watch))?|don'?t\s+send|no\s+send)(?:\s+#?(?:send-?|watch-?)?(\d+))?$`)
	reRejectID    = regexp.MustCompile(`^(?:reject|cancel)\s+#?(?:send-?|watch-?)?(\d+)$`)
)

// tryHandlePendingSendApproval deterministically enforces mandatory user approval before
// WingMan ever dispatches a proposed message or watcher-triggered team broadcast.
func (a *AssistantService) tryHandlePendingSendApproval(ctx context.Context, wm *WhatsAppManager, phone, text string) (string, bool) {
	if a == nil {
		return "", false
	}
	cleaned := strings.TrimSpace(strings.ToLower(text))
	cleaned = strings.TrimRight(cleaned, ".!?,")

	var id int64
	isApprove := false
	isReject := false

	if m := reApproveSend.FindStringSubmatch(cleaned); len(m) >= 1 {
		isApprove = true
		if len(m) >= 2 && m[1] != "" {
			id, _ = strconv.ParseInt(m[1], 10, 64)
		}
	} else if m := reApproveID.FindStringSubmatch(cleaned); len(m) == 2 {
		isApprove = true
		id, _ = strconv.ParseInt(m[1], 10, 64)
	} else if m := reRejectSend.FindStringSubmatch(cleaned); len(m) >= 1 {
		isReject = true
		if len(m) >= 2 && m[1] != "" {
			id, _ = strconv.ParseInt(m[1], 10, 64)
		}
	} else if m := reRejectID.FindStringSubmatch(cleaned); len(m) == 2 {
		isReject = true
		id, _ = strconv.ParseInt(m[1], 10, 64)
	}

	if !isApprove && !isReject {
		return "", false
	}

	// 1. Check team_watchers waiting for requester approval (independent of Main Account Monitor).
	if a.team != nil && (strings.Contains(cleaned, "watch") || id == 0 || !strings.Contains(cleaned, "send")) {
		if w, err := a.team.GetLatestAwaitingApprovalWatcher(ctx, phone, id); err == nil && w != nil {
			if isReject {
				_ = a.team.ResolveWatcher(ctx, w.ID, "CANCELLED")
				return fmt.Sprintf("✕ Cancelled pending team broadcast for *#watch-%d* (%s).", w.ID, w.Topic), true
			}
			targets := resolveTeamMembersFromQuery(firstNonEmpty(w.ForwardTo, "all"), phone)
			if len(targets) == 0 {
				return "⚠️ No valid team recipients configured for this watcher.", true
			}
			wingmanWM := a.findConnectedInstance()
			if wingmanWM == nil && wm != nil && !wm.IsReadOnly() {
				wingmanWM = wm
			}
			var sentNames []string
			broadcastText := firstNonEmpty(w.DraftBroadcast, fmt.Sprintf("Update from %s (%s): %s", w.TargetName, w.Topic, w.ReplySnippet))
			for _, tm := range targets {
				_, _ = a.team.LeaveMessage(ctx, TeamMessage{
					FromPhone: phone, FromName: w.RequesterName, FromRole: "Managing Director",
					ToPhone: tm.Phone, ToName: tm.Name, ToRole: tm.Role,
					Message: broadcastText, DeliverNow: true, Status: "UNREAD",
				})
				if wingmanWM != nil && !wingmanWM.IsReadOnly() {
					if _, sendErr := wingmanWM.SendTextMessage(tm.Phone, broadcastText); sendErr == nil {
						_ = a.store.AppendAssistantNotification(ctx, tm.Phone, broadcastText)
						sentNames = append(sentNames, tm.Name)
					}
				}
			}
			_ = a.team.ResolveWatcher(ctx, w.ID, "COMPLETED")
			if len(sentNames) > 0 {
				return fmt.Sprintf("✓ Broadcast approved (*#watch-%d*) — sent to *%s*.", w.ID, strings.Join(sentNames, ", ")), true
			}
			return fmt.Sprintf("✓ Approved *#watch-%d* (queued for team delivery).", w.ID), true
		}
	}

	if a.monitor == nil || a.monitor.store == nil || collapseTrailingRepeats(cleaned) == "yes" {
		return "", false
	}

	ps, err := a.monitor.store.GetPendingSendByID(ctx, phone, id)
	if err != nil {
		return "⚠️ Could not check pending approvals right now.", true
	}
	if ps == nil {
		return "", false
	}

	if isReject {
		_ = a.monitor.store.ResolvePendingSend(ctx, ps.ID, "REJECTED", "")
		return fmt.Sprintf("✕ Cancelled pending message *#send-%d* to *%s*.", ps.ID, ps.RecipientLabel), true
	}

	wingmanWM := a.findConnectedInstance()
	if wingmanWM == nil || wingmanWM.IsReadOnly() {
		return "⚠️ WingMan sender instance is not connected right now (read-only instances are blocked).", true
	}
	msgID, err := wingmanWM.SendTextMessage(ps.Target, ps.Message)
	if err != nil {
		return fmt.Sprintf("⚠️ Failed to send *#send-%d*: %v", ps.ID, err), true
	}
	_ = a.monitor.store.ResolvePendingSend(ctx, ps.ID, "SENT", msgID)
	return fmt.Sprintf("✓ Sent via *WingMan* to *%s* (%s) — *#send-%d*.", ps.RecipientLabel, ps.Target, ps.ID), true
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func matchesReplyWatchIntent(text string) bool {
	u := strings.ToLower(strings.TrimSpace(text))
	if u == "" {
		return false
	}
	cues := []string{
		"ping me", "let me know", "notify me", "tell me when", "tell me after",
		"update me when", "update me after", "once they reply", "after their reply",
		"when they reply", "whenever ", "if they reply", "alert me when",
	}
	for _, cue := range cues {
		if strings.Contains(u, cue) {
			return true
		}
	}
	return false
}

func (a *AssistantService) createWatchersForAction(ctx context.Context, requesterPhone string, nowLocal time.Time, act AIAction) []string {
	if a.team == nil {
		return nil
	}
	reqName := "Bhuvanesh H"
	if rm := ResolveTeamMember(requesterPhone); rm != nil {
		reqName = rm.Name
	}
	query := firstNonEmpty(act.TitleMatch, act.Phone, act.Title)
	targets := resolveTeamMembersFromQuery(query, requesterPhone)
	if len(targets) == 0 {
		if recent, err := a.team.ListRecentOutreachTargets(ctx, requesterPhone, time.Now().UTC().Add(-60*time.Minute)); err == nil {
			seen := map[string]bool{}
			for _, m := range recent {
				if !seen[m.ToPhone] && m.ToPhone != requesterPhone {
					if tm := ResolveTeamMember(m.ToPhone); tm != nil {
						seen[tm.Phone] = true
						targets = append(targets, *tm)
					}
				}
			}
		}
	}
	if len(targets) == 0 {
		return nil
	}

	reqApproval := false
	if act.RequireApproval != nil {
		reqApproval = *act.RequireApproval
	} else if strings.EqualFold(strings.TrimSpace(act.Status), "REQUIRE_APPROVAL") {
		reqApproval = true
	}
	forwardTo := strings.TrimSpace(act.ForwardTo)
	actionMode := "NOTIFY"
	if forwardTo != "" {
		if reqApproval {
			actionMode = "NOTIFY_AND_QUEUE_FORWARD"
		} else {
			actionMode = "AUTO_FORWARD"
		}
	}

	nudgeMins := act.Minutes
	if nudgeMins <= 0 {
		nudgeMins = 120
	}
	nudgeAt := nowLocal.Add(time.Duration(nudgeMins) * time.Minute)
	topic := firstNonEmpty(act.Title, act.Content, "Team reply follow-up")

	var receipts []string
	outreachMap := map[string]time.Time{}
	if recent, err := a.team.ListRecentOutreachTargets(ctx, requesterPhone, time.Now().UTC().Add(-4*time.Hour)); err == nil {
		for _, m := range recent {
			if _, ok := outreachMap[m.ToPhone]; !ok && !m.CreatedAt.IsZero() {
				outreachMap[m.ToPhone] = m.CreatedAt
			}
		}
	}

	for _, tm := range targets {
		since, hasOutreach := outreachMap[tm.Phone]
		if !hasOutreach {
			since = time.Now().UTC().Add(-2 * time.Hour)
		}
		if latest, err := a.store.GetLatestUserMessageSince(ctx, tm.Phone, since); err == nil && latest != nil {
			wID, wErr := a.team.CreateWatcher(ctx, TeamWatcher{
				RequesterPhone: requesterPhone, RequesterName: reqName,
				TargetPhone: tm.Phone, TargetName: tm.Name,
				Topic: topic, ActionOnReply: actionMode,
				ForwardTo: forwardTo, RequireApproval: reqApproval,
			})
			if wErr == nil {
				status := "TRIGGERED"
				var draft string
				if actionMode == "NOTIFY_AND_QUEUE_FORWARD" {
					status = "AWAITING_APPROVAL"
					draft = fmt.Sprintf("Update from %s (%s): %s", tm.Name, topic, latest.Content)
				}
				_ = a.team.TriggerWatcher(ctx, wID, status, latest.Content, draft)
			}
			receipts = append(receipts, fmt.Sprintf("🔔 *Already replied (%s, %s):* %q", tm.Name, latest.CreatedAt.In(a.cfg.Location).Format("3:04 PM"), latest.Content))
			continue
		}

		id, err := a.team.CreateWatcher(ctx, TeamWatcher{
			RequesterPhone: requesterPhone, RequesterName: reqName,
			TargetPhone: tm.Phone, TargetName: tm.Name,
			Topic: topic, ActionOnReply: actionMode,
			ForwardTo: forwardTo, RequireApproval: reqApproval,
			NextNudgeAt: &nudgeAt,
		})
		if err == nil {
			receipts = append(receipts, fmt.Sprintf("👁️ _Watching reply from *%s* (#watch-%d)_", tm.Name, id))
		}
	}
	return receipts
}

func (a *AssistantService) ensureWatchersFromTurn(ctx context.Context, phone string, nowLocal time.Time, userText string, actions []AIAction) []string {
	if a.team == nil {
		return nil
	}
	for _, act := range actions {
		if act.Type == "watch_team_reply" {
			return nil
		}
	}
	if !matchesReplyWatchIntent(userText) {
		return nil
	}
	var matchedNames []string
	for _, tm := range resolveTeamMembersFromQuery(userText, phone) {
		matchedNames = append(matchedNames, tm.Name)
	}
	reqApp := strings.Contains(strings.ToLower(userText), "approv")
	return a.createWatchersForAction(ctx, phone, nowLocal, AIAction{
		Type:            "watch_team_reply",
		TitleMatch:      strings.Join(matchedNames, ","),
		Title:           "Reply follow-up",
		RequireApproval: &reqApp,
	})
}

func (a *AssistantService) triggerTeamWatchersOnReply(ctx context.Context, wm *WhatsAppManager, speakerPhone, userText, assistantReply string, nowLocal time.Time) {
	if a.team == nil {
		return
	}
	watchers, err := a.team.ListWaitingWatchersForTarget(ctx, speakerPhone)
	if err != nil || len(watchers) == 0 {
		return
	}
	speaker := ResolveTeamMember(speakerPhone)
	speakerName := speakerPhone
	speakerRole := "Flarenet Team"
	if speaker != nil {
		speakerName = speaker.Name
		speakerRole = speaker.Role
	}

	wingmanWM := a.findConnectedInstance()
	if wingmanWM == nil && wm != nil && !wm.IsReadOnly() {
		wingmanWM = wm
	}

	for _, w := range watchers {
		if w.RequesterPhone == "" || w.RequesterPhone == speakerPhone {
			continue
		}
		var alert strings.Builder
		fmt.Fprintf(&alert, "🔔 *Reply from %s* (%s)", speakerName, speakerRole)
		if w.Topic != "" && w.Topic != "Reply follow-up" {
			fmt.Fprintf(&alert, " — _%s_", w.Topic)
		}
		fmt.Fprintf(&alert, ":\n\"%s\"", strings.TrimSpace(userText))

		newStatus := "TRIGGERED"
		var draft string

		switch w.ActionOnReply {
		case "AUTO_FORWARD":
			targets := resolveTeamMembersFromQuery(firstNonEmpty(w.ForwardTo, "all"), w.RequesterPhone)
			draft = fmt.Sprintf("Update from %s (%s): %s", speakerName, firstNonEmpty(w.Topic, "Status"), strings.TrimSpace(userText))
			var forwarded []string
			for _, tm := range targets {
				if tm.Phone == speakerPhone {
					continue
				}
				_, _ = a.team.LeaveMessage(ctx, TeamMessage{
					FromPhone: w.RequesterPhone, FromName: w.RequesterName, FromRole: "Managing Director",
					ToPhone: tm.Phone, ToName: tm.Name, ToRole: tm.Role,
					Message: draft, DeliverNow: true, Status: "UNREAD",
				})
				if wingmanWM != nil && !wingmanWM.IsReadOnly() {
					if _, sErr := wingmanWM.SendTextMessage(tm.Phone, draft); sErr == nil {
						_ = a.store.AppendAssistantNotification(ctx, tm.Phone, draft)
						forwarded = append(forwarded, tm.Name)
					}
				}
			}
			newStatus = "COMPLETED"
			if len(forwarded) > 0 {
				fmt.Fprintf(&alert, "\n\n✅ Auto-forwarded to *%s*.", strings.Join(forwarded, ", "))
			}

		case "NOTIFY_AND_QUEUE_FORWARD":
			newStatus = "AWAITING_APPROVAL"
			draft = fmt.Sprintf("Update from %s (%s): %s", speakerName, firstNonEmpty(w.Topic, "Confirmation"), strings.TrimSpace(userText))
			fmt.Fprintf(&alert, "\n\n📤 *Ready to notify team (#watch-%d):*\n\"%s\"\nReply *yes* (or *approve #watch-%d*) to send, or *cancel #watch-%d*.",
				w.ID, draft, w.ID, w.ID)
		}

		_ = a.team.TriggerWatcher(ctx, w.ID, newStatus, userText, draft)

		alertText := alert.String()
		if wingmanWM != nil && !wingmanWM.IsReadOnly() {
			if _, sendErr := wingmanWM.SendTextMessage(w.RequesterPhone, alertText); sendErr != nil {
				fmt.Printf("[AI] Failed to push watcher alert #watch-%d to %s: %v\n", w.ID, w.RequesterPhone, sendErr)
			}
		}
		_ = a.store.AppendAssistantNotification(ctx, w.RequesterPhone, alertText)
		fmt.Printf("[AI] Triggered watcher #watch-%d (%s replied -> notified %s)\n", w.ID, speakerName, w.RequesterName)
	}
}

func (a *AssistantService) checkTeamWatchers(ctx context.Context, now time.Time) {
	if a.team == nil {
		return
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	due, err := a.team.ListDueWatcherNudges(qCtx, now)
	if err != nil || len(due) == 0 {
		return
	}
	wm := a.findConnectedInstance()
	for _, w := range due {
		locNow := now.In(a.cfg.Location)
		if locNow.Hour() < 9 || locNow.Hour() >= 22 {
			nextDaytime := time.Date(locNow.Year(), locNow.Month(), locNow.Day(), 9, 0, 0, 0, a.cfg.Location)
			if locNow.Hour() >= 22 {
				nextDaytime = nextDaytime.Add(24 * time.Hour)
			}
			_ = a.team.AdvanceWatcherNudge(qCtx, w.ID, &nextDaytime)
			continue
		}
		msg := fmt.Sprintf("⏳ *Waiting-For Check (#watch-%d):* *%s* hasn't replied yet regarding _%s_ (requested %s). Want me to send him a gentle nudge?",
			w.ID, w.TargetName, w.Topic, w.CreatedAt.In(a.cfg.Location).Format("3:04 PM"))
		if wm != nil && !wm.IsReadOnly() {
			if _, err := wm.SendTextMessage(w.RequesterPhone, msg); err != nil {
				continue
			}
		}
		_ = a.store.AppendAssistantNotification(qCtx, w.RequesterPhone, msg)
		_ = a.team.AdvanceWatcherNudge(qCtx, w.ID, nil)
	}
}

// requiresDeepReasoning acts as a fast local System-1 router:
// simple scheduling/reminder/mute commands run on the fast Flash-Lite model,
// while discussions, planning, drafting, recall, and open questions route to the deeper reasoning model.
func requiresDeepReasoning(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)
	padded := " " + lower + " "

	simplePrefixes := []string{
		"remind me ", "schedule ", "add task", "set reminder", "snooze ", "mute ", "unmute ", "delete ", "remove ", "cancel ",
	}
	isSimpleSchedule := false
	for _, p := range simplePrefixes {
		if strings.HasPrefix(lower, p) {
			isSimpleSchedule = true
			break
		}
	}
	if isSimpleSchedule && len(trimmed) < 110 && !strings.Contains(trimmed, "?") {
		return false
	}

	if len(trimmed) >= 100 || strings.Contains(trimmed, "?") || strings.Contains(trimmed, "\n") {
		return true
	}

	deepCues := []string{
		" why ", " how ", " should ", " compare ", " explain ", " brainstorm", " strategy",
		" advice", " recommend", " opinion", " think ", " draft ", " prep ", " prepare ",
		" summarize", " summary", " remember", " recall", " discussed", " idea", " plan ",
	}
	for _, cue := range deepCues {
		if strings.Contains(padded, cue) {
			return true
		}
	}
	return !isSimpleSchedule && len(strings.Fields(trimmed)) >= 6
}

func isScheduleOrListQuery(text string) bool {
	u := strings.ToLower(strings.TrimSpace(text))
	if u == "" || len(u) > 80 {
		return false
	}
	mutators := []string{"add ", "create ", "set ", "remind me", "remove ", "cancel ", "delete ", "update ", "change ", "mark ", "finish ", "complete ", "snooze ", "schedule a ", "schedule an "}
	for _, m := range mutators {
		if strings.Contains(u, m) {
			return false
		}
	}
	padded := " " + u + " "
	discussionCues := []string{" about ", " discuss", " idea", " why ", " how ", " suggest", " think", " opinion", " remember", " recall", " launch", " strategy"}
	for _, d := range discussionCues {
		if strings.Contains(padded, d) {
			return false
		}
	}
	viewCues := []string{"list", "show", "what is my", "what's my", "whats my", "what are my", "get my", "check my", "view my", "my schedule", "today's schedule", "my timetable", "today's timetable", "my reminders", "my tasks", "my notes", "my agenda"}
	hasCue := false
	for _, c := range viewCues {
		if strings.Contains(u, c) {
			hasCue = true
			break
		}
	}
	if !hasCue {
		return false
	}
	nouns := []string{"schedule", "timetable", "agenda", "reminder", "task", "todo", "to-do", "note"}
	for _, n := range nouns {
		if strings.Contains(u, n) {
			return true
		}
	}
	return false
}

func formatReminderBullet(r Reminder, loc *time.Location, includeDate bool) string {
	var timeStr string
	if r.ScheduleFrom != nil {
		if includeDate {
			timeStr = r.ScheduleFrom.In(loc).Format("02 Jan, 3:04 PM")
		} else {
			timeStr = r.ScheduleFrom.In(loc).Format("3:04 PM")
		}
		if r.ScheduleTo != nil {
			timeStr += "–" + r.ScheduleTo.In(loc).Format("3:04 PM")
		}
	} else if includeDate {
		timeStr = r.RemindAt.In(loc).Format("02 Jan, 3:04 PM")
	} else {
		timeStr = r.RemindAt.In(loc).Format("3:04 PM")
	}

	var tags []string
	if r.ItemType != "" && r.ItemType != "REMINDER" {
		tags = append(tags, r.ItemType)
	}
	if r.Recurrence != "" && r.Recurrence != "NONE" {
		tags = append(tags, r.Recurrence)
	}
	if r.MutedTo != nil && r.MutedTo.After(time.Now()) {
		tags = append(tags, "Muted until "+r.MutedTo.In(loc).Format("02 Jan 3:04 PM"))
	}
	tagText := ""
	if len(tags) > 0 {
		tagText = " _[" + strings.Join(tags, " • ") + "]_"
	}
	return fmt.Sprintf("• #%d %s — %s%s\n", r.ID, timeStr, r.Title, tagText)
}

func formatTaskBullet(t Task, loc *time.Location, showDue bool) string {
	var tags []string
	if t.Status == "IN_PROGRESS" {
		tags = append(tags, "In Progress")
	}
	if t.Recurrence != "" && t.Recurrence != "NONE" {
		tags = append(tags, t.Recurrence)
	}
	if showDue && t.DueDate != "" {
		tags = append(tags, "due "+t.DueDate)
	}
	if t.MutedTo != nil && t.MutedTo.After(time.Now()) {
		tags = append(tags, "Muted until "+t.MutedTo.In(loc).Format("02 Jan 3:04 PM"))
	}
	tagText := ""
	if len(tags) > 0 {
		tagText = " _(" + strings.Join(tags, ", ") + ")_"
	}
	return fmt.Sprintf("• #%d %s%s\n", t.ID, t.Title, tagText)
}

func formatScheduleSections(nowLocal time.Time, reminders []Reminder, tasks []Task, notes []Note, loc *time.Location, includeUpcoming bool) (string, bool) {
	todayDate := nowLocal.Format("2006-01-02")
	var todayReminders, upcomingReminders []Reminder
	for _, r := range reminders {
		refTime := r.RemindAt
		if r.ScheduleFrom != nil {
			refTime = *r.ScheduleFrom
		}
		if refTime.In(loc).Format("2006-01-02") == todayDate {
			todayReminders = append(todayReminders, r)
		} else if includeUpcoming {
			upcomingReminders = append(upcomingReminders, r)
		}
	}

	if len(todayReminders) == 0 && len(upcomingReminders) == 0 && len(tasks) == 0 && len(notes) == 0 {
		return "", true
	}

	var b strings.Builder
	if len(todayReminders) > 0 {
		b.WriteString("\n*Today's Schedule & Reminders:*\n")
		for _, r := range todayReminders {
			b.WriteString(formatReminderBullet(r, loc, false))
		}
	}
	if len(upcomingReminders) > 0 {
		b.WriteString("\n*Upcoming Schedule & Reminders:*\n")
		for _, r := range upcomingReminders {
			b.WriteString(formatReminderBullet(r, loc, true))
		}
	}
	if len(tasks) > 0 {
		var priorityTasks, otherTasks []Task
		for _, t := range tasks {
			if t.DueDate != "" && t.DueDate <= todayDate {
				priorityTasks = append(priorityTasks, t)
			} else {
				otherTasks = append(otherTasks, t)
			}
		}
		if len(priorityTasks) > 0 {
			b.WriteString("\n*Priority Tasks (Today):*\n")
			for _, t := range priorityTasks {
				b.WriteString(formatTaskBullet(t, loc, false))
			}
		}
		if len(otherTasks) > 0 {
			b.WriteString("\n*Open Tasks:*\n")
			for _, t := range otherTasks {
				b.WriteString(formatTaskBullet(t, loc, true))
			}
		}
	}
	if len(notes) > 0 {
		b.WriteString("\n*Recent Notes:*\n")
		for _, n := range notes {
			if n.Title != "" {
				fmt.Fprintf(&b, "• #%d *%s* — %s\n", n.ID, n.Title, n.Content)
			} else {
				fmt.Fprintf(&b, "• #%d %s\n", n.ID, n.Content)
			}
		}
	}
	return strings.TrimSpace(b.String()), false
}

func formatDailyBriefing(nowLocal time.Time, reminders []Reminder, tasks []Task, notes []Note, loc *time.Location) string {
	body, empty := formatScheduleSections(nowLocal, reminders, tasks, notes, loc, false)
	if empty {
		return fmt.Sprintf("☀️ *Good Morning (%s)*\nAll clear today — no open tasks or scheduled reminders.", nowLocal.Format("Mon, 02 Jan"))
	}
	return fmt.Sprintf("☀️ *Daily Briefing — %s*\n\n%s", nowLocal.Format("Mon, 02 Jan"), body)
}

func formatScheduleSummary(nowLocal time.Time, reminders []Reminder, tasks []Task, notes []Note, loc *time.Location, includeUpcoming bool) string {
	body, empty := formatScheduleSections(nowLocal, reminders, tasks, notes, loc, includeUpcoming)
	if empty {
		if !includeUpcoming {
			return fmt.Sprintf("📅 *Schedule — %s*\nAll clear today — no reminders or open tasks.", nowLocal.Format("Mon, 02 Jan"))
		}
		return fmt.Sprintf("📅 *Schedule — %s*\nAll clear — no active reminders, open tasks, or notes.", nowLocal.Format("Mon, 02 Jan"))
	}
	return fmt.Sprintf("📅 *Schedule — %s*\n\n%s", nowLocal.Format("Mon, 02 Jan"), body)
}
