package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type InboxMessage struct {
	ID           int64     `json:"id"`
	InstanceName string    `json:"instance_name"`
	MessageID    string    `json:"message_id"`
	ChatJID      string    `json:"chat_jid"`
	SenderJID    string    `json:"sender_jid"`
	SenderPhone  string    `json:"sender_phone"`
	SenderName   string    `json:"sender_name"`
	IsGroup      bool      `json:"is_group"`
	IsFromMe     bool      `json:"is_from_me"`
	MessageType  string    `json:"message_type"`
	Body         string    `json:"body"`
	Timestamp    time.Time `json:"timestamp"`
	AlertSent    bool      `json:"alert_sent"`
	AlertReason  string    `json:"alert_reason,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type MonitorRule struct {
	ID              int64     `json:"id"`
	InstanceName    string    `json:"instance_name"`
	RuleType        string    `json:"rule_type"` // KEYWORD | SENDER | GROUP | ALL_DM
	Pattern         string    `json:"pattern"`
	Action          string    `json:"action"` // ALERT | ALERT_AND_REMIND
	RemindDelayMins int       `json:"remind_delay_mins"`
	Enabled         bool      `json:"enabled"`
	CreatedAt       time.Time `json:"created_at"`
}

type InboxFilter struct {
	InstanceName string
	Sender       string
	Query        string
	SinceID      int64
	DirectOnly   bool
	GroupOnly    bool
	Limit        int
}

// InboxHub fans out newly ingested messages to real-time SSE and MCP subscribers.
type InboxHub struct {
	mu     sync.RWMutex
	nextID uint64
	subs   map[uint64]inboxSubscriber
}

type inboxSubscriber struct {
	instance string
	ch       chan InboxMessage
}

func NewInboxHub() *InboxHub {
	return &InboxHub{
		subs: make(map[uint64]inboxSubscriber),
	}
}

func (h *InboxHub) Subscribe(instanceFilter string) (<-chan InboxMessage, func()) {
	h.mu.Lock()
	h.nextID++
	id := h.nextID
	ch := make(chan InboxMessage, 64)
	h.subs[id] = inboxSubscriber{
		instance: strings.TrimSpace(instanceFilter),
		ch:       ch,
	}
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		if sub, ok := h.subs[id]; ok {
			delete(h.subs, id)
			close(sub.ch)
		}
		h.mu.Unlock()
	}
	return ch, cancel
}

func (h *InboxHub) Publish(msg InboxMessage) {
	if h == nil {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, sub := range h.subs {
		if sub.instance != "" && !strings.EqualFold(sub.instance, msg.InstanceName) {
			continue
		}
		select {
		case sub.ch <- msg:
		default:
			// Drop oldest subscriber backlog rather than blocking WhatsApp ingestion.
		}
	}
}

type MonitorStore struct {
	db       *sql.DB
	isSQLite bool
}

func NewMonitorStore(db *sql.DB, isSQLite bool) (*MonitorStore, error) {
	s := &MonitorStore{db: db, isSQLite: isSQLite}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *MonitorStore) migrate() error {
	pk := "SERIAL PRIMARY KEY"
	if s.isSQLite {
		pk = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	queries := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS wa_inbox_messages (
			id %s,
			instance_name VARCHAR(128) NOT NULL,
			message_id VARCHAR(255) NOT NULL,
			chat_jid VARCHAR(255) NOT NULL,
			sender_jid VARCHAR(255) NOT NULL DEFAULT '',
			sender_phone VARCHAR(32) NOT NULL DEFAULT '',
			sender_name VARCHAR(255) NOT NULL DEFAULT '',
			is_group BOOLEAN NOT NULL DEFAULT FALSE,
			is_from_me BOOLEAN NOT NULL DEFAULT FALSE,
			message_type VARCHAR(32) NOT NULL DEFAULT 'text',
			body TEXT NOT NULL DEFAULT '',
			msg_timestamp TIMESTAMP NOT NULL,
			alert_sent BOOLEAN NOT NULL DEFAULT FALSE,
			alert_reason TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_wa_inbox_unique ON wa_inbox_messages (instance_name, message_id)`,
		`CREATE INDEX IF NOT EXISTS idx_wa_inbox_inst_id ON wa_inbox_messages (instance_name, id DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_wa_inbox_sender_id ON wa_inbox_messages (sender_phone, id DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_wa_inbox_ts ON wa_inbox_messages (msg_timestamp DESC)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS wa_monitor_rules (
			id %s,
			instance_name VARCHAR(128) NOT NULL DEFAULT 'Bhuvi',
			rule_type VARCHAR(32) NOT NULL,
			pattern TEXT NOT NULL DEFAULT '',
			action VARCHAR(32) NOT NULL DEFAULT 'ALERT',
			remind_delay_mins INT NOT NULL DEFAULT 15,
			enabled BOOLEAN NOT NULL DEFAULT TRUE,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_wa_monitor_rules_inst ON wa_monitor_rules (instance_name, enabled)`,
	}
	for _, q := range queries {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("monitor migration failed: %w", err)
		}
	}
	return nil
}

func (s *MonitorStore) SaveInboxMessage(ctx context.Context, msg InboxMessage) (int64, bool, error) {
	if strings.TrimSpace(msg.InstanceName) == "" || strings.TrimSpace(msg.MessageID) == "" {
		return 0, false, fmt.Errorf("instance_name and message_id are required")
	}
	ts := msg.Timestamp.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO wa_inbox_messages
		 (instance_name, message_id, chat_jid, sender_jid, sender_phone, sender_name, is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		 ON CONFLICT (instance_name, message_id) DO NOTHING
		 RETURNING id`,
		msg.InstanceName, msg.MessageID, msg.ChatJID, msg.SenderJID, msg.SenderPhone, msg.SenderName,
		msg.IsGroup, msg.IsFromMe, msg.MessageType, msg.Body, ts, msg.AlertSent, msg.AlertReason,
	).Scan(&id)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}

	if !s.isSQLite {
		preview := msg.Body
		if len(preview) > 280 {
			preview = preview[:280] + "..."
		}
		noteBytes, _ := json.Marshal(map[string]interface{}{
			"id":           id,
			"instance":     msg.InstanceName,
			"sender_phone": msg.SenderPhone,
			"sender_name":  msg.SenderName,
			"is_group":     msg.IsGroup,
			"is_from_me":   msg.IsFromMe,
			"message_type": msg.MessageType,
			"preview":      preview,
			"timestamp":    ts.Format(time.RFC3339),
		})
		_, _ = s.db.ExecContext(ctx, `SELECT pg_notify('wa_inbox_new', $1)`, string(noteBytes))
	}
	return id, true, nil
}

func (s *MonitorStore) MarkInboxAlerted(ctx context.Context, id int64, reason string) error {
	if id <= 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE wa_inbox_messages SET alert_sent = TRUE, alert_reason = $1 WHERE id = $2`,
		strings.TrimSpace(reason), id,
	)
	return err
}

func (s *MonitorStore) ListInboxMessages(ctx context.Context, f InboxFilter) ([]InboxMessage, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 30
	}
	if limit > 200 {
		limit = 200
	}

	var where []string
	var args []interface{}
	addArg := func(val interface{}) string {
		args = append(args, val)
		return fmt.Sprintf("$%d", len(args))
	}

	if inst := strings.TrimSpace(f.InstanceName); inst != "" {
		where = append(where, "LOWER(instance_name) = LOWER("+addArg(inst)+")")
	}
	if f.SinceID > 0 {
		where = append(where, "id > "+addArg(f.SinceID))
	}
	if f.DirectOnly && !f.GroupOnly {
		where = append(where, "is_group = FALSE")
	} else if f.GroupOnly && !f.DirectOnly {
		where = append(where, "is_group = TRUE")
	}
	if sender := strings.TrimSpace(f.Sender); sender != "" {
		p := addArg("%" + strings.ToLower(sender) + "%")
		where = append(where, fmt.Sprintf("(LOWER(sender_phone) LIKE %s OR LOWER(sender_name) LIKE %s OR LOWER(chat_jid) LIKE %s)", p, p, p))
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		p := addArg("%" + strings.ToLower(q) + "%")
		where = append(where, fmt.Sprintf("(LOWER(body) LIKE %s OR LOWER(sender_name) LIKE %s OR LOWER(sender_phone) LIKE %s)", p, p, p))
	}

	whereClause := ""
	if len(where) > 0 {
		whereClause = "WHERE " + strings.Join(where, " AND ")
	}
	orderDir := "DESC"
	if f.SinceID > 0 {
		orderDir = "ASC"
	}
	limitPlaceholder := addArg(limit)
	query := fmt.Sprintf(
		`SELECT id, instance_name, message_id, chat_jid, sender_jid, sender_phone, sender_name,
		        is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
		 FROM wa_inbox_messages %s
		 ORDER BY id %s LIMIT %s`,
		whereClause, orderDir, limitPlaceholder,
	)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []InboxMessage
	for rows.Next() {
		var m InboxMessage
		if err := rows.Scan(
			&m.ID, &m.InstanceName, &m.MessageID, &m.ChatJID, &m.SenderJID,
			&m.SenderPhone, &m.SenderName, &m.IsGroup, &m.IsFromMe, &m.MessageType,
			&m.Body, &m.Timestamp, &m.AlertSent, &m.AlertReason, &m.CreatedAt,
		); err == nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

func (s *MonitorStore) GetInboxStats(ctx context.Context, instanceName string) (map[string]interface{}, error) {
	where := ""
	var args []interface{}
	if strings.TrimSpace(instanceName) != "" {
		where = "WHERE LOWER(instance_name) = LOWER($1)"
		args = append(args, strings.TrimSpace(instanceName))
	}

	var total, alerted, dmCount, groupCount int64
	row := s.db.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT COUNT(*),
		       COALESCE(SUM(CASE WHEN alert_sent THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN NOT is_group THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN is_group THEN 1 ELSE 0 END), 0)
		FROM wa_inbox_messages %s`, where), args...)
	if err := row.Scan(&total, &alerted, &dmCount, &groupCount); err != nil {
		return nil, err
	}

	topRows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT COALESCE(NULLIF(sender_name, ''), NULLIF(sender_phone, ''), chat_jid) AS sender, COUNT(*) AS cnt
		FROM wa_inbox_messages %s
		GROUP BY sender
		ORDER BY cnt DESC
		LIMIT 8`, where), args...)
	var topSenders []map[string]interface{}
	if err == nil {
		for topRows.Next() {
			var sender string
			var cnt int64
			if err := topRows.Scan(&sender, &cnt); err == nil {
				topSenders = append(topSenders, map[string]interface{}{"sender": sender, "count": cnt})
			}
		}
		_ = topRows.Close()
	}

	return map[string]interface{}{
		"instance":       instanceName,
		"total_messages": total,
		"dm_messages":    dmCount,
		"group_messages": groupCount,
		"alerts_sent":    alerted,
		"top_senders":    topSenders,
	}, nil
}

func normalizeRuleType(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "SENDER", "PHONE", "CONTACT":
		return "SENDER"
	case "GROUP", "CHAT":
		return "GROUP"
	case "ALL_DM", "ALL", "DM":
		return "ALL_DM"
	default:
		return "KEYWORD"
	}
}

func normalizeRuleAction(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "ALERT_AND_REMIND", "REMIND", "REMINDER":
		return "ALERT_AND_REMIND"
	default:
		return "ALERT"
	}
}

func (s *MonitorStore) AddRule(ctx context.Context, r MonitorRule) (int64, error) {
	inst := strings.TrimSpace(r.InstanceName)
	if inst == "" {
		inst = "Bhuvi"
	}
	rt := normalizeRuleType(r.RuleType)
	pattern := strings.TrimSpace(r.Pattern)
	if rt != "ALL_DM" && pattern == "" {
		return 0, fmt.Errorf("pattern is required for rule_type=%s", rt)
	}
	if rt == "SENDER" {
		if norm := normalizePhone(pattern); norm != "" {
			pattern = norm
		}
	}
	action := normalizeRuleAction(r.Action)
	delay := r.RemindDelayMins
	if delay <= 0 {
		delay = 15
	}

	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO wa_monitor_rules (instance_name, rule_type, pattern, action, remind_delay_mins, enabled)
		 VALUES ($1, $2, $3, $4, $5, TRUE) RETURNING id`,
		inst, rt, pattern, action, delay,
	).Scan(&id)
	return id, err
}

func (s *MonitorStore) ListRules(ctx context.Context, instanceName string) ([]MonitorRule, error) {
	query := `SELECT id, instance_name, rule_type, pattern, action, remind_delay_mins, enabled, created_at
	          FROM wa_monitor_rules`
	var args []interface{}
	if strings.TrimSpace(instanceName) != "" {
		query += ` WHERE LOWER(instance_name) = LOWER($1)`
		args = append(args, strings.TrimSpace(instanceName))
	}
	query += ` ORDER BY id DESC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []MonitorRule
	for rows.Next() {
		var r MonitorRule
		if err := rows.Scan(&r.ID, &r.InstanceName, &r.RuleType, &r.Pattern, &r.Action, &r.RemindDelayMins, &r.Enabled, &r.CreatedAt); err == nil {
			out = append(out, r)
		}
	}
	return out, rows.Err()
}

func (s *MonitorStore) DeleteRule(ctx context.Context, id int64) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM wa_monitor_rules WHERE id = $1`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("rule %d not found", id)
	}
	return nil
}

type MonitorService struct {
	store         *MonitorStore
	hub           *InboxHub
	im            *InstanceManager
	assistant     *AssistantService
	alertMode     string // smart | rules | all_dm | off
	envKeywords   []string
	aiTriage      bool
	readOnlyNames map[string]bool
}

func parseReadOnlyInstanceSet(raw string) map[string]bool {
	set := make(map[string]bool)
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		// Protect Main Account "Bhuvi" by default unless explicitly overridden.
		trimmed = "Bhuvi"
	}
	for _, part := range strings.Split(trimmed, ",") {
		p := strings.ToLower(strings.TrimSpace(part))
		if p != "" && p != "none" {
			set[p] = true
		}
	}
	return set
}

func NewMonitorService(store *MonitorStore, hub *InboxHub, im *InstanceManager, assistant *AssistantService) *MonitorService {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("MONITOR_ALERT_MODE")))
	if mode == "" {
		mode = "smart"
	}
	var kw []string
	for _, part := range strings.Split(os.Getenv("MONITOR_ALERT_KEYWORDS"), ",") {
		p := strings.ToLower(strings.TrimSpace(part))
		if p != "" {
			kw = append(kw, p)
		}
	}
	aiTriage := strings.EqualFold(strings.TrimSpace(os.Getenv("MONITOR_AI_TRIAGE")), "true")
	return &MonitorService{
		store:         store,
		hub:           hub,
		im:            im,
		assistant:     assistant,
		alertMode:     mode,
		envKeywords:   kw,
		aiTriage:      aiTriage,
		readOnlyNames: parseReadOnlyInstanceSet(os.Getenv("READONLY_INSTANCES")),
	}
}

func (m *MonitorService) IsReadOnlyName(name string) bool {
	if m == nil {
		return strings.EqualFold(strings.TrimSpace(name), "Bhuvi")
	}
	return m.readOnlyNames[strings.ToLower(strings.TrimSpace(name))]
}

func extractInboxPayload(msg *waProto.Message) (msgType string, body string, ok bool) {
	if msg == nil {
		return "", "", false
	}
	if text := strings.TrimSpace(msg.GetConversation()); text != "" {
		return "text", text, true
	}
	if ext := msg.GetExtendedTextMessage(); ext != nil {
		if text := strings.TrimSpace(ext.GetText()); text != "" {
			return "text", text, true
		}
	}
	if img := msg.GetImageMessage(); img != nil {
		return "image", strings.TrimSpace(img.GetCaption()), true
	}
	if vid := msg.GetVideoMessage(); vid != nil {
		return "video", strings.TrimSpace(vid.GetCaption()), true
	}
	if doc := msg.GetDocumentMessage(); doc != nil {
		caption := strings.TrimSpace(doc.GetCaption())
		if caption == "" {
			caption = strings.TrimSpace(doc.GetFileName())
		}
		return "document", caption, true
	}
	if msg.GetAudioMessage() != nil {
		return "audio", "[Voice/Audio message]", true
	}
	if loc := msg.GetLocationMessage(); loc != nil {
		return "location", strings.TrimSpace(loc.GetName()), true
	}
	if contact := msg.GetContactMessage(); contact != nil {
		return "contact", strings.TrimSpace(contact.GetDisplayName()), true
	}
	return "", "", false
}

func (m *MonitorService) isOwnInstanceOrEcho(senderPhone, body string) bool {
	trimmed := strings.TrimSpace(body)
	if strings.HasPrefix(trimmed, "🔔") && strings.Contains(trimmed, "Alert (") {
		return true
	}
	if senderPhone == "" || m == nil || m.im == nil {
		return false
	}
	normSender := normalizePhone(senderPhone)
	if normSender == "" {
		return false
	}
	m.im.mu.RLock()
	defer m.im.mu.RUnlock()
	for _, wm := range m.im.instances {
		if wm == nil {
			continue
		}
		wm.mu.RLock()
		jidStr := wm.connectedJID
		wm.mu.RUnlock()
		if jidStr == "" {
			continue
		}
		if parsed, err := types.ParseJID(jidStr); err == nil && parsed.User != "" {
			if normalizePhone(parsed.User) == normSender {
				return true
			}
		}
	}
	return false
}

// HandleReadOnlyMessage ingests real-time messages from a read-only Main Account (e.g. "Bhuvi"),
// stores them in Neon Postgres, broadcasts them to live MCP/SSE subscribers, and forwards
// matching instant alerts or auto-reminders exclusively via the WingMan account.
func (m *MonitorService) HandleReadOnlyMessage(wm *WhatsAppManager, evt *events.Message) {
	if m == nil || m.store == nil || wm == nil || evt == nil {
		return
	}
	if evt.Info.Chat.Server == types.BroadcastServer {
		return
	}

	msgType, body, ok := extractInboxPayload(evt.Message)
	if !ok {
		return
	}

	var senderPhone string
	if m.assistant != nil {
		senderPhone = m.assistant.resolveSenderPhone(wm, evt.Info)
	} else if evt.Info.Sender.Server == types.DefaultUserServer {
		senderPhone = normalizePhone(evt.Info.Sender.User)
	}

	// Never ingest or alert on messages sent by WingMan (or any other local instance) to break alert loops.
	if m.isOwnInstanceOrEcho(senderPhone, body) {
		return
	}

	ts := evt.Info.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	msg := InboxMessage{
		InstanceName: wm.instanceName,
		MessageID:    evt.Info.ID,
		ChatJID:      evt.Info.Chat.String(),
		SenderJID:    evt.Info.Sender.String(),
		SenderPhone:  senderPhone,
		SenderName:   strings.TrimSpace(evt.Info.PushName),
		IsGroup:      evt.Info.IsGroup,
		IsFromMe:     evt.Info.IsFromMe,
		MessageType:  msgType,
		Body:         body,
		Timestamp:    ts.UTC(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id, inserted, err := m.store.SaveInboxMessage(ctx, msg)
	if err != nil {
		fmt.Printf("[MONITOR] Failed to save inbox message from %s: %v\n", wm.instanceName, err)
		return
	}
	if !inserted {
		return
	}
	msg.ID = id
	msg.CreatedAt = time.Now().UTC()

	// Publish to real-time SSE & MCP watchers immediately.
	m.hub.Publish(msg)

	if msg.IsFromMe || time.Since(ts) > maxOfflineMessageAge || m.alertMode == "off" {
		return
	}

	m.evaluateAndAlert(ctx, msg)
}

var defaultUrgentAlertKeywords = []string{
	"urgent", "asap", "immediately", "emergency", "deadline", "invoice", "payment",
	"call me", "meeting", "otp", "important", "action required", "follow up", "follow-up",
}

func (m *MonitorService) matchAlertTrigger(ctx context.Context, msg InboxMessage) (matched bool, reason string, autoRemindMins int) {
	rules, err := m.store.ListRules(ctx, msg.InstanceName)
	lowerBody := strings.ToLower(msg.Body)
	if err == nil {
		for _, r := range rules {
			if !r.Enabled {
				continue
			}
			pat := strings.ToLower(strings.TrimSpace(r.Pattern))
			hit := false
			switch r.RuleType {
			case "ALL_DM":
				hit = !msg.IsGroup
			case "SENDER":
				hit = pat != "" && (strings.Contains(strings.ToLower(msg.SenderPhone), pat) || strings.Contains(strings.ToLower(msg.SenderName), pat))
			case "GROUP":
				hit = msg.IsGroup && pat != "" && strings.Contains(strings.ToLower(msg.ChatJID), pat)
			case "KEYWORD":
				hit = pat != "" && strings.Contains(lowerBody, pat)
			}
			if hit {
				remindMins := 0
				if r.Action == "ALERT_AND_REMIND" {
					remindMins = r.RemindDelayMins
					if remindMins <= 0 {
						remindMins = 15
					}
				}
				return true, fmt.Sprintf("rule #%d (%s: %s)", r.ID, r.RuleType, r.Pattern), remindMins
			}
		}
	}

	for _, kw := range m.envKeywords {
		if strings.Contains(lowerBody, kw) {
			return true, "keyword: " + kw, 0
		}
	}

	if m.alertMode == "all_dm" && !msg.IsGroup {
		return true, "all_dm", 0
	}

	if m.alertMode == "smart" && !msg.IsGroup {
		for _, kw := range defaultUrgentAlertKeywords {
			if strings.Contains(lowerBody, kw) {
				return true, "urgent cue: " + kw, 0
			}
		}
	}

	return false, "", 0
}

func (m *MonitorService) evaluateAndAlert(ctx context.Context, msg InboxMessage) {
	if m.isOwnInstanceOrEcho(msg.SenderPhone, msg.Body) {
		return
	}
	matched, reason, remindMins := m.matchAlertTrigger(ctx, msg)
	if !matched {
		return
	}
	if m.assistant == nil || len(m.assistant.cfg.AllowedPhones) == 0 {
		return
	}

	primaryPhone := m.assistant.cfg.AllowedPhones[0]
	if m.assistant.store != nil && m.assistant.store.IsGlobalDNDActive(primaryPhone, time.Now()) {
		return
	}

	// Strictly dispatch outbound alert through the WingMan assistant instance (never read-only Bhuvi).
	wingmanWM := m.assistant.findConnectedInstance()
	if wingmanWM == nil || wingmanWM.IsReadOnly() {
		fmt.Printf("[MONITOR] Alert matched (%s) for inbox #%d, but WingMan instance is not connected.\n", reason, msg.ID)
		return
	}

	senderLabel := msg.SenderName
	if senderLabel == "" {
		senderLabel = msg.SenderPhone
	}
	if msg.SenderPhone != "" && msg.SenderName != "" {
		senderLabel = fmt.Sprintf("%s (+%s)", msg.SenderName, msg.SenderPhone)
	}
	scope := "DM"
	if msg.IsGroup {
		scope = "Group"
	}
	preview := msg.Body
	if preview == "" {
		preview = "[" + msg.MessageType + "]"
	}
	if len(preview) > 500 {
		preview = preview[:500] + "…"
	}

	alertText := fmt.Sprintf("🔔 *%s Alert (%s)*\nFrom: *%s*\n%s\n\n_Inbox #%d • %s_",
		msg.InstanceName, scope, senderLabel, preview, msg.ID, reason)

	if _, err := wingmanWM.SendTextMessage(primaryPhone, alertText); err != nil {
		fmt.Printf("[MONITOR] Failed to send WingMan alert for inbox #%d: %v\n", msg.ID, err)
		return
	}
	_ = m.store.MarkInboxAlerted(ctx, msg.ID, reason)

	if remindMins > 0 && m.assistant.store != nil {
		loc := m.assistant.cfg.Location
		if loc == nil {
			loc = time.UTC
		}
		remindAt := time.Now().In(loc).Add(time.Duration(remindMins) * time.Minute)
		title := fmt.Sprintf("Follow up with %s: %s", senderLabel, preview)
		if len(title) > 140 {
			title = title[:140] + "…"
		}
		if remID, _, err := m.assistant.store.CreateSchedule(ctx, CreateScheduleParams{
			Phone:      primaryPhone,
			Title:      title,
			ItemType:   "FOLLOWUP",
			RemindAt:   remindAt,
			Recurrence: "NONE",
			Status:     "PENDING",
			MaxRepeats: 1,
		}); err == nil {
			fmt.Printf("[MONITOR] Auto-created WingMan reminder #%d for inbox #%d in %dm\n", remID, msg.ID, remindMins)
		}
	}
}
