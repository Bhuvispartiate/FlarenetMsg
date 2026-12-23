package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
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
	ChatName     string    `json:"chat_name,omitempty"`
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

type ChatLabel struct {
	ID                int64     `json:"id"`
	InstanceName      string    `json:"instance_name"`
	ChatJID           string    `json:"chat_jid"`
	ChatName          string    `json:"chat_name"`
	ChatType          string    `json:"chat_type"` // DM | GROUP
	Label             string    `json:"label"`
	Priority          string    `json:"priority"` // HIGH | MEDIUM | LOW
	Tags              string    `json:"tags"`
	Summary           string    `json:"summary"`
	ContextDigest     string    `json:"context_digest"`
	LastAnalyzedMsgID int64     `json:"last_analyzed_msg_id"`
	AutoLabeled       bool      `json:"auto_labeled"`
	MessageCount      int       `json:"message_count"`
	LastMessageAt     time.Time `json:"last_message_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

type PendingSend struct {
	ID             int64      `json:"id"`
	RequestedBy    string     `json:"requested_by"`
	Target         string     `json:"target"`
	RecipientLabel string     `json:"recipient_label"`
	Message        string     `json:"message"`
	Reason         string     `json:"reason"`
	Status         string     `json:"status"` // PENDING | SENT | REJECTED | EXPIRED
	MessageID      string     `json:"message_id,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	ExpiresAt      time.Time  `json:"expires_at"`
	ResolvedAt     *time.Time `json:"resolved_at,omitempty"`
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
			chat_name VARCHAR(255) NOT NULL DEFAULT '',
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
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS wa_chat_labels (
			id %s,
			instance_name VARCHAR(128) NOT NULL DEFAULT 'Bhuvi',
			chat_jid VARCHAR(255) NOT NULL,
			chat_name VARCHAR(255) NOT NULL DEFAULT '',
			chat_type VARCHAR(16) NOT NULL DEFAULT 'DM',
			label VARCHAR(64) NOT NULL DEFAULT 'Unlabeled',
			priority VARCHAR(16) NOT NULL DEFAULT 'MEDIUM',
			tags TEXT NOT NULL DEFAULT '',
			summary TEXT NOT NULL DEFAULT '',
			context_digest TEXT NOT NULL DEFAULT '',
			last_analyzed_msg_id BIGINT NOT NULL DEFAULT 0,
			auto_labeled BOOLEAN NOT NULL DEFAULT FALSE,
			message_count INT NOT NULL DEFAULT 0,
			last_message_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_wa_chat_labels_unique ON wa_chat_labels (instance_name, chat_jid)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS wa_pending_sends (
			id %s,
			requested_by VARCHAR(32) NOT NULL,
			target VARCHAR(255) NOT NULL,
			recipient_label VARCHAR(255) NOT NULL DEFAULT '',
			message TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			status VARCHAR(24) NOT NULL DEFAULT 'PENDING',
			message_id VARCHAR(255) NOT NULL DEFAULT '',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			expires_at TIMESTAMP NOT NULL,
			resolved_at TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_wa_pending_sends_req ON wa_pending_sends (requested_by, status, id DESC)`,
	}
	for _, q := range queries {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("monitor migration failed: %w", err)
		}
	}
	return s.ensureSchemaColumns()
}

func (s *MonitorStore) ensureSchemaColumns() error {
	cols := []struct {
		table  string
		col    string
		colDef string
	}{
		{"wa_inbox_messages", "chat_name", "VARCHAR(255) NOT NULL DEFAULT ''"},
		{"wa_chat_labels", "context_digest", "TEXT NOT NULL DEFAULT ''"},
		{"wa_chat_labels", "last_analyzed_msg_id", "BIGINT NOT NULL DEFAULT 0"},
	}
	for _, c := range cols {
		if err := s.ensureColumn(c.table, c.col, c.colDef); err != nil {
			return err
		}
	}
	return nil
}

func (s *MonitorStore) ensureColumn(table, col, colDef string) error {
	if !s.isSQLite {
		_, err := s.db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, table, col, colDef))
		return err
	}
	rows, err := s.db.Query(fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return err
	}
	exists := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err == nil && strings.EqualFold(name, col) {
			exists = true
			break
		}
	}
	_ = rows.Close()
	if exists {
		return nil
	}
	_, err = s.db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, table, col, colDef))
	return err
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
		 (instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name, is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		 ON CONFLICT (instance_name, message_id) DO NOTHING
		 RETURNING id`,
		msg.InstanceName, msg.MessageID, msg.ChatJID, msg.ChatName, msg.SenderJID, msg.SenderPhone, msg.SenderName,
		msg.IsGroup, msg.IsFromMe, msg.MessageType, msg.Body, ts, msg.AlertSent, msg.AlertReason,
	).Scan(&id)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}

	chatType := "DM"
	if msg.IsGroup {
		chatType = "GROUP"
	}
	displayName := strings.TrimSpace(msg.ChatName)
	if displayName == "" && !msg.IsGroup {
		displayName = strings.TrimSpace(msg.SenderName)
		if displayName == "" {
			displayName = msg.SenderPhone
		}
	}
	_ = s.UpsertChatActivity(ctx, msg.InstanceName, msg.ChatJID, displayName, chatType, ts)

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
		where = append(where, fmt.Sprintf("(LOWER(sender_phone) LIKE %s OR LOWER(sender_name) LIKE %s OR LOWER(chat_name) LIKE %s OR LOWER(chat_jid) LIKE %s)", p, p, p, p))
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		p := addArg("%" + strings.ToLower(q) + "%")
		where = append(where, fmt.Sprintf("(LOWER(body) LIKE %s OR LOWER(chat_name) LIKE %s OR LOWER(sender_name) LIKE %s OR LOWER(sender_phone) LIKE %s)", p, p, p, p))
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
		`SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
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
			&m.ID, &m.InstanceName, &m.MessageID, &m.ChatJID, &m.ChatName, &m.SenderJID,
			&m.SenderPhone, &m.SenderName, &m.IsGroup, &m.IsFromMe, &m.MessageType,
			&m.Body, &m.Timestamp, &m.AlertSent, &m.AlertReason, &m.CreatedAt,
		); err == nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

func normalizeChatPriority(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "HIGH", "URGENT", "VIP":
		return "HIGH"
	case "LOW":
		return "LOW"
	default:
		return "MEDIUM"
	}
}

func (s *MonitorStore) UpsertChatActivity(ctx context.Context, instanceName, chatJID, chatName, chatType string, msgTS time.Time) error {
	if strings.TrimSpace(instanceName) == "" || strings.TrimSpace(chatJID) == "" {
		return nil
	}
	if chatType == "" {
		chatType = "DM"
	}
	now := time.Now().UTC()
	if msgTS.IsZero() {
		msgTS = now
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO wa_chat_labels (instance_name, chat_jid, chat_name, chat_type, label, priority, message_count, last_message_at, updated_at)
		VALUES ($1, $2, $3, $4, 'Unlabeled', 'MEDIUM', 1, $5, $6)
		ON CONFLICT (instance_name, chat_jid) DO UPDATE SET
			chat_name = CASE WHEN COALESCE(wa_chat_labels.chat_name, '') = '' AND EXCLUDED.chat_name <> '' THEN EXCLUDED.chat_name ELSE wa_chat_labels.chat_name END,
			message_count = wa_chat_labels.message_count + 1,
			last_message_at = EXCLUDED.last_message_at,
			updated_at = EXCLUDED.updated_at`,
		instanceName, chatJID, strings.TrimSpace(chatName), chatType, msgTS.UTC(), now,
	)
	return err
}

func (s *MonitorStore) SetChatLabel(ctx context.Context, lbl ChatLabel) error {
	inst := strings.TrimSpace(lbl.InstanceName)
	if inst == "" {
		inst = "Bhuvi"
	}
	chatJID := strings.TrimSpace(lbl.ChatJID)
	if chatJID == "" {
		return fmt.Errorf("chat_jid is required")
	}
	chatType := strings.ToUpper(strings.TrimSpace(lbl.ChatType))
	if chatType != "GROUP" {
		if strings.HasSuffix(chatJID, "@g.us") {
			chatType = "GROUP"
		} else {
			chatType = "DM"
		}
	}
	labelVal := strings.TrimSpace(lbl.Label)
	if labelVal == "" {
		labelVal = "General"
	}
	prio := normalizeChatPriority(lbl.Priority)
	tags := normalizeTags(lbl.Tags)
	summary := strings.TrimSpace(lbl.Summary)
	now := time.Now().UTC()

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO wa_chat_labels (instance_name, chat_jid, chat_name, chat_type, label, priority, tags, summary, context_digest, last_analyzed_msg_id, auto_labeled, last_message_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12)
		ON CONFLICT (instance_name, chat_jid) DO UPDATE SET
			chat_name = CASE WHEN EXCLUDED.chat_name <> '' THEN EXCLUDED.chat_name ELSE wa_chat_labels.chat_name END,
			label = EXCLUDED.label,
			priority = EXCLUDED.priority,
			tags = CASE WHEN EXCLUDED.tags <> '' THEN EXCLUDED.tags ELSE wa_chat_labels.tags END,
			summary = CASE WHEN EXCLUDED.summary <> '' THEN EXCLUDED.summary ELSE wa_chat_labels.summary END,
			context_digest = CASE WHEN EXCLUDED.context_digest <> '' THEN EXCLUDED.context_digest ELSE wa_chat_labels.context_digest END,
			last_analyzed_msg_id = CASE WHEN EXCLUDED.last_analyzed_msg_id > wa_chat_labels.last_analyzed_msg_id THEN EXCLUDED.last_analyzed_msg_id ELSE wa_chat_labels.last_analyzed_msg_id END,
			auto_labeled = EXCLUDED.auto_labeled,
			updated_at = EXCLUDED.updated_at`,
		inst, chatJID, strings.TrimSpace(lbl.ChatName), chatType, labelVal, prio, tags, summary, strings.TrimSpace(lbl.ContextDigest), lbl.LastAnalyzedMsgID, lbl.AutoLabeled, now,
	)
	return err
}

func (s *MonitorStore) ListChatLabels(ctx context.Context, instanceName, labelFilter string, limit int) ([]ChatLabel, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	var where []string
	var args []interface{}
	add := func(v interface{}) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if strings.TrimSpace(instanceName) != "" {
		where = append(where, "LOWER(instance_name) = LOWER("+add(strings.TrimSpace(instanceName))+")")
	}
	if strings.TrimSpace(labelFilter) != "" {
		where = append(where, "LOWER(label) LIKE "+add("%"+strings.ToLower(strings.TrimSpace(labelFilter))+"%"))
	}
	wc := ""
	if len(where) > 0 {
		wc = "WHERE " + strings.Join(where, " AND ")
	}
	limPH := add(limit)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT id, instance_name, chat_jid, chat_name, chat_type, label, priority, tags, summary, context_digest, last_analyzed_msg_id, auto_labeled, message_count, last_message_at, updated_at
		FROM wa_chat_labels %s
		ORDER BY last_message_at DESC, id DESC LIMIT %s`, wc, limPH), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ChatLabel
	for rows.Next() {
		var c ChatLabel
		if err := rows.Scan(&c.ID, &c.InstanceName, &c.ChatJID, &c.ChatName, &c.ChatType, &c.Label, &c.Priority, &c.Tags, &c.Summary, &c.ContextDigest, &c.LastAnalyzedMsgID, &c.AutoLabeled, &c.MessageCount, &c.LastMessageAt, &c.UpdatedAt); err == nil {
			out = append(out, c)
		}
	}
	return out, rows.Err()
}

// ListChatsNeedingAnalysis returns chats whose newest stored inbox message exceeds last_analyzed_msg_id.
func (s *MonitorStore) ListChatsNeedingAnalysis(ctx context.Context, instanceName string, limit int) ([]ChatLabel, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	var args []interface{}
	whereInst := ""
	if strings.TrimSpace(instanceName) != "" {
		args = append(args, strings.TrimSpace(instanceName))
		whereInst = "LOWER(c.instance_name) = LOWER($1) AND "
	}
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT c.id, c.instance_name, c.chat_jid, c.chat_name, c.chat_type, c.label, c.priority, c.tags, c.summary, c.context_digest, c.last_analyzed_msg_id, c.auto_labeled, c.message_count, c.last_message_at, c.updated_at
		FROM wa_chat_labels c
		WHERE %sEXISTS (
			SELECT 1 FROM wa_inbox_messages m
			WHERE LOWER(m.instance_name) = LOWER(c.instance_name)
			  AND m.chat_jid = c.chat_jid
			  AND m.id > c.last_analyzed_msg_id
		)
		ORDER BY c.last_message_at DESC, c.id DESC
		LIMIT $%d`, whereInst, len(args)), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ChatLabel
	for rows.Next() {
		var c ChatLabel
		if err := rows.Scan(&c.ID, &c.InstanceName, &c.ChatJID, &c.ChatName, &c.ChatType, &c.Label, &c.Priority, &c.Tags, &c.Summary, &c.ContextDigest, &c.LastAnalyzedMsgID, &c.AutoLabeled, &c.MessageCount, &c.LastMessageAt, &c.UpdatedAt); err == nil {
			out = append(out, c)
		}
	}
	return out, rows.Err()
}

// ListInboxMessagesAfterID returns up to limit chronological messages for a chat newer than afterID
// (or the latest limit chronological messages when afterID <= 0).
func (s *MonitorStore) ListInboxMessagesAfterID(ctx context.Context, instanceName, chatJID string, afterID int64, limit int) ([]InboxMessage, error) {
	if limit <= 0 {
		limit = 40
	}
	if limit > 150 {
		limit = 150
	}
	var query string
	var args []interface{}
	if afterID <= 0 {
		query = `
			SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
			       is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
			FROM (
				SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
				       is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
				FROM wa_inbox_messages
				WHERE LOWER(instance_name) = LOWER($1) AND chat_jid = $2
				ORDER BY id DESC LIMIT $3
			) sub
			ORDER BY id ASC`
		args = []interface{}{instanceName, chatJID, limit}
	} else {
		query = `
			SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
			       is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
			FROM wa_inbox_messages
			WHERE LOWER(instance_name) = LOWER($1) AND chat_jid = $2 AND id > $3
			ORDER BY id ASC LIMIT $4`
		args = []interface{}{instanceName, chatJID, afterID, limit}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []InboxMessage
	for rows.Next() {
		var m InboxMessage
		if err := rows.Scan(
			&m.ID, &m.InstanceName, &m.MessageID, &m.ChatJID, &m.ChatName, &m.SenderJID,
			&m.SenderPhone, &m.SenderName, &m.IsGroup, &m.IsFromMe, &m.MessageType,
			&m.Body, &m.Timestamp, &m.AlertSent, &m.AlertReason, &m.CreatedAt,
		); err == nil {
			msgs = append(msgs, m)
		}
	}
	return msgs, rows.Err()
}

func (s *MonitorStore) FindMatchingChat(ctx context.Context, instanceName, query string) (*ChatLabel, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return nil, fmt.Errorf("chat query required")
	}
	all, err := s.ListChatLabels(ctx, instanceName, "", 200)
	if err != nil {
		return nil, err
	}
	for i := range all {
		if strings.EqualFold(all[i].ChatJID, q) || strings.EqualFold(all[i].ChatName, q) {
			return &all[i], nil
		}
	}
	for i := range all {
		if strings.Contains(strings.ToLower(all[i].ChatName), q) ||
			strings.Contains(strings.ToLower(all[i].ChatJID), q) ||
			strings.Contains(strings.ToLower(all[i].Label), q) ||
			strings.Contains(strings.ToLower(all[i].Tags), q) {
			return &all[i], nil
		}
	}
	// Fallback: inspect wa_inbox_messages by sender_name or sender_phone
	msgs, err := s.ListInboxMessages(ctx, InboxFilter{InstanceName: instanceName, Sender: query, Limit: 1})
	if err == nil && len(msgs) > 0 {
		name := msgs[0].ChatName
		if name == "" {
			name = msgs[0].SenderName
		}
		if name == "" {
			name = msgs[0].SenderPhone
		}
		ct := "DM"
		if msgs[0].IsGroup {
			ct = "GROUP"
		}
		return &ChatLabel{
			InstanceName: msgs[0].InstanceName,
			ChatJID:      msgs[0].ChatJID,
			ChatName:     name,
			ChatType:     ct,
			Label:        "Unlabeled",
			Priority:     "MEDIUM",
		}, nil
	}
	return nil, nil
}

// GetChatConversation returns the chronological conversation thread (up to limit newest messages)
// for a matched chat_jid, chat_name, sender_name, or phone.
func (s *MonitorStore) GetChatConversation(ctx context.Context, instanceName, chatQuery string, limit int) ([]InboxMessage, *ChatLabel, error) {
	if limit <= 0 {
		limit = 30
	}
	if limit > 150 {
		limit = 150
	}
	chat, _ := s.FindMatchingChat(ctx, instanceName, chatQuery)
	if chat == nil {
		return nil, nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
		       is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
		FROM (
			SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
			       is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
			FROM wa_inbox_messages
			WHERE LOWER(instance_name) = LOWER($1) AND chat_jid = $2
			ORDER BY id DESC LIMIT $3
		) sub
		ORDER BY id ASC`,
		chat.InstanceName, chat.ChatJID, limit,
	)
	if err != nil {
		return nil, chat, err
	}
	defer rows.Close()

	var msgs []InboxMessage
	for rows.Next() {
		var m InboxMessage
		if err := rows.Scan(
			&m.ID, &m.InstanceName, &m.MessageID, &m.ChatJID, &m.ChatName, &m.SenderJID,
			&m.SenderPhone, &m.SenderName, &m.IsGroup, &m.IsFromMe, &m.MessageType,
			&m.Body, &m.Timestamp, &m.AlertSent, &m.AlertReason, &m.CreatedAt,
		); err == nil {
			msgs = append(msgs, m)
		}
	}
	return msgs, chat, rows.Err()
}

// SearchRelevantInboxMessages searches stored Main Account messages across all history by keywords.
func (s *MonitorStore) SearchRelevantInboxMessages(ctx context.Context, instanceName, query string, limit int) ([]InboxMessage, error) {
	if limit <= 0 {
		limit = 20
	}
	keywords := extractMemoryKeywords(query)
	if len(keywords) == 0 {
		return s.ListInboxMessages(ctx, InboxFilter{InstanceName: instanceName, Limit: limit})
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, instance_name, message_id, chat_jid, chat_name, sender_jid, sender_phone, sender_name,
		       is_group, is_from_me, message_type, body, msg_timestamp, alert_sent, alert_reason, created_at
		FROM wa_inbox_messages
		WHERE LOWER(instance_name) = LOWER($1)
		ORDER BY id DESC LIMIT 400`,
		instanceName,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type scoredMsg struct {
		msg   InboxMessage
		score int
	}
	var scored []scoredMsg
	for rows.Next() {
		var m InboxMessage
		if err := rows.Scan(
			&m.ID, &m.InstanceName, &m.MessageID, &m.ChatJID, &m.ChatName, &m.SenderJID,
			&m.SenderPhone, &m.SenderName, &m.IsGroup, &m.IsFromMe, &m.MessageType,
			&m.Body, &m.Timestamp, &m.AlertSent, &m.AlertReason, &m.CreatedAt,
		); err != nil {
			continue
		}
		hay := strings.ToLower(m.ChatName + " " + m.SenderName + " " + m.SenderPhone + " " + m.Body)
		score := 0
		for _, kw := range keywords {
			if strings.Contains(hay, kw) {
				score++
			}
		}
		if score > 0 {
			scored = append(scored, scoredMsg{msg: m, score: score})
		}
	}
	_ = rows.Close()

	for i := 0; i < len(scored); i++ {
		for j := i + 1; j < len(scored); j++ {
			if scored[j].score > scored[i].score || (scored[j].score == scored[i].score && scored[j].msg.ID > scored[i].msg.ID) {
				scored[i], scored[j] = scored[j], scored[i]
			}
		}
	}
	if len(scored) > limit {
		scored = scored[:limit]
	}
	// Return chronologically so conversations read naturally.
	for i := 0; i < len(scored); i++ {
		for j := i + 1; j < len(scored); j++ {
			if scored[j].msg.ID < scored[i].msg.ID {
				scored[i], scored[j] = scored[j], scored[i]
			}
		}
	}
	var out []InboxMessage
	for _, sItem := range scored {
		out = append(out, sItem.msg)
	}
	return out, nil
}

// ResolveRecipientTarget looks up a contact phone or group JID from Main Account history.
func (s *MonitorStore) ResolveRecipientTarget(ctx context.Context, instanceName, nameOrTarget string) (target string, label string) {
	raw := strings.TrimSpace(nameOrTarget)
	if raw == "" {
		return "", ""
	}
	if strings.Contains(raw, "@") {
		return raw, raw
	}
	digits := nonDigitRegexp.ReplaceAllString(raw, "")
	if len(digits) >= 10 {
		norm := normalizePhone(raw)
		return norm, norm
	}
	chat, _ := s.FindMatchingChat(ctx, instanceName, raw)
	if chat != nil && chat.ChatJID != "" {
		disp := chat.ChatName
		if disp == "" {
			disp = raw
		}
		if strings.HasSuffix(chat.ChatJID, "@s.whatsapp.net") {
			if phone := strings.TrimSuffix(chat.ChatJID, "@s.whatsapp.net"); phone != "" {
				return phone, disp
			}
		}
		return chat.ChatJID, disp
	}
	return "", ""
}

func (s *MonitorStore) expireOldPendingSends(ctx context.Context) {
	_, _ = s.db.ExecContext(ctx,
		`UPDATE wa_pending_sends SET status = 'EXPIRED', resolved_at = $1 WHERE status = 'PENDING' AND expires_at < $1`,
		time.Now().UTC(),
	)
}

func (s *MonitorStore) CreatePendingSend(ctx context.Context, requestedBy, target, recipientLabel, message, reason string) (PendingSend, error) {
	s.expireOldPendingSends(ctx)
	target = strings.TrimSpace(target)
	message = strings.TrimSpace(message)
	if target == "" || message == "" {
		return PendingSend{}, fmt.Errorf("target and message are required")
	}
	if strings.TrimSpace(recipientLabel) == "" {
		recipientLabel = target
	}
	now := time.Now().UTC()
	exp := now.Add(30 * time.Minute)
	var id int64
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO wa_pending_sends (requested_by, target, recipient_label, message, reason, status, expires_at)
		VALUES ($1, $2, $3, $4, $5, 'PENDING', $6) RETURNING id`,
		requestedBy, target, strings.TrimSpace(recipientLabel), message, strings.TrimSpace(reason), exp,
	).Scan(&id)
	if err != nil {
		return PendingSend{}, err
	}
	return PendingSend{
		ID:             id,
		RequestedBy:    requestedBy,
		Target:         target,
		RecipientLabel: strings.TrimSpace(recipientLabel),
		Message:        message,
		Reason:         strings.TrimSpace(reason),
		Status:         "PENDING",
		CreatedAt:      now,
		ExpiresAt:      exp,
	}, nil
}

func (s *MonitorStore) ListPendingSends(ctx context.Context, requestedBy string) ([]PendingSend, error) {
	s.expireOldPendingSends(ctx)
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, requested_by, target, recipient_label, message, reason, status, message_id, created_at, expires_at, resolved_at
		FROM wa_pending_sends
		WHERE requested_by = $1 AND status = 'PENDING'
		ORDER BY id DESC LIMIT 10`,
		requestedBy,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PendingSend
	for rows.Next() {
		var p PendingSend
		var resAt sql.NullTime
		if err := rows.Scan(&p.ID, &p.RequestedBy, &p.Target, &p.RecipientLabel, &p.Message, &p.Reason, &p.Status, &p.MessageID, &p.CreatedAt, &p.ExpiresAt, &resAt); err == nil {
			if resAt.Valid {
				t := resAt.Time
				p.ResolvedAt = &t
			}
			out = append(out, p)
		}
	}
	return out, rows.Err()
}

func (s *MonitorStore) GetPendingSendByID(ctx context.Context, requestedBy string, id int64) (*PendingSend, error) {
	s.expireOldPendingSends(ctx)
	var row *sql.Row
	if id > 0 {
		row = s.db.QueryRowContext(ctx, `
			SELECT id, requested_by, target, recipient_label, message, reason, status, message_id, created_at, expires_at, resolved_at
			FROM wa_pending_sends WHERE requested_by = $1 AND id = $2 AND status = 'PENDING'`,
			requestedBy, id,
		)
	} else {
		row = s.db.QueryRowContext(ctx, `
			SELECT id, requested_by, target, recipient_label, message, reason, status, message_id, created_at, expires_at, resolved_at
			FROM wa_pending_sends WHERE requested_by = $1 AND status = 'PENDING' ORDER BY id DESC LIMIT 1`,
			requestedBy,
		)
	}
	var p PendingSend
	var resAt sql.NullTime
	if err := row.Scan(&p.ID, &p.RequestedBy, &p.Target, &p.RecipientLabel, &p.Message, &p.Reason, &p.Status, &p.MessageID, &p.CreatedAt, &p.ExpiresAt, &resAt); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if resAt.Valid {
		t := resAt.Time
		p.ResolvedAt = &t
	}
	return &p, nil
}

func (s *MonitorStore) ResolvePendingSend(ctx context.Context, id int64, status, messageID string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE wa_pending_sends SET status = $1, message_id = $2, resolved_at = $3 WHERE id = $4`,
		status, messageID, time.Now().UTC(), id,
	)
	return err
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

type dirtyChatState struct {
	instanceName string
	chatJID      string
	pendingCount int
	firstAt      time.Time
	lastAt       time.Time
}

type MonitorService struct {
	store           *MonitorStore
	hub             *InboxHub
	im              *InstanceManager
	assistant       *AssistantService
	alertMode       string // smart | rules | all_dm | off
	envKeywords     []string
	aiTriage        bool
	readOnlyNames   map[string]bool
	chatNameMu      sync.RWMutex
	chatNameCache   map[string]string
	labelMu         sync.Mutex
	labelingInRun   map[string]bool
	dirtyMu         sync.Mutex
	dirtyChats      map[string]dirtyChatState
	analyzeWakeCh   chan struct{}
	analyzeDebounce time.Duration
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
	debounce := 90 * time.Second
	if rawSec := strings.TrimSpace(os.Getenv("MONITOR_ANALYZE_DEBOUNCE_SEC")); rawSec != "" {
		if sec, err := strconv.Atoi(rawSec); err == nil && sec >= 5 {
			debounce = time.Duration(sec) * time.Second
		}
	}
	return &MonitorService{
		store:           store,
		hub:             hub,
		im:              im,
		assistant:       assistant,
		alertMode:       mode,
		envKeywords:     kw,
		aiTriage:        aiTriage,
		readOnlyNames:   parseReadOnlyInstanceSet(os.Getenv("READONLY_INSTANCES")),
		chatNameCache:   make(map[string]string),
		labelingInRun:   make(map[string]bool),
		dirtyChats:      make(map[string]dirtyChatState),
		analyzeWakeCh:   make(chan struct{}, 1),
		analyzeDebounce: debounce,
	}
}

func (m *MonitorService) resolveChatName(wm *WhatsAppManager, evt *events.Message, senderPhone string) string {
	chatJID := evt.Info.Chat.String()
	m.chatNameMu.RLock()
	cached := m.chatNameCache[chatJID]
	m.chatNameMu.RUnlock()
	if cached != "" {
		return cached
	}

	var resolved string
	if evt.Info.IsGroup {
		if wm != nil && wm.client != nil && wm.client.IsConnected() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if gi, err := wm.client.GetGroupInfo(ctx, evt.Info.Chat); err == nil && gi != nil && strings.TrimSpace(gi.Name) != "" {
				resolved = strings.TrimSpace(gi.Name)
			}
			cancel()
		}
	} else {
		if wm != nil && wm.client != nil && wm.client.Store != nil && wm.client.Store.Contacts != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if ci, err := wm.client.Store.Contacts.GetContact(ctx, evt.Info.Chat); err == nil && ci.Found {
				for _, cand := range []string{ci.FullName, ci.FirstName, ci.BusinessName, ci.PushName} {
					if strings.TrimSpace(cand) != "" {
						resolved = strings.TrimSpace(cand)
						break
					}
				}
			}
			cancel()
		}
		if resolved == "" && strings.TrimSpace(evt.Info.PushName) != "" && !evt.Info.IsFromMe {
			resolved = strings.TrimSpace(evt.Info.PushName)
		}
		if resolved == "" {
			resolved = senderPhone
		}
	}

	if resolved != "" {
		m.chatNameMu.Lock()
		m.chatNameCache[chatJID] = resolved
		m.chatNameMu.Unlock()
	}
	return resolved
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
		// Only ignore non-read-only bot instances (e.g. WingMan) so Main Account's own IsFromMe replies
		// to external contacts/groups are still captured for full two-sided conversation context.
		if wm == nil || wm.IsReadOnly() {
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

func (m *MonitorService) isBotChatJID(chatJID string) bool {
	if m == nil || m.im == nil || strings.TrimSpace(chatJID) == "" || strings.HasSuffix(chatJID, "@g.us") {
		return false
	}
	parsedChat, err := types.ParseJID(chatJID)
	if err != nil || parsedChat.User == "" {
		return false
	}
	chatPhone := normalizePhone(parsedChat.User)
	if chatPhone == "" {
		return false
	}
	m.im.mu.RLock()
	defer m.im.mu.RUnlock()
	for _, wm := range m.im.instances {
		if wm == nil || wm.IsReadOnly() {
			continue
		}
		wm.mu.RLock()
		jidStr := wm.connectedJID
		wm.mu.RUnlock()
		if jidStr == "" {
			continue
		}
		if parsedBot, err := types.ParseJID(jidStr); err == nil && parsedBot.User != "" {
			if normalizePhone(parsedBot.User) == chatPhone {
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

	// Never ingest or alert on WingMan messages, direct chats with WingMan, or alert echoes.
	if m.isOwnInstanceOrEcho(senderPhone, body) || m.isBotChatJID(evt.Info.Chat.String()) {
		return
	}

	ts := evt.Info.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	chatName := m.resolveChatName(wm, evt, senderPhone)

	msg := InboxMessage{
		InstanceName: wm.instanceName,
		MessageID:    evt.Info.ID,
		ChatJID:      evt.Info.Chat.String(),
		ChatName:     chatName,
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

	// Queue chat for continuous 24x7 rolling context analysis + auto-labeling + OKF memory sync.
	m.MarkChatDirty(msg.InstanceName, msg.ChatJID)

	if msg.IsFromMe || time.Since(ts) > maxOfflineMessageAge || m.alertMode == "off" {
		return
	}

	m.evaluateAndAlert(ctx, msg)
}

// MarkChatDirty queues a Main Account chat for debounced 24x7 rolling context analysis
// without triggering any Neon Postgres polling when idle.
func (m *MonitorService) MarkChatDirty(instanceName, chatJID string) {
	if m == nil || strings.TrimSpace(chatJID) == "" {
		return
	}
	inst := strings.TrimSpace(instanceName)
	if inst == "" {
		inst = "Bhuvi"
	}
	key := strings.ToLower(inst) + "|" + chatJID
	now := time.Now()

	m.dirtyMu.Lock()
	if m.dirtyChats == nil {
		m.dirtyChats = make(map[string]dirtyChatState)
	}
	st, ok := m.dirtyChats[key]
	if !ok {
		st = dirtyChatState{
			instanceName: inst,
			chatJID:      chatJID,
			firstAt:      now,
		}
	}
	st.pendingCount++
	st.lastAt = now
	m.dirtyChats[key] = st
	m.dirtyMu.Unlock()

	if m.analyzeWakeCh != nil {
		select {
		case m.analyzeWakeCh <- struct{}{}:
		default:
		}
	}
}

// RunContextAnalyzer runs 24x7 in the background to incrementally analyze Main Account conversations,
// update rolling context digests + labels in wa_chat_labels, and sync durable OKF facts to ai_notes.
// When idle (no dirty chats), it sleeps purely in-memory with zero Neon Postgres queries.
func (m *MonitorService) RunContextAnalyzer(ctx context.Context) {
	if m == nil || m.store == nil {
		return
	}
	if m.analyzeDebounce <= 0 {
		m.analyzeDebounce = 90 * time.Second
	}

	// One-time startup catch-up after initial WhatsApp connections settle.
	select {
	case <-ctx.Done():
		return
	case <-time.After(15 * time.Second):
	}
	mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
	if mainInst == "" {
		mainInst = "Bhuvi"
	}
	catchUpCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	if _, err := m.AnalyzeAllPending(catchUpCtx, mainInst, 10); err != nil {
		fmt.Printf("[CONTEXT-ANALYZER] Startup catch-up warning: %v\n", err)
	}
	cancel()

	for {
		now := time.Now()
		var ready []dirtyChatState
		var nextWait time.Duration

		m.dirtyMu.Lock()
		for k, st := range m.dirtyChats {
			due := st.firstAt.Add(m.analyzeDebounce)
			if st.pendingCount >= 10 || !now.Before(due) {
				ready = append(ready, st)
				delete(m.dirtyChats, k)
			} else {
				rem := due.Sub(now)
				if nextWait == 0 || rem < nextWait {
					nextWait = rem
				}
			}
		}
		m.dirtyMu.Unlock()

		if len(ready) > 0 {
			for _, st := range ready {
				if ctx.Err() != nil {
					return
				}
				runCtx, runCancel := context.WithTimeout(ctx, 35*time.Second)
				if _, err := m.AnalyzeChatContext(runCtx, st.instanceName, st.chatJID); err != nil {
					fmt.Printf("[CONTEXT-ANALYZER] Failed analyzing %s/%s: %v\n", st.instanceName, st.chatJID, err)
				}
				runCancel()
				select {
				case <-ctx.Done():
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
			continue
		}

		if nextWait == 0 {
			// Idle: zero Neon Postgres queries until next real-time message arrives.
			select {
			case <-ctx.Done():
				return
			case <-m.analyzeWakeCh:
			}
			continue
		}

		timer := time.NewTimer(nextWait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-m.analyzeWakeCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// AnalyzeChatContext incrementally reads unanalyzed messages for a Main Account chat/group,
// merges them into its rolling context_digest & label, and syncs durable knowledge into OKF ai_notes.
func (m *MonitorService) AnalyzeChatContext(ctx context.Context, instanceName, chatQuery string) (*ChatLabel, error) {
	if m == nil || m.store == nil || m.assistant == nil || m.assistant.ai == nil || !m.assistant.ai.IsConfigured() {
		return nil, fmt.Errorf("AI context analyzer not configured")
	}
	chat, err := m.store.FindMatchingChat(ctx, instanceName, chatQuery)
	if err != nil {
		return nil, err
	}
	if chat == nil {
		return nil, fmt.Errorf("no conversation found for %q", chatQuery)
	}

	m.labelMu.Lock()
	if m.labelingInRun[chat.ChatJID] {
		m.labelMu.Unlock()
		return chat, nil
	}
	m.labelingInRun[chat.ChatJID] = true
	m.labelMu.Unlock()
	defer func() {
		m.labelMu.Lock()
		delete(m.labelingInRun, chat.ChatJID)
		m.labelMu.Unlock()
	}()

	msgs, err := m.store.ListInboxMessagesAfterID(ctx, chat.InstanceName, chat.ChatJID, chat.LastAnalyzedMsgID, 40)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		if strings.TrimSpace(chat.ContextDigest) != "" {
			return chat, nil
		}
		return nil, fmt.Errorf("no messages found for %q", chatQuery)
	}
	maxMsgID := msgs[len(msgs)-1].ID

	var convo strings.Builder
	for _, msg := range msgs {
		who := msg.SenderName
		if who == "" {
			who = msg.SenderPhone
		}
		if msg.IsFromMe {
			who = "Owner (Bhuvi)"
		}
		tsLabel := ""
		if !msg.Timestamp.IsZero() {
			tsLabel = msg.Timestamp.UTC().Format("01-02 15:04")
		}
		fmt.Fprintf(&convo, "- [%s] %s: %s\n", tsLabel, who, msg.Body)
	}

	existingDigest := strings.TrimSpace(chat.ContextDigest)
	if existingDigest == "" {
		existingDigest = "(none yet — initial analysis)"
	}

	sysPrompt := `You are a 24x7 executive conversation analyst building persistent contextual intelligence from a user's WhatsApp Main Account ("Bhuvi").
Given the existing rolling context digest (if any) and newly captured chronological messages (including Owner replies), produce an updated classification, a concise rolling context digest, and up to 3 durable OKF memory facts worth remembering long-term.
Respond with valid JSON ONLY:
{
  "label": "Client|Partner|Team|Project|Personal|Finance|Lead|Support|Spam|General",
  "priority": "HIGH|MEDIUM|LOW",
  "tags": "comma, separated, keywords",
  "summary": "1 concise sentence summarizing what this chat/group is about",
  "context_digest": "3-5 compact bullet-style lines covering: relationship/role, active projects/deals, open commitments or pending questions, latest decision/status",
  "memory_facts": [
    {"note_type": "PROJECT|PERSON|DECISION|PREFERENCE|IDEA|FACT", "title": "Short Concept Title", "tags": "tag1, tag2", "content": "Concise self-contained durable fact mentioning the contact/group name"}
  ]
}
Keep memory_facts empty [] if the messages are only small talk with no lasting facts, commitments, numbers, deadlines, or decisions.`

	userPrompt := fmt.Sprintf("Chat Name: %s\nChat Type: %s\nCurrent Label: %s\nPrevious Context Digest:\n%s\n\nNew Chronological Messages:\n%s",
		chat.ChatName, chat.ChatType, chat.Label, existingDigest, convo.String())

	raw, err := m.assistant.ai.AnalyzeJSON(ctx, sysPrompt, userPrompt)
	if err != nil {
		return nil, err
	}
	if start := strings.IndexByte(raw, '{'); start >= 0 {
		if end := strings.LastIndexByte(raw, '}'); end > start {
			raw = raw[start : end+1]
		}
	}
	var parsed struct {
		Label         string `json:"label"`
		Priority      string `json:"priority"`
		Tags          string `json:"tags"`
		Summary       string `json:"summary"`
		ContextDigest string `json:"context_digest"`
		MemoryFacts   []struct {
			NoteType string `json:"note_type"`
			Title    string `json:"title"`
			Tags     string `json:"tags"`
			Content  string `json:"content"`
		} `json:"memory_facts"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil, fmt.Errorf("invalid context analysis JSON: %w", err)
	}

	labelVal := strings.TrimSpace(parsed.Label)
	if !chat.AutoLabeled && strings.TrimSpace(chat.Label) != "" && !strings.EqualFold(chat.Label, "Unlabeled") {
		// Respect explicit manual user label while still updating rolling context_digest.
		labelVal = chat.Label
	}
	digest := strings.TrimSpace(parsed.ContextDigest)
	if digest == "" {
		digest = strings.TrimSpace(parsed.Summary)
	}

	updated := ChatLabel{
		InstanceName:      chat.InstanceName,
		ChatJID:           chat.ChatJID,
		ChatName:          chat.ChatName,
		ChatType:          chat.ChatType,
		Label:             labelVal,
		Priority:          normalizeChatPriority(parsed.Priority),
		Tags:              normalizeTags(parsed.Tags),
		Summary:           strings.TrimSpace(parsed.Summary),
		ContextDigest:     digest,
		LastAnalyzedMsgID: maxMsgID,
		AutoLabeled:       chat.AutoLabeled || strings.EqualFold(chat.Label, "Unlabeled") || strings.TrimSpace(chat.Label) == "",
	}
	if err := m.store.SetChatLabel(ctx, updated); err != nil {
		return nil, err
	}

	// Sync extracted durable knowledge into WingMan's OKF ai_notes memory so future turns recall it.
	if m.assistant.store != nil && len(m.assistant.cfg.AllowedPhones) > 0 {
		ownerPhone := m.assistant.cfg.AllowedPhones[0]
		chatTag := strings.ToLower(strings.TrimSpace(chat.ChatName))
		for i, fact := range parsed.MemoryFacts {
			if i >= 3 {
				break
			}
			content := strings.TrimSpace(fact.Content)
			title := strings.TrimSpace(fact.Title)
			if content == "" || title == "" {
				continue
			}
			tags := strings.TrimSpace(fact.Tags)
			if chatTag != "" && !strings.Contains(strings.ToLower(tags), chatTag) {
				if tags == "" {
					tags = chatTag
				} else {
					tags = chatTag + ", " + tags
				}
			}
			_, _, _ = m.assistant.store.UpsertMemoryNote(ctx, ownerPhone, fact.NoteType, title, tags, content)
		}
	}

	return &updated, nil
}

// AnalyzeAllPending runs incremental conversation context analysis for all chats with unanalyzed messages.
func (m *MonitorService) AnalyzeAllPending(ctx context.Context, instanceName string, maxChats int) ([]ChatLabel, error) {
	if m == nil || m.store == nil {
		return nil, fmt.Errorf("monitor store not initialized")
	}
	if maxChats <= 0 {
		maxChats = 15
	}
	pending, err := m.store.ListChatsNeedingAnalysis(ctx, instanceName, maxChats)
	if err != nil {
		return nil, err
	}
	var results []ChatLabel
	for _, c := range pending {
		if ctx.Err() != nil {
			break
		}
		if lbl, err := m.AnalyzeChatContext(ctx, c.InstanceName, c.ChatJID); err == nil && lbl != nil {
			results = append(results, *lbl)
		}
	}
	return results, nil
}

// LabelChatFromHistory analyzes stored conversation messages for a chat/group using AI
// and persists its label, priority, tags, summary, context digest, and OKF memory facts.
func (m *MonitorService) LabelChatFromHistory(ctx context.Context, instanceName, chatQuery string) (*ChatLabel, error) {
	if lbl, err := m.AnalyzeChatContext(ctx, instanceName, chatQuery); err == nil {
		return lbl, nil
	} else if !strings.Contains(err.Error(), "no messages found") {
		return nil, err
	}
	return nil, fmt.Errorf("no conversation found for %q", chatQuery)
}

// AutoLabelChats labels either one matched chat or up to maxChats unlabeled/unanalyzed chats based on conversation history.
func (m *MonitorService) AutoLabelChats(ctx context.Context, instanceName, chatQuery string, maxChats int) ([]ChatLabel, error) {
	if strings.TrimSpace(chatQuery) != "" {
		lbl, err := m.AnalyzeChatContext(ctx, instanceName, chatQuery)
		if err != nil {
			return nil, err
		}
		return []ChatLabel{*lbl}, nil
	}
	if maxChats <= 0 {
		maxChats = 10
	}
	all, err := m.store.ListChatLabels(ctx, instanceName, "", 100)
	if err != nil {
		return nil, err
	}
	var results []ChatLabel
	for _, c := range all {
		if c.Label != "Unlabeled" && strings.TrimSpace(c.Summary) != "" && strings.TrimSpace(c.ContextDigest) != "" {
			continue
		}
		lbl, err := m.AnalyzeChatContext(ctx, c.InstanceName, c.ChatJID)
		if err == nil && lbl != nil {
			results = append(results, *lbl)
		}
		if len(results) >= maxChats {
			break
		}
	}
	return results, nil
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
