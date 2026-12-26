package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	CompanyMemoryPhone = "FLARENET_COMPANY"
	FlarenetOwnerPhone = "919360406137"
)

type TeamMember struct {
	Phone   string `json:"phone"`
	Name    string `json:"name"`
	Role    string `json:"role"`
	IsOwner bool   `json:"is_owner"`
	Aliases string `json:"-"`
}

var FlarenetDefaultRoster = []TeamMember{
	{
		Phone:   "919360406137",
		Name:    "Bhuvanesh H",
		Role:    "Managing Director",
		IsOwner: true,
		Aliases: "bhuvanesh, bhuvi, md, managing director, founder, boss",
	},
	{
		Phone:   "917094925601",
		Name:    "Aswath S",
		Role:    "Director of Operations",
		IsOwner: false,
		Aliases: "aswath, aswa, ops, operations, director of operations, coo",
	},
	{
		Phone:   "919840532597",
		Name:    "Rohit L",
		Role:    "Director of Technology",
		IsOwner: false,
		Aliases: "rohit, tech, technology, director of technology, cto",
	},
	{
		Phone:   "916382932327",
		Name:    "Vishal Nayagam",
		Role:    "Director of Strategy",
		IsOwner: false,
		Aliases: "vishal, nayagam, strategy, director of strategy, cso",
	},
	{
		Phone:   "919042923927",
		Name:    "Tharun Kumar",
		Role:    "Project Manager",
		IsOwner: false,
		Aliases: "tharun, kumar, pm, project manager",
	},
}

func ResolveTeamMember(query string) *TeamMember {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil
	}
	norm := normalizePhone(q)
	lower := strings.ToLower(q)

	for i := range FlarenetDefaultRoster {
		m := &FlarenetDefaultRoster[i]
		if norm != "" && m.Phone == norm {
			return m
		}
		if strings.EqualFold(m.Name, q) || strings.Contains(strings.ToLower(m.Name), lower) {
			return m
		}
		for _, alias := range strings.Split(m.Aliases, ",") {
			a := strings.TrimSpace(alias)
			if a != "" && (lower == a || strings.Contains(lower, a)) {
				return m
			}
		}
	}
	return nil
}

func IsFlarenetOwner(phone string) bool {
	return normalizePhone(phone) == FlarenetOwnerPhone
}

func isNonOwnerPartner(phone string) bool {
	m := ResolveTeamMember(phone)
	return m != nil && !m.IsOwner
}

type TeamMessage struct {
	ID         int64      `json:"id"`
	FromPhone  string     `json:"from_phone"`
	FromName   string     `json:"from_name"`
	FromRole   string     `json:"from_role"`
	ToPhone    string     `json:"to_phone"`
	ToName     string     `json:"to_name"`
	ToRole     string     `json:"to_role"`
	Message    string     `json:"message"`
	Priority   string     `json:"priority"` // NORMAL | URGENT
	DeliverNow bool       `json:"deliver_now"`
	Status     string     `json:"status"` // UNREAD | DELIVERED | READ
	CreatedAt  time.Time  `json:"created_at"`
	ReadAt     *time.Time `json:"read_at,omitempty"`
}

type TeamWatcher struct {
	ID              int64      `json:"id"`
	RequesterPhone  string     `json:"requester_phone"`
	RequesterName   string     `json:"requester_name"`
	TargetPhone     string     `json:"target_phone"`
	TargetName      string     `json:"target_name"`
	Topic           string     `json:"topic"`
	ActionOnReply   string     `json:"action_on_reply"` // NOTIFY | NOTIFY_AND_QUEUE_FORWARD | AUTO_FORWARD
	ForwardTo       string     `json:"forward_to"`      // empty | "all" | comma-separated phones
	RequireApproval bool       `json:"require_approval"`
	DraftBroadcast  string     `json:"draft_broadcast,omitempty"`
	ReplySnippet    string     `json:"reply_snippet,omitempty"`
	Status          string     `json:"status"` // WAITING | TRIGGERED | AWAITING_APPROVAL | COMPLETED | CANCELLED
	NextNudgeAt     *time.Time `json:"next_nudge_at,omitempty"`
	NudgeCount      int        `json:"nudge_count"`
	CreatedAt       time.Time  `json:"created_at"`
	TriggeredAt     *time.Time `json:"triggered_at,omitempty"`
}

// TeamStore manages Flarenet Company inter-communication messages and handoffs.
type TeamStore struct {
	db                 *sql.DB
	isSQLite           bool
	hasPendingWatchers atomic.Bool
	nudgeMu            sync.Mutex
	lastNudgeCheck     time.Time
}

func NewTeamStore(db *sql.DB, isSQLite bool) (*TeamStore, error) {
	s := &TeamStore{db: db, isSQLite: isSQLite}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	s.refreshWatcherCache(context.Background())
	return s, nil
}

func (s *TeamStore) migrate() error {
	pk := "SERIAL PRIMARY KEY"
	if s.isSQLite {
		pk = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	queries := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS team_messages (
			id %s,
			from_phone VARCHAR(32) NOT NULL,
			from_name VARCHAR(120) NOT NULL,
			from_role VARCHAR(120) NOT NULL DEFAULT '',
			to_phone VARCHAR(32) NOT NULL,
			to_name VARCHAR(120) NOT NULL,
			to_role VARCHAR(120) NOT NULL DEFAULT '',
			message TEXT NOT NULL,
			priority VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
			deliver_now BOOLEAN NOT NULL DEFAULT FALSE,
			status VARCHAR(24) NOT NULL DEFAULT 'UNREAD',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			read_at TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_team_messages_to_status ON team_messages (to_phone, status, id DESC)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS team_watchers (
			id %s,
			requester_phone VARCHAR(32) NOT NULL,
			requester_name VARCHAR(120) NOT NULL,
			target_phone VARCHAR(32) NOT NULL,
			target_name VARCHAR(120) NOT NULL,
			topic TEXT NOT NULL DEFAULT '',
			action_on_reply VARCHAR(32) NOT NULL DEFAULT 'NOTIFY',
			forward_to TEXT NOT NULL DEFAULT '',
			require_approval BOOLEAN NOT NULL DEFAULT FALSE,
			draft_broadcast TEXT NOT NULL DEFAULT '',
			reply_snippet TEXT NOT NULL DEFAULT '',
			status VARCHAR(24) NOT NULL DEFAULT 'WAITING',
			next_nudge_at TIMESTAMP,
			nudge_count INT NOT NULL DEFAULT 0,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			triggered_at TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_team_watchers_target_status ON team_watchers (target_phone, status, id DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_team_watchers_req_status ON team_watchers (requester_phone, status, id DESC)`,
	}
	for _, q := range queries {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("team migration failed: %w", err)
		}
	}
	return nil
}

func (s *TeamStore) LeaveMessage(ctx context.Context, m TeamMessage) (int64, error) {
	prio := strings.ToUpper(strings.TrimSpace(m.Priority))
	if prio != "URGENT" {
		prio = "NORMAL"
	}
	status := strings.ToUpper(strings.TrimSpace(m.Status))
	if status == "" {
		status = "UNREAD"
	}
	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO team_messages
		 (from_phone, from_name, from_role, to_phone, to_name, to_role, message, priority, deliver_now, status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id`,
		m.FromPhone, m.FromName, m.FromRole, m.ToPhone, m.ToName, m.ToRole,
		strings.TrimSpace(m.Message), prio, m.DeliverNow, status,
	).Scan(&id)
	return id, err
}

func (s *TeamStore) scanTeamMessages(rows *sql.Rows) ([]TeamMessage, error) {
	var out []TeamMessage
	for rows.Next() {
		var m TeamMessage
		if s.isSQLite {
			var createdRaw, readRaw sql.NullString
			if err := rows.Scan(
				&m.ID, &m.FromPhone, &m.FromName, &m.FromRole,
				&m.ToPhone, &m.ToName, &m.ToRole, &m.Message,
				&m.Priority, &m.DeliverNow, &m.Status, &createdRaw, &readRaw,
			); err != nil {
				continue
			}
			if createdRaw.Valid && createdRaw.String != "" {
				if t, err := parseDBTime(createdRaw.String); err == nil {
					m.CreatedAt = t
				}
			}
			if readRaw.Valid && readRaw.String != "" {
				if t, err := parseDBTime(readRaw.String); err == nil {
					m.ReadAt = &t
				}
			}
		} else {
			var createdT, readT sql.NullTime
			if err := rows.Scan(
				&m.ID, &m.FromPhone, &m.FromName, &m.FromRole,
				&m.ToPhone, &m.ToName, &m.ToRole, &m.Message,
				&m.Priority, &m.DeliverNow, &m.Status, &createdT, &readT,
			); err != nil {
				continue
			}
			if createdT.Valid {
				m.CreatedAt = createdT.Time
			}
			if readT.Valid {
				t := readT.Time
				m.ReadAt = &t
			}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *TeamStore) ListUnreadFor(ctx context.Context, phone string) ([]TeamMessage, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, from_phone, from_name, from_role, to_phone, to_name, to_role, message, priority, deliver_now, status, created_at, read_at
		 FROM team_messages
		 WHERE to_phone = $1 AND status = 'UNREAD'
		 ORDER BY id ASC LIMIT 25`,
		phone,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTeamMessages(rows)
}

func (s *TeamStore) ListRecentFor(ctx context.Context, phone string, limit int) ([]TeamMessage, error) {
	if limit <= 0 || limit > 50 {
		limit = 15
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, from_phone, from_name, from_role, to_phone, to_name, to_role, message, priority, deliver_now, status, created_at, read_at
		 FROM team_messages
		 WHERE to_phone = $1 OR from_phone = $1
		 ORDER BY id DESC LIMIT $2`,
		phone, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTeamMessages(rows)
}

func (s *TeamStore) ListRecentAll(ctx context.Context, limit int) ([]TeamMessage, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, from_phone, from_name, from_role, to_phone, to_name, to_role, message, priority, deliver_now, status, created_at, read_at
		 FROM team_messages
		 ORDER BY id DESC LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTeamMessages(rows)
}

// formatOutboundTeamMessage formats a direct Flarenet WhatsApp relay naturally without
// forcing a robotic banner when the message already identifies the sender or WingMan.
func formatOutboundTeamMessage(senderName, priority, content string) string {
	body := strings.TrimSpace(content)
	if body == "" {
		return ""
	}
	isUrgent := strings.EqualFold(strings.TrimSpace(priority), "URGENT")
	lower := strings.ToLower(body)
	firstName := strings.ToLower(strings.Fields(senderName)[0])
	mentionsContext := strings.Contains(lower, "wingman") ||
		strings.Contains(lower, strings.ToLower(senderName)) ||
		(firstName != "" && strings.Contains(lower, firstName)) ||
		(senderName == "Bhuvanesh H" && strings.Contains(lower, "bhuvi")) ||
		(senderName == "Aswath S" && strings.Contains(lower, "aswa"))

	if mentionsContext {
		if isUrgent && !strings.HasPrefix(body, "🚨") {
			return "🚨 " + body
		}
		return body
	}
	if isUrgent {
		return fmt.Sprintf("🚨 *Urgent from %s:*\n%s", senderName, body)
	}
	return fmt.Sprintf("💬 *From %s:* %s", senderName, body)
}

func (s *TeamStore) MarkDelivered(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE team_messages SET status = 'DELIVERED' WHERE id = $1`, id)
	return err
}

func (s *TeamStore) MarkReadFor(ctx context.Context, phone string, ids []int64) error {
	now := time.Now().UTC()
	if len(ids) == 0 {
		_, err := s.db.ExecContext(ctx,
			`UPDATE team_messages SET status = 'READ', read_at = $1 WHERE to_phone = $2 AND status = 'UNREAD'`,
			now, phone,
		)
		return err
	}
	for _, id := range ids {
		if id > 0 {
			_, _ = s.db.ExecContext(ctx,
				`UPDATE team_messages SET status = 'READ', read_at = $1 WHERE id = $2 AND to_phone = $3`,
				now, id, phone,
			)
		}
	}
	return nil
}

func FormatTeamInboxSummary(msgs []TeamMessage, loc *time.Location) string {
	if len(msgs) == 0 {
		return "No pending messages from the Flarenet team."
	}
	var b strings.Builder
	b.WriteString("💬 *Flarenet Team Messages:*\n")
	for _, m := range msgs {
		ts := ""
		if !m.CreatedAt.IsZero() {
			ts = m.CreatedAt.In(loc).Format("02 Jan, 3:04 PM")
		}
		prio := ""
		if m.Priority == "URGENT" {
			prio = "🚨 "
		}
		dir := fmt.Sprintf("From *%s* (%s)", m.FromName, m.FromRole)
		if m.Status == "SENT" || m.ToName != "" {
			if m.Status == "READ" {
				dir = fmt.Sprintf("*%s* → *%s* [Read]", m.FromName, m.ToName)
			} else if m.Status == "DELIVERED" {
				dir = fmt.Sprintf("*%s* → *%s* [Sent]", m.FromName, m.ToName)
			}
		}
		fmt.Fprintf(&b, "\n• %s#msg-%d %s (%s)\n  %s\n", prio, m.ID, dir, ts, m.Message)
	}
	return strings.TrimSpace(b.String())
}

func resolveTeamMembersFromQuery(query, excludePhone string) []TeamMember {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil
	}
	lower := strings.ToLower(q)
	if lower == "all" || lower == "team" || lower == "everyone" {
		var out []TeamMember
		for _, tm := range FlarenetDefaultRoster {
			if tm.Phone != excludePhone {
				out = append(out, tm)
			}
		}
		return out
	}

	seen := make(map[string]bool)
	var out []TeamMember
	parts := strings.FieldsFunc(q, func(r rune) bool {
		return r == ',' || r == ';' || r == '|'
	})
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if tm := ResolveTeamMember(part); tm != nil && !seen[tm.Phone] && tm.Phone != excludePhone {
			seen[tm.Phone] = true
			out = append(out, *tm)
		}
	}
	if len(out) == 0 {
		for _, tm := range FlarenetDefaultRoster {
			if tm.Phone == excludePhone || seen[tm.Phone] {
				continue
			}
			for _, alias := range strings.Split(tm.Aliases, ",") {
				a := strings.TrimSpace(alias)
				if a != "" && len(a) >= 4 && strings.Contains(lower, a) {
					seen[tm.Phone] = true
					out = append(out, tm)
					break
				}
			}
		}
	}
	return out
}

func (s *TeamStore) refreshWatcherCache(ctx context.Context) {
	var cnt int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM team_watchers WHERE status = 'WAITING'`).Scan(&cnt)
	if err == nil {
		s.hasPendingWatchers.Store(cnt > 0)
	}
}

func (s *TeamStore) HasPendingWatchers() bool {
	return s.hasPendingWatchers.Load()
}

func (s *TeamStore) ShouldPollWatchers(now time.Time) bool {
	if !s.hasPendingWatchers.Load() {
		return false
	}
	s.nudgeMu.Lock()
	defer s.nudgeMu.Unlock()
	if !s.lastNudgeCheck.IsZero() && now.Sub(s.lastNudgeCheck) < 60*time.Second {
		return false
	}
	s.lastNudgeCheck = now
	return true
}

func (s *TeamStore) scanTeamWatchers(rows *sql.Rows) ([]TeamWatcher, error) {
	var out []TeamWatcher
	for rows.Next() {
		var w TeamWatcher
		if s.isSQLite {
			var nextNudgeRaw, createdRaw, trigRaw sql.NullString
			if err := rows.Scan(
				&w.ID, &w.RequesterPhone, &w.RequesterName, &w.TargetPhone, &w.TargetName,
				&w.Topic, &w.ActionOnReply, &w.ForwardTo, &w.RequireApproval,
				&w.DraftBroadcast, &w.ReplySnippet, &w.Status,
				&nextNudgeRaw, &w.NudgeCount, &createdRaw, &trigRaw,
			); err != nil {
				continue
			}
			if nextNudgeRaw.Valid && nextNudgeRaw.String != "" {
				if t, err := parseDBTime(nextNudgeRaw.String); err == nil {
					w.NextNudgeAt = &t
				}
			}
			if createdRaw.Valid && createdRaw.String != "" {
				if t, err := parseDBTime(createdRaw.String); err == nil {
					w.CreatedAt = t
				}
			}
			if trigRaw.Valid && trigRaw.String != "" {
				if t, err := parseDBTime(trigRaw.String); err == nil {
					w.TriggeredAt = &t
				}
			}
		} else {
			var nextNudgeT, createdT, trigT sql.NullTime
			if err := rows.Scan(
				&w.ID, &w.RequesterPhone, &w.RequesterName, &w.TargetPhone, &w.TargetName,
				&w.Topic, &w.ActionOnReply, &w.ForwardTo, &w.RequireApproval,
				&w.DraftBroadcast, &w.ReplySnippet, &w.Status,
				&nextNudgeT, &w.NudgeCount, &createdT, &trigT,
			); err != nil {
				continue
			}
			if nextNudgeT.Valid {
				t := nextNudgeT.Time
				w.NextNudgeAt = &t
			}
			if createdT.Valid {
				w.CreatedAt = createdT.Time
			}
			if trigT.Valid {
				t := trigT.Time
				w.TriggeredAt = &t
			}
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *TeamStore) CreateWatcher(ctx context.Context, w TeamWatcher) (int64, error) {
	action := strings.ToUpper(strings.TrimSpace(w.ActionOnReply))
	if action == "" {
		action = "NOTIFY"
	}
	topic := strings.TrimSpace(w.Topic)
	if topic == "" {
		topic = "Reply follow-up"
	}
	var existingID int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id FROM team_watchers WHERE requester_phone = $1 AND target_phone = $2 AND status = 'WAITING' ORDER BY id DESC LIMIT 1`,
		w.RequesterPhone, w.TargetPhone,
	).Scan(&existingID)
	var nextNudge sql.NullTime
	if w.NextNudgeAt != nil {
		nextNudge = sql.NullTime{Time: w.NextNudgeAt.UTC(), Valid: true}
	}
	if err == nil && existingID > 0 {
		_, updErr := s.db.ExecContext(ctx,
			`UPDATE team_watchers SET topic = $1, action_on_reply = $2, forward_to = $3, require_approval = $4, next_nudge_at = $5 WHERE id = $6`,
			topic, action, strings.TrimSpace(w.ForwardTo), w.RequireApproval, nextNudge, existingID,
		)
		s.hasPendingWatchers.Store(true)
		return existingID, updErr
	}

	var id int64
	err = s.db.QueryRowContext(ctx,
		`INSERT INTO team_watchers
		 (requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval, status, next_nudge_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'WAITING', $9) RETURNING id`,
		w.RequesterPhone, w.RequesterName, w.TargetPhone, w.TargetName,
		topic, action, strings.TrimSpace(w.ForwardTo), w.RequireApproval, nextNudge,
	).Scan(&id)
	if err == nil {
		s.hasPendingWatchers.Store(true)
	}
	return id, err
}

func (s *TeamStore) ListWaitingWatchersForTarget(ctx context.Context, targetPhone string) ([]TeamWatcher, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval,
		        draft_broadcast, reply_snippet, status, next_nudge_at, nudge_count, created_at, triggered_at
		 FROM team_watchers
		 WHERE target_phone = $1 AND status = 'WAITING'
		 ORDER BY id ASC LIMIT 20`,
		targetPhone,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTeamWatchers(rows)
}

func (s *TeamStore) ListWatchersForParticipant(ctx context.Context, phone string, isOwner bool, limit int) ([]TeamWatcher, error) {
	if limit <= 0 || limit > 40 {
		limit = 20
	}
	cutoff := time.Now().UTC().Add(-24 * time.Hour)
	var rows *sql.Rows
	var err error
	if isOwner {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval,
			        draft_broadcast, reply_snippet, status, next_nudge_at, nudge_count, created_at, triggered_at
			 FROM team_watchers
			 WHERE status IN ('WAITING', 'AWAITING_APPROVAL') OR (triggered_at IS NOT NULL AND triggered_at >= $1)
			 ORDER BY id DESC LIMIT $2`,
			cutoff, limit,
		)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval,
			        draft_broadcast, reply_snippet, status, next_nudge_at, nudge_count, created_at, triggered_at
			 FROM team_watchers
			 WHERE (requester_phone = $1 OR target_phone = $1)
			   AND (status IN ('WAITING', 'AWAITING_APPROVAL') OR (triggered_at IS NOT NULL AND triggered_at >= $2))
			 ORDER BY id DESC LIMIT $3`,
			phone, cutoff, limit,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTeamWatchers(rows)
}

func (s *TeamStore) TriggerWatcher(ctx context.Context, id int64, newStatus, replySnippet, draftBroadcast string) error {
	st := strings.ToUpper(strings.TrimSpace(newStatus))
	if st == "" {
		st = "TRIGGERED"
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE team_watchers SET status = $1, reply_snippet = $2, draft_broadcast = $3, triggered_at = $4, next_nudge_at = NULL WHERE id = $5`,
		st, strings.TrimSpace(replySnippet), strings.TrimSpace(draftBroadcast), time.Now().UTC(), id,
	)
	if err == nil {
		s.refreshWatcherCache(ctx)
	}
	return err
}

func (s *TeamStore) GetLatestAwaitingApprovalWatcher(ctx context.Context, requesterPhone string, id int64) (*TeamWatcher, error) {
	var rows *sql.Rows
	var err error
	if id > 0 {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval,
			        draft_broadcast, reply_snippet, status, next_nudge_at, nudge_count, created_at, triggered_at
			 FROM team_watchers
			 WHERE requester_phone = $1 AND id = $2 AND status = 'AWAITING_APPROVAL' LIMIT 1`,
			requesterPhone, id,
		)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval,
			        draft_broadcast, reply_snippet, status, next_nudge_at, nudge_count, created_at, triggered_at
			 FROM team_watchers
			 WHERE requester_phone = $1 AND status = 'AWAITING_APPROVAL' ORDER BY id DESC LIMIT 1`,
			requesterPhone,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := s.scanTeamWatchers(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (s *TeamStore) ResolveWatcher(ctx context.Context, id int64, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE team_watchers SET status = $1, next_nudge_at = NULL WHERE id = $2`, strings.ToUpper(strings.TrimSpace(status)), id)
	if err == nil {
		s.refreshWatcherCache(ctx)
	}
	return err
}

func (s *TeamStore) ListDueWatcherNudges(ctx context.Context, now time.Time) ([]TeamWatcher, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, requester_phone, requester_name, target_phone, target_name, topic, action_on_reply, forward_to, require_approval,
		        draft_broadcast, reply_snippet, status, next_nudge_at, nudge_count, created_at, triggered_at
		 FROM team_watchers
		 WHERE status = 'WAITING' AND next_nudge_at IS NOT NULL AND next_nudge_at <= $1
		 ORDER BY id ASC LIMIT 20`,
		now.UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTeamWatchers(rows)
}

func (s *TeamStore) AdvanceWatcherNudge(ctx context.Context, id int64, nextAt *time.Time) error {
	var nt sql.NullTime
	if nextAt != nil {
		nt = sql.NullTime{Time: nextAt.UTC(), Valid: true}
	}
	_, err := s.db.ExecContext(ctx, `UPDATE team_watchers SET nudge_count = nudge_count + 1, next_nudge_at = $1 WHERE id = $2`, nt, id)
	return err
}

func (s *TeamStore) ListRecentOutreachTargets(ctx context.Context, fromPhone string, since time.Time) ([]TeamMessage, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, from_phone, from_name, from_role, to_phone, to_name, to_role, message, priority, deliver_now, status, created_at, read_at
		 FROM team_messages
		 WHERE from_phone = $1
		 ORDER BY id DESC LIMIT 20`,
		fromPhone,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	all, err := s.scanTeamMessages(rows)
	if err != nil {
		return nil, err
	}
	var filtered []TeamMessage
	for _, m := range all {
		if since.IsZero() || m.CreatedAt.IsZero() || !m.CreatedAt.UTC().Before(since.UTC().Add(-2*time.Second)) {
			filtered = append(filtered, m)
		}
	}
	return filtered, nil
}
