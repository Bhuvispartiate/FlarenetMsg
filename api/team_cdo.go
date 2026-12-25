package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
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

// TeamStore manages Flarenet Company inter-communication messages and handoffs.
type TeamStore struct {
	db       *sql.DB
	isSQLite bool
}

func NewTeamStore(db *sql.DB, isSQLite bool) (*TeamStore, error) {
	s := &TeamStore{db: db, isSQLite: isSQLite}
	if err := s.migrate(); err != nil {
		return nil, err
	}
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
