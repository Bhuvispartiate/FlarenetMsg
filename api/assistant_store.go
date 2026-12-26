package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"
)

type ChatMessage struct {
	Role      string
	Content   string
	CreatedAt time.Time
}

type PartnerTurnSummary struct {
	PartnerPhone string
	PartnerName  string
	PartnerRole  string
	Role         string
	Content      string
	CreatedAt    time.Time
}

type Reminder struct {
	ID           int64
	SenderPhone  string
	Title        string
	ItemType     string // MEETING, REMINDER, TASK, HABIT, FOLLOWUP
	ScheduleFrom *time.Time
	ScheduleTo   *time.Time
	RemindAt     time.Time
	Recurrence   string // NONE, DAILY, WEEKDAYS, WEEKLY, MONTHLY
	Status       string // PENDING, IN_PROGRESS, NOTIFYING, DONE, COMPLETED, CANCELLED, EXPIRED
	RepeatCount  int
	MaxRepeats   int
	NextNotifyAt time.Time
	MutedFrom    *time.Time
	MutedTo      *time.Time
}

type Task struct {
	ID           int64
	SenderPhone  string
	Title        string
	ItemType     string // TASK, PROJECT, FOLLOWUP, HABIT
	DueDate      string
	ScheduleFrom *time.Time
	ScheduleTo   *time.Time
	Recurrence   string // NONE, DAILY, WEEKDAYS, WEEKLY, MONTHLY
	Status       string // OPEN, IN_PROGRESS, DONE, CANCELLED
	MutedFrom    *time.Time
	MutedTo      *time.Time
}

type Note struct {
	ID          int64
	SenderPhone string
	NoteType    string // PROJECT, PERSON, DECISION, PREFERENCE, IDEA, RULE, FACT
	Title       string
	Tags        string
	Content     string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type DNDWindow struct {
	From *time.Time
	To   *time.Time
}

// AssistantStore manages Postgres/SQLite persistence for assistant memory, schedules, reminders,
// tasks, notes, and mute windows while caching the next reminder deadline in memory so idle
// serverless databases (e.g. Neon) can scale to zero.
type AssistantStore struct {
	db               *sql.DB
	isSQLite         bool
	mu               sync.RWMutex
	nextDueAt        *time.Time
	lastBriefingDate string
	dndByPhone       map[string]DNDWindow
}

func NewAssistantStore(db *sql.DB, isSQLite bool) (*AssistantStore, error) {
	store := &AssistantStore{
		db:         db,
		isSQLite:   isSQLite,
		dndByPhone: make(map[string]DNDWindow),
	}
	if err := store.migrate(); err != nil {
		return nil, err
	}
	if err := store.RefreshCache(context.Background()); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *AssistantStore) migrate() error {
	pk := "SERIAL PRIMARY KEY"
	if s.isSQLite {
		pk = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	queries := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ai_chat_history (
			id %s,
			sender_phone VARCHAR(32) NOT NULL,
			role VARCHAR(16) NOT NULL,
			content TEXT NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_ai_chat_history_phone_id ON ai_chat_history (sender_phone, id DESC)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ai_reminders (
			id %s,
			sender_phone VARCHAR(32) NOT NULL,
			title TEXT NOT NULL,
			item_type VARCHAR(24) NOT NULL DEFAULT 'REMINDER',
			schedule_from TIMESTAMP,
			schedule_to TIMESTAMP,
			remind_at TIMESTAMP NOT NULL,
			recurrence VARCHAR(24) NOT NULL DEFAULT 'NONE',
			status VARCHAR(24) NOT NULL DEFAULT 'PENDING',
			repeat_count INT NOT NULL DEFAULT 0,
			max_repeats INT NOT NULL DEFAULT 1,
			next_notify_at TIMESTAMP NOT NULL,
			last_notified_at TIMESTAMP,
			muted_from TIMESTAMP,
			muted_to TIMESTAMP,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_ai_reminders_active ON ai_reminders (status, next_notify_at)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ai_tasks (
			id %s,
			sender_phone VARCHAR(32) NOT NULL,
			title TEXT NOT NULL,
			item_type VARCHAR(24) NOT NULL DEFAULT 'TASK',
			due_date VARCHAR(16) DEFAULT '',
			schedule_from TIMESTAMP,
			schedule_to TIMESTAMP,
			recurrence VARCHAR(24) NOT NULL DEFAULT 'NONE',
			status VARCHAR(24) NOT NULL DEFAULT 'OPEN',
			muted_from TIMESTAMP,
			muted_to TIMESTAMP,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			completed_at TIMESTAMP
		)`, pk),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS ai_notes (
			id %s,
			sender_phone VARCHAR(32) NOT NULL,
			content TEXT NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE TABLE IF NOT EXISTS ai_meta (
			key VARCHAR(128) PRIMARY KEY,
			value TEXT NOT NULL,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
	}

	for _, q := range queries {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("assistant migration failed: %w", err)
		}
	}

	// Idempotent column migrations for existing SQLite or Postgres databases.
	reminderCols := [][2]string{
		{"item_type", "VARCHAR(24) NOT NULL DEFAULT 'REMINDER'"},
		{"schedule_from", "TIMESTAMP"},
		{"schedule_to", "TIMESTAMP"},
		{"recurrence", "VARCHAR(24) NOT NULL DEFAULT 'NONE'"},
		{"max_repeats", "INT NOT NULL DEFAULT 1"},
		{"muted_from", "TIMESTAMP"},
		{"muted_to", "TIMESTAMP"},
	}
	for _, col := range reminderCols {
		if err := s.ensureColumn("ai_reminders", col[0], col[1]); err != nil {
			return err
		}
	}

	taskCols := [][2]string{
		{"item_type", "VARCHAR(24) NOT NULL DEFAULT 'TASK'"},
		{"schedule_from", "TIMESTAMP"},
		{"schedule_to", "TIMESTAMP"},
		{"recurrence", "VARCHAR(24) NOT NULL DEFAULT 'NONE'"},
		{"muted_from", "TIMESTAMP"},
		{"muted_to", "TIMESTAMP"},
	}
	for _, col := range taskCols {
		if err := s.ensureColumn("ai_tasks", col[0], col[1]); err != nil {
			return err
		}
	}

	noteCols := [][2]string{
		{"note_type", "VARCHAR(32) NOT NULL DEFAULT 'FACT'"},
		{"title", "VARCHAR(160) NOT NULL DEFAULT ''"},
		{"tags", "TEXT NOT NULL DEFAULT ''"},
		{"updated_at", "TIMESTAMP"},
	}
	for _, col := range noteCols {
		if err := s.ensureColumn("ai_notes", col[0], col[1]); err != nil {
			return err
		}
	}
	return nil
}

func (s *AssistantStore) ensureColumn(table, column, colDef string) error {
	if !s.isSQLite {
		_, err := s.db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, table, column, colDef))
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
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err == nil {
			if strings.EqualFold(name, column) {
				exists = true
				break
			}
		}
	}
	_ = rows.Close()
	if exists {
		return nil
	}
	_, err = s.db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, table, column, colDef))
	return err
}

func normalizeItemType(raw, fallback string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "MEETING", "EVENT", "CALL":
		return "MEETING"
	case "TASK", "TODO", "TO-DO", "PROJECT":
		return "TASK"
	case "REMINDER", "ALERT":
		return "REMINDER"
	case "HABIT", "ROUTINE":
		return "HABIT"
	case "FOLLOWUP", "FOLLOW-UP", "FOLLOW_UP":
		return "FOLLOWUP"
	default:
		return fallback
	}
}

func normalizeRecurrence(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "DAILY", "EVERYDAY", "EVERY_DAY", "EVERY DAY":
		return "DAILY"
	case "WEEKDAYS", "WEEKDAY", "MON-FRI", "WORKDAYS":
		return "WEEKDAYS"
	case "WEEKLY", "EVERY_WEEK", "EVERY WEEK":
		return "WEEKLY"
	case "MONTHLY", "EVERY_MONTH", "EVERY MONTH":
		return "MONTHLY"
	default:
		return "NONE"
	}
}

func normalizeStatus(raw, fallback string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "PENDING", "OPEN", "ACTIVE":
		return fallback
	case "IN_PROGRESS", "IN-PROGRESS", "DOING", "WORKING":
		return "IN_PROGRESS"
	case "DONE", "COMPLETED", "COMPLETE", "FINISHED":
		return "DONE"
	case "CANCELLED", "CANCELED":
		return "CANCELLED"
	default:
		return fallback
	}
}

// RefreshCache reloads the earliest active reminder timestamp, briefing date, and DND windows.
func (s *AssistantStore) RefreshCache(ctx context.Context) error {
	var nextAt sql.NullTime
	if s.isSQLite {
		var nextAtRaw sql.NullString
		if err := s.db.QueryRowContext(ctx,
			`SELECT MIN(next_notify_at) FROM ai_reminders WHERE status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING')`,
		).Scan(&nextAtRaw); err != nil {
			return err
		}
		if nextAtRaw.Valid && nextAtRaw.String != "" {
			if t, parseErr := parseDBTime(nextAtRaw.String); parseErr == nil {
				nextAt = sql.NullTime{Time: t, Valid: true}
			}
		}
	} else {
		if err := s.db.QueryRowContext(ctx,
			`SELECT MIN(next_notify_at) FROM ai_reminders WHERE status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING')`,
		).Scan(&nextAt); err != nil {
			return err
		}
	}
	return s.updateCachedFields(ctx, nextAt)
}

func (s *AssistantStore) updateCachedFields(ctx context.Context, nextAt sql.NullTime) error {
	var lastBriefing string
	_ = s.db.QueryRowContext(ctx, `SELECT value FROM ai_meta WHERE key = 'last_briefing_date'`).Scan(&lastBriefing)

	dndMap := make(map[string]DNDWindow)
	rows, err := s.db.QueryContext(ctx, `SELECT key, value FROM ai_meta WHERE key LIKE 'dnd:%'`)
	if err == nil {
		for rows.Next() {
			var k, v string
			if err := rows.Scan(&k, &v); err == nil {
				phone := strings.TrimPrefix(k, "dnd:")
				parts := strings.Split(v, "|")
				if len(parts) == 2 {
					fromT, err1 := time.Parse(time.RFC3339, parts[0])
					toT, err2 := time.Parse(time.RFC3339, parts[1])
					if err1 == nil && err2 == nil {
						dndMap[phone] = DNDWindow{From: &fromT, To: &toT}
					}
				}
			}
		}
		_ = rows.Close()
	}

	s.mu.Lock()
	if nextAt.Valid {
		t := nextAt.Time
		s.nextDueAt = &t
	} else {
		s.nextDueAt = nil
	}
	if lastBriefing != "" {
		s.lastBriefingDate = lastBriefing
	}
	s.dndByPhone = dndMap
	s.mu.Unlock()
	return nil
}

func parseDBTime(raw string) (time.Time, error) {
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05",
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, raw); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse DB time: %s", raw)
}

func (s *AssistantStore) HasDueReminderCached(now time.Time) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextDueAt != nil && !now.Before(*s.nextDueAt)
}

func (s *AssistantStore) LastBriefingDate() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastBriefingDate
}

func (s *AssistantStore) SetLastBriefingDate(ctx context.Context, dateStr string) error {
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO ai_meta (key, value, updated_at) VALUES ($1, $2, $3)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`,
		"last_briefing_date", dateStr, now,
	)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.lastBriefingDate = dateStr
	s.mu.Unlock()
	return nil
}

func (s *AssistantStore) SetGlobalDND(ctx context.Context, phone string, from, to time.Time) error {
	val := from.UTC().Format(time.RFC3339) + "|" + to.UTC().Format(time.RFC3339)
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO ai_meta (key, value, updated_at) VALUES ($1, $2, $3)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`,
		"dnd:"+phone, val, now,
	)
	if err != nil {
		return err
	}
	f, t := from.UTC(), to.UTC()
	s.mu.Lock()
	s.dndByPhone[phone] = DNDWindow{From: &f, To: &t}
	s.mu.Unlock()
	return nil
}

func (s *AssistantStore) ClearGlobalDND(ctx context.Context, phone string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM ai_meta WHERE key = $1`, "dnd:"+phone)
	if err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.dndByPhone, phone)
	s.mu.Unlock()
	return nil
}

func (s *AssistantStore) GetGlobalDND(phone string) (DNDWindow, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	w, ok := s.dndByPhone[phone]
	return w, ok
}

func (s *AssistantStore) IsGlobalDNDActive(phone string, now time.Time) bool {
	w, ok := s.GetGlobalDND(phone)
	if !ok || w.From == nil || w.To == nil {
		return false
	}
	return !now.Before(*w.From) && !now.After(*w.To)
}

func isWithinMuteWindow(from, to *time.Time, now time.Time) bool {
	if from == nil || to == nil {
		return false
	}
	return !now.Before(*from) && !now.After(*to)
}

func (s *AssistantStore) AppendChatTurn(ctx context.Context, phone, userText, assistantText string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO ai_chat_history (sender_phone, role, content) VALUES ($1, 'user', $2), ($1, 'assistant', $3)`,
		phone, userText, assistantText,
	); err != nil {
		return err
	}

	_, _ = tx.ExecContext(ctx,
		`DELETE FROM ai_chat_history WHERE sender_phone = $1 AND id NOT IN (
			SELECT id FROM ai_chat_history WHERE sender_phone = $1 ORDER BY id DESC LIMIT 200
		)`,
		phone,
	)
	return tx.Commit()
}

func (s *AssistantStore) AppendAssistantNotification(ctx context.Context, phone, text string) error {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO ai_chat_history (sender_phone, role, content) VALUES ($1, 'assistant', $2)`,
		phone, trimmed,
	)
	return err
}

func (s *AssistantStore) GetRecentHistory(ctx context.Context, phone string, limit int) ([]ChatMessage, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT role, content, created_at FROM (
			SELECT id, role, content, created_at FROM ai_chat_history
			WHERE sender_phone = $1 ORDER BY id DESC LIMIT $2
		) sub ORDER BY id ASC`,
		phone, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ChatMessage
	for rows.Next() {
		var m ChatMessage
		if err := rows.Scan(&m.Role, &m.Content, &m.CreatedAt); err == nil {
			out = append(out, m)
		}
	}
	return out, rows.Err()
}

// GetRecentPartnerTurns returns recent Flarenet partner conversation turns (excluding excludePhone)
// so the Managing Director's CDO assistant has visibility across team interactions.
func (s *AssistantStore) GetRecentPartnerTurns(ctx context.Context, excludePhone string, limit int) ([]PartnerTurnSummary, error) {
	if limit <= 0 || limit > 40 {
		limit = 16
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT sender_phone, role, content, created_at FROM (
			SELECT id, sender_phone, role, content, created_at FROM ai_chat_history
			WHERE sender_phone != $1 ORDER BY id DESC LIMIT $2
		) sub ORDER BY id ASC`,
		excludePhone, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PartnerTurnSummary
	for rows.Next() {
		var sp, role, content string
		var ts time.Time
		if err := rows.Scan(&sp, &role, &content, &ts); err != nil {
			continue
		}
		tm := ResolveTeamMember(sp)
		if tm == nil {
			continue
		}
		out = append(out, PartnerTurnSummary{
			PartnerPhone: tm.Phone,
			PartnerName:  tm.Name,
			PartnerRole:  tm.Role,
			Role:         role,
			Content:      content,
			CreatedAt:    ts,
		})
	}
	return out, rows.Err()
}

func (s *AssistantStore) ClearChatHistory(ctx context.Context, phone string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM ai_chat_history WHERE sender_phone = $1`, phone)
	return err
}

// GetLatestUserMessageSince returns the latest incoming user message from phone at or after since.
func (s *AssistantStore) GetLatestUserMessageSince(ctx context.Context, phone string, since time.Time) (*ChatMessage, error) {
	var m ChatMessage
	err := s.db.QueryRowContext(ctx,
		`SELECT role, content, created_at FROM ai_chat_history
		 WHERE sender_phone = $1 AND role = 'user'
		 ORDER BY id DESC LIMIT 1`,
		phone,
	).Scan(&m.Role, &m.Content, &m.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !since.IsZero() && !m.CreatedAt.IsZero() && m.CreatedAt.UTC().Before(since.UTC().Add(-2*time.Second)) {
		return nil, nil
	}
	return &m, nil
}

// GetLatestMessagePerPartner returns the most recent incoming user message from each Flarenet partner.
func (s *AssistantStore) GetLatestMessagePerPartner(ctx context.Context, excludePhone string) ([]PartnerTurnSummary, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT sender_phone, role, content, created_at FROM ai_chat_history
		 WHERE sender_phone != $1 AND role = 'user'
		 ORDER BY id DESC LIMIT 60`,
		excludePhone,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	seen := make(map[string]bool)
	var out []PartnerTurnSummary
	for rows.Next() {
		var sp, role, content string
		var ts time.Time
		if err := rows.Scan(&sp, &role, &content, &ts); err != nil {
			continue
		}
		tm := ResolveTeamMember(sp)
		if tm == nil || seen[tm.Phone] {
			continue
		}
		seen[tm.Phone] = true
		out = append(out, PartnerTurnSummary{
			PartnerPhone: tm.Phone,
			PartnerName:  tm.Name,
			PartnerRole:  tm.Role,
			Role:         role,
			Content:      content,
			CreatedAt:    ts,
		})
	}
	return out, rows.Err()
}

type CreateScheduleParams struct {
	Phone        string
	Title        string
	ItemType     string
	ScheduleFrom *time.Time
	ScheduleTo   *time.Time
	RemindAt     time.Time
	Recurrence   string
	Status       string
	MaxRepeats   int
}

func (s *AssistantStore) CreateReminder(ctx context.Context, phone, title string, remindAt time.Time) (int64, error) {
	id, _, err := s.CreateSchedule(ctx, CreateScheduleParams{
		Phone:      phone,
		Title:      title,
		ItemType:   "REMINDER",
		RemindAt:   remindAt,
		Recurrence: "NONE",
		Status:     "PENDING",
		MaxRepeats: 1,
	})
	return id, err
}

// CreateSchedule inserts a new schedule/reminder with duplicate prevention and overlap conflict detection.
func (s *AssistantStore) CreateSchedule(ctx context.Context, p CreateScheduleParams) (int64, []Reminder, error) {
	title := strings.TrimSpace(p.Title)
	if title == "" {
		return 0, nil, fmt.Errorf("title is required")
	}
	itemType := normalizeItemType(p.ItemType, "REMINDER")
	recurrence := normalizeRecurrence(p.Recurrence)
	status := normalizeStatus(p.Status, "PENDING")
	maxRepeats := p.MaxRepeats
	if maxRepeats <= 0 {
		maxRepeats = 1
	}

	utcRemind := p.RemindAt.UTC()
	var utcFrom, utcTo sql.NullTime
	if p.ScheduleFrom != nil {
		utcFrom = sql.NullTime{Time: p.ScheduleFrom.UTC(), Valid: true}
	}
	if p.ScheduleTo != nil {
		utcTo = sql.NullTime{Time: p.ScheduleTo.UTC(), Valid: true}
	}

	// Prevent accidental duplicate reminders with identical title within +/-5 minutes.
	existing, _ := s.ListActiveReminders(ctx, p.Phone)
	lowerTitle := strings.ToLower(title)
	for _, ex := range existing {
		if strings.ToLower(strings.TrimSpace(ex.Title)) == lowerTitle {
			diff := ex.RemindAt.Sub(utcRemind)
			if diff < 0 {
				diff = -diff
			}
			if diff <= 5*time.Minute {
				return ex.ID, nil, nil
			}
		}
	}

	var conflicts []Reminder
	if utcFrom.Valid {
		endNew := utcFrom.Time.Add(30 * time.Minute)
		if utcTo.Valid && utcTo.Time.After(utcFrom.Time) {
			endNew = utcTo.Time
		}
		for _, ex := range existing {
			if ex.ScheduleFrom == nil {
				continue
			}
			endEx := ex.ScheduleFrom.Add(30 * time.Minute)
			if ex.ScheduleTo != nil && ex.ScheduleTo.After(*ex.ScheduleFrom) {
				endEx = *ex.ScheduleTo
			}
			if utcFrom.Time.Before(endEx) && endNew.After(*ex.ScheduleFrom) {
				conflicts = append(conflicts, ex)
			}
		}
	}

	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO ai_reminders
		 (sender_phone, title, item_type, schedule_from, schedule_to, remind_at, recurrence, status, repeat_count, max_repeats, next_notify_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, $9, $6) RETURNING id`,
		p.Phone, title, itemType, utcFrom, utcTo, utcRemind, recurrence, status, maxRepeats,
	).Scan(&id)
	if err != nil {
		return 0, nil, err
	}
	_ = s.RefreshCache(ctx)
	return id, conflicts, nil
}

const reminderSelectCols = `id, sender_phone, title, item_type, schedule_from, schedule_to, remind_at, recurrence, status, repeat_count, max_repeats, next_notify_at, muted_from, muted_to`

func scanReminder(scanner interface{ Scan(dest ...interface{}) error }) (Reminder, error) {
	var r Reminder
	var fromT, toT, mutedF, mutedT sql.NullTime
	err := scanner.Scan(
		&r.ID, &r.SenderPhone, &r.Title, &r.ItemType,
		&fromT, &toT, &r.RemindAt, &r.Recurrence,
		&r.Status, &r.RepeatCount, &r.MaxRepeats, &r.NextNotifyAt,
		&mutedF, &mutedT,
	)
	if err != nil {
		return r, err
	}
	if fromT.Valid {
		t := fromT.Time
		r.ScheduleFrom = &t
	}
	if toT.Valid {
		t := toT.Time
		r.ScheduleTo = &t
	}
	if mutedF.Valid {
		t := mutedF.Time
		r.MutedFrom = &t
	}
	if mutedT.Valid {
		t := mutedT.Time
		r.MutedTo = &t
	}
	if r.MaxRepeats <= 0 {
		r.MaxRepeats = 1
	}
	return r, nil
}

func (s *AssistantStore) ListActiveReminders(ctx context.Context, phone string) ([]Reminder, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+`
		 FROM ai_reminders
		 WHERE sender_phone = $1 AND status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING')
		 ORDER BY COALESCE(schedule_from, remind_at) ASC`,
		phone,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Reminder
	for rows.Next() {
		if r, err := scanReminder(rows); err == nil {
			out = append(out, r)
		}
	}
	return out, rows.Err()
}

func (s *AssistantStore) ListRecentlyNotifiedReminders(ctx context.Context, phone string, since time.Time) ([]Reminder, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+`
		 FROM ai_reminders
		 WHERE sender_phone = $1 AND last_notified_at IS NOT NULL AND last_notified_at >= $2
		 ORDER BY last_notified_at DESC LIMIT 5`,
		phone, since.UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Reminder
	for rows.Next() {
		if r, err := scanReminder(rows); err == nil {
			out = append(out, r)
		}
	}
	return out, rows.Err()
}

func (s *AssistantStore) GetDueReminders(ctx context.Context, now time.Time) ([]Reminder, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+`
		 FROM ai_reminders
		 WHERE status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING') AND next_notify_at <= $1
		 ORDER BY next_notify_at ASC`,
		now.UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Reminder
	for rows.Next() {
		if r, err := scanReminder(rows); err == nil {
			out = append(out, r)
		}
	}
	return out, rows.Err()
}

func NextOccurrence(t time.Time, recurrence string, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	local := t.In(loc)
	switch normalizeRecurrence(recurrence) {
	case "DAILY":
		return local.AddDate(0, 0, 1).UTC()
	case "WEEKDAYS":
		next := local.AddDate(0, 0, 1)
		for next.Weekday() == time.Saturday || next.Weekday() == time.Sunday {
			next = next.AddDate(0, 0, 1)
		}
		return next.UTC()
	case "WEEKLY":
		return local.AddDate(0, 0, 7).UTC()
	case "MONTHLY":
		return local.AddDate(0, 1, 0).UTC()
	default:
		return t.UTC()
	}
}

func advanceReminderTimePastNow(r *Reminder, now time.Time, loc *time.Location) {
	rec := normalizeRecurrence(r.Recurrence)
	if rec == "NONE" {
		return
	}
	for !r.RemindAt.After(now) {
		nextRem := NextOccurrence(r.RemindAt, rec, loc)
		delta := nextRem.Sub(r.RemindAt)
		r.RemindAt = nextRem
		r.NextNotifyAt = nextRem
		if r.ScheduleFrom != nil {
			nf := r.ScheduleFrom.Add(delta)
			r.ScheduleFrom = &nf
		}
		if r.ScheduleTo != nil {
			nt := r.ScheduleTo.Add(delta)
			r.ScheduleTo = &nt
		}
	}
}

// ExpireStaleReminders expires missed single-date reminders older than maxAge (e.g. while server was offline)
// and advances missed recurring reminders to their next future occurrence so stale alerts never fire late.
func (s *AssistantStore) ExpireStaleReminders(ctx context.Context, now time.Time, maxAge time.Duration, loc *time.Location) (int, error) {
	due, err := s.GetDueReminders(ctx, now)
	if err != nil {
		return 0, err
	}
	changed := 0
	for _, r := range due {
		rec := normalizeRecurrence(r.Recurrence)
		if rec == "NONE" {
			if now.Sub(r.NextNotifyAt) > maxAge {
				_, err := s.db.ExecContext(ctx, `UPDATE ai_reminders SET status = 'EXPIRED' WHERE id = $1`, r.ID)
				if err == nil {
					changed++
				}
			}
			continue
		}
		if now.Sub(r.NextNotifyAt) > maxAge {
			copyR := r
			advanceReminderTimePastNow(&copyR, now, loc)
			var uf, ut sql.NullTime
			if copyR.ScheduleFrom != nil {
				uf = sql.NullTime{Time: *copyR.ScheduleFrom, Valid: true}
			}
			if copyR.ScheduleTo != nil {
				ut = sql.NullTime{Time: *copyR.ScheduleTo, Valid: true}
			}
			_, err := s.db.ExecContext(ctx,
				`UPDATE ai_reminders SET schedule_from = $1, schedule_to = $2, remind_at = $3, next_notify_at = $3, status = 'PENDING', repeat_count = 0 WHERE id = $4`,
				uf, ut, copyR.RemindAt, r.ID,
			)
			if err == nil {
				changed++
			}
		}
	}
	if changed > 0 {
		_ = s.RefreshCache(ctx)
	}
	return changed, nil
}

func (s *AssistantStore) AdvanceReminderAfterSend(ctx context.Context, r Reminder, now time.Time, repeatInterval time.Duration, loc *time.Location) error {
	nowUTC := now.UTC()
	maxRepeats := r.MaxRepeats
	if maxRepeats <= 0 {
		maxRepeats = 1
	}
	newCount := r.RepeatCount + 1

	if newCount < maxRepeats {
		nextNotify := nowUTC.Add(repeatInterval)
		_, err := s.db.ExecContext(ctx,
			`UPDATE ai_reminders SET status = 'NOTIFYING', repeat_count = $1, next_notify_at = $2, last_notified_at = $3 WHERE id = $4`,
			newCount, nextNotify, nowUTC, r.ID,
		)
		if err != nil {
			return err
		}
		return s.RefreshCache(ctx)
	}

	return s.finishCycleOrRecurrence(ctx, r, nowUTC, loc, true)
}

func (s *AssistantStore) finishCycleOrRecurrence(ctx context.Context, r Reminder, nowUTC time.Time, loc *time.Location, sentNow bool) error {
	rec := normalizeRecurrence(r.Recurrence)
	if rec == "NONE" {
		_, err := s.db.ExecContext(ctx,
			`UPDATE ai_reminders SET status = 'DONE', repeat_count = $1, last_notified_at = CASE WHEN $2 THEN $3 ELSE last_notified_at END WHERE id = $4`,
			r.RepeatCount+1, sentNow, nowUTC, r.ID,
		)
		if err != nil {
			return err
		}
		return s.RefreshCache(ctx)
	}

	copyR := r
	advanceReminderTimePastNow(&copyR, nowUTC, loc)
	var uf, ut sql.NullTime
	if copyR.ScheduleFrom != nil {
		uf = sql.NullTime{Time: *copyR.ScheduleFrom, Valid: true}
	}
	if copyR.ScheduleTo != nil {
		ut = sql.NullTime{Time: *copyR.ScheduleTo, Valid: true}
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE ai_reminders
		 SET schedule_from = $1, schedule_to = $2, remind_at = $3, next_notify_at = $3, status = 'PENDING', repeat_count = 0,
		     last_notified_at = CASE WHEN $4 THEN $5 ELSE last_notified_at END
		 WHERE id = $6`,
		uf, ut, copyR.RemindAt, sentNow, nowUTC, r.ID,
	)
	if err != nil {
		return err
	}
	return s.RefreshCache(ctx)
}

func (s *AssistantStore) AcknowledgeNotifyingReminders(ctx context.Context, phone string, loc *time.Location) ([]Reminder, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+` FROM ai_reminders WHERE sender_phone = $1 AND status = 'NOTIFYING'`,
		phone,
	)
	if err != nil {
		return nil, err
	}
	var notifying []Reminder
	for rows.Next() {
		if r, err := scanReminder(rows); err == nil {
			notifying = append(notifying, r)
		}
	}
	_ = rows.Close()

	nowUTC := time.Now().UTC()
	for _, r := range notifying {
		_ = s.finishCycleOrRecurrence(ctx, r, nowUTC, loc, false)
	}
	return notifying, nil
}

func (s *AssistantStore) SnoozeReminder(ctx context.Context, phone string, id int64, until time.Time) error {
	untilUTC := until.UTC()
	res, err := s.db.ExecContext(ctx,
		`UPDATE ai_reminders
		 SET status = 'PENDING', repeat_count = 0, remind_at = $1, next_notify_at = $1
		 WHERE id = $2 AND sender_phone = $3 AND status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING', 'DONE')`,
		untilUTC, id, phone,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("reminder %d not found", id)
	}
	return s.RefreshCache(ctx)
}

func (s *AssistantStore) CompleteReminder(ctx context.Context, phone string, id int64, loc *time.Location) error {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+` FROM ai_reminders WHERE id = $1 AND sender_phone = $2 AND status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING')`,
		id, phone,
	)
	if err != nil {
		return err
	}
	var found *Reminder
	if rows.Next() {
		if r, err := scanReminder(rows); err == nil {
			found = &r
		}
	}
	_ = rows.Close()
	if found == nil {
		return fmt.Errorf("reminder %d not found", id)
	}
	if normalizeRecurrence(found.Recurrence) != "NONE" {
		return s.finishCycleOrRecurrence(ctx, *found, time.Now().UTC(), loc, false)
	}
	_, err = s.db.ExecContext(ctx, `UPDATE ai_reminders SET status = 'DONE' WHERE id = $1 AND sender_phone = $2`, id, phone)
	if err != nil {
		return err
	}
	return s.RefreshCache(ctx)
}

func (s *AssistantStore) CancelReminder(ctx context.Context, phone string, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE ai_reminders SET status = 'CANCELLED' WHERE id = $1 AND sender_phone = $2 AND status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING')`,
		id, phone,
	)
	if err != nil {
		return err
	}
	return s.RefreshCache(ctx)
}

func (s *AssistantStore) DeleteReminder(ctx context.Context, phone string, id int64) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM ai_reminders WHERE id = $1 AND sender_phone = $2`, id, phone)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("reminder %d not found", id)
	}
	return s.RefreshCache(ctx)
}

func (s *AssistantStore) CancelAllReminders(ctx context.Context, phone string) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE ai_reminders SET status = 'CANCELLED' WHERE sender_phone = $1 AND status IN ('PENDING', 'IN_PROGRESS', 'NOTIFYING')`,
		phone,
	)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	_ = s.RefreshCache(ctx)
	return n, nil
}

type AlterReminderParams struct {
	Title        string
	ItemType     string
	Status       string
	ScheduleFrom *time.Time
	ScheduleTo   *time.Time
	RemindAt     *time.Time
	Recurrence   string
	MaxRepeats   int
}

func (s *AssistantStore) AlterReminder(ctx context.Context, phone string, id int64, p AlterReminderParams) error {
	var sets []string
	var args []interface{}
	add := func(col string, val interface{}) {
		args = append(args, val)
		sets = append(sets, fmt.Sprintf("%s = $%d", col, len(args)))
	}

	if strings.TrimSpace(p.Title) != "" {
		add("title", strings.TrimSpace(p.Title))
	}
	if strings.TrimSpace(p.ItemType) != "" {
		add("item_type", normalizeItemType(p.ItemType, "REMINDER"))
	}
	if strings.TrimSpace(p.Status) != "" {
		add("status", normalizeStatus(p.Status, "PENDING"))
	}
	if p.ScheduleFrom != nil {
		add("schedule_from", p.ScheduleFrom.UTC())
	}
	if p.ScheduleTo != nil {
		add("schedule_to", p.ScheduleTo.UTC())
	}
	if p.RemindAt != nil {
		u := p.RemindAt.UTC()
		add("remind_at", u)
		add("next_notify_at", u)
		add("repeat_count", 0)
		if strings.TrimSpace(p.Status) == "" {
			add("status", "PENDING")
		}
	}
	if strings.TrimSpace(p.Recurrence) != "" {
		add("recurrence", normalizeRecurrence(p.Recurrence))
	}
	if p.MaxRepeats > 0 {
		add("max_repeats", p.MaxRepeats)
	}

	if len(sets) == 0 {
		return nil
	}

	args = append(args, id, phone)
	query := fmt.Sprintf(
		`UPDATE ai_reminders SET %s WHERE id = $%d AND sender_phone = $%d`,
		strings.Join(sets, ", "), len(args)-1, len(args),
	)
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return err
	}
	return s.RefreshCache(ctx)
}

func (s *AssistantStore) UpdateReminder(ctx context.Context, phone string, id int64, title string, remindAt *time.Time) error {
	return s.AlterReminder(ctx, phone, id, AlterReminderParams{Title: title, RemindAt: remindAt})
}

func (s *AssistantStore) MuteReminder(ctx context.Context, phone string, id int64, from, to time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE ai_reminders SET muted_from = $1, muted_to = $2 WHERE id = $3 AND sender_phone = $4`,
		from.UTC(), to.UTC(), id, phone,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("reminder %d not found", id)
	}
	return nil
}

func (s *AssistantStore) UnmuteReminder(ctx context.Context, phone string, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE ai_reminders SET muted_from = NULL, muted_to = NULL WHERE id = $1 AND sender_phone = $2`,
		id, phone,
	)
	return err
}

func (s *AssistantStore) AddTask(ctx context.Context, phone, title, dueDate string) (int64, error) {
	return s.CreateTask(ctx, phone, title, "TASK", dueDate, "PENDING", "NONE", nil, nil)
}

func (s *AssistantStore) CreateTask(ctx context.Context, phone, title, itemType, dueDate, status, recurrence string, from, to *time.Time) (int64, error) {
	var uf, ut sql.NullTime
	if from != nil {
		uf = sql.NullTime{Time: from.UTC(), Valid: true}
	}
	if to != nil {
		ut = sql.NullTime{Time: to.UTC(), Valid: true}
	}
	normStatus := normalizeStatus(status, "OPEN")
	if normStatus == "PENDING" {
		normStatus = "OPEN"
	}
	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO ai_tasks (sender_phone, title, item_type, due_date, schedule_from, schedule_to, recurrence, status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
		phone, strings.TrimSpace(title), normalizeItemType(itemType, "TASK"),
		strings.TrimSpace(dueDate), uf, ut, normalizeRecurrence(recurrence), normStatus,
	).Scan(&id)
	return id, err
}

const taskSelectCols = `id, sender_phone, title, item_type, due_date, schedule_from, schedule_to, recurrence, status, muted_from, muted_to`

func scanTask(scanner interface{ Scan(dest ...interface{}) error }) (Task, error) {
	var t Task
	var fromT, toT, mutedF, mutedT sql.NullTime
	err := scanner.Scan(
		&t.ID, &t.SenderPhone, &t.Title, &t.ItemType, &t.DueDate,
		&fromT, &toT, &t.Recurrence, &t.Status, &mutedF, &mutedT,
	)
	if err != nil {
		return t, err
	}
	if fromT.Valid {
		v := fromT.Time
		t.ScheduleFrom = &v
	}
	if toT.Valid {
		v := toT.Time
		t.ScheduleTo = &v
	}
	if mutedF.Valid {
		v := mutedF.Time
		t.MutedFrom = &v
	}
	if mutedT.Valid {
		v := mutedT.Time
		t.MutedTo = &v
	}
	return t, nil
}

func (s *AssistantStore) ListOpenTasks(ctx context.Context, phone string) ([]Task, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+taskSelectCols+` FROM ai_tasks WHERE sender_phone = $1 AND status IN ('OPEN', 'IN_PROGRESS') ORDER BY id ASC`,
		phone,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Task
	for rows.Next() {
		if t, err := scanTask(rows); err == nil {
			out = append(out, t)
		}
	}
	return out, rows.Err()
}

type AlterTaskParams struct {
	Title        string
	ItemType     string
	DueDate      string
	Status       string
	Recurrence   string
	ScheduleFrom *time.Time
	ScheduleTo   *time.Time
}

func (s *AssistantStore) AlterTask(ctx context.Context, phone string, id int64, p AlterTaskParams) error {
	var sets []string
	var args []interface{}
	add := func(col string, val interface{}) {
		args = append(args, val)
		sets = append(sets, fmt.Sprintf("%s = $%d", col, len(args)))
	}
	if strings.TrimSpace(p.Title) != "" {
		add("title", strings.TrimSpace(p.Title))
	}
	if strings.TrimSpace(p.ItemType) != "" {
		add("item_type", normalizeItemType(p.ItemType, "TASK"))
	}
	if strings.TrimSpace(p.DueDate) != "" {
		add("due_date", strings.TrimSpace(p.DueDate))
	}
	if strings.TrimSpace(p.Status) != "" {
		st := normalizeStatus(p.Status, "OPEN")
		if st == "PENDING" {
			st = "OPEN"
		}
		add("status", st)
		if st == "DONE" {
			add("completed_at", time.Now().UTC())
		}
	}
	if strings.TrimSpace(p.Recurrence) != "" {
		add("recurrence", normalizeRecurrence(p.Recurrence))
	}
	if p.ScheduleFrom != nil {
		add("schedule_from", p.ScheduleFrom.UTC())
	}
	if p.ScheduleTo != nil {
		add("schedule_to", p.ScheduleTo.UTC())
	}
	if len(sets) == 0 {
		return nil
	}
	args = append(args, id, phone)
	query := fmt.Sprintf(`UPDATE ai_tasks SET %s WHERE id = $%d AND sender_phone = $%d`,
		strings.Join(sets, ", "), len(args)-1, len(args))
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

func (s *AssistantStore) UpdateTask(ctx context.Context, phone string, id int64, title, dueDate string) error {
	return s.AlterTask(ctx, phone, id, AlterTaskParams{Title: title, DueDate: dueDate})
}

func (s *AssistantStore) MuteTask(ctx context.Context, phone string, id int64, from, to time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE ai_tasks SET muted_from = $1, muted_to = $2 WHERE id = $3 AND sender_phone = $4`,
		from.UTC(), to.UTC(), id, phone,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("task %d not found", id)
	}
	return nil
}

func (s *AssistantStore) UnmuteTask(ctx context.Context, phone string, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE ai_tasks SET muted_from = NULL, muted_to = NULL WHERE id = $1 AND sender_phone = $2`,
		id, phone,
	)
	return err
}

func (s *AssistantStore) CompleteTask(ctx context.Context, phone string, id int64, titleMatch string) error {
	now := time.Now().UTC()
	if id > 0 {
		res, err := s.db.ExecContext(ctx,
			`UPDATE ai_tasks SET status = 'DONE', completed_at = $1 WHERE id = $2 AND sender_phone = $3 AND status IN ('OPEN', 'IN_PROGRESS')`,
			now, id, phone,
		)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return fmt.Errorf("task %d not found", id)
		}
		return nil
	}
	if strings.TrimSpace(titleMatch) != "" {
		_, err := s.db.ExecContext(ctx,
			`UPDATE ai_tasks SET status = 'DONE', completed_at = $1
			 WHERE id = (
				SELECT id FROM ai_tasks
				WHERE sender_phone = $2 AND status IN ('OPEN', 'IN_PROGRESS') AND LOWER(title) LIKE '%' || LOWER($3) || '%'
				ORDER BY id ASC LIMIT 1
			 )`,
			now, phone, strings.TrimSpace(titleMatch),
		)
		return err
	}
	return fmt.Errorf("task id or title_match required")
}

func (s *AssistantStore) DeleteTask(ctx context.Context, phone string, id int64) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM ai_tasks WHERE id = $1 AND sender_phone = $2`, id, phone)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("task %d not found", id)
	}
	return nil
}

func normalizeNoteType(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "PROJECT", "CLIENT", "WORK":
		return "PROJECT"
	case "PERSON", "PEOPLE", "CONTACT", "TEAM":
		return "PERSON"
	case "DECISION", "AGREEMENT":
		return "DECISION"
	case "PREFERENCE", "PREF", "HABIT", "STYLE":
		return "PREFERENCE"
	case "IDEA", "BRAINSTORM", "CONCEPT":
		return "IDEA"
	case "RULE", "GUIDELINE", "POLICY":
		return "RULE"
	default:
		return "FACT"
	}
}

func normalizeTags(raw string) string {
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool)
	var clean []string
	for _, p := range parts {
		t := strings.ToLower(strings.TrimSpace(p))
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		clean = append(clean, t)
	}
	return strings.Join(clean, ", ")
}

func scanNote(scanner interface{ Scan(dest ...interface{}) error }) (Note, error) {
	var n Note
	var upd sql.NullTime
	err := scanner.Scan(&n.ID, &n.SenderPhone, &n.NoteType, &n.Title, &n.Tags, &n.Content, &n.CreatedAt, &upd)
	if err != nil {
		return n, err
	}
	n.NoteType = normalizeNoteType(n.NoteType)
	if upd.Valid {
		n.UpdatedAt = upd.Time
	} else {
		n.UpdatedAt = n.CreatedAt
	}
	return n, nil
}

func (s *AssistantStore) AddNote(ctx context.Context, phone, content string) (int64, error) {
	id, _, err := s.UpsertMemoryNote(ctx, phone, "FACT", "", "", content)
	return id, err
}

// UpsertMemoryNote stores an OKF-structured memory entry. When a non-empty title matches
// an existing entry for the same sender, it updates that entry in-place instead of duplicating.
func (s *AssistantStore) UpsertMemoryNote(ctx context.Context, phone, noteType, title, tags, content string) (int64, bool, error) {
	trimmedContent := strings.TrimSpace(content)
	if trimmedContent == "" {
		return 0, false, fmt.Errorf("note content is required")
	}
	nt := normalizeNoteType(noteType)
	trimmedTitle := strings.TrimSpace(title)
	cleanTags := normalizeTags(tags)
	now := time.Now().UTC()

	if trimmedTitle != "" {
		var existingID int64
		err := s.db.QueryRowContext(ctx,
			`SELECT id FROM ai_notes WHERE sender_phone = $1 AND LOWER(title) = LOWER($2) ORDER BY id DESC LIMIT 1`,
			phone, trimmedTitle,
		).Scan(&existingID)
		if err == nil && existingID > 0 {
			if err := s.UpdateMemoryNote(ctx, phone, existingID, nt, "", cleanTags, trimmedContent); err == nil {
				return existingID, true, nil
			}
		}
	}

	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO ai_notes (sender_phone, note_type, title, tags, content, updated_at) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id`,
		phone, nt, trimmedTitle, cleanTags, trimmedContent, now,
	).Scan(&id)
	return id, false, err
}

func (s *AssistantStore) UpdateNote(ctx context.Context, phone string, id int64, content string) error {
	return s.UpdateMemoryNote(ctx, phone, id, "", "", "", content)
}

func (s *AssistantStore) UpdateMemoryNote(ctx context.Context, phone string, id int64, noteType, title, tags, content string) error {
	if id <= 0 {
		return fmt.Errorf("note id is required")
	}
	var sets []string
	var args []interface{}
	add := func(col string, val interface{}) {
		args = append(args, val)
		sets = append(sets, fmt.Sprintf("%s = $%d", col, len(args)))
	}
	if strings.TrimSpace(noteType) != "" {
		add("note_type", normalizeNoteType(noteType))
	}
	if strings.TrimSpace(title) != "" {
		add("title", strings.TrimSpace(title))
	}
	if strings.TrimSpace(tags) != "" {
		add("tags", normalizeTags(tags))
	}
	if strings.TrimSpace(content) != "" {
		add("content", strings.TrimSpace(content))
	}
	if len(sets) == 0 {
		return fmt.Errorf("at least one field is required to update note")
	}
	add("updated_at", time.Now().UTC())
	args = append(args, id, phone)
	query := fmt.Sprintf(`UPDATE ai_notes SET %s WHERE id = $%d AND sender_phone = $%d`,
		strings.Join(sets, ", "), len(args)-1, len(args))
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("note %d not found", id)
	}
	return nil
}

func (s *AssistantStore) ListRecentNotes(ctx context.Context, phone string, limit int) ([]Note, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, sender_phone, note_type, title, tags, content, created_at, updated_at
		 FROM ai_notes WHERE sender_phone = $1
		 ORDER BY COALESCE(updated_at, created_at) DESC, id DESC LIMIT $2`,
		phone, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Note
	for rows.Next() {
		if n, err := scanNote(rows); err == nil {
			out = append(out, n)
		}
	}
	return out, rows.Err()
}

// ListMemoryIndex returns lightweight OKF concept metadata (without full body) so the assistant
// stays aware of all saved topics, people, projects, and decisions at minimal token cost.
func (s *AssistantStore) ListMemoryIndex(ctx context.Context, phone string, limit int) ([]Note, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, sender_phone, note_type, title, tags, content, created_at, updated_at
		 FROM ai_notes WHERE sender_phone = $1
		 ORDER BY COALESCE(updated_at, created_at) DESC, id DESC LIMIT $2`,
		phone, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Note
	for rows.Next() {
		if n, err := scanNote(rows); err == nil {
			if n.Title == "" {
				// Derive a compact 1-line summary for untitled legacy notes.
				summary := strings.TrimSpace(n.Content)
				if len(summary) > 64 {
					summary = strings.TrimSpace(summary[:64]) + "…"
				}
				n.Title = summary
			}
			n.Content = ""
			out = append(out, n)
		}
	}
	return out, rows.Err()
}

func (s *AssistantStore) GetSessionSummary(ctx context.Context, phone string) (string, error) {
	var val string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM ai_meta WHERE key = $1`, "summary:"+phone).Scan(&val)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return strings.TrimSpace(val), err
}

func (s *AssistantStore) SetSessionSummary(ctx context.Context, phone, summary string) error {
	trimmed := strings.TrimSpace(summary)
	if trimmed == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO ai_meta (key, value, updated_at) VALUES ($1, $2, $3)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`,
		"summary:"+phone, trimmed, time.Now().UTC(),
	)
	return err
}

func (s *AssistantStore) DeleteNote(ctx context.Context, phone string, id int64) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM ai_notes WHERE id = $1 AND sender_phone = $2`, id, phone)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("note %d not found", id)
	}
	return nil
}

var memoryStopwords = map[string]bool{
	"the": true, "and": true, "for": true, "that": true, "this": true, "with": true,
	"from": true, "your": true, "you": true, "are": true, "was": true, "were": true,
	"have": true, "has": true, "had": true, "what": true, "when": true, "where": true,
	"which": true, "who": true, "why": true, "how": true, "can": true, "could": true,
	"would": true, "should": true, "will": true, "about": true, "into": true, "than": true,
	"then": true, "them": true, "they": true, "there": true, "their": true, "our": true,
	"out": true, "did": true, "does": true, "just": true, "like": true, "some": true,
	"more": true, "also": true, "very": true, "need": true, "want": true, "tell": true,
	"remember": true, "recall": true, "discuss": true, "discussed": true, "note": true,
	"notes": true, "please": true, "thing": true, "things": true, "make": true,
}

func extractMemoryKeywords(text string) []string {
	cleaned := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return ' '
	}, strings.ToLower(text))

	seen := make(map[string]bool)
	var keywords []string
	for _, tok := range strings.Fields(cleaned) {
		if len(tok) < 3 || memoryStopwords[tok] || seen[tok] {
			continue
		}
		seen[tok] = true
		keywords = append(keywords, tok)
		if len(keywords) >= 8 {
			break
		}
	}
	return keywords
}

// RecallRelevantMemory retrieves older memory notes and older chat turns matching keywords in query,
// skipping notes already present in excludeNoteIDs and the newest recentHistoryCount messages.
func (s *AssistantStore) RecallRelevantMemory(ctx context.Context, phone, query string, excludeNoteIDs map[int64]bool, recentHistoryCount, maxNotes, maxHistory int) ([]Note, []ChatMessage, error) {
	keywords := extractMemoryKeywords(query)
	if len(keywords) == 0 {
		return nil, nil, nil
	}

	var matchedNotes []Note
	if maxNotes > 0 {
		rows, err := s.db.QueryContext(ctx,
			`SELECT id, sender_phone, note_type, title, tags, content, created_at, updated_at
			 FROM ai_notes WHERE sender_phone = $1
			 ORDER BY COALESCE(updated_at, created_at) DESC, id DESC LIMIT 250`,
			phone,
		)
		if err == nil {
			type scoredNote struct {
				note  Note
				score int
			}
			var scored []scoredNote
			for rows.Next() {
				n, err := scanNote(rows)
				if err != nil {
					continue
				}
				if excludeNoteIDs != nil && excludeNoteIDs[n.ID] {
					continue
				}
				lowerTitle := strings.ToLower(n.Title)
				lowerTags := strings.ToLower(n.Tags)
				lowerContent := strings.ToLower(n.Content)
				score := 0
				for _, kw := range keywords {
					if strings.Contains(lowerTitle, kw) {
						score += 3
					}
					if strings.Contains(lowerTags, kw) {
						score += 2
					}
					if strings.Contains(lowerContent, kw) {
						score++
					}
				}
				if score > 0 {
					scored = append(scored, scoredNote{note: n, score: score})
				}
			}
			_ = rows.Close()

			// Sort by highest keyword score, then newest ID first.
			for i := 0; i < len(scored); i++ {
				for j := i + 1; j < len(scored); j++ {
					if scored[j].score > scored[i].score || (scored[j].score == scored[i].score && scored[j].note.ID > scored[i].note.ID) {
						scored[i], scored[j] = scored[j], scored[i]
					}
				}
			}
			for i := 0; i < len(scored) && i < maxNotes; i++ {
				matchedNotes = append(matchedNotes, scored[i].note)
			}
		}
	}

	var matchedHistory []ChatMessage
	if maxHistory > 0 {
		rows, err := s.db.QueryContext(ctx,
			`SELECT id, role, content, created_at FROM ai_chat_history WHERE sender_phone = $1 ORDER BY id DESC LIMIT 200`,
			phone,
		)
		if err == nil {
			type scoredMsg struct {
				id    int64
				msg   ChatMessage
				score int
			}
			var scored []scoredMsg
			idx := 0
			for rows.Next() {
				var id int64
				var m ChatMessage
				if err := rows.Scan(&id, &m.Role, &m.Content, &m.CreatedAt); err != nil {
					continue
				}
				idx++
				if idx <= recentHistoryCount {
					continue
				}
				lower := strings.ToLower(m.Content)
				score := 0
				for _, kw := range keywords {
					if strings.Contains(lower, kw) {
						score++
					}
				}
				if score > 0 {
					scored = append(scored, scoredMsg{id: id, msg: m, score: score})
				}
			}
			_ = rows.Close()

			for i := 0; i < len(scored); i++ {
				for j := i + 1; j < len(scored); j++ {
					if scored[j].score > scored[i].score || (scored[j].score == scored[i].score && scored[j].id > scored[i].id) {
						scored[i], scored[j] = scored[j], scored[i]
					}
				}
			}
			if len(scored) > maxHistory {
				scored = scored[:maxHistory]
			}
			// Re-order selected recalled messages chronologically.
			for i := 0; i < len(scored); i++ {
				for j := i + 1; j < len(scored); j++ {
					if scored[j].id < scored[i].id {
						scored[i], scored[j] = scored[j], scored[i]
					}
				}
			}
			for _, item := range scored {
				matchedHistory = append(matchedHistory, item.msg)
			}
		}
	}

	return matchedNotes, matchedHistory, nil
}

func (s *AssistantStore) SearchItems(ctx context.Context, phone, query string) ([]Reminder, []Task, []Note, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	reminders, err := s.ListActiveReminders(ctx, phone)
	if err != nil {
		return nil, nil, nil, err
	}
	tasks, err := s.ListOpenTasks(ctx, phone)
	if err != nil {
		return nil, nil, nil, err
	}
	notes, err := s.ListRecentNotes(ctx, phone, 50)
	if err != nil {
		return nil, nil, nil, err
	}

	var mr []Reminder
	for _, r := range reminders {
		if strings.Contains(strings.ToLower(r.Title), q) || strings.Contains(strings.ToLower(r.ItemType), q) {
			mr = append(mr, r)
		}
	}
	var mt []Task
	for _, t := range tasks {
		if strings.Contains(strings.ToLower(t.Title), q) || strings.Contains(strings.ToLower(t.ItemType), q) {
			mt = append(mt, t)
		}
	}
	var mn []Note
	for _, n := range notes {
		if strings.Contains(strings.ToLower(n.Content), q) ||
			strings.Contains(strings.ToLower(n.Title), q) ||
			strings.Contains(strings.ToLower(n.Tags), q) ||
			strings.Contains(strings.ToLower(n.NoteType), q) {
			mn = append(mn, n)
		}
	}
	return mr, mt, mn, nil
}
