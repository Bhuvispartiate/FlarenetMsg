package main

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

// AgentWorkflow represents a persistent, AI-authored Event-Condition-Action automation
// that runs autonomously on events (team replies, incoming messages, VStudy changes) or schedules.
type AgentWorkflow struct {
	ID             int64      `json:"id"`
	OwnerPhone     string     `json:"owner_phone"`
	OwnerName      string     `json:"owner_name"`
	Name           string     `json:"name"`
	TriggerType    string     `json:"trigger_type"`   // TEAM_REPLY | ANY_MESSAGE | TIME | HYBRID | VSTUDY_EVENT
	TriggerFilter  string     `json:"trigger_filter"` // "*", comma-separated names/phones, or keyword filter
	Condition      string     `json:"condition"`      // rule the agent evaluates before acting
	Goal           string     `json:"goal"`           // autonomous instructions for execution
	StateJSON      string     `json:"state_json"`     // persistent blackboard JSON updated across runs
	ScheduleExpr   string     `json:"schedule_expr"`  // "", "DAILY 09:00", "WEEKDAYS 18:00", "WEEKLY:FRI 18:00", "EVERY 120m"
	NextRunAt      *time.Time `json:"next_run_at,omitempty"`
	Status         string     `json:"status"` // ACTIVE | PAUSED | COMPLETED | CANCELLED
	RunCount       int        `json:"run_count"`
	MaxRuns        int        `json:"max_runs"`
	LastRunSummary string     `json:"last_run_summary,omitempty"`
	LastRunAt      *time.Time `json:"last_run_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

type AgentToolCall struct {
	Tool  string `json:"tool"`            // search_memory | inspect_team_state | inspect_schedules | inspect_vstudy | inspect_whatsapp_inbox | calculate
	Query string `json:"query,omitempty"` // search query, expression, or section name
	Arg   string `json:"arg,omitempty"`   // partner phone/name or optional sub-argument
	Scope string `json:"scope,omitempty"` // company | personal | all
}

// WorkflowStore persists general-purpose AgentWorkflows with cached next-due timestamps
// so idle scheduler ticks execute zero database queries.
type WorkflowStore struct {
	db          *sql.DB
	isSQLite    bool
	nextDueUnix atomic.Int64 // 0 = no active timed workflows
	pollMu      sync.Mutex
	runLocks    sync.Map // map[int64]*sync.Mutex
}

func NewWorkflowStore(db *sql.DB, isSQLite bool) (*WorkflowStore, error) {
	ws := &WorkflowStore{db: db, isSQLite: isSQLite}
	if err := ws.migrate(); err != nil {
		return nil, err
	}
	ws.refreshScheduleCache(context.Background())
	return ws, nil
}

func (s *WorkflowStore) lockWorkflow(id int64) *sync.Mutex {
	val, _ := s.runLocks.LoadOrStore(id, &sync.Mutex{})
	mu := val.(*sync.Mutex)
	mu.Lock()
	return mu
}

func (s *WorkflowStore) migrate() error {
	pk := "SERIAL PRIMARY KEY"
	if s.isSQLite {
		pk = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	queries := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS agent_workflows (
			id %s,
			owner_phone VARCHAR(32) NOT NULL,
			owner_name VARCHAR(120) NOT NULL DEFAULT '',
			name VARCHAR(200) NOT NULL,
			trigger_type VARCHAR(32) NOT NULL DEFAULT 'TIME',
			trigger_filter TEXT NOT NULL DEFAULT '*',
			condition_rule TEXT NOT NULL DEFAULT '',
			goal TEXT NOT NULL,
			state_json TEXT NOT NULL DEFAULT '{}',
			schedule_expr VARCHAR(120) NOT NULL DEFAULT '',
			next_run_at TIMESTAMP,
			status VARCHAR(24) NOT NULL DEFAULT 'ACTIVE',
			run_count INT NOT NULL DEFAULT 0,
			max_runs INT NOT NULL DEFAULT 25,
			last_run_summary TEXT NOT NULL DEFAULT '',
			last_run_at TIMESTAMP,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_agent_workflows_status_next ON agent_workflows (status, next_run_at)`,
		`CREATE INDEX IF NOT EXISTS idx_agent_workflows_owner ON agent_workflows (owner_phone, status, id DESC)`,
	}
	for _, q := range queries {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("agent_workflows migration failed: %w", err)
		}
	}
	return nil
}

func (s *WorkflowStore) refreshScheduleCache(ctx context.Context) {
	if s.isSQLite {
		var raw sql.NullString
		err := s.db.QueryRowContext(ctx,
			`SELECT next_run_at FROM agent_workflows WHERE status = 'ACTIVE' AND next_run_at IS NOT NULL ORDER BY next_run_at ASC LIMIT 1`,
		).Scan(&raw)
		if err != nil || !raw.Valid || raw.String == "" {
			s.nextDueUnix.Store(0)
			return
		}
		if t, err := parseDBTime(raw.String); err == nil {
			s.nextDueUnix.Store(t.UTC().Unix())
			return
		}
		s.nextDueUnix.Store(0)
		return
	}
	var nextT sql.NullTime
	err := s.db.QueryRowContext(ctx,
		`SELECT MIN(next_run_at) FROM agent_workflows WHERE status = 'ACTIVE' AND next_run_at IS NOT NULL`,
	).Scan(&nextT)
	if err != nil || !nextT.Valid {
		s.nextDueUnix.Store(0)
		return
	}
	s.nextDueUnix.Store(nextT.Time.UTC().Unix())
}

func (s *WorkflowStore) HasDueWorkflow(now time.Time) bool {
	next := s.nextDueUnix.Load()
	if next <= 0 || now.UTC().Unix() < next {
		return false
	}
	return true
}

func (s *WorkflowStore) scanWorkflows(rows *sql.Rows) ([]AgentWorkflow, error) {
	var out []AgentWorkflow
	for rows.Next() {
		var w AgentWorkflow
		if s.isSQLite {
			var nextRaw, lastRaw, createdRaw, updRaw sql.NullString
			if err := rows.Scan(
				&w.ID, &w.OwnerPhone, &w.OwnerName, &w.Name, &w.TriggerType, &w.TriggerFilter,
				&w.Condition, &w.Goal, &w.StateJSON, &w.ScheduleExpr, &nextRaw, &w.Status,
				&w.RunCount, &w.MaxRuns, &w.LastRunSummary, &lastRaw, &createdRaw, &updRaw,
			); err != nil {
				continue
			}
			if nextRaw.Valid && nextRaw.String != "" {
				if t, err := parseDBTime(nextRaw.String); err == nil {
					w.NextRunAt = &t
				}
			}
			if lastRaw.Valid && lastRaw.String != "" {
				if t, err := parseDBTime(lastRaw.String); err == nil {
					w.LastRunAt = &t
				}
			}
			if createdRaw.Valid && createdRaw.String != "" {
				if t, err := parseDBTime(createdRaw.String); err == nil {
					w.CreatedAt = t
				}
			}
			if updRaw.Valid && updRaw.String != "" {
				if t, err := parseDBTime(updRaw.String); err == nil {
					w.UpdatedAt = t
				}
			}
		} else {
			var nextT, lastT, createdT, updT sql.NullTime
			if err := rows.Scan(
				&w.ID, &w.OwnerPhone, &w.OwnerName, &w.Name, &w.TriggerType, &w.TriggerFilter,
				&w.Condition, &w.Goal, &w.StateJSON, &w.ScheduleExpr, &nextT, &w.Status,
				&w.RunCount, &w.MaxRuns, &w.LastRunSummary, &lastT, &createdT, &updT,
			); err != nil {
				continue
			}
			if nextT.Valid {
				t := nextT.Time
				w.NextRunAt = &t
			}
			if lastT.Valid {
				t := lastT.Time
				w.LastRunAt = &t
			}
			if createdT.Valid {
				w.CreatedAt = createdT.Time
			}
			if updT.Valid {
				w.UpdatedAt = updT.Time
			}
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func normalizeWorkflowTrigger(raw string) string {
	t := strings.ToUpper(strings.TrimSpace(raw))
	switch t {
	case "TEAM_REPLY", "PARTNER_REPLY", "REPLY", "MESSAGE_FROM":
		return "TEAM_REPLY"
	case "ANY_MESSAGE", "MESSAGE", "INCOMING":
		return "ANY_MESSAGE"
	case "HYBRID", "BOTH", "EVENT_OR_TIME":
		return "HYBRID"
	case "VSTUDY_EVENT", "VSTUDY":
		return "VSTUDY_EVENT"
	default:
		return "TIME"
	}
}

func (s *WorkflowStore) CreateWorkflow(ctx context.Context, w AgentWorkflow) (int64, error) {
	w.TriggerType = normalizeWorkflowTrigger(w.TriggerType)
	if strings.TrimSpace(w.TriggerFilter) == "" {
		w.TriggerFilter = "*"
	}
	if strings.TrimSpace(w.StateJSON) == "" {
		w.StateJSON = "{}"
	}
	if w.MaxRuns <= 0 {
		if strings.TrimSpace(w.ScheduleExpr) != "" || w.TriggerType == "TEAM_REPLY" || w.TriggerType == "ANY_MESSAGE" || w.TriggerType == "HYBRID" || w.TriggerType == "VSTUDY_EVENT" {
			w.MaxRuns = 25
		} else {
			w.MaxRuns = 1
		}
	}

	var nextVal sql.NullTime
	if w.NextRunAt != nil {
		nextVal = sql.NullTime{Time: w.NextRunAt.UTC(), Valid: true}
	}

	// Upsert in place if an active workflow with the same owner + name already exists.
	var existingID int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT id FROM agent_workflows WHERE owner_phone = $1 AND LOWER(name) = LOWER($2) AND status = 'ACTIVE' LIMIT 1`,
		w.OwnerPhone, strings.TrimSpace(w.Name),
	).Scan(&existingID); err == nil && existingID > 0 {
		_, updErr := s.db.ExecContext(ctx,
			`UPDATE agent_workflows SET trigger_type = $1, trigger_filter = $2, condition_rule = $3, goal = $4,
			        schedule_expr = $5, next_run_at = $6, max_runs = $7, updated_at = $8 WHERE id = $9`,
			w.TriggerType, strings.TrimSpace(w.TriggerFilter), strings.TrimSpace(w.Condition), strings.TrimSpace(w.Goal),
			strings.TrimSpace(w.ScheduleExpr), nextVal, w.MaxRuns, time.Now().UTC(), existingID,
		)
		if updErr == nil {
			s.refreshScheduleCache(ctx)
		}
		return existingID, updErr
	}

	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO agent_workflows
		 (owner_phone, owner_name, name, trigger_type, trigger_filter, condition_rule, goal, state_json, schedule_expr, next_run_at, status, run_count, max_runs)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'ACTIVE', 0, $11) RETURNING id`,
		w.OwnerPhone, w.OwnerName, strings.TrimSpace(w.Name), w.TriggerType, strings.TrimSpace(w.TriggerFilter),
		strings.TrimSpace(w.Condition), strings.TrimSpace(w.Goal), w.StateJSON, strings.TrimSpace(w.ScheduleExpr),
		nextVal, w.MaxRuns,
	).Scan(&id)
	if err == nil {
		s.refreshScheduleCache(ctx)
	}
	return id, err
}

func (s *WorkflowStore) GetWorkflowByID(ctx context.Context, id int64) (*AgentWorkflow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, owner_phone, owner_name, name, trigger_type, trigger_filter, condition_rule, goal, state_json,
		        schedule_expr, next_run_at, status, run_count, max_runs, last_run_summary, last_run_at, created_at, updated_at
		 FROM agent_workflows WHERE id = $1 LIMIT 1`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := s.scanWorkflows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (s *WorkflowStore) ListActiveWorkflows(ctx context.Context, ownerPhone string, includeAll bool, limit int) ([]AgentWorkflow, error) {
	if limit <= 0 || limit > 40 {
		limit = 20
	}
	var rows *sql.Rows
	var err error
	if includeAll {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, owner_phone, owner_name, name, trigger_type, trigger_filter, condition_rule, goal, state_json,
			        schedule_expr, next_run_at, status, run_count, max_runs, last_run_summary, last_run_at, created_at, updated_at
			 FROM agent_workflows WHERE status = 'ACTIVE' ORDER BY id DESC LIMIT $1`, limit)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, owner_phone, owner_name, name, trigger_type, trigger_filter, condition_rule, goal, state_json,
			        schedule_expr, next_run_at, status, run_count, max_runs, last_run_summary, last_run_at, created_at, updated_at
			 FROM agent_workflows WHERE owner_phone = $1 AND status = 'ACTIVE' ORDER BY id DESC LIMIT $2`, ownerPhone, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanWorkflows(rows)
}

func (s *WorkflowStore) ListDueWorkflows(ctx context.Context, now time.Time) ([]AgentWorkflow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, owner_phone, owner_name, name, trigger_type, trigger_filter, condition_rule, goal, state_json,
		        schedule_expr, next_run_at, status, run_count, max_runs, last_run_summary, last_run_at, created_at, updated_at
		 FROM agent_workflows
		 WHERE status = 'ACTIVE' AND next_run_at IS NOT NULL
		 ORDER BY next_run_at ASC LIMIT 25`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	all, err := s.scanWorkflows(rows)
	if err != nil {
		return nil, err
	}
	var due []AgentWorkflow
	for _, w := range all {
		if w.NextRunAt != nil && !w.NextRunAt.After(now.UTC()) {
			due = append(due, w)
		}
	}
	return due, nil
}

func (s *WorkflowStore) ListMatchingEventWorkflows(ctx context.Context, triggerTypes []string, speakerPhone, messageText string) ([]AgentWorkflow, error) {
	all, err := s.ListActiveWorkflows(ctx, "", true, 40)
	if err != nil {
		return nil, err
	}
	wantType := make(map[string]bool)
	for _, tt := range triggerTypes {
		wantType[normalizeWorkflowTrigger(tt)] = true
	}
	var matched []AgentWorkflow
	for _, w := range all {
		if !wantType[w.TriggerType] {
			continue
		}
		if workflowFilterMatches(w.TriggerFilter, speakerPhone, messageText) {
			matched = append(matched, w)
		}
	}
	return matched, nil
}

func workflowFilterMatches(filter, speakerPhone, messageText string) bool {
	f := strings.TrimSpace(filter)
	if f == "" || f == "*" || strings.EqualFold(f, "all") || strings.EqualFold(f, "any") {
		return true
	}
	lowerMsg := strings.ToLower(messageText)
	if tm := ResolveTeamMember(speakerPhone); tm != nil {
		targets := resolveTeamMembersFromQuery(f, "")
		for _, cand := range targets {
			if cand.Phone == tm.Phone {
				return true
			}
		}
	}
	for _, token := range strings.FieldsFunc(f, func(r rune) bool { return r == ',' || r == ';' || r == '|' }) {
		t := strings.TrimSpace(strings.ToLower(token))
		if t == "" {
			continue
		}
		if speakerPhone != "" && normalizePhone(t) == normalizePhone(speakerPhone) {
			return true
		}
		if lowerMsg != "" && strings.Contains(lowerMsg, t) {
			return true
		}
	}
	return false
}

func (s *WorkflowStore) RecordWorkflowRun(ctx context.Context, id int64, status, stateJSON, summary string, nextRun *time.Time) error {
	st := strings.ToUpper(strings.TrimSpace(status))
	if st == "" {
		st = "ACTIVE"
	}
	var nextVal sql.NullTime
	if nextRun != nil && st == "ACTIVE" {
		nextVal = sql.NullTime{Time: nextRun.UTC(), Valid: true}
	}
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx,
		`UPDATE agent_workflows
		 SET status = $1, state_json = $2, last_run_summary = $3, next_run_at = $4,
		     run_count = run_count + 1, last_run_at = $5, updated_at = $6
		 WHERE id = $7`,
		st, stateJSON, strings.TrimSpace(summary), nextVal, now, now, id,
	)
	if err == nil {
		s.refreshScheduleCache(ctx)
	}
	return err
}

func (s *WorkflowStore) UpdateWorkflowStatus(ctx context.Context, ownerPhone string, id int64, nameMatch, status string) (int64, error) {
	st := strings.ToUpper(strings.TrimSpace(status))
	if st == "" {
		st = "CANCELLED"
	}
	if id > 0 {
		res, err := s.db.ExecContext(ctx,
			`UPDATE agent_workflows SET status = $1, next_run_at = NULL, updated_at = $2 WHERE id = $3`,
			st, time.Now().UTC(), id)
		if err == nil {
			s.refreshScheduleCache(ctx)
			n, _ := res.RowsAffected()
			return n, nil
		}
		return 0, err
	}
	match := strings.TrimSpace(nameMatch)
	if match == "" {
		return 0, nil
	}
	all, err := s.ListActiveWorkflows(ctx, ownerPhone, true, 40)
	if err != nil {
		return 0, err
	}
	lowerM := strings.ToLower(match)
	var updated int64
	for _, w := range all {
		if strings.Contains(strings.ToLower(w.Name), lowerM) || strings.Contains(strings.ToLower(w.Goal), lowerM) {
			if _, err := s.db.ExecContext(ctx,
				`UPDATE agent_workflows SET status = $1, next_run_at = NULL, updated_at = $2 WHERE id = $3`,
				st, time.Now().UTC(), w.ID); err == nil {
				updated++
			}
		}
	}
	if updated > 0 {
		s.refreshScheduleCache(ctx)
	}
	return updated, nil
}

// computeNextWorkflowRun parses schedule expressions like "EVERY 120m", "DAILY 09:00",
// "WEEKDAYS 18:00", "WEEKLY:FRI 18:00", or a specific local timestamp "2026-12-27 09:00".
func computeNextWorkflowRun(expr, fallbackLocalTime string, delayMins int, nowLocal time.Time, loc *time.Location) *time.Time {
	if loc == nil {
		loc = time.UTC
	}
	nowLocal = nowLocal.In(loc)
	if delayMins > 0 {
		t := nowLocal.Add(time.Duration(delayMins) * time.Minute)
		return &t
	}
	raw := strings.TrimSpace(expr)
	if raw == "" && strings.TrimSpace(fallbackLocalTime) != "" {
		if t, err := parseFlexibleTime(fallbackLocalTime, loc); err == nil {
			if t.After(nowLocal) {
				return &t
			}
		}
		return nil
	}
	if raw == "" {
		return nil
	}

	upper := strings.ToUpper(raw)
	if strings.HasPrefix(upper, "EVERY ") {
		durPart := strings.TrimSpace(upper[len("EVERY "):])
		if strings.HasSuffix(durPart, "M") {
			if mins, err := strconv.Atoi(strings.TrimSuffix(durPart, "M")); err == nil && mins > 0 {
				t := nowLocal.Add(time.Duration(mins) * time.Minute)
				return &t
			}
		}
		if strings.HasSuffix(durPart, "H") {
			if hrs, err := strconv.Atoi(strings.TrimSuffix(durPart, "H")); err == nil && hrs > 0 {
				t := nowLocal.Add(time.Duration(hrs) * time.Hour)
				return &t
			}
		}
		if d, err := time.ParseDuration(strings.ToLower(durPart)); err == nil && d > 0 {
			t := nowLocal.Add(d)
			return &t
		}
	}

	parseClock := func(clock string) (int, int, bool) {
		parts := strings.Split(strings.TrimSpace(clock), ":")
		if len(parts) != 2 {
			return 0, 0, false
		}
		h, e1 := strconv.Atoi(parts[0])
		m, e2 := strconv.Atoi(parts[1])
		if e1 != nil || e2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
			return 0, 0, false
		}
		return h, m, true
	}

	if strings.HasPrefix(upper, "DAILY ") {
		if h, m, ok := parseClock(upper[len("DAILY "):]); ok {
			t := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), h, m, 0, 0, loc)
			if !t.After(nowLocal) {
				t = t.AddDate(0, 0, 1)
			}
			return &t
		}
	}
	if strings.HasPrefix(upper, "WEEKDAYS ") {
		if h, m, ok := parseClock(upper[len("WEEKDAYS "):]); ok {
			t := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), h, m, 0, 0, loc)
			if !t.After(nowLocal) {
				t = t.AddDate(0, 0, 1)
			}
			for t.Weekday() == time.Saturday || t.Weekday() == time.Sunday {
				t = t.AddDate(0, 0, 1)
			}
			return &t
		}
	}
	if strings.HasPrefix(upper, "WEEKLY:") {
		rest := strings.TrimSpace(upper[len("WEEKLY:"):])
		fields := strings.Fields(rest)
		if len(fields) == 2 {
			wdMap := map[string]time.Weekday{
				"SUN": time.Sunday, "SUNDAY": time.Sunday,
				"MON": time.Monday, "MONDAY": time.Monday,
				"TUE": time.Tuesday, "TUESDAY": time.Tuesday,
				"WED": time.Wednesday, "WEDNESDAY": time.Wednesday,
				"THU": time.Thursday, "THURSDAY": time.Thursday,
				"FRI": time.Friday, "FRIDAY": time.Friday,
				"SAT": time.Saturday, "SATURDAY": time.Saturday,
			}
			if targetWD, ok := wdMap[fields[0]]; ok {
				if h, m, ok2 := parseClock(fields[1]); ok2 {
					t := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), h, m, 0, 0, loc)
					daysAhead := (int(targetWD) - int(t.Weekday()) + 7) % 7
					if daysAhead == 0 && !t.After(nowLocal) {
						daysAhead = 7
					}
					t = t.AddDate(0, 0, daysAhead)
					return &t
				}
			}
		}
	}
	if t, err := parseFlexibleTime(raw, loc); err == nil {
		return &t
	}
	return nil
}

// ---------- Deterministic Math Evaluator Tool ----------

// evaluateMathQuery computes arithmetic expressions or comma-separated sums accurately
// (supports K/k=1e3, L/lakh=1e5, M=1e6, and "expr == expected" comparisons).
func evaluateMathQuery(expr string) string {
	raw := strings.TrimSpace(expr)
	if raw == "" {
		return "error: empty expression"
	}
	lower := strings.ToLower(raw)
	if strings.HasPrefix(lower, "sum:") {
		listPart := strings.TrimSpace(raw[4:])
		var sum float64
		for _, tok := range strings.FieldsFunc(listPart, func(r rune) bool { return r == ',' || r == ';' || r == '+' }) {
			v, err := evalArithString(tok)
			if err != nil {
				return fmt.Sprintf("error parsing %q: %v", tok, err)
			}
			sum += v
		}
		return fmt.Sprintf("sum = %.4g (exact: %s)", sum, formatNumberClean(sum))
	}

	if strings.Contains(raw, "==") {
		parts := strings.SplitN(raw, "==", 2)
		v1, e1 := evalArithString(parts[0])
		v2, e2 := evalArithString(parts[1])
		if e1 != nil || e2 != nil {
			return fmt.Sprintf("error: lhs=%v rhs=%v", e1, e2)
		}
		diff := v1 - v2
		match := math.Abs(diff) < 1e-6
		return fmt.Sprintf("lhs=%s, rhs=%s, diff=%s, equal=%v",
			formatNumberClean(v1), formatNumberClean(v2), formatNumberClean(diff), match)
	}

	val, err := evalArithString(raw)
	if err != nil {
		return fmt.Sprintf("error: %v", err)
	}
	return fmt.Sprintf("%s = %s", raw, formatNumberClean(val))
}

func formatNumberClean(v float64) string {
	if math.Abs(v-math.Round(v)) < 1e-9 {
		return strconv.FormatInt(int64(math.Round(v)), 10)
	}
	return strconv.FormatFloat(v, 'f', 2, 64)
}

func evalArithString(s string) (float64, error) {
	cleaned := strings.ReplaceAll(s, "₹", "")
	cleaned = strings.ReplaceAll(cleaned, ",", "")
	cleaned = strings.ReplaceAll(cleaned, "$", "")
	p := &arithParser{src: cleaned}
	v, err := p.parseExpr()
	if err != nil {
		return 0, err
	}
	p.skipWS()
	if p.pos < len(p.src) {
		return 0, fmt.Errorf("unexpected token %q", p.src[p.pos:])
	}
	return v, nil
}

type arithParser struct {
	src string
	pos int
}

func (p *arithParser) skipWS() {
	for p.pos < len(p.src) && unicode.IsSpace(rune(p.src[p.pos])) {
		p.pos++
	}
}

func (p *arithParser) parseExpr() (float64, error) {
	v, err := p.parseTerm()
	if err != nil {
		return 0, err
	}
	for {
		p.skipWS()
		if p.pos >= len(p.src) {
			return v, nil
		}
		op := p.src[p.pos]
		if op != '+' && op != '-' {
			return v, nil
		}
		p.pos++
		rhs, err := p.parseTerm()
		if err != nil {
			return 0, err
		}
		if op == '+' {
			v += rhs
		} else {
			v -= rhs
		}
	}
}

func (p *arithParser) parseTerm() (float64, error) {
	v, err := p.parseFactor()
	if err != nil {
		return 0, err
	}
	for {
		p.skipWS()
		if p.pos >= len(p.src) {
			return v, nil
		}
		op := p.src[p.pos]
		if op != '*' && op != '/' && op != '%' {
			return v, nil
		}
		p.pos++
		rhs, err := p.parseFactor()
		if err != nil {
			return 0, err
		}
		switch op {
		case '*':
			v *= rhs
		case '/':
			if rhs == 0 {
				return 0, fmt.Errorf("division by zero")
			}
			v /= rhs
		case '%':
			if rhs == 0 {
				return 0, fmt.Errorf("modulo by zero")
			}
			v = math.Mod(v, rhs)
		}
	}
}

func (p *arithParser) parseFactor() (float64, error) {
	p.skipWS()
	if p.pos >= len(p.src) {
		return 0, fmt.Errorf("unexpected end")
	}
	if p.src[p.pos] == '+' {
		p.pos++
		return p.parseFactor()
	}
	if p.src[p.pos] == '-' {
		p.pos++
		v, err := p.parseFactor()
		return -v, err
	}
	if p.src[p.pos] == '(' {
		p.pos++
		v, err := p.parseExpr()
		if err != nil {
			return 0, err
		}
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != ')' {
			return 0, fmt.Errorf("missing ')'")
		}
		p.pos++
		return v, nil
	}
	start := p.pos
	for p.pos < len(p.src) && (unicode.IsDigit(rune(p.src[p.pos])) || p.src[p.pos] == '.') {
		p.pos++
	}
	if start == p.pos {
		return 0, fmt.Errorf("expected number at %q", p.src[p.pos:])
	}
	num, err := strconv.ParseFloat(p.src[start:p.pos], 64)
	if err != nil {
		return 0, err
	}
	p.skipWS()
	if p.pos < len(p.src) {
		switch unicode.ToLower(rune(p.src[p.pos])) {
		case 'k':
			num *= 1000
			p.pos++
		case 'l':
			num *= 100000
			p.pos++
		case 'm':
			num *= 1000000
			p.pos++
		case '%':
			num /= 100.0
			p.pos++
		}
	}
	return num, nil
}

// ---------- Autonomous Tool Executor (ReAct Loop) ----------

func (a *AssistantService) executeAgentTool(ctx context.Context, speakerPhone string, isOwner bool, tc AgentToolCall) string {
	tool := strings.ToLower(strings.TrimSpace(tc.Tool))
	q := strings.TrimSpace(tc.Query)
	arg := strings.TrimSpace(tc.Arg)

	switch tool {
	case "calculate", "math", "verify_math":
		return evaluateMathQuery(firstNonEmpty(q, arg))

	case "search_memory", "recall":
		var out strings.Builder
		scope := strings.ToLower(strings.TrimSpace(tc.Scope))
		if scope != "company" {
			notes, hist, _ := a.store.RecallRelevantMemory(ctx, speakerPhone, q, nil, 0, 10, 8)
			if len(notes) > 0 {
				out.WriteString("Personal Notes:\n")
				for _, n := range notes {
					fmt.Fprintf(&out, "- id=%d [%s] %s: %s\n", n.ID, n.NoteType, n.Title, n.Content)
				}
			}
			if len(hist) > 0 {
				out.WriteString("Personal History Matches:\n")
				for _, h := range hist {
					fmt.Fprintf(&out, "- [%s] %s: %s\n", h.CreatedAt.In(a.cfg.Location).Format("01-02 15:04"), h.Role, h.Content)
				}
			}
		}
		if scope != "personal" {
			cNotes, _, _ := a.store.RecallRelevantMemory(ctx, CompanyMemoryPhone, q, nil, 0, 12, 0)
			if len(cNotes) > 0 {
				out.WriteString("Company Notes:\n")
				for _, n := range cNotes {
					fmt.Fprintf(&out, "- company_id=%d [%s] %s: %s\n", n.ID, n.NoteType, n.Title, n.Content)
				}
			}
		}
		if out.Len() == 0 {
			return fmt.Sprintf("No memory matches found for %q.", q)
		}
		return out.String()

	case "inspect_team_state", "team_state":
		var out strings.Builder
		if a.team != nil {
			var msgs []TeamMessage
			if isOwner {
				msgs, _ = a.team.ListRecentAll(ctx, 15)
			} else {
				msgs, _ = a.team.ListRecentFor(ctx, speakerPhone, 15)
			}
			if len(msgs) > 0 {
				out.WriteString("Recent Team Messages:\n")
				for _, m := range msgs {
					fmt.Fprintf(&out, "- #msg-%d [%s] %s -> %s (%s): %q\n",
						m.ID, m.Status, m.FromName, m.ToName, m.CreatedAt.In(a.cfg.Location).Format("01-02 15:04"), m.Message)
				}
			}
			watchers, _ := a.team.ListWatchersForParticipant(ctx, speakerPhone, isOwner, 20)
			if len(watchers) > 0 {
				out.WriteString("Watchers:\n")
				for _, w := range watchers {
					fmt.Fprintf(&out, "- #watch-%d [%s] %s waiting on %s (%s) reply=%q\n",
						w.ID, w.Status, w.RequesterName, w.TargetName, w.Topic, w.ReplySnippet)
				}
			}
		}
		if isOwner {
			pulse, _ := a.store.GetLatestMessagePerPartner(ctx, speakerPhone)
			if len(pulse) > 0 {
				out.WriteString("Latest Reply Per Partner:\n")
				for _, p := range pulse {
					fmt.Fprintf(&out, "- %s (%s) at %s: %q\n",
						p.PartnerName, p.PartnerRole, p.CreatedAt.In(a.cfg.Location).Format("01-02 15:04"), p.Content)
				}
			}
		}
		if a.workflows != nil {
			wfs, _ := a.workflows.ListActiveWorkflows(ctx, speakerPhone, isOwner, 20)
			if len(wfs) > 0 {
				out.WriteString("Active Workflows:\n")
				for _, wf := range wfs {
					fmt.Fprintf(&out, "- #wf-%d [%s|%s] %s (runs=%d/%d) state=%s\n",
						wf.ID, wf.TriggerType, wf.TriggerFilter, wf.Name, wf.RunCount, wf.MaxRuns, wf.StateJSON)
				}
			}
		}
		if out.Len() == 0 {
			return "No active team state recorded."
		}
		return out.String()

	case "inspect_schedules", "schedules":
		targetPhone := speakerPhone
		if arg != "" {
			if tm := ResolveTeamMember(arg); tm != nil {
				if isOwner || tm.Phone == speakerPhone {
					targetPhone = tm.Phone
				} else {
					return "permission denied: partners can only inspect their own schedules"
				}
			}
		}
		rems, _ := a.store.ListActiveReminders(ctx, targetPhone)
		tasks, _ := a.store.ListOpenTasks(ctx, targetPhone)
		var out strings.Builder
		fmt.Fprintf(&out, "Reminders (%d):\n", len(rems))
		for _, r := range rems {
			fmt.Fprintf(&out, "- #%d [%s] %q at %s\n", r.ID, r.Status, r.Title, r.RemindAt.In(a.cfg.Location).Format("2006-01-02 15:04"))
		}
		fmt.Fprintf(&out, "Open Tasks (%d):\n", len(tasks))
		for _, t := range tasks {
			fmt.Fprintf(&out, "- #%d [%s] %q due=%s\n", t.ID, t.Status, t.Title, t.DueDate)
		}
		return out.String()

	case "inspect_vstudy", "vstudy":
		if !isOwner || a.vstudy == nil {
			return "VStudy unavailable (owner-only or not configured)."
		}
		sec := firstNonEmpty(q, arg, "attendance")
		entry, err := a.vstudy.FetchSection(ctx, sec, arg)
		if err != nil {
			return fmt.Sprintf("VStudy %s error: %v", sec, err)
		}
		if entry == nil {
			return fmt.Sprintf("VStudy %s has no cached data.", sec)
		}
		return entry.Payload

	case "inspect_whatsapp_inbox", "whatsapp_inbox":
		if !isOwner || !a.cfg.MainMonitorEnabled || a.monitor == nil || a.monitor.store == nil {
			return "WhatsApp Main Account Monitor unavailable (owner-only or disabled)."
		}
		mainInst := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
		if mainInst == "" {
			mainInst = "Bhuvi"
		}
		msgs, _ := a.monitor.store.SearchRelevantInboxMessages(ctx, mainInst, q, 12)
		if len(msgs) == 0 {
			return fmt.Sprintf("No Main Account WhatsApp messages matching %q.", q)
		}
		var out strings.Builder
		for _, m := range msgs {
			fmt.Fprintf(&out, "- [%s] %s (%s): %q\n",
				m.Timestamp.In(a.cfg.Location).Format("01-02 15:04"), firstNonEmpty(m.ChatName, m.SenderName, m.SenderPhone), m.SenderPhone, m.Body)
		}
		return out.String()

	default:
		return fmt.Sprintf("unknown tool %q", tc.Tool)
	}
}

// ---------- Autonomous Workflow Execution Engine ----------

func (a *AssistantService) evaluateWorkflowTriggersForEvent(ctx context.Context, wm *WhatsAppManager, triggerTypes []string, speakerPhone, messageText string) {
	if a.workflows == nil {
		return
	}
	wfs, err := a.workflows.ListMatchingEventWorkflows(ctx, triggerTypes, speakerPhone, messageText)
	if err != nil || len(wfs) == 0 {
		return
	}
	speakerName := speakerPhone
	if tm := ResolveTeamMember(speakerPhone); tm != nil {
		speakerName = fmt.Sprintf("%s (%s)", tm.Name, tm.Role)
	}
	eventDesc := fmt.Sprintf("Event=%s | Speaker=%s | Message=%q", strings.Join(triggerTypes, ","), speakerName, strings.TrimSpace(messageText))
	for _, wf := range wfs {
		wfCopy := wf
		go func() {
			runCtx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
			defer cancel()
			a.executeWorkflowRun(runCtx, wm, wfCopy, eventDesc)
		}()
	}
}

func (a *AssistantService) checkDueWorkflows(ctx context.Context, now time.Time) {
	if a.workflows == nil {
		return
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	due, err := a.workflows.ListDueWorkflows(qCtx, now)
	cancel()
	if err != nil || len(due) == 0 {
		return
	}
	wm := a.findConnectedInstance()
	for _, wf := range due {
		wfCopy := wf
		go func() {
			runCtx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
			defer cancel()
			a.executeWorkflowRun(runCtx, wm, wfCopy, fmt.Sprintf("SCHEDULED_TICK at %s", now.In(a.cfg.Location).Format("2006-01-02 15:04")))
		}()
	}
}

func (a *AssistantService) executeWorkflowRun(ctx context.Context, wm *WhatsAppManager, wf AgentWorkflow, eventDesc string) {
	if a.workflows == nil || a.ai == nil || !a.ai.IsConfigured() {
		return
	}
	mu := a.workflows.lockWorkflow(wf.ID)
	defer mu.Unlock()

	// Re-fetch latest state under lock to prevent stale concurrent overwrites.
	fresh, err := a.workflows.GetWorkflowByID(ctx, wf.ID)
	if err != nil || fresh == nil || fresh.Status != "ACTIVE" {
		return
	}
	wf = *fresh
	if wf.MaxRuns > 0 && wf.RunCount >= wf.MaxRuns {
		_ = a.workflows.RecordWorkflowRun(ctx, wf.ID, "COMPLETED", wf.StateJSON, "Max run limit reached", nil)
		return
	}

	nowLocal := time.Now().In(a.cfg.Location)
	isOwner := IsFlarenetOwner(wf.OwnerPhone)
	activeWatchers, _ := a.team.ListWatchersForParticipant(ctx, wf.OwnerPhone, isOwner, 15)
	pulse, _ := a.store.GetLatestMessagePerPartner(ctx, wf.OwnerPhone)
	companyNotes, _ := a.store.ListRecentNotes(ctx, CompanyMemoryPhone, 12)
	recentTeam, _ := a.team.ListRecentAll(ctx, 15)

	promptMsg := fmt.Sprintf(`[AUTONOMOUS WORKFLOW EXECUTION #wf-%d]
Workflow Name: %s
Trigger Type: %s (Filter: %s)
Condition to Check: %s
Goal / Instructions: %s
Current Persistent State JSON: %s
Run Count: %d / %d
Triggering Event: %s

INSTRUCTIONS FOR THIS AUTONOMOUS RUN:
1. Evaluate the Condition against the event, <team_latest_pulse>, <active_team_watchers>, and State JSON (call tool_calls like inspect_team_state / search_memory / calculate if needed).
2. If Condition is NOT met yet (for example, still waiting for more team replies and deadline hasn't arrived):
   - Update persistent state cleanly via {"type":"update_workflow","id":%d,"content":"<updated JSON>","status":"ACTIVE"} and set "reply":"" so you stay silent instead of spamming!
3. If Condition IS met (or an escalation / report / relay is needed):
   - Emit concrete actions: "leave_team_message", "assign_team_task", "add_note", "create_schedule", "create_workflow", and/or "notify_owner" (content = exact WhatsApp alert to send to %s), AND set "status":"COMPLETED" (or keep "ACTIVE" if recurring) via {"type":"update_workflow","id":%d,"content":"<updated JSON>","status":"COMPLETED|ACTIVE"}.
   - Note: Only messages explicitly sent via "notify_owner" or "leave_team_message" go out on WhatsApp during autonomous runs.`,
		wf.ID, wf.Name, wf.TriggerType, wf.TriggerFilter, firstNonEmpty(wf.Condition, "(always run on trigger)"),
		wf.Goal, wf.StateJSON, wf.RunCount+1, wf.MaxRuns, eventDesc, wf.ID, wf.OwnerName, wf.ID)

	payload := AIContextPayload{
		NowLocal:           nowLocal.Format("2006-01-02 15:04:05 -07:00 (Monday)"),
		Timezone:           a.cfg.TimezoneName,
		SpeakerPhone:       wf.OwnerPhone,
		SpeakerName:        firstNonEmpty(wf.OwnerName, "Bhuvanesh H"),
		SpeakerRole:        "Workflow Owner",
		IsOwner:            isOwner,
		UserMessage:        promptMsg,
		DeepReasoning:      true,
		TeamRoster:         FlarenetDefaultRoster,
		RecentTeamMessages: recentTeam,
		ActiveWatchers:     activeWatchers,
		TeamLatestPulse:    pulse,
		CompanyNotes:       companyNotes,
		SkillMarkdown:      a.loadSkillMarkdown(),
		CustomPersona:      a.cfg.SystemPersona,
	}

	res, err := a.runAgentLoop(ctx, wf.OwnerPhone, isOwner, payload, 3)
	if err != nil || res == nil {
		fmt.Printf("[WF] #wf-%d (%s) AI execution error: %v\n", wf.ID, wf.Name, err)
		nextRun := computeNextWorkflowRun(wf.ScheduleExpr, "", 0, nowLocal, a.cfg.Location)
		_ = a.workflows.RecordWorkflowRun(ctx, wf.ID, "ACTIVE", wf.StateJSON, fmt.Sprintf("error: %v", err), nextRun)
		return
	}

	// Execute any emitted actions in context of workflow owner
	rems, _ := a.store.ListActiveReminders(ctx, wf.OwnerPhone)
	tasks, _ := a.store.ListOpenTasks(ctx, wf.OwnerPhone)
	notes, _ := a.store.ListRecentNotes(ctx, wf.OwnerPhone, 10)
	_ = a.applyActionsWithContext(ctx, wf.OwnerPhone, nowLocal, rems, nil, tasks, notes, companyNotes, res.Actions)

	// Extract state/status update if agent emitted update_workflow; otherwise advance schedule safely.
	nextStatus := "ACTIVE"
	nextState := wf.StateJSON
	var nextRun *time.Time
	explicitlyUpdated := false
	notifiedOwner := false

	for _, act := range res.Actions {
		switch act.Type {
		case "update_workflow":
			if act.ID == 0 || act.ID == wf.ID {
				explicitlyUpdated = true
				if strings.TrimSpace(act.Content) != "" {
					nextState = strings.TrimSpace(act.Content)
				}
				if strings.TrimSpace(act.Status) != "" {
					nextStatus = strings.ToUpper(strings.TrimSpace(act.Status))
				}
				nextRun = computeNextWorkflowRun(firstNonEmpty(act.ScheduleExpr, wf.ScheduleExpr), act.LocalTime, act.DelayMinutes, nowLocal, a.cfg.Location)
			}
		case "notify_owner":
			notifiedOwner = true
			msg := strings.TrimSpace(act.Content)
			if msg == "" {
				msg = strings.TrimSpace(res.Reply)
			}
			if msg != "" {
				targetWM := a.findConnectedInstance()
				if targetWM == nil && wm != nil && !wm.IsReadOnly() {
					targetWM = wm
				}
				if targetWM != nil && !targetWM.IsReadOnly() {
					_, _ = targetWM.SendTextMessage(wf.OwnerPhone, msg)
				}
				_ = a.store.AppendAssistantNotification(ctx, wf.OwnerPhone, msg)
			}
		}
	}

	if !explicitlyUpdated {
		if wf.ScheduleExpr != "" {
			nextRun = computeNextWorkflowRun(wf.ScheduleExpr, "", 0, nowLocal, a.cfg.Location)
		} else if wf.TriggerType == "TIME" {
			nextStatus = "COMPLETED"
		}
	}
	if !notifiedOwner && strings.TrimSpace(res.Reply) != "" && len(res.Actions) == 0 && nextStatus == "COMPLETED" {
		targetWM := a.findConnectedInstance()
		if targetWM != nil && !targetWM.IsReadOnly() {
			_, _ = targetWM.SendTextMessage(wf.OwnerPhone, res.Reply)
		}
		_ = a.store.AppendAssistantNotification(ctx, wf.OwnerPhone, res.Reply)
	}

	summary := firstNonEmpty(res.Reply, "executed")
	if len(summary) > 180 {
		summary = summary[:180]
	}
	_ = a.workflows.RecordWorkflowRun(ctx, wf.ID, nextStatus, nextState, summary, nextRun)
	fmt.Printf("[WF] Executed #wf-%d (%s) -> status=%s\n", wf.ID, wf.Name, nextStatus)
}

func (a *AssistantService) runAgentLoop(ctx context.Context, speakerPhone string, isOwner bool, payload AIContextPayload, maxSteps int) (*AIActionResponse, error) {
	if maxSteps <= 0 {
		maxSteps = 4
	}
	var lastRes *AIActionResponse
	for step := 0; step < maxSteps; step++ {
		if ctx.Err() != nil {
			return lastRes, ctx.Err()
		}
		res, err := a.ai.Analyze(ctx, payload)
		if err != nil {
			return nil, err
		}
		lastRes = res
		if len(res.ToolCalls) == 0 {
			return res, nil
		}
		var obs strings.Builder
		fmt.Fprintf(&obs, "Step %d Tool Observations:\n", step+1)
		for i, tc := range res.ToolCalls {
			if i >= 5 {
				break
			}
			result := a.executeAgentTool(ctx, speakerPhone, isOwner, tc)
			fmt.Fprintf(&obs, "[%s(%q)]:\n%s\n", tc.Tool, firstNonEmpty(tc.Query, tc.Arg), strings.TrimSpace(result))
		}
		if payload.ToolObservations != "" {
			payload.ToolObservations += "\n\n" + obs.String()
		} else {
			payload.ToolObservations = obs.String()
		}
		// Once tool observations are present, push the agent toward producing a grounded final response/actions.
		if step == maxSteps-2 {
			payload.CorrectiveNote = "You now have all tool observations. Produce your final 'reply' and concrete 'actions' now without further tool_calls."
		}
	}
	return lastRes, nil
}
