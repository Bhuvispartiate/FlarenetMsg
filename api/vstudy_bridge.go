package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

type VStudyEvent struct {
	ID         int64      `json:"id"`
	EventType  string     `json:"event_type"`
	DedupeKey  string     `json:"dedupe_key"`
	Title      string     `json:"title"`
	Body       string     `json:"body"`
	Priority   string     `json:"priority"`
	Payload    string     `json:"payload"`
	NotifiedAt *time.Time `json:"notified_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

type VStudyCacheEntry struct {
	Section   string    `json:"section"`
	Payload   string    `json:"payload"`
	SyncedAt  time.Time `json:"synced_at"`
	FromCache bool      `json:"from_cache"`
}

// VStudyStore reads and manages VStudy digest caches and delta events in Neon Postgres / SQLite.
type VStudyStore struct {
	db       *sql.DB
	isSQLite bool
}

func NewVStudyStore(db *sql.DB, isSQLite bool) (*VStudyStore, error) {
	s := &VStudyStore{db: db, isSQLite: isSQLite}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *VStudyStore) migrate() error {
	pk := "SERIAL PRIMARY KEY"
	if s.isSQLite {
		pk = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	queries := []string{
		`CREATE TABLE IF NOT EXISTS vstudy_cache (
			section VARCHAR(64) PRIMARY KEY,
			payload TEXT NOT NULL,
			content_hash VARCHAR(64) NOT NULL,
			synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS vstudy_events (
			id %s,
			event_type VARCHAR(48) NOT NULL,
			dedupe_key VARCHAR(160) UNIQUE NOT NULL,
			title TEXT NOT NULL,
			body TEXT NOT NULL,
			priority VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
			payload TEXT NOT NULL DEFAULT '{}',
			notified_at TIMESTAMP,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`, pk),
		`CREATE INDEX IF NOT EXISTS idx_vstudy_events_unnotified ON vstudy_events (notified_at, id)`,
		`CREATE TABLE IF NOT EXISTS vstudy_sync_state (
			key VARCHAR(128) PRIMARY KEY,
			value TEXT NOT NULL,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS vstudy_session (
			id VARCHAR(32) PRIMARY KEY,
			payload TEXT NOT NULL,
			updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
	}
	for _, q := range queries {
		if _, err := s.db.Exec(q); err != nil {
			return fmt.Errorf("vstudy migration failed: %w", err)
		}
	}
	return nil
}

func scanFlexTime(isSQLite bool, rowScanner func(dest ...interface{}) error, extraDest ...interface{}) (time.Time, bool, error) {
	if isSQLite {
		var raw sql.NullString
		dest := append(extraDest, &raw)
		if err := rowScanner(dest...); err != nil {
			return time.Time{}, false, err
		}
		if !raw.Valid || strings.TrimSpace(raw.String) == "" {
			return time.Time{}, false, nil
		}
		t, err := parseDBTime(raw.String)
		if err != nil {
			return time.Time{}, false, nil
		}
		return t, true, nil
	}
	var ts sql.NullTime
	dest := append(extraDest, &ts)
	if err := rowScanner(dest...); err != nil {
		return time.Time{}, false, err
	}
	if !ts.Valid {
		return time.Time{}, false, nil
	}
	return ts.Time, true, nil
}

func (s *VStudyStore) UpsertCacheWithHash(ctx context.Context, section, payload, hash string, syncedAt time.Time) error {
	if strings.TrimSpace(hash) == "" {
		sum := sha256.Sum256([]byte(payload))
		hash = hex.EncodeToString(sum[:])
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO vstudy_cache (section, payload, content_hash, synced_at)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (section) DO UPDATE
		 SET payload = EXCLUDED.payload, content_hash = EXCLUDED.content_hash, synced_at = EXCLUDED.synced_at`,
		strings.ToLower(strings.TrimSpace(section)), payload, hash, syncedAt.UTC(),
	)
	return err
}

func (s *VStudyStore) UpsertCache(ctx context.Context, section, payload string, syncedAt time.Time) error {
	return s.UpsertCacheWithHash(ctx, section, payload, "", syncedAt)
}

func (s *VStudyStore) ListCacheHashes(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT section, content_hash FROM vstudy_cache`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var sec, h string
		if err := rows.Scan(&sec, &h); err == nil {
			out[sec] = h
		}
	}
	return out, rows.Err()
}

func (s *VStudyStore) GetSyncState(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT key, value FROM vstudy_sync_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err == nil {
			out[k] = v
		}
	}
	return out, rows.Err()
}

func (s *VStudyStore) UpsertSyncState(ctx context.Context, k, v string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO vstudy_sync_state (key, value, updated_at)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at`,
		k, v, time.Now().UTC(),
	)
	return err
}

func (s *VStudyStore) SaveSessionPayload(ctx context.Context, rawJSON string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO vstudy_session (id, payload, updated_at)
		 VALUES ('default', $1, $2)
		 ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at`,
		rawJSON, time.Now().UTC(),
	)
	return err
}

type VStudyRemoteSyncPayload struct {
	Sections map[string]string `json:"sections"`
	Hashes   map[string]string `json:"hashes"`
	Events   []VStudyEvent     `json:"events"`
	State    map[string]string `json:"state"`
}

func (s *VStudyStore) ApplyRemoteSync(ctx context.Context, req VStudyRemoteSyncPayload) (int, int, error) {
	nowUTC := time.Now().UTC()
	sectionsUpdated := 0
	for sec, payload := range req.Sections {
		if strings.TrimSpace(sec) == "" || strings.TrimSpace(payload) == "" {
			continue
		}
		if err := s.UpsertCacheWithHash(ctx, sec, payload, req.Hashes[sec], nowUTC); err != nil {
			return sectionsUpdated, 0, err
		}
		sectionsUpdated++
	}
	eventsInserted := 0
	for _, ev := range req.Events {
		if strings.TrimSpace(ev.DedupeKey) == "" || strings.TrimSpace(ev.EventType) == "" {
			continue
		}
		if strings.TrimSpace(ev.Payload) == "" {
			ev.Payload = "{}"
		}
		if strings.TrimSpace(ev.Priority) == "" {
			ev.Priority = "NORMAL"
		}
		id, err := s.InsertEvent(ctx, ev)
		if err == nil && id > 0 {
			eventsInserted++
		}
	}
	for k, v := range req.State {
		if strings.TrimSpace(k) == "" {
			continue
		}
		if err := s.UpsertSyncState(ctx, k, v); err != nil {
			return sectionsUpdated, eventsInserted, err
		}
	}
	return sectionsUpdated, eventsInserted, nil
}

func (s *VStudyStore) GetCache(ctx context.Context, section string) (*VStudyCacheEntry, error) {
	sec := normalizeVStudySection(section)
	var payload string
	row := s.db.QueryRowContext(ctx, `SELECT payload, synced_at FROM vstudy_cache WHERE section = $1`, sec)
	syncedAt, ok, err := scanFlexTime(s.isSQLite, row.Scan, &payload)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if !ok {
		syncedAt = time.Time{}
	}
	return &VStudyCacheEntry{
		Section:   sec,
		Payload:   payload,
		SyncedAt:  syncedAt,
		FromCache: true,
	}, nil
}

func (s *VStudyStore) HasAnyCache(ctx context.Context) bool {
	var cnt int
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM vstudy_cache`).Scan(&cnt)
	return cnt > 0
}

func (s *VStudyStore) ListEvents(ctx context.Context, onlyUnnotified bool, limit int) ([]VStudyEvent, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	query := `SELECT id, event_type, dedupe_key, title, body, priority, payload, notified_at, created_at
		FROM vstudy_events`
	if onlyUnnotified {
		query += ` WHERE notified_at IS NULL ORDER BY id ASC LIMIT $1`
	} else {
		query += ` ORDER BY id DESC LIMIT $1`
	}
	rows, err := s.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []VStudyEvent
	for rows.Next() {
		var ev VStudyEvent
		if s.isSQLite {
			var notifiedRaw, createdRaw sql.NullString
			if err := rows.Scan(&ev.ID, &ev.EventType, &ev.DedupeKey, &ev.Title, &ev.Body, &ev.Priority, &ev.Payload, &notifiedRaw, &createdRaw); err != nil {
				continue
			}
			if notifiedRaw.Valid && notifiedRaw.String != "" {
				if t, err := parseDBTime(notifiedRaw.String); err == nil {
					ev.NotifiedAt = &t
				}
			}
			if createdRaw.Valid && createdRaw.String != "" {
				if t, err := parseDBTime(createdRaw.String); err == nil {
					ev.CreatedAt = t
				}
			}
		} else {
			var notifiedAt sql.NullTime
			var createdAt sql.NullTime
			if err := rows.Scan(&ev.ID, &ev.EventType, &ev.DedupeKey, &ev.Title, &ev.Body, &ev.Priority, &ev.Payload, &notifiedAt, &createdAt); err != nil {
				continue
			}
			if notifiedAt.Valid {
				t := notifiedAt.Time
				ev.NotifiedAt = &t
			}
			if createdAt.Valid {
				ev.CreatedAt = createdAt.Time
			}
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (s *VStudyStore) MarkEventNotified(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE vstudy_events SET notified_at = $1 WHERE id = $2`, time.Now().UTC(), id)
	return err
}

func (s *VStudyStore) InsertEvent(ctx context.Context, ev VStudyEvent) (int64, error) {
	if s.isSQLite {
		res, err := s.db.ExecContext(ctx,
			`INSERT OR IGNORE INTO vstudy_events (event_type, dedupe_key, title, body, priority, payload) VALUES ($1, $2, $3, $4, $5, $6)`,
			ev.EventType, ev.DedupeKey, ev.Title, ev.Body, ev.Priority, ev.Payload,
		)
		if err != nil {
			return 0, err
		}
		id, _ := res.LastInsertId()
		return id, nil
	}
	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO vstudy_events (event_type, dedupe_key, title, body, priority, payload)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (dedupe_key) DO NOTHING RETURNING id`,
		ev.EventType, ev.DedupeKey, ev.Title, ev.Body, ev.Priority, ev.Payload,
	).Scan(&id)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return id, err
}

func normalizeVStudySection(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "overview", "today", "daily":
		return "today"
	case "academics", "att", "attendance":
		return "attendance"
	case "schedule", "classes", "timetable":
		return "timetable"
	case "course", "courses", "assignments", "session_plan":
		return "courses"
	case "curriculum", "degree", "core", "elective":
		return "curriculum"
	case "marks", "grades", "cgpa", "results":
		return "results"
	case "fee", "fees", "wallet", "wallets":
		return "fees"
	case "notice", "notices":
		return "notices"
	case "notif", "notifications":
		return "notifications"
	case "od", "on-duty", "onduty":
		return "od"
	case "bus", "transport":
		return "transport"
	case "certs", "certificates", "hostel", "credentials":
		return "credentials"
	case "me", "profile":
		return "profile"
	case "status", "health":
		return "health"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

// VStudyService bridges WingMan with Neon-synced VStudy digests (and optional live gateway).
type VStudyService struct {
	store      *VStudyStore
	assistant  *AssistantService
	loc        *time.Location
	gatewayURL string
	apiKey     string
	httpClient *http.Client
	notifyMu   sync.Mutex
}

func NewVStudyService(store *VStudyStore, assistant *AssistantService, loc *time.Location) *VStudyService {
	if loc == nil {
		loc = time.UTC
	}
	return &VStudyService{
		store:      store,
		assistant:  assistant,
		loc:        loc,
		gatewayURL: strings.TrimRight(strings.TrimSpace(os.Getenv("VSTUDY_GATEWAY_URL")), "/"),
		apiKey:     strings.TrimSpace(os.Getenv("VSTUDY_API_KEY")),
		httpClient: &http.Client{Timeout: 15 * time.Second},
	}
}

// FetchSection retrieves a compact digest JSON from optional live gateway or Neon vstudy_cache.
func (v *VStudyService) FetchSection(ctx context.Context, section, query string) (*VStudyCacheEntry, error) {
	if v == nil || v.store == nil {
		return nil, fmt.Errorf("vstudy store not initialized")
	}
	sec := normalizeVStudySection(section)

	// Optional live HTTP gateway path (used when VSTUDY_GATEWAY_URL is configured).
	if v.gatewayURL != "" {
		var endpoint string
		if strings.HasPrefix(strings.TrimSpace(section), "/api/") || strings.EqualFold(strings.TrimSpace(section), "proxy") {
			proxyPath := strings.TrimSpace(query)
			if strings.HasPrefix(strings.TrimSpace(section), "/api/") {
				proxyPath = strings.TrimSpace(section)
			}
			if strings.HasPrefix(proxyPath, "/api/") {
				endpoint = v.gatewayURL + "/proxy" + proxyPath
			}
		} else if strings.EqualFold(strings.TrimSpace(section), "course") && strings.TrimSpace(query) != "" {
			endpoint = v.gatewayURL + "/vstudy/digest/course/" + url.PathEscape(strings.TrimSpace(query))
		} else {
			endpoint = v.gatewayURL + "/vstudy/digest/" + url.PathEscape(sec)
		}

		if endpoint != "" {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
			if err == nil {
				if v.apiKey != "" {
					req.Header.Set("x-api-key", v.apiKey)
				}
				if resp, err := v.httpClient.Do(req); err == nil {
					defer resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						raw, _ := io.ReadAll(io.LimitReader(resp.Body, 48*1024))
						return &VStudyCacheEntry{
							Section:   sec,
							Payload:   string(raw),
							SyncedAt:  time.Now().UTC(),
							FromCache: false,
						}, nil
					}
				}
			}
		}
	}

	// Primary Neon Postgres vstudy_cache path (works 24/7 even when PC sleeps).
	if strings.EqualFold(strings.TrimSpace(section), "course") && strings.TrimSpace(query) != "" {
		return v.buildCourseSliceFromCache(ctx, query)
	}
	return v.store.GetCache(ctx, sec)
}

func (v *VStudyService) buildCourseSliceFromCache(ctx context.Context, query string) (*VStudyCacheEntry, error) {
	needle := strings.ToLower(strings.TrimSpace(query))
	coursesEntry, err := v.store.GetCache(ctx, "courses")
	if err != nil || coursesEntry == nil {
		return coursesEntry, err
	}
	var cDoc struct {
		Courses           []map[string]interface{} `json:"courses"`
		UnseenEvaluations []interface{}            `json:"unseen_evaluations"`
	}
	_ = json.Unmarshal([]byte(coursesEntry.Payload), &cDoc)

	var matchedCourse map[string]interface{}
	for _, c := range cDoc.Courses {
		hay := strings.ToLower(fmt.Sprintf("%v %v %v", c["course_code"], c["offering_code"], c["course_name"]))
		if strings.Contains(hay, needle) {
			matchedCourse = c
			break
		}
	}
	if matchedCourse == nil {
		return coursesEntry, nil
	}

	var matchedAtt interface{}
	if attEntry, err := v.store.GetCache(ctx, "attendance"); err == nil && attEntry != nil {
		var aDoc struct {
			Cycles []struct {
				Courses []map[string]interface{} `json:"courses"`
			} `json:"cycles"`
		}
		_ = json.Unmarshal([]byte(attEntry.Payload), &aDoc)
		oid := fmt.Sprint(matchedCourse["offering_id"])
		for _, cyc := range aDoc.Cycles {
			for _, ac := range cyc.Courses {
				if fmt.Sprint(ac["offering_id"]) == oid {
					matchedAtt = ac
					break
				}
			}
		}
	}

	outBytes, _ := json.Marshal(map[string]interface{}{
		"course":     matchedCourse,
		"attendance": matchedAtt,
	})
	return &VStudyCacheEntry{
		Section:   "course",
		Payload:   string(outBytes),
		SyncedAt:  coursesEntry.SyncedAt,
		FromCache: true,
	}, nil
}

func formatSyncAge(syncedAt time.Time, loc *time.Location) string {
	if syncedAt.IsZero() {
		return ""
	}
	diff := time.Since(syncedAt)
	if diff < 2*time.Minute {
		return "synced just now"
	}
	if diff < time.Hour {
		return fmt.Sprintf("synced %dm ago", int(diff.Minutes()))
	}
	if diff < 24*time.Hour {
		return fmt.Sprintf("synced %s", syncedAt.In(loc).Format("3:04 PM"))
	}
	return fmt.Sprintf("synced %s", syncedAt.In(loc).Format("02 Jan, 3:04 PM"))
}

// TryFastCommand answers clear, single-intent college portal queries directly from Neon without LLM quota.
func (v *VStudyService) TryFastCommand(ctx context.Context, text string, nowLocal time.Time) (string, bool) {
	if v == nil || v.store == nil {
		return "", false
	}
	u := strings.ToLower(strings.TrimSpace(text))
	u = strings.TrimRight(u, ".!? ")
	if u == "" || len(u) > 70 {
		return "", false
	}
	// Do not hijack reasoning / conditional / scheduling questions from the AI model.
	for _, complexCue := range []string{"?", "should i", "can i", "bunk", "skip", "compare", "explain", "summarize", "remind", "schedule", "add "} {
		if strings.Contains(u, complexCue) {
			return "", false
		}
	}

	switch {
	case u == "my attendance" || u == "attendance" || u == "check attendance" || u == "college attendance":
		return v.formatAttendanceReply(ctx), true
	case u == "today classes" || u == "today's classes" || u == "todays classes" || u == "college timetable" || u == "class timetable" || u == "my classes":
		return v.formatDayClassesReply(ctx, false, nowLocal), true
	case u == "tomorrow classes" || u == "tomorrow's classes" || u == "tomorrows classes":
		return v.formatDayClassesReply(ctx, true, nowLocal), true
	case u == "my fees" || u == "fees" || u == "fees due" || u == "due fees" || u == "wallet" || u == "wallet balance":
		return v.formatFeesReply(ctx), true
	case u == "college notices" || u == "notices" || u == "latest notices":
		return v.formatNoticesReply(ctx), true
	case u == "my od" || u == "od status" || u == "od requests":
		return v.formatODReply(ctx), true
	case u == "my results" || u == "my cgpa" || u == "cgpa" || u == "my grades":
		return v.formatResultsReply(ctx), true
	case u == "my exams" || u == "exam schedule" || u == "upcoming exams":
		return v.formatExamsReply(ctx), true
	case u == "my bus" || u == "bus status" || u == "bus location" || u == "bus pass":
		return v.formatTransportReply(ctx), true
	case u == "pending assignments" || u == "my assignments" || u == "assignments":
		return v.formatAssignmentsReply(ctx), true
	case u == "curriculum" || u == "my curriculum" || u == "degree progress" || u == "course progress" || u == "pending courses" || u == "completed courses":
		return v.formatCurriculumReply(ctx, ""), true
	case u == "program core" || u == "program elective" || u == "program electives" || u == "university core" || u == "university elective" || u == "university electives":
		return v.formatCurriculumReply(ctx, u), true
	case u == "vstudy status" || u == "vstudy health":
		return v.formatHealthReply(ctx), true
	}
	return "", false
}

func (v *VStudyService) missingCacheMsg(section string) string {
	return fmt.Sprintf("📚 No VStudy *%s* data synced yet. Ensure `main.py` is running on your PC with `DATABASE_URL` configured.", section)
}

func (v *VStudyService) formatAttendanceReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "attendance", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("attendance")
	}
	var doc struct {
		OverallAvg float64 `json:"overall_average_percentage"`
		Cycles     []struct {
			CycleName string `json:"cycle_name"`
			Courses   []struct {
				CourseCode string  `json:"course_code"`
				CourseName string  `json:"course_name"`
				Pct        float64 `json:"attendance_percentage"`
				Present    *int    `json:"present_sessions"`
				Total      *int    `json:"total_sessions"`
				Risk       string  `json:"risk"`
				CanMiss80  int     `json:"can_miss_80"`
				Need80     int     `json:"need_for_80"`
			} `json:"courses"`
		} `json:"cycles"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy attendance data."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "📊 *VStudy Attendance* (Min: *80%%* | Avg: *%.1f%%*)\n", doc.OverallAvg)
	for _, cyc := range doc.Cycles {
		if len(cyc.Courses) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n*%s*\n", cyc.CycleName)
		for _, c := range cyc.Courses {
			badge := "✅"
			if c.Risk == "CRITICAL" {
				badge = "🔴"
			} else if c.Risk == "WARNING" {
				badge = "🟡"
			}
			counts := ""
			if c.Present != nil && c.Total != nil {
				counts = fmt.Sprintf(" (%d/%d)", *c.Present, *c.Total)
			}
			hint := ""
			if c.Need80 > 0 {
				hint = fmt.Sprintf(" — need %d for 80%%", c.Need80)
			} else if c.CanMiss80 > 0 {
				hint = fmt.Sprintf(" — can miss %d", c.CanMiss80)
			}
			name := c.CourseName
			if name == "" {
				name = c.CourseCode
			}
			fmt.Fprintf(&b, "%s *%s* %.1f%%%s%s\n", badge, name, c.Pct, counts, hint)
		}
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatCurriculumReply(ctx context.Context, filter string) string {
	entry, err := v.FetchSection(ctx, "curriculum", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("curriculum")
	}
	type currCourse struct {
		Code    string      `json:"code"`
		Name    string      `json:"name"`
		Credits interface{} `json:"credits"`
		Grade   string      `json:"grade"`
	}
	var doc struct {
		ProgramName     string      `json:"program_name"`
		RegulationYear  interface{} `json:"regulation_year"`
		CGPA            interface{} `json:"cgpa"`
		CreditsEarned   interface{} `json:"credits_earned"`
		CreditsRequired interface{} `json:"credits_required"`
		Categories      []struct {
			Key               string       `json:"key"`
			Title             string       `json:"title"`
			RequiredCourses   int          `json:"required_courses"`
			CompletedCount    int          `json:"completed_count"`
			InProgressCount   int          `json:"in_progress_count"`
			RemainingRequired int          `json:"remaining_required"`
			PoolTotal         int          `json:"pool_total"`
			CGPA              interface{}  `json:"cgpa"`
			Completed         []currCourse `json:"completed"`
			InProgress        []currCourse `json:"in_progress"`
			Pending           []currCourse `json:"pending"`
		} `json:"categories"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy curriculum data."
	}

	var b strings.Builder
	fmt.Fprintf(&b, "🎓 *%s* (Reg %v)\n• Credits: *%v / %v* | CGPA: *%v*\n",
		doc.ProgramName, doc.RegulationYear, doc.CreditsEarned, doc.CreditsRequired, doc.CGPA)

	cleanFilter := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(filter)), "s")
	for _, cat := range doc.Categories {
		if cleanFilter != "" && !strings.Contains(strings.ToLower(cat.Title), cleanFilter) && !strings.Contains(strings.ToLower(cat.Key), strings.ReplaceAll(cleanFilter, " ", "_")) {
			continue
		}
		cgpaTxt := ""
		if cat.CGPA != nil {
			cgpaTxt = fmt.Sprintf(" | CGPA %v", cat.CGPA)
		}
		fmt.Fprintf(&b, "\n*%s* — *%d/%d* done (%d in progress, %d left to finish)%s\n",
			cat.Title, cat.CompletedCount, cat.RequiredCourses, cat.InProgressCount, cat.RemainingRequired, cgpaTxt)

		if len(cat.Completed) > 0 {
			var compCodes []string
			for _, c := range cat.Completed {
				if c.Grade != "" {
					compCodes = append(compCodes, fmt.Sprintf("%s (%s)", c.Code, c.Grade))
				} else {
					compCodes = append(compCodes, c.Code)
				}
			}
			fmt.Fprintf(&b, "• ✅ Completed: %s\n", strings.Join(compCodes, ", "))
		}
		if len(cat.InProgress) > 0 {
			var ipCodes []string
			for _, c := range cat.InProgress {
				ipCodes = append(ipCodes, c.Code)
			}
			fmt.Fprintf(&b, "• ⏳ In Progress: %s\n", strings.Join(ipCodes, ", "))
		}
		if len(cat.Pending) > 0 {
			limit := 6
			if cleanFilter != "" {
				limit = 15
			}
			var pendItems []string
			for i, c := range cat.Pending {
				if i >= limit {
					pendItems = append(pendItems, fmt.Sprintf("+%d more", len(cat.Pending)-limit))
					break
				}
				if cleanFilter != "" {
					pendItems = append(pendItems, fmt.Sprintf("%s %s", c.Code, c.Name))
				} else {
					pendItems = append(pendItems, c.Code)
				}
			}
			if cleanFilter != "" {
				fmt.Fprintf(&b, "• 📋 Pending Pool (%d total):\n  - %s\n", len(cat.Pending), strings.Join(pendItems, "\n  - "))
			} else {
				fmt.Fprintf(&b, "• 📋 Pending (%d in pool): %s\n", len(cat.Pending), strings.Join(pendItems, ", "))
			}
		}
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatDayClassesReply(ctx context.Context, tomorrow bool, nowLocal time.Time) string {
	entry, err := v.FetchSection(ctx, "timetable", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("timetable")
	}
	type dayBlock struct {
		Date      string   `json:"date"`
		Day       string   `json:"day"`
		IsHoliday bool     `json:"is_holiday"`
		Holidays  []string `json:"holidays"`
		Classes   []struct {
			Slot      string `json:"slot"`
			StartTime string `json:"start_time"`
			EndTime   string `json:"end_time"`
			Courses   []struct {
				CourseCode string   `json:"course_code"`
				CourseName string   `json:"course_name"`
				Faculty    []string `json:"faculty"`
			} `json:"courses"`
		} `json:"classes"`
	}
	var doc struct {
		Today    dayBlock `json:"today"`
		Tomorrow dayBlock `json:"tomorrow"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy timetable data."
	}
	blk := doc.Today
	label := "Today's Classes"
	if tomorrow {
		blk = doc.Tomorrow
		label = "Tomorrow's Classes"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "🎓 *%s* — %s (%s)\n", label, blk.Day, blk.Date)
	if blk.IsHoliday {
		fmt.Fprintf(&b, "\n🎉 Holiday: *%s*", strings.Join(blk.Holidays, ", "))
	} else if len(blk.Classes) == 0 {
		b.WriteString("\nNo scheduled classes.")
	} else {
		b.WriteString("\n")
		for _, cl := range blk.Classes {
			var names []string
			for _, c := range cl.Courses {
				txt := c.CourseName
				if c.CourseCode != "" {
					txt = c.CourseCode + " " + c.CourseName
				}
				if len(c.Faculty) > 0 {
					txt += " (" + strings.Join(c.Faculty, ", ") + ")"
				}
				names = append(names, txt)
			}
			fmt.Fprintf(&b, "• *%s–%s* [%s] %s\n", cl.StartTime, cl.EndTime, cl.Slot, strings.Join(names, "; "))
		}
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatFeesReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "fees", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("fees")
	}
	var doc struct {
		DueCount    int `json:"due_count"`
		PendingFees []struct {
			FeeName   string      `json:"fee_name"`
			Cycle     string      `json:"cycle"`
			DueAmount interface{} `json:"due_amount"`
			Status    string      `json:"status"`
			DueDate   string      `json:"due_date"`
		} `json:"pending_fees"`
		Wallets struct {
			FoodAvailable bool        `json:"food_available"`
			FoodBalance   interface{} `json:"food_balance"`
		} `json:"wallets"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy fees data."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "💳 *VStudy Fees & Wallet*\n• Due items: *%d*\n", doc.DueCount)
	if doc.Wallets.FoodAvailable {
		fmt.Fprintf(&b, "• Food Wallet: *₹%v*\n", doc.Wallets.FoodBalance)
	}
	for i, f := range doc.PendingFees {
		if i >= 6 {
			break
		}
		dueStr := ""
		if f.DueDate != "" {
			dueStr = " (due " + f.DueDate + ")"
		}
		fmt.Fprintf(&b, "• %s [%s]: *₹%v* — %s%s\n", f.FeeName, f.Cycle, f.DueAmount, f.Status, dueStr)
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatNoticesReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "notices", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("notices")
	}
	var doc struct {
		Notices []struct {
			Title       string `json:"title"`
			Body        string `json:"body"`
			Author      string `json:"author"`
			PublishedAt string `json:"published_at"`
		} `json:"notices"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy notices."
	}
	if len(doc.Notices) == 0 {
		return "📢 No notices found."
	}
	var b strings.Builder
	b.WriteString("📢 *Latest College Notices:*\n")
	for i, n := range doc.Notices {
		if i >= 5 {
			break
		}
		dateTag := n.PublishedAt
		if len(dateTag) >= 10 {
			dateTag = dateTag[:10]
		}
		fmt.Fprintf(&b, "\n• *%s* (%s)\n  %s\n", n.Title, dateTag, n.Body)
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatODReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "od", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("od")
	}
	var doc struct {
		TodayCheckin struct {
			Date          string `json:"date"`
			HasApprovedOD bool   `json:"has_approved_od"`
			Granted       bool   `json:"granted"`
		} `json:"today_checkin"`
		Requests []struct {
			FromDate string `json:"from_date"`
			ToDate   string `json:"to_date"`
			Status   string `json:"status"`
			Reason   string `json:"reason"`
		} `json:"requests"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy OD data."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "📝 *On-Duty (OD) Status*\n• Today (%s): approved=%v, granted=%v\n",
		doc.TodayCheckin.Date, doc.TodayCheckin.HasApprovedOD, doc.TodayCheckin.Granted)
	for i, r := range doc.Requests {
		if i >= 5 {
			break
		}
		fmt.Fprintf(&b, "• *[%s]* %s → %s — %s\n", r.Status, r.FromDate, r.ToDate, r.Reason)
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatResultsReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "results", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("results")
	}
	var doc struct {
		CGPA            interface{} `json:"cgpa"`
		CreditsEarned   interface{} `json:"credits_earned"`
		CreditsRequired interface{} `json:"credits_required"`
		ArrearCourses   []struct {
			Code string `json:"code"`
			Name string `json:"name"`
		} `json:"arrear_courses"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy results."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "🎓 *Academic Results*\n• CGPA: *%v*\n• Credits: *%v / %v*\n• Arrear courses listed: *%d*",
		doc.CGPA, doc.CreditsEarned, doc.CreditsRequired, len(doc.ArrearCourses))
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatExamsReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "timetable", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("timetable")
	}
	var doc struct {
		UpcomingExams []struct {
			Title      string `json:"title"`
			Date       string `json:"date"`
			StartTime  string `json:"start_time"`
			EndTime    string `json:"end_time"`
			CourseCode string `json:"course_code"`
			CourseName string `json:"course_name"`
			Slot       string `json:"slot"`
		} `json:"upcoming_exams"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy exam schedule."
	}
	if len(doc.UpcomingExams) == 0 {
		return "📝 No upcoming exams scheduled in VStudy."
	}
	var b strings.Builder
	b.WriteString("📝 *Upcoming Exams:*\n")
	for _, ex := range doc.UpcomingExams {
		subject := ex.CourseName
		if subject == "" {
			subject = ex.Slot
		}
		if ex.CourseCode != "" {
			subject = ex.CourseCode + " " + subject
		}
		fmt.Fprintf(&b, "• *%s* %s–%s — %s (%s)\n", ex.Date, ex.StartTime, ex.EndTime, ex.Title, subject)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatTransportReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "transport", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("transport")
	}
	var doc struct {
		Message   string `json:"message"`
		PassColor struct {
			Day   string `json:"day"`
			Label string `json:"label"`
		} `json:"pass_daily_color"`
		MatchedVehicles []struct {
			BusNumber     interface{} `json:"bus_number"`
			VehicleNumber string      `json:"vehicle_number"`
			Speed         interface{} `json:"speed"`
			FixTime       string      `json:"fix_time_text"`
			MapsURL       string      `json:"maps_url"`
		} `json:"matched_vehicles"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy transport data."
	}
	var b strings.Builder
	b.WriteString("🚌 *College Transport*\n")
	if doc.PassColor.Label != "" {
		fmt.Fprintf(&b, "• Daily Pass Color (%s): *%s*\n", doc.PassColor.Day, doc.PassColor.Label)
	}
	if doc.Message != "" {
		fmt.Fprintf(&b, "• Status: %s\n", doc.Message)
	}
	for _, mv := range doc.MatchedVehicles {
		fmt.Fprintf(&b, "• Bus *%v* (%s) — %v km/h @ %s\n  %s\n", mv.BusNumber, mv.VehicleNumber, mv.Speed, mv.FixTime, mv.MapsURL)
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatAssignmentsReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "courses", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("courses")
	}
	var doc struct {
		Courses []struct {
			CourseCode string `json:"course_code"`
			CourseName string `json:"course_name"`
			Plan       struct {
				PendingAssignments []struct {
					SessionNumber interface{} `json:"session_number"`
					Date          string      `json:"date"`
					Label         string      `json:"label"`
				} `json:"pending_assignments"`
			} `json:"plan"`
		} `json:"courses"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return "⚠️ Could not parse VStudy course assignments."
	}
	var b strings.Builder
	total := 0
	b.WriteString("📚 *Pending Coursework & Assignments:*\n")
	for _, c := range doc.Courses {
		if len(c.Plan.PendingAssignments) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n*%s — %s*\n", c.CourseCode, c.CourseName)
		for i, a := range c.Plan.PendingAssignments {
			if i >= 4 {
				break
			}
			total++
			fmt.Fprintf(&b, "• [S%v %s] %s\n", a.SessionNumber, a.Date, a.Label)
		}
	}
	if total == 0 {
		return "✅ No pending assignments found in your active course session plans."
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "\n_%s_", age)
	}
	return strings.TrimSpace(b.String())
}

func (v *VStudyService) formatHealthReply(ctx context.Context) string {
	entry, err := v.FetchSection(ctx, "health", "")
	if err != nil || entry == nil {
		return v.missingCacheMsg("health")
	}
	var doc struct {
		Authenticated bool   `json:"authenticated"`
		NeedsRelogin  bool   `json:"needs_relogin"`
		LastError     string `json:"last_error"`
	}
	_ = json.Unmarshal([]byte(entry.Payload), &doc)
	status := "🟢 Connected & Synced"
	if doc.NeedsRelogin || !doc.Authenticated {
		status = "🔴 Needs Re-login (`python login.py`)"
	}
	msg := fmt.Sprintf("🔌 *VStudy Gateway Sync*\n• Status: %s", status)
	if doc.LastError != "" {
		msg += "\n• Note: " + doc.LastError
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		msg += fmt.Sprintf("\n• Last Update: _%s_", age)
	}
	return msg
}

// FormatCollegeBriefingBlock returns a compact morning briefing block if VStudy data exists.
func (v *VStudyService) FormatCollegeBriefingBlock(ctx context.Context, nowLocal time.Time) string {
	if v == nil || v.store == nil {
		return ""
	}
	entry, err := v.FetchSection(ctx, "today", "")
	if err != nil || entry == nil {
		return ""
	}
	var doc struct {
		Today struct {
			IsHoliday bool     `json:"is_holiday"`
			Holidays  []string `json:"holidays"`
			Classes   []struct {
				StartTime string `json:"start_time"`
				EndTime   string `json:"end_time"`
				Courses   []struct {
					CourseCode string `json:"course_code"`
					CourseName string `json:"course_name"`
				} `json:"courses"`
			} `json:"classes"`
		} `json:"today"`
		UpcomingExams []struct {
			Title      string `json:"title"`
			Date       string `json:"date"`
			CourseCode string `json:"course_code"`
		} `json:"upcoming_exams"`
		Attendance struct {
			OverallAvg    float64 `json:"overall_average_percentage"`
			AtRiskCourses []struct {
				CourseCode string  `json:"course_code"`
				Pct        float64 `json:"percentage"`
				Risk       string  `json:"risk"`
			} `json:"at_risk_courses"`
		} `json:"attendance"`
		FeesDueCount        int `json:"fees_due_count"`
		UnreadNotifications int `json:"unread_notifications"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return ""
	}

	var b strings.Builder
	b.WriteString("*College Today (VStudy):*\n")
	if doc.Today.IsHoliday {
		fmt.Fprintf(&b, "• 🎉 Holiday: %s\n", strings.Join(doc.Today.Holidays, ", "))
	} else if len(doc.Today.Classes) == 0 {
		b.WriteString("• No classes scheduled today\n")
	} else {
		for _, cl := range doc.Today.Classes {
			var names []string
			for _, c := range cl.Courses {
				if c.CourseCode != "" {
					names = append(names, c.CourseCode)
				} else {
					names = append(names, c.CourseName)
				}
			}
			fmt.Fprintf(&b, "• %s–%s — %s\n", cl.StartTime, cl.EndTime, strings.Join(names, ", "))
		}
	}
	if doc.Attendance.OverallAvg > 0 {
		fmt.Fprintf(&b, "• Attendance Avg: *%.1f%%*", doc.Attendance.OverallAvg)
		if len(doc.Attendance.AtRiskCourses) > 0 {
			var risks []string
			for _, ar := range doc.Attendance.AtRiskCourses {
				risks = append(risks, fmt.Sprintf("%s %.0f%%", ar.CourseCode, ar.Pct))
			}
			fmt.Fprintf(&b, " (⚠️ %s)", strings.Join(risks, ", "))
		}
		b.WriteString("\n")
	}
	if doc.FeesDueCount > 0 {
		fmt.Fprintf(&b, "• Pending Fee Dues: *%d*\n", doc.FeesDueCount)
	}
	for _, ex := range doc.UpcomingExams {
		if ex.Date != "" && ex.Date >= nowLocal.Format("2006-01-02") && ex.Date <= nowLocal.AddDate(0, 0, 7).Format("2006-01-02") {
			fmt.Fprintf(&b, "• 📝 Exam %s: %s (%s)\n", ex.Date, ex.Title, ex.CourseCode)
		}
	}
	if age := formatSyncAge(entry.SyncedAt, v.loc); age != "" {
		fmt.Fprintf(&b, "_VStudy %s_", age)
	}
	return strings.TrimSpace(b.String())
}

// DispatchPendingEvents sends WhatsApp alerts via WingMan for un-notified VStudy events and
// syncs upcoming VStudy exams into ai_reminders.
func (v *VStudyService) DispatchPendingEvents(ctx context.Context) int {
	if v == nil || v.store == nil || v.assistant == nil || len(v.assistant.cfg.AllowedPhones) == 0 {
		return 0
	}
	v.notifyMu.Lock()
	defer v.notifyMu.Unlock()

	primaryPhone := v.assistant.cfg.AllowedPhones[0]
	v.syncUpcomingExamReminders(ctx, primaryPhone)

	events, err := v.store.ListEvents(ctx, true, 15)
	if err != nil || len(events) == 0 {
		return 0
	}
	if v.assistant.store != nil && v.assistant.store.IsGlobalDNDActive(primaryPhone, time.Now()) {
		return 0
	}
	wm := v.assistant.findConnectedInstance()
	if wm == nil || wm.IsReadOnly() {
		return 0
	}

	sent := 0
	for _, ev := range events {
		icon := "🎓"
		if ev.Priority == "HIGH" {
			icon = "🚨"
		} else if ev.EventType == "NEW_NOTICE" {
			icon = "📢"
		} else if ev.EventType == "FEE_DUE" {
			icon = "💳"
		}
		msg := fmt.Sprintf("%s *VStudy Update*\n*%s*", icon, ev.Title)
		if strings.TrimSpace(ev.Body) != "" {
			msg += "\n" + strings.TrimSpace(ev.Body)
		}
		if _, err := wm.SendTextMessage(primaryPhone, msg); err != nil {
			fmt.Printf("[VSTUDY] Failed to send alert #%d: %v\n", ev.ID, err)
			continue
		}
		_ = v.store.MarkEventNotified(ctx, ev.ID)
		v.assistant.evaluateWorkflowTriggersForEvent(ctx, wm, []string{"VSTUDY_EVENT"}, primaryPhone, ev.EventType+" "+ev.Title+" "+ev.Body)
		sent++
	}
	return sent
}

func (v *VStudyService) syncUpcomingExamReminders(ctx context.Context, phone string) {
	if v.assistant == nil || v.assistant.store == nil {
		return
	}
	entry, err := v.store.GetCache(ctx, "timetable")
	if err != nil || entry == nil {
		return
	}
	var doc struct {
		UpcomingExams []struct {
			Title      string `json:"title"`
			Date       string `json:"date"`
			StartTime  string `json:"start_time"`
			CourseCode string `json:"course_code"`
			CourseName string `json:"course_name"`
			Slot       string `json:"slot"`
		} `json:"upcoming_exams"`
	}
	if err := json.Unmarshal([]byte(entry.Payload), &doc); err != nil {
		return
	}
	nowLocal := time.Now().In(v.loc)
	for _, ex := range doc.UpcomingExams {
		if ex.Date == "" {
			continue
		}
		startTime := ex.StartTime
		if startTime == "" {
			startTime = "09:00"
		}
		examStart, err := time.ParseInLocation("2006-01-02 15:04", ex.Date+" "+startTime, v.loc)
		if err != nil {
			continue
		}
		if examStart.Before(nowLocal) || examStart.After(nowLocal.AddDate(0, 0, 14)) {
			continue
		}
		subject := strings.TrimSpace(ex.CourseCode + " " + ex.CourseName)
		if subject == "" {
			subject = ex.Slot
		}
		title := fmt.Sprintf("VStudy Exam: %s (%s)", ex.Title, subject)
		remindAt := examStart.Add(-12 * time.Hour)
		if remindAt.Before(nowLocal.Add(5 * time.Minute)) {
			remindAt = examStart.Add(-1 * time.Hour)
		}
		if remindAt.Before(nowLocal.Add(2 * time.Minute)) {
			continue
		}
		_, _, _ = v.assistant.store.CreateSchedule(ctx, CreateScheduleParams{
			Phone:        phone,
			Title:        title,
			ItemType:     "MEETING",
			ScheduleFrom: &examStart,
			RemindAt:     remindAt,
			Recurrence:   "NONE",
			Status:       "PENDING",
			MaxRepeats:   1,
		})
	}
}

func hasVStudyQueryAction(actions []AIAction) bool {
	for _, act := range actions {
		if strings.EqualFold(strings.TrimSpace(act.Type), "query_vstudy") {
			return true
		}
	}
	return false
}

func (a *AssistantService) resolveVStudyQueryContext(ctx context.Context, actions []AIAction) string {
	if a.vstudy == nil {
		return ""
	}
	var sections []string
	seen := make(map[string]bool)
	var b strings.Builder
	for _, act := range actions {
		if !strings.EqualFold(strings.TrimSpace(act.Type), "query_vstudy") {
			continue
		}
		sec := act.Target
		if sec == "" {
			sec = "today"
		}
		key := sec + "|" + strings.ToLower(strings.TrimSpace(act.TitleMatch))
		if seen[key] {
			continue
		}
		seen[key] = true
		entry, err := a.vstudy.FetchSection(ctx, sec, act.TitleMatch)
		if err != nil || entry == nil {
			continue
		}
		sections = append(sections, entry.Section)
		fmt.Fprintf(&b, "[section=%s synced_at=%s]\n%s\n\n", entry.Section, entry.SyncedAt.In(a.cfg.Location).Format("2006-01-02 15:04"), entry.Payload)
		if len(sections) >= 3 {
			break
		}
	}
	return strings.TrimSpace(b.String())
}

func (a *AssistantService) preloadVStudyContext(ctx context.Context, userText string) string {
	if a.vstudy == nil {
		return ""
	}
	lower := strings.ToLower(userText)
	var wanted []string
	add := func(sec string) {
		for _, s := range wanted {
			if s == sec {
				return
			}
		}
		wanted = append(wanted, sec)
	}

	if strings.Contains(lower, "attendance") || strings.Contains(lower, "bunk") || strings.Contains(lower, "skip class") || strings.Contains(lower, "75%") || strings.Contains(lower, "80%") {
		add("attendance")
	}
	if strings.Contains(lower, "curriculum") || strings.Contains(lower, "program core") || strings.Contains(lower, "program elective") || strings.Contains(lower, "university core") || strings.Contains(lower, "university elective") || strings.Contains(lower, "pending course") || strings.Contains(lower, "completed course") || strings.Contains(lower, "aids") || strings.Contains(lower, "degree") || strings.Contains(lower, "credits left") {
		add("curriculum")
	}
	if strings.Contains(lower, "timetable") || strings.Contains(lower, "classes") || strings.Contains(lower, "next class") || strings.Contains(lower, "holiday") || strings.Contains(lower, "exam") || strings.Contains(lower, "hall ticket") {
		add("timetable")
	}
	if strings.Contains(lower, "assignment") || strings.Contains(lower, "session plan") || strings.Contains(lower, "course") || strings.Contains(lower, "syllabus") || strings.Contains(lower, "vquest") {
		add("courses")
	}
	if strings.Contains(lower, "cgpa") || strings.Contains(lower, "sgpa") || strings.Contains(lower, "result") || strings.Contains(lower, "grade") || strings.Contains(lower, "marks") || strings.Contains(lower, "arrear") || strings.Contains(lower, "reval") {
		add("results")
	}
	if strings.Contains(lower, "fee") || strings.Contains(lower, "wallet") || strings.Contains(lower, "vstay") || strings.Contains(lower, "food balance") {
		add("fees")
	}
	if strings.Contains(lower, "notice") || strings.Contains(lower, "circular") {
		add("notices")
	}
	if strings.Contains(lower, "od ") || strings.HasSuffix(lower, " od") || strings.Contains(lower, "on-duty") || strings.Contains(lower, "on duty") {
		add("od")
	}
	if strings.Contains(lower, "bus") || strings.Contains(lower, "transport") || strings.Contains(lower, "pass color") {
		add("transport")
	}
	if len(wanted) == 0 && (strings.Contains(lower, "vstudy") || strings.Contains(lower, "college") || strings.Contains(lower, "saveetha") || strings.Contains(lower, "semester")) {
		add("today")
	}
	if len(wanted) == 0 {
		return ""
	}

	var b strings.Builder
	for i, sec := range wanted {
		if i >= 2 {
			break
		}
		entry, err := a.vstudy.FetchSection(ctx, sec, "")
		if err != nil || entry == nil {
			continue
		}
		fmt.Fprintf(&b, "[section=%s synced_at=%s]\n%s\n\n", entry.Section, entry.SyncedAt.In(a.cfg.Location).Format("2006-01-02 15:04"), entry.Payload)
	}
	return strings.TrimSpace(b.String())
}
