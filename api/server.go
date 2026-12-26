package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/joho/godotenv"
	_ "modernc.org/sqlite"
	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// ==========================================
// WhatsApp Instance Manager
// ==========================================

type WhatsAppManager struct {
	client       *whatsmeow.Client
	mu           sync.RWMutex
	currentQR    string
	currentRawQR string
	status       string // DISCONNECTED, CONNECTING, QR_READY, CONNECTED
	instanceName string
	connectedJID string
	startTime    time.Time
	isStarting   bool
	readOnly     bool
	im           *InstanceManager
	apiKey       string
}

func (wm *WhatsAppManager) IsReadOnly() bool {
	if wm == nil {
		return false
	}
	wm.mu.RLock()
	ro := wm.readOnly
	wm.mu.RUnlock()
	if ro {
		return true
	}
	if wm.im != nil && wm.im.monitor != nil {
		return wm.im.monitor.IsReadOnlyName(wm.instanceName)
	}
	return false
}

type InstanceManager struct {
	instances     map[string]*WhatsAppManager
	mu            sync.RWMutex
	db            *sql.DB
	container     *sqlstore.Container
	assistant     *AssistantService
	monitor       *MonitorService
	readOnlyNames map[string]bool
	isSQLite      bool
}

func resolveDatabaseConfig(dbURL string) (driver string, dsn string, isSQLite bool) {
	trimmed := strings.TrimSpace(dbURL)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "postgres://") || strings.HasPrefix(lower, "postgresql://") {
		// Use pgx simple_protocol so Neon/PgBouncer transaction pooling never fails
		// with "unnamed prepared statement does not exist" or bind-parameter mismatches.
		if !strings.Contains(lower, "default_query_exec_mode=") {
			sep := "?"
			if strings.Contains(trimmed, "?") {
				sep = "&"
			}
			trimmed += sep + "default_query_exec_mode=simple_protocol"
		}
		return "pgx", trimmed, false
	}

	path := trimmed
	if strings.HasPrefix(lower, "sqlite://") {
		path = trimmed[len("sqlite://"):]
	}
	if !strings.HasPrefix(strings.ToLower(path), "file:") {
		path = "file:" + path
	}
	if !strings.Contains(path, "_pragma=") {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		path += sep + "_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"
	}
	return "sqlite", path, true
}

func NewInstanceManager(dbURL string) (*InstanceManager, error) {
	driver, dsn, isSQLite := resolveDatabaseConfig(dbURL)
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}
	if isSQLite {
		db.SetMaxOpenConns(1)
		_, _ = db.Exec(`PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;`)
	} else {
		db.SetMaxOpenConns(5)
		db.SetMaxIdleConns(2)
		db.SetConnMaxIdleTime(2 * time.Minute)
	}

	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS wa_instances (
		name VARCHAR(255) PRIMARY KEY,
		jid VARCHAR(255) NOT NULL,
		api_key VARCHAR(255),
		read_only BOOLEAN NOT NULL DEFAULT FALSE,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	)`)
	if err != nil {
		return nil, fmt.Errorf("failed to create instances table: %w", err)
	}
	if !isSQLite {
		_, _ = db.Exec(`ALTER TABLE wa_instances ADD COLUMN IF NOT EXISTS api_key VARCHAR(255)`)
		_, _ = db.Exec(`ALTER TABLE wa_instances ADD COLUMN IF NOT EXISTS read_only BOOLEAN NOT NULL DEFAULT FALSE`)
	} else {
		_, _ = db.Exec(`ALTER TABLE wa_instances ADD COLUMN read_only BOOLEAN NOT NULL DEFAULT FALSE`)
	}

	logPK := "SERIAL PRIMARY KEY"
	if isSQLite {
		logPK = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	_, err = db.Exec(fmt.Sprintf(`CREATE TABLE IF NOT EXISTS wa_message_logs (
		id %s,
		instance_name VARCHAR(255),
		recipient VARCHAR(255),
		message TEXT,
		status VARCHAR(50),
		message_id VARCHAR(255),
		timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	)`, logPK))
	if err != nil {
		return nil, fmt.Errorf("failed to create logs table: %w", err)
	}

	dialect := "sqlite"
	if !isSQLite {
		dialect = "postgres"
	}
	dbLog := waLog.Stdout("WhatsApp-Store", "WARN", true)
	container := sqlstore.NewWithDB(db, dialect, dbLog)
	if err := container.Upgrade(context.Background()); err != nil {
		return nil, fmt.Errorf("failed to create whatsmeow store: %w", err)
	}

	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_CHROME.Enum()
	store.DeviceProps.Os = proto.String("Chrome (Windows)")
	store.DeviceProps.RequireFullSync = proto.Bool(false)
	store.DeviceProps.HistorySyncConfig = &waCompanionReg.DeviceProps_HistorySyncConfig{
		FullSyncDaysLimit:   proto.Uint32(0),
		FullSyncSizeMbLimit: proto.Uint32(0),
		StorageQuotaMb:      proto.Uint32(0),
	}

	return &InstanceManager{
		instances:     make(map[string]*WhatsAppManager),
		db:            db,
		container:     container,
		readOnlyNames: parseReadOnlyInstanceSet(os.Getenv("READONLY_INSTANCES")),
		isSQLite:      isSQLite,
	}, nil
}

func (im *InstanceManager) isReadOnlyName(name string) bool {
	if im != nil && im.readOnlyNames != nil {
		return im.readOnlyNames[strings.ToLower(strings.TrimSpace(name))]
	}
	return strings.EqualFold(strings.TrimSpace(name), "Bhuvi")
}

func (im *InstanceManager) LoadInstances() error {
	type savedInstance struct {
		name     string
		jid      string
		apiKey   string
		readOnly bool
	}

	rows, err := im.db.Query("SELECT name, jid, api_key, COALESCE(read_only, FALSE) FROM wa_instances")
	if err != nil {
		return err
	}

	var saved []savedInstance
	for rows.Next() {
		var name, jid string
		var apiKey sql.NullString
		var ro bool
		if err := rows.Scan(&name, &jid, &apiKey, &ro); err != nil {
			continue
		}
		saved = append(saved, savedInstance{name: name, jid: jid, apiKey: apiKey.String, readOnly: ro || im.isReadOnlyName(name)})
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	mainMonitorEnabled := strings.EqualFold(strings.TrimSpace(os.Getenv("MAIN_ACCOUNT_MONITOR_ENABLED")), "true")
	for _, item := range saved {
		if item.readOnly && !mainMonitorEnabled {
			fmt.Printf("[WA] Skipping read-only Main Account '%s' (MAIN_ACCOUNT_MONITOR_ENABLED is false)\n", item.name)
			continue
		}
		parsedJID, err := types.ParseJID(item.jid)
		if err != nil {
			continue
		}

		device, err := im.container.GetDevice(context.Background(), parsedJID)
		if err != nil || device == nil {
			continue
		}

		wm := &WhatsAppManager{
			instanceName: item.name,
			status:       "DISCONNECTED",
			startTime:    time.Now(),
			readOnly:     item.readOnly,
			im:           im,
			apiKey:       item.apiKey,
		}

		clientLog := waLog.Stdout("WhatsApp-Client-"+item.name, "WARN", true)
		client := whatsmeow.NewClient(device, clientLog)
		client.AddEventHandler(wm.eventHandler)
		wm.client = client
		wm.connectedJID = parsedJID.String()

		im.mu.Lock()
		im.instances[item.name] = wm
		im.mu.Unlock()

		go wm.Start(false)
	}

	return nil
}

func (im *InstanceManager) EnsureReadOnlyInstance(name, apiKey string) {
	name = strings.TrimSpace(name)
	apiKey = strings.TrimSpace(apiKey)
	if name == "" {
		return
	}
	im.mu.Lock()
	if im.readOnlyNames == nil {
		im.readOnlyNames = make(map[string]bool)
	}
	im.readOnlyNames[strings.ToLower(name)] = true
	existing, ok := im.instances[name]
	if ok && existing != nil {
		existing.mu.Lock()
		existing.readOnly = true
		if existing.apiKey == "" && apiKey != "" {
			existing.apiKey = apiKey
		}
		existing.mu.Unlock()
		im.mu.Unlock()
		return
	}
	im.mu.Unlock()

	if wm, err := im.CreateInstance(name, apiKey); err == nil && wm != nil {
		wm.mu.Lock()
		wm.readOnly = true
		wm.mu.Unlock()
	}
}

func (im *InstanceManager) GetInstance(name string) *WhatsAppManager {
	im.mu.RLock()
	defer im.mu.RUnlock()
	return im.instances[name]
}

func (im *InstanceManager) CreateInstance(name, apiKey string) (*WhatsAppManager, error) {
	im.mu.Lock()
	defer im.mu.Unlock()

	if _, exists := im.instances[name]; exists {
		return nil, fmt.Errorf("instance '%s' already exists", name)
	}

	device := im.container.NewDevice()
	wm := &WhatsAppManager{
		instanceName: name,
		status:       "DISCONNECTED",
		startTime:    time.Now(),
		readOnly:     im.isReadOnlyName(name),
		im:           im,
		apiKey:       apiKey,
	}

	clientLog := waLog.Stdout("WhatsApp-Client-"+name, "WARN", true)
	client := whatsmeow.NewClient(device, clientLog)
	client.AddEventHandler(wm.eventHandler)
	wm.client = client

	im.instances[name] = wm
	return wm, nil
}

func (im *InstanceManager) DeleteInstance(name string) error {
	im.mu.Lock()
	defer im.mu.Unlock()

	wm, exists := im.instances[name]
	if !exists {
		return fmt.Errorf("instance '%s' not found", name)
	}

	if wm.client != nil {
		wm.client.Disconnect()
		if wm.client.Store != nil && wm.client.Store.ID != nil {
			_ = wm.client.Store.Delete(context.Background())
		}
	}

	_, _ = im.db.Exec("DELETE FROM wa_instances WHERE name = $1", name)
	delete(im.instances, name)
	return nil
}

func (im *InstanceManager) GetAllStatuses() []map[string]interface{} {
	im.mu.RLock()
	defer im.mu.RUnlock()

	var result []map[string]interface{}
	for name, wm := range im.instances {
		wm.mu.RLock()
		result = append(result, map[string]interface{}{
			"name":      name,
			"status":    wm.status,
			"connected": wm.status == "CONNECTED",
			"loggedIn":  wm.connectedJID != "",
			"phone":     wm.connectedJID,
			"uptime":    time.Since(wm.startTime).String(),
			"api_key":   wm.apiKey,
			"read_only": wm.readOnly,
		})
		wm.mu.RUnlock()
	}
	if result == nil {
		result = make([]map[string]interface{}, 0)
	}
	return result
}

// ==========================================
// Instance Logic
// ==========================================

func (wm *WhatsAppManager) Start(forceNewPairing bool) error {
	wm.mu.Lock()
	if wm.isStarting {
		wm.mu.Unlock()
		return nil
	}

	if wm.client != nil && wm.client.IsConnected() {
		wm.status = "CONNECTED"
		if wm.client.Store.ID != nil {
			wm.connectedJID = wm.client.Store.ID.String()
		}
		wm.mu.Unlock()
		return nil
	}

	wm.isStarting = true
	wm.status = "CONNECTING"
	if wm.client != nil {
		wm.client.Disconnect()
	}
	wm.mu.Unlock()

	defer func() {
		wm.mu.Lock()
		wm.isStarting = false
		wm.mu.Unlock()
	}()

	if wm.client.Store.ID != nil && !forceNewPairing {
		err := wm.client.Connect()
		if err != nil {
			fmt.Printf("[WA] Instance '%s' reconnection error: %v\n", wm.instanceName, err)
			return err
		}
		wm.mu.Lock()
		wm.status = "CONNECTED"
		wm.connectedJID = wm.client.Store.ID.String()
		wm.currentQR = ""
		wm.currentRawQR = ""
		wm.mu.Unlock()
	} else {
		qrChan, _ := wm.client.GetQRChannel(context.Background())
		err := wm.client.Connect()
		if err != nil {
			wm.mu.Lock()
			wm.status = "DISCONNECTED"
			wm.mu.Unlock()
			return fmt.Errorf("failed to connect whatsapp socket: %w", err)
		}

		go func() {
			for evt := range qrChan {
				switch evt.Event {
				case "code":
					wm.mu.Lock()
					wm.currentRawQR = evt.Code
					pngBytes, err := qrcode.Encode(evt.Code, qrcode.Medium, 256)
					if err == nil {
						wm.currentQR = "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)
						wm.status = "QR_READY"
					}
					wm.mu.Unlock()
				case "timeout":
					wm.mu.Lock()
					wm.currentQR = ""
					wm.currentRawQR = ""
					if wm.status != "CONNECTED" {
						wm.status = "DISCONNECTED"
					}
					wm.mu.Unlock()
					return
				case "success":
					wm.mu.Lock()
					wm.status = "CONNECTED"
					wm.currentQR = ""
					wm.currentRawQR = ""
					if wm.client != nil && wm.client.Store.ID != nil {
						wm.connectedJID = wm.client.Store.ID.String()
						_, _ = wm.im.db.Exec("INSERT INTO wa_instances (name, jid, api_key, read_only) VALUES ($1, $2, $3, $4) ON CONFLICT (name) DO UPDATE SET jid = EXCLUDED.jid, api_key = EXCLUDED.api_key, read_only = EXCLUDED.read_only", wm.instanceName, wm.connectedJID, wm.apiKey, wm.readOnly)
					}
					wm.mu.Unlock()
				}
			}
		}()
	}

	return nil
}

func (wm *WhatsAppManager) eventHandler(evt interface{}) {
	switch v := evt.(type) {
	case *events.Connected:
		wm.mu.Lock()
		if wm.client != nil && wm.client.Store.ID != nil {
			wm.status = "CONNECTED"
			wm.connectedJID = wm.client.Store.ID.String()
			wm.currentQR = ""
			wm.currentRawQR = ""
			_, _ = wm.im.db.Exec("INSERT INTO wa_instances (name, jid, api_key, read_only) VALUES ($1, $2, $3, $4) ON CONFLICT (name) DO UPDATE SET jid = EXCLUDED.jid, api_key = EXCLUDED.api_key, read_only = EXCLUDED.read_only", wm.instanceName, wm.connectedJID, wm.apiKey, wm.readOnly)
		}
		wm.mu.Unlock()

	case *events.PairSuccess:
		wm.mu.Lock()
		wm.status = "CONNECTED"
		if wm.client != nil && wm.client.Store.ID != nil {
			wm.connectedJID = wm.client.Store.ID.String()
			_, _ = wm.im.db.Exec("INSERT INTO wa_instances (name, jid, api_key, read_only) VALUES ($1, $2, $3, $4) ON CONFLICT (name) DO UPDATE SET jid = EXCLUDED.jid, api_key = EXCLUDED.api_key, read_only = EXCLUDED.read_only", wm.instanceName, wm.connectedJID, wm.apiKey, wm.readOnly)
		}
		wm.currentQR = ""
		wm.currentRawQR = ""
		wm.mu.Unlock()

	case *events.Receipt:
		status := ""
		switch v.Type {
		case events.ReceiptTypeDelivered:
			status = "DELIVERED"
		case events.ReceiptTypeRead, events.ReceiptTypeReadSelf:
			status = "READ"
		}
		if status != "" {
			for _, msgID := range v.MessageIDs {
				_, _ = wm.im.db.Exec("UPDATE wa_message_logs SET status = $1 WHERE message_id = $2", status, msgID)
			}
		}

	case *events.LoggedOut:
		wm.mu.Lock()
		wm.status = "DISCONNECTED"
		wm.connectedJID = ""
		wm.currentQR = ""
		wm.currentRawQR = ""
		wm.mu.Unlock()
		_, _ = wm.im.db.Exec("DELETE FROM wa_instances WHERE name = $1", wm.instanceName)
		fmt.Printf("[WA] Instance '%s' Logged Out: %v\n", wm.instanceName, v.Reason)

	case *events.Message:
		if wm.IsReadOnly() {
			if wm.im != nil && wm.im.monitor != nil {
				go wm.im.monitor.HandleReadOnlyMessage(wm, v)
			}
			return
		}
		if wm.im != nil && wm.im.assistant != nil {
			go wm.im.assistant.HandleIncomingMessage(wm, v)
		}

	case *events.UndecryptableMessage:
		fmt.Printf("[WA] Undecryptable incoming message on '%s': sender=%s chat=%s isUnavailable=%v decryptFailMode=%v\n",
			wm.instanceName, v.Info.Sender.String(), v.Info.Chat.String(), v.IsUnavailable, v.DecryptFailMode)

	case *events.Disconnected:
		if wm.client != nil && wm.client.Store.ID != nil {
			go func() {
				time.Sleep(1 * time.Second)
				wm.mu.RLock()
				c := wm.client
				wm.mu.RUnlock()
				if c != nil && !c.IsConnected() && c.Store.ID != nil {
					_ = c.Connect()
				}
			}()
		}

	}
}

func (wm *WhatsAppManager) SendTextMessage(phone string, message string) (string, error) {
	if wm.IsReadOnly() {
		return "", fmt.Errorf("instance '%s' is strictly read-only; outbound messaging is disabled", wm.instanceName)
	}
	wm.mu.RLock()
	client := wm.client
	wm.mu.RUnlock()

	if client == nil {
		return "", fmt.Errorf("whatsapp instance '%s' is not initialized", wm.instanceName)
	}

	if client.Store.ID == nil {
		return "", fmt.Errorf("whatsapp instance '%s' is not paired", wm.instanceName)
	}

	if !client.IsConnected() {
		_ = client.Connect()
		for i := 0; i < 8; i++ {
			if client.IsConnected() {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if !client.IsConnected() {
			return "", fmt.Errorf("whatsapp instance '%s' is reconnecting, please retry later", wm.instanceName)
		}
	}

	var recipientJID types.JID
	var logRecipient string
	if strings.Contains(phone, "@") {
		parsed, err := types.ParseJID(strings.TrimSpace(phone))
		if err != nil {
			return "", fmt.Errorf("invalid target JID %q: %w", phone, err)
		}
		recipientJID = parsed
		logRecipient = parsed.String()
	} else {
		cleanPhone := normalizePhone(phone)
		recipientJID = types.NewJID(cleanPhone, types.DefaultUserServer)
		logRecipient = cleanPhone
	}

	msg := &waProto.Message{
		Conversation: proto.String(message),
	}

	resp, err := client.SendMessage(context.Background(), recipientJID, msg)
	if err != nil {
		return "", fmt.Errorf("failed to send message via WhatsApp: %w", err)
	}

	_, _ = wm.im.db.Exec("INSERT INTO wa_message_logs (instance_name, recipient, message, status, message_id) VALUES ($1, $2, $3, $4, $5)",
		wm.instanceName, logRecipient, message, "SENT", resp.ID)

	return resp.ID, nil
}

var nonDigitRegexp = regexp.MustCompile("[^0-9]")

func normalizePhone(phone string) string {
	clean := nonDigitRegexp.ReplaceAllString(phone, "")
	clean = strings.TrimPrefix(clean, "0")
	if len(clean) == 10 {
		clean = "91" + clean
	}
	return clean
}

// ==========================================
// REST API Server
// ==========================================

func AuthMiddleware(globalKey string, im *InstanceManager) gin.HandlerFunc {
	return func(c *gin.Context) {
		token := ""
		authHeader := c.GetHeader("Authorization")
		if authHeader != "" {
			parts := strings.SplitN(authHeader, " ", 2)
			if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
				token = strings.TrimSpace(parts[1])
			} else {
				token = strings.TrimSpace(authHeader)
			}
		}
		if token == "" {
			token = c.GetHeader("apikey")
		}

		if token == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"success": false, "error": "API key required"})
			return
		}

		// Global Key check
		if subtle.ConstantTimeCompare([]byte(token), []byte(globalKey)) == 1 {
			c.Next()
			return
		}

		// Instance API Key check
		name := c.Param("name")
		if name != "" {
			wm := im.GetInstance(name)
			if wm != nil && wm.apiKey != "" && subtle.ConstantTimeCompare([]byte(token), []byte(wm.apiKey)) == 1 {
				if wm.IsReadOnly() {
					if c.Request.Method == http.MethodGet && strings.Contains(c.Request.URL.Path, "/status") {
						c.Set("auth_readonly_instance", wm.instanceName)
						c.Next()
						return
					}
					c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"success": false, "error": "Instance is strictly read-only"})
					return
				}
				// Restrict standard instance keys to specific external endpoints
				if strings.HasSuffix(c.Request.URL.Path, "/send/text") || strings.Contains(c.Request.URL.Path, "/status") {
					c.Next()
					return
				}
			}
		}

		// Read-only instance key access for /api/v1/inbox/*, GET /api/v1/monitor/rules, and read-only /mcp
		im.mu.RLock()
		var matchedReadOnly *WhatsAppManager
		for _, wm := range im.instances {
			if wm != nil && wm.IsReadOnly() && wm.apiKey != "" && subtle.ConstantTimeCompare([]byte(token), []byte(wm.apiKey)) == 1 {
				matchedReadOnly = wm
				break
			}
		}
		im.mu.RUnlock()
		if matchedReadOnly != nil {
			path := c.Request.URL.Path
			isReadRoute := (c.Request.Method == http.MethodGet && (strings.HasPrefix(path, "/api/v1/inbox/") || path == "/api/v1/monitor/rules")) ||
				(c.Request.Method == http.MethodPost && path == "/mcp")
			if isReadRoute {
				c.Set("auth_readonly_instance", matchedReadOnly.instanceName)
				c.Next()
				return
			}
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"success": false, "error": "Read-only API key cannot access write or send endpoints"})
			return
		}

		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"success": false, "error": "Invalid API key"})
	}
}

func buildHealthHandler(startTime time.Time, im *InstanceManager, assistant *AssistantService) gin.HandlerFunc {
	return func(c *gin.Context) {
		dbDriver := "postgres"
		if im.isSQLite {
			dbDriver = "sqlite"
		}

		im.mu.RLock()
		totalInst := len(im.instances)
		connectedInst := 0
		waInstances := make([]gin.H, 0, totalInst)
		for name, wm := range im.instances {
			wm.mu.RLock()
			st := wm.status
			loggedIn := wm.connectedJID != ""
			wm.mu.RUnlock()
			isConn := st == "CONNECTED"
			if isConn {
				connectedInst++
			}
			waInstances = append(waInstances, gin.H{
				"name":      name,
				"status":    st,
				"connected": isConn,
				"logged_in": loggedIn,
				"read_only": wm.IsReadOnly(),
			})
		}
		im.mu.RUnlock()

		aiInfo := gin.H{
			"configured":     false,
			"provider_order": []string{},
			"gemini_keys":    0,
		}
		if assistant != nil && assistant.ai != nil {
			aiInfo = gin.H{
				"configured":                  assistant.ai.IsConfigured(),
				"provider_mode":               assistant.ai.provider,
				"provider_order":              assistant.ai.providerOrder(),
				"gemini_disabled":             assistant.ai.disableGemini,
				"gemini_keys":                 assistant.ai.GeminiKeyCount(),
				"openrouter_keys":             len(assistant.ai.openrouterKeys),
				"groq_keys":                   len(assistant.ai.groqKeys),
				"custom_ai":                   assistant.ai.hasProvider("custom"),
				"custom_models":               assistant.ai.customModels,
				"custom_fast_models":          assistant.ai.customFastModels,
				"custom_reasoning_models":     assistant.ai.customReasoningModels,
				"cloudflare_ai":               assistant.ai.hasProvider("cloudflare"),
				"cloudflare_models":           assistant.ai.cloudflareModels,
				"cloudflare_fast_models":      assistant.ai.cloudflareFastModels,
				"cloudflare_reasoning_models": assistant.ai.cloudflareReasoningModels,
			}
		}

		payload := gin.H{
			"status":    "ok",
			"uptime":    time.Since(startTime).Truncate(time.Second).String(),
			"timestamp": time.Now().UTC().Format(time.RFC3339),
			"db_driver": dbDriver,
			"ai":        aiInfo,
			"whatsapp": gin.H{
				"total_instances":     totalInst,
				"connected_instances": connectedInst,
				"instances":           waInstances,
			},
		}

		if c.Query("db") == "1" || c.Query("deep") == "1" {
			ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
			err := im.db.PingContext(ctx)
			cancel()
			if err != nil {
				payload["status"] = "degraded"
				payload["db_ok"] = false
				payload["db_error"] = err.Error()
				c.JSON(http.StatusServiceUnavailable, payload)
				return
			}
			payload["db_ok"] = true
		}

		if c.Request.Method == http.MethodHead {
			c.Status(http.StatusOK)
			return
		}
		c.JSON(http.StatusOK, payload)
	}
}

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "mcp" || os.Args[1] == "--mcp") {
		RunStdioMCPServer()
		return
	}

	serverStartTime := time.Now()
	_ = godotenv.Load(".env")
	_ = godotenv.Load("../.env")

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	globalKey := os.Getenv("GLOBAL_API_KEY")
	if globalKey == "" {
		globalKey = "wa_global_secret_key_change_me_in_production"
	}

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "sqlite://./flarenet.db"
		fmt.Println("[INFO] DATABASE_URL not set, defaulting to local SQLite (./flarenet.db)")
	}

	im, err := NewInstanceManager(dbURL)
	if err != nil {
		fmt.Printf("[FATAL] Failed to initialize Instance Manager: %v\n", err)
		return
	}

	if err := im.LoadInstances(); err != nil {
		fmt.Printf("[WARN] Failed to load existing instances: %v\n", err)
	}

	assistantStore, err := NewAssistantStore(im.db, im.isSQLite)
	if err != nil {
		fmt.Printf("[FATAL] Failed to initialize Assistant Store: %v\n", err)
		os.Exit(1)
	}
	assistant := NewAssistantService(im, assistantStore, LoadAssistantConfigFromEnv())
	im.assistant = assistant

	monitorStore, err := NewMonitorStore(im.db, im.isSQLite)
	if err != nil {
		fmt.Printf("[FATAL] Failed to initialize Monitor Store: %v\n", err)
		os.Exit(1)
	}
	inboxHub := NewInboxHub()
	monitor := NewMonitorService(monitorStore, inboxHub, im, assistant)
	im.monitor = monitor
	assistant.SetMonitor(monitor)

	vstudyStore, err := NewVStudyStore(im.db, im.isSQLite)
	if err != nil {
		fmt.Printf("[FATAL] Failed to initialize VStudy Store: %v\n", err)
		os.Exit(1)
	}
	vstudySvc := NewVStudyService(vstudyStore, assistant, assistant.cfg.Location)
	assistant.SetVStudy(vstudySvc)

	teamStore, err := NewTeamStore(im.db, im.isSQLite)
	if err != nil {
		fmt.Printf("[FATAL] Failed to initialize Team Store: %v\n", err)
		os.Exit(1)
	}
	assistant.SetTeam(teamStore)

	workflowStore, err := NewWorkflowStore(im.db, im.isSQLite)
	if err != nil {
		fmt.Printf("[FATAL] Failed to initialize Workflow Store: %v\n", err)
		os.Exit(1)
	}
	assistant.SetWorkflows(workflowStore)

	mainMonitorEnabled := strings.EqualFold(strings.TrimSpace(os.Getenv("MAIN_ACCOUNT_MONITOR_ENABLED")), "true")
	if mainMonitorEnabled {
		if roName := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME")); roName != "" {
			im.EnsureReadOnlyInstance(roName, os.Getenv("READONLY_INSTANCE_API_KEY"))
		}
	}

	schedulerCtx, cancelScheduler := context.WithCancel(context.Background())
	defer cancelScheduler()
	go assistant.RunScheduler(schedulerCtx)
	if mainMonitorEnabled {
		go monitor.RunContextAnalyzer(schedulerCtx)
	}
	go func() {
		select {
		case <-schedulerCtx.Done():
			return
		case <-time.After(12 * time.Second):
			qCtx, cancel := context.WithTimeout(schedulerCtx, 15*time.Second)
			_ = vstudySvc.DispatchPendingEvents(qCtx)
			cancel()
		}
	}()

	gin.SetMode(gin.ReleaseMode)
	r := gin.Default()

	r.StaticFile("/", "../index.html")
	r.StaticFile("/style.css", "../style.css")
	r.StaticFile("/app.js", "../app.js")

	r.Use(func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Origin, Content-Type, Authorization, apikey")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(200)
			return
		}
		c.Next()
	})

	healthHandler := buildHealthHandler(serverStartTime, im, assistant)
	r.GET("/health", healthHandler)
	r.HEAD("/health", healthHandler)

	baseAPI := r.Group("/api/v1")
	
	baseAPI.POST("/auth/login", func(c *gin.Context) {
		var req struct {
			Username string `json:"username" binding:"required"`
			Password string `json:"password" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "Username and password required"})
			return
		}

		dashUser := os.Getenv("DASHBOARD_USER")
		dashPass := os.Getenv("DASHBOARD_PASS")

		if dashUser == "" || dashPass == "" {
			c.JSON(http.StatusUnauthorized, gin.H{"success": false, "error": "Dashboard credentials not configured"})
			return
		}

		if subtle.ConstantTimeCompare([]byte(req.Username), []byte(dashUser)) == 1 &&
			subtle.ConstantTimeCompare([]byte(req.Password), []byte(dashPass)) == 1 {
			c.JSON(http.StatusOK, gin.H{"success": true, "token": globalKey})
			return
		}
		c.JSON(http.StatusUnauthorized, gin.H{"success": false, "error": "Invalid credentials"})
	})

	api := baseAPI.Group("")
	api.Use(AuthMiddleware(globalKey, im))

	// Get Logs
	api.GET("/messages/logs", func(c *gin.Context) {
		rows, err := im.db.Query("SELECT instance_name, recipient, status, timestamp FROM wa_message_logs ORDER BY id DESC LIMIT 100")
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		defer rows.Close()

		var logs []map[string]interface{}
		for rows.Next() {
			var name, recip, status string
			var ts time.Time
			if err := rows.Scan(&name, &recip, &status, &ts); err == nil {
				logs = append(logs, map[string]interface{}{
					"instanceName": name,
					"number":       recip,
					"status":       status,
					"timestamp":    ts.Format(time.RFC3339),
				})
			}
		}
		
		if err := rows.Err(); err != nil {
			fmt.Printf("[ERROR] rows iteration error: %v\n", err)
		}
		
		if logs == nil {
			logs = make([]map[string]interface{}, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": logs})
	})

	instAPI := api.Group("/instances")
	// List all instances
	instAPI.GET("", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"success": true, "data": im.GetAllStatuses()})
	})

	// Create/Start an instance
	type CreateInstReq struct {
		APIKey string `json:"api_key"`
	}
	instAPI.POST("/:name", func(c *gin.Context) {
		name := c.Param("name")
		var req CreateInstReq
		_ = c.ShouldBindJSON(&req)

		wm := im.GetInstance(name)
		if wm == nil {
			var err error
			wm, err = im.CreateInstance(name, req.APIKey)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
				return
			}
		}
		
		if wm.status == "DISCONNECTED" && !wm.isStarting {
			go func() { _ = wm.Start(false) }()
		}
		
		for i := 0; i < 40; i++ {
			wm.mu.RLock()
			st := wm.status
			qr := wm.currentQR
			wm.mu.RUnlock()
			
			if st == "CONNECTED" || qr != "" {
				c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"qrcode": qr}})
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": "Timeout waiting for QR code. Please try again."})
	})

	// View Instance QR
	instAPI.GET("/:name/qr", func(c *gin.Context) {
		name := c.Param("name")
		wm := im.GetInstance(name)
		if wm == nil {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "error": "Instance not found"})
			return
		}

		wm.mu.RLock()
		st := wm.status
		qr := wm.currentQR
		code := wm.currentRawQR
		jid := wm.connectedJID
		isStarting := wm.isStarting
		wm.mu.RUnlock()

		if st == "CONNECTED" {
			c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"status": st, "phone": jid}})
			return
		}

		if qr == "" && st == "DISCONNECTED" && !isStarting {
			go func() { _ = wm.Start(false) }()
		}

		c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"status": st, "qrcode": qr, "code": code}})
	})

	// Delete Instance
	instAPI.DELETE("/:name", func(c *gin.Context) {
		name := c.Param("name")
		err := im.DeleteInstance(name)
		if err != nil {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "message": "Instance deleted"})
	})

	// Status (Specific Instance)
	instAPI.GET("/:name/status", func(c *gin.Context) {
		name := c.Param("name")
		wm := im.GetInstance(name)
		if wm == nil {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "error": "Instance not found"})
			return
		}
		wm.mu.RLock()
		defer wm.mu.RUnlock()
		c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"status": wm.status, "phone": wm.connectedJID}})
	})

	// Send Text Message
	type SendTextReq struct {
		Phone   string `json:"phone" binding:"required"`
		Message string `json:"message" binding:"required"`
	}
	instAPI.POST("/:name/send/text", func(c *gin.Context) {
		name := c.Param("name")
		wm := im.GetInstance(name)
		if wm == nil {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "error": "Instance not found"})
			return
		}
		if wm.IsReadOnly() {
			c.JSON(http.StatusForbidden, gin.H{"success": false, "error": fmt.Sprintf("Instance '%s' is strictly read-only; sending messages is blocked", name)})
			return
		}

		var req SendTextReq
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
			return
		}

		id, err := wm.SendTextMessage(req.Phone, req.Message)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"message_id": id}})
	})

	// Read-only Main Account Inbox & Real-time Streaming
	inboxAPI := api.Group("/inbox")
	inboxAPI.GET("/messages", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		} else if inst == "" {
			inst = strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if inst == "" {
				inst = "Bhuvi"
			}
		}
		var sinceID int64
		if raw := strings.TrimSpace(c.Query("since_id")); raw != "" {
			_, _ = fmt.Sscanf(raw, "%d", &sinceID)
		}
		limit := 50
		if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
			_, _ = fmt.Sscanf(raw, "%d", &limit)
		}
		msgs, err := monitorStore.ListInboxMessages(c.Request.Context(), InboxFilter{
			InstanceName: inst,
			Sender:       c.Query("sender"),
			Query:        c.Query("q"),
			SinceID:      sinceID,
			DirectOnly:   c.Query("direct") == "1" || c.Query("direct") == "true",
			GroupOnly:    c.Query("group") == "1" || c.Query("group") == "true",
			Limit:        limit,
		})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if msgs == nil {
			msgs = make([]InboxMessage, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": msgs})
	})

	inboxAPI.GET("/stats", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		}
		stats, err := monitorStore.GetInboxStats(c.Request.Context(), inst)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": stats})
	})

	inboxAPI.GET("/chats", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		} else if inst == "" {
			inst = strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if inst == "" {
				inst = "Bhuvi"
			}
		}
		limit := 50
		if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
			_, _ = fmt.Sscanf(raw, "%d", &limit)
		}
		chats, err := monitorStore.ListChatLabels(c.Request.Context(), inst, c.Query("label"), limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if chats == nil {
			chats = make([]ChatLabel, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": chats})
	})

	inboxAPI.GET("/conversation", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		} else if inst == "" {
			inst = strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if inst == "" {
				inst = "Bhuvi"
			}
		}
		chatQuery := strings.TrimSpace(c.Query("chat"))
		if chatQuery == "" {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "chat query parameter is required"})
			return
		}
		limit := 50
		if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
			_, _ = fmt.Sscanf(raw, "%d", &limit)
		}
		msgs, lbl, err := monitorStore.GetChatConversation(c.Request.Context(), inst, chatQuery, limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if msgs == nil {
			msgs = make([]InboxMessage, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"chat": lbl, "messages": msgs}})
	})

	inboxAPI.PUT("/labels", func(c *gin.Context) {
		var req struct {
			InstanceName string `json:"instance_name"`
			ChatJID      string `json:"chat_jid"`
			ChatName     string `json:"chat_name"`
			Label        string `json:"label" binding:"required"`
			Priority     string `json:"priority"`
			Tags         string `json:"tags"`
			Summary      string `json:"summary"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
			return
		}
		inst := strings.TrimSpace(req.InstanceName)
		if inst == "" {
			inst = "Bhuvi"
		}
		chatJID := strings.TrimSpace(req.ChatJID)
		chatName := strings.TrimSpace(req.ChatName)
		if chatJID == "" && chatName != "" {
			if found, _ := monitorStore.FindMatchingChat(c.Request.Context(), inst, chatName); found != nil {
				chatJID = found.ChatJID
				if found.ChatName != "" {
					chatName = found.ChatName
				}
			}
		}
		if chatJID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "chat_jid or matching chat_name is required"})
			return
		}
		if err := monitorStore.SetChatLabel(c.Request.Context(), ChatLabel{
			InstanceName: inst,
			ChatJID:      chatJID,
			ChatName:     chatName,
			Label:        req.Label,
			Priority:     req.Priority,
			Tags:         req.Tags,
			Summary:      req.Summary,
			AutoLabeled:  false,
		}); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true})
	})

	inboxAPI.POST("/labels/auto", func(c *gin.Context) {
		var req struct {
			InstanceName string `json:"instance_name"`
			Chat         string `json:"chat"`
			Limit        int    `json:"limit"`
		}
		_ = c.ShouldBindJSON(&req)
		inst := strings.TrimSpace(req.InstanceName)
		if inst == "" {
			inst = "Bhuvi"
		}
		labeled, err := monitor.AutoLabelChats(c.Request.Context(), inst, req.Chat, req.Limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": labeled})
	})

	inboxAPI.GET("/context", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		} else if inst == "" {
			inst = strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if inst == "" {
				inst = "Bhuvi"
			}
		}
		limit, _ := strconv.Atoi(c.Query("limit"))
		if chatQuery := strings.TrimSpace(c.Query("chat")); chatQuery != "" {
			chat, err := monitorStore.FindMatchingChat(c.Request.Context(), inst, chatQuery)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
				return
			}
			if chat == nil {
				c.JSON(http.StatusNotFound, gin.H{"success": false, "error": "matching chat not found"})
				return
			}
			c.JSON(http.StatusOK, gin.H{"success": true, "data": chat})
			return
		}
		list, err := monitorStore.ListChatLabels(c.Request.Context(), inst, c.Query("label"), limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if list == nil {
			list = make([]ChatLabel, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": list})
	})

	inboxAPI.POST("/context/analyze", func(c *gin.Context) {
		var req struct {
			InstanceName string `json:"instance_name"`
			Chat         string `json:"chat"`
			Limit        int    `json:"limit"`
		}
		_ = c.ShouldBindJSON(&req)
		inst := strings.TrimSpace(req.InstanceName)
		if inst == "" {
			inst = strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if inst == "" {
				inst = "Bhuvi"
			}
		}
		if strings.TrimSpace(req.Chat) != "" {
			lbl, err := monitor.AnalyzeChatContext(c.Request.Context(), inst, req.Chat)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"success": true, "data": []ChatLabel{*lbl}})
			return
		}
		analyzed, err := monitor.AnalyzeAllPending(c.Request.Context(), inst, req.Limit)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if analyzed == nil {
			analyzed = make([]ChatLabel, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": analyzed})
	})

	inboxAPI.GET("/pending-sends", func(c *gin.Context) {
		owner := ""
		if len(assistant.cfg.AllowedPhones) > 0 {
			owner = assistant.cfg.AllowedPhones[0]
		}
		list, err := monitorStore.ListPendingSends(c.Request.Context(), owner)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if list == nil {
			list = make([]PendingSend, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": list})
	})

	inboxAPI.GET("/stream", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		} else if inst == "" {
			inst = strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME"))
			if inst == "" {
				inst = "Bhuvi"
			}
		}

		c.Writer.Header().Set("Content-Type", "text/event-stream")
		c.Writer.Header().Set("Cache-Control", "no-cache")
		c.Writer.Header().Set("Connection", "keep-alive")
		c.Writer.Flush()

		ch, unsub := inboxHub.Subscribe(inst)
		defer unsub()

		keepalive := time.NewTicker(25 * time.Second)
		defer keepalive.Stop()

		_, _ = fmt.Fprintf(c.Writer, "event: ready\ndata: {\"instance\":%q}\n\n", inst)
		c.Writer.Flush()

		for {
			select {
			case <-c.Request.Context().Done():
				return
			case <-keepalive.C:
				_, _ = fmt.Fprint(c.Writer, ": ping\n\n")
				c.Writer.Flush()
			case msg, ok := <-ch:
				if !ok {
					return
				}
				payload, _ := json.Marshal(msg)
				_, _ = fmt.Fprintf(c.Writer, "event: message\ndata: %s\n\n", payload)
				c.Writer.Flush()
			}
		}
	})

	monAPI := api.Group("/monitor")
	monAPI.GET("/rules", func(c *gin.Context) {
		inst := strings.TrimSpace(c.Query("instance"))
		if roInst := c.GetString("auth_readonly_instance"); roInst != "" {
			inst = roInst
		}
		rules, err := monitorStore.ListRules(c.Request.Context(), inst)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if rules == nil {
			rules = make([]MonitorRule, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": rules})
	})

	monAPI.POST("/rules", func(c *gin.Context) {
		var req struct {
			InstanceName    string `json:"instance_name"`
			RuleType        string `json:"rule_type" binding:"required"`
			Pattern         string `json:"pattern"`
			Action          string `json:"action"`
			RemindDelayMins int    `json:"remind_delay_mins"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
			return
		}
		id, err := monitorStore.AddRule(c.Request.Context(), MonitorRule{
			InstanceName:    req.InstanceName,
			RuleType:        req.RuleType,
			Pattern:         req.Pattern,
			Action:          req.Action,
			RemindDelayMins: req.RemindDelayMins,
		})
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"id": id}})
	})

	monAPI.DELETE("/rules/:id", func(c *gin.Context) {
		var id int64
		if _, err := fmt.Sscanf(c.Param("id"), "%d", &id); err != nil || id <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "invalid rule id"})
			return
		}
		if err := monitorStore.DeleteRule(c.Request.Context(), id); err != nil {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true})
	})

	vstudyAPI := api.Group("/vstudy")
	vstudyAPI.GET("/gateway-status", func(c *gin.Context) {
		gwURL := strings.TrimRight(strings.TrimSpace(os.Getenv("VSTUDY_GATEWAY_URL")), "/")
		if gwURL == "" {
			c.JSON(http.StatusOK, gin.H{"success": true, "configured": false})
			return
		}
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(gwURL + "/health")
		if err != nil {
			logTail := ""
			if rawLog, readErr := os.ReadFile("/tmp/vstudy.log"); readErr == nil {
				if len(rawLog) > 2000 {
					rawLog = rawLog[len(rawLog)-2000:]
				}
				logTail = string(rawLog)
			}
			c.JSON(http.StatusOK, gin.H{"success": false, "configured": true, "gateway_url": gwURL, "error": err.Error(), "log_tail": logTail})
			return
		}
		defer resp.Body.Close()
		var body interface{}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		c.JSON(http.StatusOK, gin.H{"success": resp.StatusCode == 200, "configured": true, "status_code": resp.StatusCode, "health": body})
	})
	vstudyAPI.POST("/import-session", func(c *gin.Context) {
		rawBytes, err := c.GetRawData()
		if err != nil || len(rawBytes) == 0 {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "empty session payload"})
			return
		}
		var check struct {
			Cookies []interface{} `json:"cookies"`
		}
		if err := json.Unmarshal(rawBytes, &check); err != nil || len(check.Cookies) == 0 {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": "invalid session payload or empty cookies"})
			return
		}
		if err := vstudyStore.SaveSessionPayload(c.Request.Context(), string(rawBytes)); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		gwURL := strings.TrimRight(strings.TrimSpace(os.Getenv("VSTUDY_GATEWAY_URL")), "/")
		gwForwarded := false
		gwErr := ""
		gwStatus := 0
		if gwURL != "" {
			req, reqErr := http.NewRequestWithContext(c.Request.Context(), http.MethodPost, gwURL+"/auth/import-session", strings.NewReader(string(rawBytes)))
			if reqErr == nil {
				req.Header.Set("Content-Type", "application/json")
				if apiKey := strings.TrimSpace(os.Getenv("VSTUDY_API_KEY")); apiKey != "" {
					req.Header.Set("x-api-key", apiKey)
				}
				resp, doErr := (&http.Client{Timeout: 10 * time.Second}).Do(req)
				if doErr != nil {
					gwErr = doErr.Error()
				} else {
					gwStatus = resp.StatusCode
					gwForwarded = resp.StatusCode == http.StatusOK
					_ = resp.Body.Close()
				}
			}
		}
		c.JSON(http.StatusOK, gin.H{
			"success":           true,
			"message":           "VStudy session imported to Neon",
			"gateway_forwarded": gwForwarded,
			"gateway_status":    gwStatus,
			"gateway_error":     gwErr,
		})
	})
	vstudyAPI.GET("/sync-state", func(c *gin.Context) {
		hashes, err := vstudyStore.ListCacheHashes(c.Request.Context())
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		state, err := vstudyStore.GetSyncState(c.Request.Context())
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "hashes": hashes, "state": state})
	})
	vstudyAPI.POST("/sync", func(c *gin.Context) {
		var req VStudyRemoteSyncPayload
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "error": err.Error()})
			return
		}
		secCount, evCount, err := vstudyStore.ApplyRemoteSync(c.Request.Context(), req)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if evCount > 0 || len(req.Sections) > 0 {
			go func() {
				qCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				_ = vstudySvc.DispatchPendingEvents(qCtx)
			}()
		}
		c.JSON(http.StatusOK, gin.H{
			"success":          true,
			"sections_updated": secCount,
			"events_inserted":  evCount,
		})
	})
	vstudyAPI.POST("/notify", func(c *gin.Context) {
		go func() {
			qCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_ = vstudySvc.DispatchPendingEvents(qCtx)
		}()
		c.JSON(http.StatusAccepted, gin.H{"success": true, "message": "VStudy event dispatch scheduled"})
	})
	vstudyAPI.GET("/cache/:section", func(c *gin.Context) {
		entry, err := vstudySvc.FetchSection(c.Request.Context(), c.Param("section"), c.Query("q"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if entry == nil {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "error": "section not synced yet"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": entry})
	})
	vstudyAPI.GET("/events", func(c *gin.Context) {
		onlyPending := c.Query("pending") == "1" || c.Query("pending") == "true"
		events, err := vstudyStore.ListEvents(c.Request.Context(), onlyPending, 30)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if events == nil {
			events = make([]VStudyEvent, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": events})
	})

	api.GET("/team/messages", func(c *gin.Context) {
		phone := normalizePhone(c.Query("phone"))
		if phone == "" {
			phone = FlarenetOwnerPhone
		}
		msgs, err := teamStore.ListRecentFor(c.Request.Context(), phone, 25)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"success": false, "error": err.Error()})
			return
		}
		if msgs == nil {
			msgs = make([]TeamMessage, 0)
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "data": msgs, "roster": FlarenetDefaultRoster})
	})

	// Embedded HTTP MCP endpoint (secured by AuthMiddleware)
	mcpSvc := &MCPService{
		db:             im.db,
		isSQLite:       im.isSQLite,
		dbURL:          dbURL,
		monitorStore:   monitorStore,
		assistantStore: assistantStore,
		vstudy:         vstudySvc,
		hub:            inboxHub,
		im:             im,
		assistant:      assistant,
		defaultInst:    "Bhuvi",
	}
	if roName := strings.TrimSpace(os.Getenv("READONLY_INSTANCE_NAME")); roName != "" {
		mcpSvc.defaultInst = roName
	}
	r.POST("/mcp", AuthMiddleware(globalKey, im), BuildHTTPMCPHandler(mcpSvc))


	srv := &http.Server{Addr: ":" + port, Handler: r}
	go func() {
		fmt.Printf("[OK] API Server listening on port %s\n", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("[ERROR] Server error: %v\n", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("[SHUTDOWN] Shutting down gracefully...")
	cancelScheduler()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
