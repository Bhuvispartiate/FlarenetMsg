package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/joho/godotenv"
	"github.com/lib/pq"
	_ "modernc.org/sqlite"
)

const mcpProtocolVersion = "2024-11-05"

type mcpRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  interface{}     `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpRPCError struct {
	Code    int         `json:"code"`
	Message string      `json:"message"`
	Data    interface{} `json:"data,omitempty"`
}

type MCPService struct {
	db             *sql.DB
	isSQLite       bool
	dbURL          string
	monitorStore   *MonitorStore
	assistantStore *AssistantStore
	vstudy         *VStudyService
	hub            *InboxHub
	im             *InstanceManager
	assistant      *AssistantService
	remoteURL      string
	remoteAPIKey   string
	defaultInst    string
}

// RunStdioMCPServer launches a Model Context Protocol (MCP) server over stdin/stdout.
// It connects directly to Neon Postgres (DATABASE_URL) for message storage/LISTEN-NOTIFY
// and optionally to the live Flarenet-Msg server (FLARENET_URL + API key) for real-time WingMan alerts.
func RunStdioMCPServer() {
	_ = godotenv.Load(".env")
	_ = godotenv.Load("../.env")

	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dbURL == "" {
		dbURL = "sqlite://./flarenet.db"
	}

	svc := &MCPService{
		dbURL:        dbURL,
		remoteURL:    strings.TrimRight(strings.TrimSpace(os.Getenv("FLARENET_URL")), "/"),
		remoteAPIKey: strings.TrimSpace(os.Getenv("FLARENET_API_KEY")),
		defaultInst:  strings.TrimSpace(os.Getenv("MCP_DEFAULT_INSTANCE")),
	}
	if svc.defaultInst == "" {
		svc.defaultInst = "Bhuvi"
	}
	if svc.remoteAPIKey == "" {
		svc.remoteAPIKey = strings.TrimSpace(os.Getenv("GLOBAL_API_KEY"))
	}

	if svc.remoteURL == "" || dbURL != "" {
		driver, dsn, isSQLite := resolveDatabaseConfig(dbURL)
		db, err := sql.Open(driver, dsn)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[MCP] Failed to open database: %v\n", err)
			os.Exit(1)
		}
		defer db.Close()
		svc.db = db
		svc.isSQLite = isSQLite

		mStore, err := NewMonitorStore(db, isSQLite)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[MCP] Failed to init monitor store: %v\n", err)
			os.Exit(1)
		}
		svc.monitorStore = mStore

		aStore, err := NewAssistantStore(db, isSQLite)
		if err == nil {
			svc.assistantStore = aStore
		}

		vStore, err := NewVStudyStore(db, isSQLite)
		if err == nil {
			svc.vstudy = NewVStudyService(vStore, nil, time.FixedZone("IST", 5*3600+30*60))
		}
	}

	fmt.Fprintln(os.Stderr, "[MCP] Flarenet-Msg MCP stdio server ready")
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	writer := bufio.NewWriter(os.Stdout)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req mcpRPCRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			resp := mcpRPCResponse{
				JSONRPC: "2.0",
				Error:   &mcpRPCError{Code: -32700, Message: "Parse error: " + err.Error()},
			}
			b, _ := json.Marshal(resp)
			_, _ = writer.Write(append(b, '\n'))
			_ = writer.Flush()
			continue
		}

		// Notifications have no id and expect no response.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}

		resp := svc.handleRPC(context.Background(), req, false)
		b, _ := json.Marshal(resp)
		_, _ = writer.Write(append(b, '\n'))
		_ = writer.Flush()
	}
}

// BuildHTTPMCPHandler exposes the same MCP server at POST /mcp on the live web service.
func BuildHTTPMCPHandler(svc *MCPService) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req mcpRPCRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, mcpRPCResponse{
				JSONRPC: "2.0",
				Error:   &mcpRPCError{Code: -32700, Message: "Invalid JSON-RPC payload"},
			})
			return
		}
		if len(req.ID) == 0 || string(req.ID) == "null" {
			c.Status(http.StatusAccepted)
			return
		}
		readOnlyOnly := c.GetString("auth_readonly_instance") != ""
		resp := svc.handleRPC(c.Request.Context(), req, readOnlyOnly)
		c.JSON(http.StatusOK, resp)
	}
}

func (s *MCPService) handleRPC(ctx context.Context, req mcpRPCRequest, readOnlyCaller bool) mcpRPCResponse {
	switch req.Method {
	case "initialize":
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]interface{}{
				"protocolVersion": mcpProtocolVersion,
				"capabilities": map[string]interface{}{
					"tools":     map[string]interface{}{},
					"resources": map[string]interface{}{},
				},
				"serverInfo": map[string]interface{}{
					"name":    "flarenet-msg-mcp",
					"version": "1.0.0",
				},
			},
		}

	case "ping":
		return mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]interface{}{}}

	case "tools/list":
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]interface{}{"tools": s.toolDefinitions(readOnlyCaller)},
		}

	case "tools/call":
		var p struct {
			Name      string                 `json:"name"`
			Arguments map[string]interface{} `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32602, Message: "Invalid tool call params"},
			}
		}
		resText, isErr := s.executeTool(ctx, p.Name, p.Arguments, readOnlyCaller)
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]interface{}{
				"content": []map[string]string{{"type": "text", "text": resText}},
				"isError": isErr,
			},
		}

	case "resources/list":
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]interface{}{
				"resources": []map[string]string{
					{"uri": "whatsapp://inbox/recent", "name": "Recent Main Account Messages", "mimeType": "application/json"},
					{"uri": "whatsapp://rules/active", "name": "Active Monitor Alert Rules", "mimeType": "application/json"},
					{"uri": "whatsapp://instances/status", "name": "WhatsApp Instances Status", "mimeType": "application/json"},
				},
			},
		}

	case "resources/read":
		var p struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(req.Params, &p)
		text, err := s.readResource(ctx, p.URI)
		if err != nil {
			return mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &mcpRPCError{Code: -32002, Message: err.Error()}}
		}
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]interface{}{
				"contents": []map[string]string{{"uri": p.URI, "mimeType": "application/json", "text": text}},
			},
		}

	default:
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &mcpRPCError{Code: -32601, Message: "Method not found: " + req.Method},
		}
	}
}

func (s *MCPService) toolDefinitions(readOnlyCaller bool) []map[string]interface{} {
	tools := []map[string]interface{}{
		{
			"name":        "get_instance_status",
			"description": "Check live WhatsApp connection status and read-only enforcement for Bhuvi (Main Read-Only) and WingMan (Alert/Assistant).",
			"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{}},
		},
		{
			"name":        "list_inbox_messages",
			"description": "Read WhatsApp messages captured in real time and stored in Neon Postgres (read-only).",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"instance":    map[string]interface{}{"type": "string", "description": "Instance name (default: Bhuvi)"},
					"sender":      map[string]interface{}{"type": "string", "description": "Optional phone or sender name filter"},
					"since_id":    map[string]interface{}{"type": "integer", "description": "Return only messages with id > since_id"},
					"direct_only": map[string]interface{}{"type": "boolean", "description": "Only 1:1 DMs"},
					"group_only":  map[string]interface{}{"type": "boolean", "description": "Only group messages"},
					"limit":       map[string]interface{}{"type": "integer", "description": "Max rows (default 25, max 200)"},
				},
			},
		},
		{
			"name":        "search_inbox_messages",
			"description": "Search stored WhatsApp messages in Neon Postgres by keyword, sender name, or phone number.",
			"inputSchema": map[string]interface{}{
				"type":     "object",
				"required": []string{"query"},
				"properties": map[string]interface{}{
					"query":    map[string]interface{}{"type": "string"},
					"instance": map[string]interface{}{"type": "string"},
					"limit":    map[string]interface{}{"type": "integer"},
				},
			},
		},
		{
			"name":        "watch_realtime_messages",
			"description": "Listen in real time for new incoming messages on the Main Account (via live stream or Neon LISTEN/NOTIFY) until a message arrives or timeout expires.",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"instance":        map[string]interface{}{"type": "string", "description": "Instance name (default: Bhuvi)"},
					"since_id":        map[string]interface{}{"type": "integer", "description": "Return messages newer than this ID immediately if already stored"},
					"timeout_seconds": map[string]interface{}{"type": "integer", "description": "Wait timeout in seconds (1-55, default 25)"},
				},
			},
		},
		{
			"name":        "get_inbox_stats",
			"description": "Get summary counts and top senders from captured WhatsApp messages in Neon.",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"instance": map[string]interface{}{"type": "string"},
				},
			},
		},
		{
			"name":        "list_alert_rules",
			"description": "List real-time alert and auto-reminder rules configured for the read-only Main Account.",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"instance": map[string]interface{}{"type": "string"},
				},
			},
		},
		{
			"name":        "get_chat_conversation",
			"description": "Read the stored conversation thread and label metadata for any Main Account contact or group by name, phone, or JID.",
			"inputSchema": map[string]interface{}{
				"type":     "object",
				"required": []string{"chat"},
				"properties": map[string]interface{}{
					"chat":     map[string]interface{}{"type": "string", "description": "Contact name, group name, phone, or JID"},
					"instance": map[string]interface{}{"type": "string"},
					"limit":    map[string]interface{}{"type": "integer", "description": "Max messages (default 30, max 150)"},
				},
			},
		},
		{
			"name":        "list_chat_labels",
			"description": "List Main Account chats and groups with their labels, priority, tags, and conversation summaries.",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"instance": map[string]interface{}{"type": "string"},
					"label":    map[string]interface{}{"type": "string", "description": "Optional label filter (e.g. Client, Team)"},
					"limit":    map[string]interface{}{"type": "integer"},
				},
			},
		},
		{
			"name":        "get_all_conversation_context",
			"description": "Retrieve the 24x7 analyzed rolling context digests, labels, priorities, and summaries across Main Account chats and groups.",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"chat":     map[string]interface{}{"type": "string", "description": "Optional specific contact name, group name, phone, or JID"},
					"label":    map[string]interface{}{"type": "string", "description": "Optional label filter"},
					"instance": map[string]interface{}{"type": "string"},
					"limit":    map[string]interface{}{"type": "integer"},
				},
			},
		},
		{
			"name":        "query_vstudy",
			"description": "Read synced Saveetha VStudy student portal digests from Neon (today, timetable, attendance, courses, course, curriculum, results, fees, notices, notifications, od, transport, credentials, profile, health).",
			"inputSchema": map[string]interface{}{
				"type":     "object",
				"required": []string{"section"},
				"properties": map[string]interface{}{
					"section": map[string]interface{}{"type": "string", "description": "Digest section to read"},
					"query":   map[string]interface{}{"type": "string", "description": "Optional course code/name when section is 'course'"},
				},
			},
		},
		{
			"name":        "list_vstudy_events",
			"description": "List recent VStudy portal delta events (attendance marks, notices, OD status changes, unseen marks, auth health).",
			"inputSchema": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"pending_only": map[string]interface{}{"type": "boolean"},
					"limit":        map[string]interface{}{"type": "integer"},
				},
			},
		},
	}

	if !readOnlyCaller {
		tools = append(tools,
			map[string]interface{}{
				"name":        "analyze_all_conversations",
				"description": "Analyze Main Account conversations with new messages to update rolling context digests, auto-labels, and OKF memory notes.",
				"inputSchema": map[string]interface{}{
					"type": "object",
					"properties": map[string]interface{}{
						"chat":     map[string]interface{}{"type": "string", "description": "Optional specific chat name/JID (omit to analyze all pending chats)"},
						"instance": map[string]interface{}{"type": "string"},
						"limit":    map[string]interface{}{"type": "integer"},
					},
				},
			},
			map[string]interface{}{
				"name":        "set_chat_label",
				"description": "Manually label or categorize a Main Account chat or group.",
				"inputSchema": map[string]interface{}{
					"type":     "object",
					"required": []string{"chat", "label"},
					"properties": map[string]interface{}{
						"chat":     map[string]interface{}{"type": "string", "description": "Chat name, phone, or JID"},
						"label":    map[string]interface{}{"type": "string", "description": "Category label (Client, Partner, Team, Project, Personal, etc.)"},
						"priority": map[string]interface{}{"type": "string", "enum": []string{"HIGH", "MEDIUM", "LOW"}},
						"tags":     map[string]interface{}{"type": "string"},
						"summary":  map[string]interface{}{"type": "string"},
						"instance": map[string]interface{}{"type": "string"},
					},
				},
			},
			map[string]interface{}{
				"name":        "auto_label_chats",
				"description": "Automatically classify and label Main Account chats and groups based on their previous conversation history.",
				"inputSchema": map[string]interface{}{
					"type": "object",
					"properties": map[string]interface{}{
						"chat":     map[string]interface{}{"type": "string", "description": "Optional specific chat name/JID (omit to label all unlabeled chats)"},
						"instance": map[string]interface{}{"type": "string"},
						"limit":    map[string]interface{}{"type": "integer"},
					},
				},
			},
			map[string]interface{}{
				"name":        "propose_wingman_message",
				"description": "Queue an outbound WhatsApp message from WingMan to any contact/phone/group with MANDATORY user approval on WhatsApp before sending.",
				"inputSchema": map[string]interface{}{
					"type":     "object",
					"required": []string{"recipient", "message"},
					"properties": map[string]interface{}{
						"recipient": map[string]interface{}{"type": "string", "description": "Phone number, JID, or Main Account contact/group name"},
						"message":   map[string]interface{}{"type": "string"},
						"reason":    map[string]interface{}{"type": "string"},
						"instance":  map[string]interface{}{"type": "string"},
					},
				},
			},
			map[string]interface{}{
				"name":        "add_alert_rule",
				"description": "Add a real-time alert or auto-reminder rule in Neon so matching messages on Bhuvi trigger an instant alert via WingMan.",
				"inputSchema": map[string]interface{}{
					"type":     "object",
					"required": []string{"rule_type"},
					"properties": map[string]interface{}{
						"instance":          map[string]interface{}{"type": "string", "description": "Monitored read-only instance (default: Bhuvi)"},
						"rule_type":         map[string]interface{}{"type": "string", "enum": []string{"KEYWORD", "SENDER", "GROUP", "ALL_DM"}},
						"pattern":           map[string]interface{}{"type": "string", "description": "Keyword, phone/name, or group JID (empty for ALL_DM)"},
						"action":            map[string]interface{}{"type": "string", "enum": []string{"ALERT", "ALERT_AND_REMIND"}},
						"remind_delay_mins": map[string]interface{}{"type": "integer", "description": "Minutes until WingMan follow-up reminder (for ALERT_AND_REMIND)"},
					},
				},
			},
			map[string]interface{}{
				"name":        "delete_alert_rule",
				"description": "Delete a monitor alert rule by ID.",
				"inputSchema": map[string]interface{}{
					"type":     "object",
					"required": []string{"id"},
					"properties": map[string]interface{}{
						"id": map[string]interface{}{"type": "integer"},
					},
				},
			},
			map[string]interface{}{
				"name":        "send_wingman_alert",
				"description": "Send an instant WhatsApp alert exclusively through the WingMan account (never from the read-only Main Account).",
				"inputSchema": map[string]interface{}{
					"type":     "object",
					"required": []string{"message"},
					"properties": map[string]interface{}{
						"phone":   map[string]interface{}{"type": "string", "description": "Target phone (defaults to primary ALLOWED_SENDER_PHONES)"},
						"message": map[string]interface{}{"type": "string"},
					},
				},
			},
			map[string]interface{}{
				"name":        "create_wingman_reminder",
				"description": "Create a reminder in Neon for the WingMan account to send on WhatsApp.",
				"inputSchema": map[string]interface{}{
					"type":     "object",
					"required": []string{"title"},
					"properties": map[string]interface{}{
						"title":         map[string]interface{}{"type": "string"},
						"delay_minutes": map[string]interface{}{"type": "integer", "description": "Minutes from now (default 15)"},
						"urgent":        map[string]interface{}{"type": "boolean"},
					},
				},
			},
		)
	}
	return tools
}

func argString(args map[string]interface{}, key string) string {
	if args == nil {
		return ""
	}
	v, ok := args[key]
	if !ok || v == nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprint(v))
}

func argInt64(args map[string]interface{}, key string) int64 {
	if args == nil {
		return 0
	}
	switch v := args[key].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case int:
		return int64(v)
	default:
		return 0
	}
}

func argBool(args map[string]interface{}, key string) bool {
	if args == nil {
		return false
	}
	b, _ := args[key].(bool)
	return b
}

func toJSONText(v interface{}) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}

func (s *MCPService) executeTool(ctx context.Context, name string, args map[string]interface{}, readOnlyCaller bool) (string, bool) {
	inst := argString(args, "instance")
	if inst == "" {
		inst = s.defaultInst
	}

	switch name {
	case "get_instance_status":
		if s.im != nil {
			return toJSONText(s.im.GetAllStatuses()), false
		}
		if s.remoteURL != "" {
			raw, err := s.callRemoteAPI(ctx, http.MethodGet, "/api/v1/instances", nil)
			if err != nil {
				return err.Error(), true
			}
			return raw, false
		}
		rows, err := s.db.QueryContext(ctx, `SELECT name, jid, COALESCE(read_only, FALSE) FROM wa_instances`)
		if err != nil {
			return err.Error(), true
		}
		defer rows.Close()
		var out []map[string]interface{}
		for rows.Next() {
			var n, jid string
			var ro bool
			if err := rows.Scan(&n, &jid, &ro); err == nil {
				out = append(out, map[string]interface{}{"name": n, "jid": jid, "read_only": ro})
			}
		}
		return toJSONText(out), false

	case "list_inbox_messages":
		limit := int(argInt64(args, "limit"))
		if limit <= 0 {
			limit = 25
		}
		f := InboxFilter{
			InstanceName: inst,
			Sender:       argString(args, "sender"),
			SinceID:      argInt64(args, "since_id"),
			DirectOnly:   argBool(args, "direct_only"),
			GroupOnly:    argBool(args, "group_only"),
			Limit:        limit,
		}
		if s.monitorStore != nil {
			msgs, err := s.monitorStore.ListInboxMessages(ctx, f)
			if err != nil {
				return err.Error(), true
			}
			return toJSONText(msgs), false
		}
		return "monitor store not configured", true

	case "search_inbox_messages":
		q := argString(args, "query")
		if q == "" {
			return "query is required", true
		}
		limit := int(argInt64(args, "limit"))
		if limit <= 0 {
			limit = 25
		}
		msgs, err := s.monitorStore.ListInboxMessages(ctx, InboxFilter{
			InstanceName: inst,
			Query:        q,
			Limit:        limit,
		})
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(msgs), false

	case "watch_realtime_messages":
		sinceID := argInt64(args, "since_id")
		timeoutSec := int(argInt64(args, "timeout_seconds"))
		if timeoutSec <= 0 {
			timeoutSec = 25
		}
		if timeoutSec > 55 {
			timeoutSec = 55
		}

		// Return immediately if messages newer than sinceID are already stored.
		if sinceID > 0 && s.monitorStore != nil {
			existing, err := s.monitorStore.ListInboxMessages(ctx, InboxFilter{
				InstanceName: inst,
				SinceID:      sinceID,
				Limit:        50,
			})
			if err == nil && len(existing) > 0 {
				return toJSONText(existing), false
			}
		}

		if s.hub != nil {
			ch, unsub := s.hub.Subscribe(inst)
			defer unsub()
			timer := time.NewTimer(time.Duration(timeoutSec) * time.Second)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return "cancelled", true
			case <-timer.C:
				return toJSONText([]InboxMessage{}), false
			case msg := <-ch:
				batch := []InboxMessage{msg}
				for len(batch) < 20 {
					select {
					case next := <-ch:
						batch = append(batch, next)
					default:
						return toJSONText(batch), false
					}
				}
				return toJSONText(batch), false
			}
		}

		if !s.isSQLite && s.dbURL != "" {
			msgs, err := s.watchPostgresNotify(ctx, inst, sinceID, time.Duration(timeoutSec)*time.Second)
			if err != nil {
				return err.Error(), true
			}
			return toJSONText(msgs), false
		}
		return "real-time hub unavailable", true

	case "get_inbox_stats":
		stats, err := s.monitorStore.GetInboxStats(ctx, inst)
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(stats), false

	case "list_alert_rules":
		rules, err := s.monitorStore.ListRules(ctx, inst)
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(rules), false

	case "get_chat_conversation":
		chatQuery := argString(args, "chat")
		if chatQuery == "" {
			return "chat is required", true
		}
		limit := int(argInt64(args, "limit"))
		if limit <= 0 {
			limit = 30
		}
		msgs, lbl, err := s.monitorStore.GetChatConversation(ctx, inst, chatQuery, limit)
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(map[string]interface{}{"chat": lbl, "messages": msgs}), false

	case "list_chat_labels":
		limit := int(argInt64(args, "limit"))
		if limit <= 0 {
			limit = 50
		}
		chats, err := s.monitorStore.ListChatLabels(ctx, inst, argString(args, "label"), limit)
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(chats), false

	case "set_chat_label":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot modify chat labels", true
		}
		chatQuery := argString(args, "chat")
		label := argString(args, "label")
		if chatQuery == "" || label == "" {
			return "chat and label are required", true
		}
		found, _ := s.monitorStore.FindMatchingChat(ctx, inst, chatQuery)
		chatJID := ""
		chatName := chatQuery
		chatType := ""
		if found != nil {
			chatJID = found.ChatJID
			chatName = found.ChatName
			chatType = found.ChatType
		} else if strings.Contains(chatQuery, "@") {
			chatJID = chatQuery
		}
		if chatJID == "" {
			return "matching chat not found", true
		}
		if err := s.monitorStore.SetChatLabel(ctx, ChatLabel{
			InstanceName: inst,
			ChatJID:      chatJID,
			ChatName:     chatName,
			ChatType:     chatType,
			Label:        label,
			Priority:     argString(args, "priority"),
			Tags:         argString(args, "tags"),
			Summary:      argString(args, "summary"),
			AutoLabeled:  false,
		}); err != nil {
			return err.Error(), true
		}
		return toJSONText(map[string]interface{}{"chat_jid": chatJID, "label": label, "status": "updated"}), false

	case "auto_label_chats":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot auto-label chats", true
		}
		if s.im == nil || s.im.monitor == nil {
			return "auto_label_chats requires live monitor service (use HTTP /mcp endpoint)", true
		}
		labeled, err := s.im.monitor.AutoLabelChats(ctx, inst, argString(args, "chat"), int(argInt64(args, "limit")))
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(labeled), false

	case "get_all_conversation_context":
		if chatQuery := argString(args, "chat"); chatQuery != "" {
			chat, err := s.monitorStore.FindMatchingChat(ctx, inst, chatQuery)
			if err != nil {
				return err.Error(), true
			}
			if chat == nil {
				return "matching chat not found", true
			}
			return toJSONText(chat), false
		}
		labels, err := s.monitorStore.ListChatLabels(ctx, inst, argString(args, "label"), int(argInt64(args, "limit")))
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(labels), false

	case "query_vstudy":
		if s.vstudy == nil {
			return "vstudy service not initialized", true
		}
		entry, err := s.vstudy.FetchSection(ctx, argString(args, "section"), argString(args, "query"))
		if err != nil {
			return err.Error(), true
		}
		if entry == nil {
			return "section not synced yet in Neon vstudy_cache", false
		}
		return toJSONText(entry), false

	case "list_vstudy_events":
		if s.vstudy == nil || s.vstudy.store == nil {
			return "vstudy store not initialized", true
		}
		limit := int(argInt64(args, "limit"))
		events, err := s.vstudy.store.ListEvents(ctx, argBool(args, "pending_only"), limit)
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(events), false

	case "analyze_all_conversations":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot trigger context analysis", true
		}
		if s.im == nil || s.im.monitor == nil {
			return "analyze_all_conversations requires live monitor service (use HTTP /mcp endpoint)", true
		}
		if chatQuery := argString(args, "chat"); chatQuery != "" {
			lbl, err := s.im.monitor.AnalyzeChatContext(ctx, inst, chatQuery)
			if err != nil {
				return err.Error(), true
			}
			return toJSONText(lbl), false
		}
		analyzed, err := s.im.monitor.AnalyzeAllPending(ctx, inst, int(argInt64(args, "limit")))
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(analyzed), false

	case "propose_wingman_message":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot queue outbound messages", true
		}
		recipient := argString(args, "recipient")
		message := argString(args, "message")
		if recipient == "" || message == "" {
			return "recipient and message are required", true
		}
		target, label := s.monitorStore.ResolveRecipientTarget(ctx, inst, recipient)
		if target == "" {
			return "could not resolve recipient phone or JID", true
		}
		owner := ""
		if s.assistant != nil && len(s.assistant.cfg.AllowedPhones) > 0 {
			owner = s.assistant.cfg.AllowedPhones[0]
		} else {
			owner = normalizePhone(strings.Split(os.Getenv("ALLOWED_SENDER_PHONES"), ",")[0])
		}
		if owner == "" {
			return "no ALLOWED_SENDER_PHONES owner configured for approval", true
		}
		ps, err := s.monitorStore.CreatePendingSend(ctx, owner, target, label, message, argString(args, "reason"))
		if err != nil {
			return err.Error(), true
		}
		if s.assistant != nil {
			if wm := s.assistant.findConnectedInstance(); wm != nil && !wm.IsReadOnly() {
				prompt := fmt.Sprintf("📤 *Approval Required (#send-%d)*\nTo: *%s* (%s)\nMessage:\n%s\n\nReply *approve #%d* to send via WingMan, or *reject #%d* to cancel.", ps.ID, ps.RecipientLabel, ps.Target, ps.Message, ps.ID, ps.ID)
				_, _ = wm.SendTextMessage(owner, prompt)
			}
		}
		return toJSONText(ps), false

	case "add_alert_rule":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot modify alert rules", true
		}
		delay := int(argInt64(args, "remind_delay_mins"))
		id, err := s.monitorStore.AddRule(ctx, MonitorRule{
			InstanceName:    inst,
			RuleType:        argString(args, "rule_type"),
			Pattern:         argString(args, "pattern"),
			Action:          argString(args, "action"),
			RemindDelayMins: delay,
		})
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(map[string]interface{}{"id": id, "status": "created"}), false

	case "delete_alert_rule":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot delete alert rules", true
		}
		id := argInt64(args, "id")
		if err := s.monitorStore.DeleteRule(ctx, id); err != nil {
			return err.Error(), true
		}
		return toJSONText(map[string]interface{}{"id": id, "status": "deleted"}), false

	case "send_wingman_alert":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot trigger outbound messages", true
		}
		message := argString(args, "message")
		if message == "" {
			return "message is required", true
		}
		phone := argString(args, "phone")
		if s.assistant != nil {
			if phone == "" && len(s.assistant.cfg.AllowedPhones) > 0 {
				phone = s.assistant.cfg.AllowedPhones[0]
			} else if phone != "" {
				if _, ok := s.assistant.cfg.AllowedSet[normalizePhone(phone)]; !ok {
					return "send_wingman_alert only sends to owner ALLOWED_SENDER_PHONES; use propose_wingman_message for third-party recipients (requires user approval)", true
				}
			}
			wm := s.assistant.findConnectedInstance()
			if wm == nil || wm.IsReadOnly() {
				return "WingMan instance is not connected (read-only instances are blocked from sending)", true
			}
			msgID, err := wm.SendTextMessage(phone, message)
			if err != nil {
				return err.Error(), true
			}
			return toJSONText(map[string]interface{}{"instance": wm.instanceName, "message_id": msgID, "status": "sent"}), false
		}
		if s.remoteURL != "" {
			if phone == "" {
				phone = strings.TrimSpace(os.Getenv("ALLOWED_SENDER_PHONES"))
				if idx := strings.Index(phone, ","); idx > 0 {
					phone = phone[:idx]
				}
			}
			wingName := strings.TrimSpace(os.Getenv("ASSISTANT_INSTANCE_NAME"))
			if wingName == "" {
				wingName = "WingMan"
			}
			raw, err := s.callRemoteAPI(ctx, http.MethodPost, "/api/v1/instances/"+wingName+"/send/text", map[string]string{
				"phone":   phone,
				"message": message,
			})
			if err != nil {
				return err.Error(), true
			}
			return raw, false
		}
		return "WingMan sender unavailable (set FLARENET_URL + GLOBAL_API_KEY in stdio mode, or use /mcp endpoint)", true

	case "create_wingman_reminder":
		if readOnlyCaller {
			return "forbidden: read-only API key cannot create reminders", true
		}
		title := argString(args, "title")
		if title == "" {
			return "title is required", true
		}
		delay := int(argInt64(args, "delay_minutes"))
		if delay <= 0 {
			delay = 15
		}
		phone := ""
		loc := time.UTC
		if s.assistant != nil {
			if len(s.assistant.cfg.AllowedPhones) > 0 {
				phone = s.assistant.cfg.AllowedPhones[0]
			}
			if s.assistant.cfg.Location != nil {
				loc = s.assistant.cfg.Location
			}
		} else {
			phone = strings.TrimSpace(os.Getenv("ALLOWED_SENDER_PHONES"))
			if idx := strings.Index(phone, ","); idx > 0 {
				phone = phone[:idx]
			}
			phone = normalizePhone(phone)
		}
		if phone == "" {
			return "no ALLOWED_SENDER_PHONES configured", true
		}
		maxRep := 1
		if argBool(args, "urgent") {
			maxRep = urgentReminderRepeats
		}
		if s.assistantStore == nil {
			return "assistant store not available", true
		}
		id, _, err := s.assistantStore.CreateSchedule(ctx, CreateScheduleParams{
			Phone:      phone,
			Title:      title,
			ItemType:   "REMINDER",
			RemindAt:   time.Now().In(loc).Add(time.Duration(delay) * time.Minute),
			Recurrence: "NONE",
			Status:     "PENDING",
			MaxRepeats: maxRep,
		})
		if err != nil {
			return err.Error(), true
		}
		return toJSONText(map[string]interface{}{"id": id, "status": "scheduled", "delay_minutes": delay}), false

	default:
		return "unknown tool: " + name, true
	}
}

func (s *MCPService) readResource(ctx context.Context, uri string) (string, error) {
	switch uri {
	case "whatsapp://inbox/recent":
		msgs, err := s.monitorStore.ListInboxMessages(ctx, InboxFilter{InstanceName: s.defaultInst, Limit: 30})
		if err != nil {
			return "", err
		}
		return toJSONText(msgs), nil
	case "whatsapp://rules/active":
		rules, err := s.monitorStore.ListRules(ctx, s.defaultInst)
		if err != nil {
			return "", err
		}
		return toJSONText(rules), nil
	case "whatsapp://instances/status":
		txt, isErr := s.executeTool(ctx, "get_instance_status", nil, true)
		if isErr {
			return "", fmt.Errorf("%s", txt)
		}
		return txt, nil
	default:
		return "", fmt.Errorf("unknown resource URI: %s", uri)
	}
}

func (s *MCPService) watchPostgresNotify(ctx context.Context, inst string, sinceID int64, timeout time.Duration) ([]InboxMessage, error) {
	listenDSN := strings.TrimSpace(os.Getenv("DATABASE_URL_UNPOOLED"))
	if listenDSN == "" {
		listenDSN = s.dbURL
	}
	listener := pq.NewListener(listenDSN, 2*time.Second, 20*time.Second, nil)
	if err := listener.Listen("wa_inbox_new"); err != nil {
		_ = listener.Close()
		return nil, err
	}
	defer listener.Close()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return []InboxMessage{}, nil
		case n := <-listener.Notify:
			if n == nil {
				continue
			}
			var payload struct {
				ID       int64  `json:"id"`
				Instance string `json:"instance"`
			}
			if err := json.Unmarshal([]byte(n.Extra), &payload); err == nil {
				if inst != "" && !strings.EqualFold(inst, payload.Instance) {
					continue
				}
			}
			msgs, err := s.monitorStore.ListInboxMessages(ctx, InboxFilter{
				InstanceName: inst,
				SinceID:      sinceID,
				Limit:        25,
			})
			if err == nil && len(msgs) > 0 {
				return msgs, nil
			}
		}
	}
}

func (s *MCPService) callRemoteAPI(ctx context.Context, method, path string, body interface{}) (string, error) {
	var bodyReader io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.remoteURL+path, bodyReader)
	if err != nil {
		return "", err
	}
	if s.remoteAPIKey != "" {
		req.Header.Set("apikey", s.remoteAPIKey)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("remote API HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return string(raw), nil
}
