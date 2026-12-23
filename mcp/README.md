# Flarenet-Msg MCP Server (Read-Only Main Account + WingMan Alerts)

The MCP server exposes real-time WhatsApp message ingestion (stored in Neon Postgres) and WingMan instant alert / reminder tools while enforcing **strict read-only protection** on your Main Account (`Bhuvi`).

## Architecture
- **Main Account (`Bhuvi`)**: Strictly read-only. Outbound messaging is blocked at `SendTextMessage`, `/api/v1/instances/Bhuvi/send/text` (`403 Forbidden`), and `AuthMiddleware` (its API key can only access read endpoints and read-only MCP tools).
- **Neon Storage (`wa_inbox_messages`, `wa_monitor_rules`)**: Every incoming message on `Bhuvi` is persisted to Neon in real time, fanned out to live SSE subscribers (`/api/v1/inbox/stream`), and emitted via PostgreSQL `pg_notify('wa_inbox_new', ...)`.
- **WingMan Account (`WingMan`)**: Dispatches instant WhatsApp alerts and scheduled follow-up reminders when messages match alert rules or `MONITOR_ALERT_MODE=smart` cues.

## Option 1: Remote HTTP MCP (24×7 Render Deployment)
Point any HTTP-capable MCP client at:
- **URL:** `https://<your-render-app>.onrender.com/mcp`
- **Read-Only Header (Main Account key):** `apikey: <READONLY_INSTANCE_API_KEY>` (allows reading `Bhuvi` inbox/status/stream only; blocks rule writes and alerts)
- **Full Assistant Header (Admin key):** `apikey: <GLOBAL_API_KEY>` (allows reading `Bhuvi` + managing alert rules + sending WingMan alerts/reminders)

## Option 2: Local Stdio MCP (`server mcp`)
Build or run from `Flarenet-Msg/api`:
```powershell
go build -o server.exe .
```
Add to your MCP config (`mcp_config.json`):
```json
{
  "mcpServers": {
    "flarenet-whatsapp": {
      "command": "C:\\Users\\bhuvi\\Downloads\\Dona-AI\\Flarenet-Msg\\api\\server.exe",
      "args": ["mcp"],
      "env": {
        "DATABASE_URL": "postgresql://...",
        "DATABASE_URL_UNPOOLED": "postgresql://...",
        "FLARENET_URL": "https://<your-render-app>.onrender.com",
        "FLARENET_API_KEY": "<GLOBAL_API_KEY>",
        "MCP_DEFAULT_INSTANCE": "Bhuvi"
      }
    }
  }
}
```

## Available MCP Tools
- `get_instance_status` — Live connection and `read_only` status for `Bhuvi` and `WingMan`.
- `list_inbox_messages` — Read messages stored in Neon (`instance`, `sender`, `since_id`, `direct_only`, `group_only`, `limit`).
- `search_inbox_messages` — Search captured messages in Neon by keyword, sender, or phone.
- `watch_realtime_messages` — Wait in real time via `InboxHub` or Neon `LISTEN wa_inbox_new` for incoming messages.
- `get_inbox_stats` — Message totals, DM/group breakdown, alert counts, and top senders.
- `get_chat_conversation` — Read the stored conversation thread and label metadata for any Main Account contact or group.
- `list_chat_labels`, `set_chat_label`, `auto_label_chats` — View, manually set, or AI-classify labels (`Client`, `Partner`, `Team`, `Project`, etc.) on Main Account chats and groups from their past conversation.
- `list_alert_rules`, `add_alert_rule`, `delete_alert_rule` — Manage `KEYWORD`, `SENDER`, `GROUP`, or `ALL_DM` rules with `ALERT` or `ALERT_AND_REMIND`.
- `propose_wingman_message` — Queue a message from `WingMan` to any contact/group with **mandatory WhatsApp approval** (`approve #<id>`) from the owner before sending.
- `send_wingman_alert` — Send an instant WhatsApp self-alert exclusively to `ALLOWED_SENDER_PHONES` via `WingMan` (blocked on `Bhuvi`).
- `create_wingman_reminder` — Schedule a WingMan follow-up reminder in Neon.
