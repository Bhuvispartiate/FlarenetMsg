# Deploy WingMan (Flarenet-Msg) on Render Free + Neon Postgres

## 1. Create a Free Neon PostgreSQL Database
1. Sign in at [neon.tech](https://neon.tech) (no credit card required) and create a project.
2. Copy the **Connection String** (e.g. `postgresql://user:pass@ep-xxx.aws.neon.tech/neondb?sslmode=require`).

## 2. Push Code to GitHub
Push this repository to your GitHub account.
- `.env`, `*.db*`, `*.exe`, and `training-data/` are already excluded in `.gitignore` and `.dockerignore`.

## 3. Deploy on Render (Blueprint or Docker Web Service)
1. Sign in at [render.com](https://render.com) → **New +** → **Blueprint** (select your repo; it uses `render.yaml`) **or** **Web Service** (Runtime: **Docker**, Plan: **Free**, Health Check Path: `/health`).
2. Fill in the secret environment variables:
   - `DATABASE_URL` = your Neon Postgres URL (`postgresql://...?sslmode=require`)
   - `DASHBOARD_PASS` = your admin password for the web dashboard
   - `GEMINI_API_KEYS` = your comma-separated Gemini keys (`AQ....`)
3. Verify `ALLOWED_SENDER_PHONES=919360406137`, `ASSISTANT_INSTANCE_NAME=WingMan`, `GEMINI_MODEL=gemini-3.5-flash-lite`, `APP_TIMEZONE=Asia/Kolkata`, `DAILY_BRIEFING_TIME=08:00`, `ASSISTANT_DEBOUNCE_MS=0`, `ASSISTANT_SKILL_FILE=../WINGMAN_SKILL.md`.

## 4. Pair Your WhatsApp Number (One Time)
1. Open `https://<your-render-app>.onrender.com` and log in (`admin` + `DASHBOARD_PASS`).
2. Create an instance named **`WingMan`** and scan the QR code from `+91 78069 06137`.
3. The WhatsApp session is saved in Neon Postgres, so it automatically reconnects across Render restarts.

## 5. Keep Render Awake 24/7 (Free)
Render Free spins down after 15 minutes of no HTTP traffic, while giving **750 free hours/month** (enough for 1 service 24/7).
1. Create a free monitor on **UptimeRobot** or **cron-job.org**.
2. Point it to `https://<your-render-app>.onrender.com/health` every **10 minutes** (`GET` or `HEAD`).
3. `/health` checks in-memory status **without** waking Neon Postgres, so Neon still scales to zero when idle and stays within its 100 CU-hours/month free tier.
