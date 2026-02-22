# Media Pipeline Worker (Telegram -> Bunny Stream)

## Legal and ethical use (required)
Use this only for channels where you are an owner/admin or have explicit permission to redistribute media.

The runtime enforces:
- `legal.require_explicit_permission: true`
- `legal.permission_acknowledged: true` must be explicitly set by you.

## What this service does
- Runs a long-lived worker: `python main.py worker`
- Accepts enqueue triggers from:
  - Telegram bot DM (allowlisted users only)
  - Optional HTTP endpoint (`POST /enqueue`)
- Stores requests/jobs in SQLite (`pipeline.db`)
- Downloads media from Telegram via **Telethon** (server-side bandwidth, not home internet)
- Processes media and uploads to Bunny Stream using existing adapter
- Logs to `pipeline.log`

## Core commands
```powershell
python main.py init
python main.py worker
python main.py api --host 0.0.0.0 --port 8000
python main.py doctor
python main.py status
python main.py retry-failed --to NEW
python main.py retry-failed --to READY
```

## Setup
### 1) Create venv and install
Windows (PowerShell):
```powershell
cd a:\Private-Web\media-pipeline
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Linux/macOS:
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2) Configure `.env`
Required for worker runtime:
- User mode: `TELETHON_API_ID`, `TELETHON_API_HASH`
- Bot mode: `TELEGRAM_BOT_TOKEN`
- Bunny Stream adapter: `BUNNY_STREAM_LIBRARY_ID`, `BUNNY_STREAM_API_KEY`

Optional:
- `TELEGRAM_BOT_TOKEN` (required if using bot DM trigger)
- `ADMIN_TOKEN` (required if using HTTP `/enqueue`)
- `TELETHON_SESSION` (override session path/name)
- `BUNNY_STREAM_COLLECTION_ID`
- `BUNNY_STREAM_PLAYBACK_BASE_URL`

### 3) Configure `config.yaml`
Set:
- `legal.permission_acknowledged: true` (only if authorized)
- `telegram.channel` (default channel for `msg_id=<id>`)
- `telegram.allowed_channels` (enforced allowlist for all triggers)
- `telegram.bot.allowed_user_ids` (DM trigger allowlist)
- Optional safety: `telegram.download_min_free_bytes` (fail fast when disk is too low)

### 4) Initialize runtime
```powershell
python main.py init
```

## Start worker
```powershell
python main.py worker
```

This keeps running until SIGINT/CTRL+C.

## Doctor command
Run diagnostics:
```powershell
python main.py doctor
```

It reports:
- interpreter path
- `.env` load status and resolved config path
- ffmpeg/ffprobe detection
- Telethon session path + existence
- startup env validation status
- whether configured `telegram.channel` resolves via Telethon

## Trigger via Telegram bot DM
Bot accepts only users in `telegram.bot.allowed_user_ids`.

Accepted message formats:
- `https://t.me/c/1854785121/44`
- `https://t.me/publicchannel/44`
- `-1001854785121/44`
- `-1001854785121:44`
- `channel=-1001854785121 msg_id=44`
- `msg_id=44` (uses `telegram.channel`)
- Optional title:
  - `title=My Nice Video`
  - `channel=-1001854785121 msg_id=44 title=My Nice Video`

Forwarded channel messages to the bot are also supported.

Bot responses:
- Queue confirmation:
  - `Queued ✅ job_id=..., channel=..., message_id=..., title=...`
- Completion notice (when available):
  - `Uploaded ✅ cdn_key=... playback_url=...`

## Trigger via HTTP endpoint (optional)
Run API server:
```powershell
python main.py api --host 0.0.0.0 --port 8000
```

Endpoint:
- `POST /enqueue`
- Header: `X-Admin-Token: <ADMIN_TOKEN>`
- JSON body:
  - `{ "channel": "-1001854785121", "message_id": 44, "title": "My Title" }`

`channel` is optional; if omitted, `telegram.channel` is used.

Example cURL:
```bash
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -H "X-Admin-Token: $ADMIN_TOKEN" \
  -d '{"channel":"-1001854785121","message_id":44,"title":"My Nice Video"}'
```

Example cURL (default channel):
```bash
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -H "X-Admin-Token: $ADMIN_TOKEN" \
  -d '{"message_id":44}'
```

## SQLite state
`pipeline.db` contains:
- `jobs`
- `requests`
- `state`

Request lifecycle:
- `NEW` -> worker resolves media and creates/enqueues job
- `DONE` -> job created successfully (`pipeline_job_id` recorded)
- `FAILED` -> invalid/unauthorized/unresolvable request

## Deployment
### Option A: VPS with Docker (recommended)
Files:
- `Dockerfile`
- `docker-compose.yml`

Start worker:
```bash
docker compose up -d worker
```

Start worker + API:
```bash
docker compose --profile api up -d
```

Tail logs:
```bash
docker compose logs -f worker
docker compose logs -f api
```

The compose file mounts the project directory so `pipeline.db`, `pipeline.log`, and media folders persist on host.

### Option B: Fly.io / Railway
Use a true worker process (always-on background process), not only web request handlers.

Recommended process commands:
- worker: `python main.py worker`
- optional API: `uvicorn media_pipeline.api_server:create_app_from_env --factory --host 0.0.0.0 --port $PORT`

### Render note
Render free web services are HTTP-only and can sleep, so they are not suitable for always-on worker processing.
Use a Render paid worker/background service if deploying on Render.

## Troubleshooting
- `ffmpeg not found` / `ffprobe not found`
  - Install ffmpeg and ensure binaries are in `PATH`, or disable related processing features.

- `Cannot resolve channel ...` / `Cannot find any entity`
  - Ensure Telethon account is a member of the channel.
  - Prefer `@username` when available.
  - Ensure requested channel is in `telegram.allowed_channels`.

- Telethon session unauthorized
  - Authorize the Telethon session first (or provide valid `TELETHON_SESSION`).
  - Ensure `TELETHON_API_ID`/`TELETHON_API_HASH` are correct.

- Bot trigger rejected
  - Add your Telegram numeric user id to `telegram.bot.allowed_user_ids`.

- HTTP enqueue returns 401
  - Verify `X-Admin-Token` matches `ADMIN_TOKEN`.
