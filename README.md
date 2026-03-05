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
- Stores requests/jobs/state in shared MongoDB (`DATABASE_URL`)
- Downloads media from Telegram via **Telethon** (server-side bandwidth, not home internet)
- Processes media and uploads to Bunny Stream using existing adapter
- Logs to `pipeline.log`

## Core commands
```powershell
python main.py init
python main.py auth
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
- Bunny Stream adapter:
  - `BUNNY_MEDIA_API_KEY` (or `BUNNY_API_KEY` fallback)
  - `BUNNY_SHORTS_API_KEY` (or `BUNNY_API_KEY` fallback)
  - `BUNNY_MEDIA_LIBRARY_ID`, `BUNNY_SHORTS_LIBRARY_ID`

Optional:
- `TELEGRAM_BOT_TOKEN` (required if using bot DM trigger)
- `MEDIA_PIPELINE_DB_PATH` (override local state file path)
- `TELEGRAM_DOWNLOAD_MIN_FREE_BYTES` (override telegram.download_min_free_bytes)
- `ADMIN_TOKEN` (required if using HTTP `/enqueue`)
- `ADMIN_SYNC_URL` (streaming backend admin sync endpoint)
- `ADMIN_SYNC_TOKEN` (token for `x-admin-token` header when using `-s sync`)
- `ADMIN_SYNC_TIMEOUT_SECONDS` (read timeout for sync trigger request, default `300`, minimum enforced `300`)
- `ADMIN_SYNC_CONNECT_TIMEOUT_SECONDS` (connect timeout, default `10`)
- `ADMIN_SYNC_RETRIES` (retry count for timeout/5xx/429 sync errors, default `2`)
- `ADMIN_SYNC_RETRY_BACKOFF_SECONDS` (backoff base between retries, default `2`)
- `TELETHON_SESSION` (override session path/name)
- `TELETHON_SESSION_STRING` (portable authorized Telethon StringSession)
- `BUNNY_MEDIA_COLLECTION_ID`
- `BUNNY_SHORTS_COLLECTION_ID`
- `SHORT_VIDEO_MAX_DURATION_SECONDS` (default `120`)
- `BUNNY_STREAM_PLAYBACK_BASE_URL`

### 3) Configure `config.yaml`
Set:
- `legal.permission_acknowledged: true` (only if authorized)
- `DATABASE_URL` (shared MongoDB URI)
- `database.name` (logical DB name, default `media_pipeline`)
- `telegram.channel` (default channel for `msg_id=<id>`)
- `telegram.allowed_channels` (enforced allowlist for all triggers)
- `telegram.bot.allowed_user_ids` (DM trigger allowlist)
- Optional safety: `telegram.download_min_free_bytes` (fail fast when disk is too low)

### 4) Initialize runtime
```powershell
python main.py init
```

### 5) Authorize Telethon session (required once)
```powershell
python main.py auth
```

To export a reusable session string for Railway variables:
```powershell
python main.py auth --print-session-string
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
- whether `TELETHON_SESSION_STRING` is configured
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
- `-s sync` (trigger admin sync endpoint using `ADMIN_SYNC_URL` + `ADMIN_SYNC_TOKEN`)
- `-s sync <token>` or `-s sync "<token>"` (same trigger, token override from message)
- Optional title:
  - `title=My Nice Video`
  - `title=My Nice Video,Short description,creator-slug,Sports;Music,sports;music`
  - `channel=-1001854785121 msg_id=44 title=My Nice Video`

Forwarded channel messages to the bot are also supported.

Bot responses:
- Queue confirmation:
  - `Queued ✅ job_id=..., channel=..., message_id=..., title=...`
- Completion notice (when available):
  - `Uploaded ✅ cdn_key=... playback_url=...`

Title metadata compatibility:
- Recommended canonical format (CSV 5-part):
  - `title,description,creatorSlug,categories,categorySlugs`
- Old 7-part metadata titles are accepted:
  - `title,description,creatorSlug,categories,categorySlugs,isTrending,isFeatured`
- Legacy key-value metadata is accepted:
  - `title="..." description="..." creatorSlug=... categories=... categorySlugs=...`
- The worker auto-normalizes legacy metadata to the backend 5-part format:
  - `title,description,creatorSlug,categories,categorySlugs`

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

## Shared state (MongoDB)
Mongo collections:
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

The compose file mounts project folders for logs/media artifacts and uses shared MongoDB (`DATABASE_URL`).

### Option B: Fly.io / Railway
Use a true worker/background service (always-on), not only request-driven web handlers.

Railway setup (worker):
1. Deploy this repo as a Railway service.
2. Attach a persistent volume mounted at `/data`.
3. Use `railway.json` default start command:
   - `python main.py --config config.railway.yaml --env /dev/null worker`
4. Set Railway variables:
   - `TELEGRAM_CHANNEL`
   - `TELETHON_API_ID`
   - `TELETHON_API_HASH`
   - `BUNNY_MEDIA_API_KEY` (or `BUNNY_API_KEY` fallback)
   - `BUNNY_SHORTS_API_KEY` (or `BUNNY_API_KEY` fallback)
   - `BUNNY_MEDIA_LIBRARY_ID`
   - `BUNNY_SHORTS_LIBRARY_ID`
   - `BUNNY_MEDIA_COLLECTION_ID`
   - `BUNNY_SHORTS_COLLECTION_ID`
   - optional: `TELEGRAM_BOT_TOKEN`, `TELETHON_SESSION`, `TELETHON_SESSION_STRING`, `SHORT_VIDEO_MAX_DURATION_SECONDS`

Shorts collection routing (Bunny Stream):
- If processed video duration is `<= SHORT_VIDEO_MAX_DURATION_SECONDS`, upload routes to shorts library + shorts collection.
- If duration is missing or above threshold, upload forces no Bunny collection assignment (normal videos).

Notes:
- `config.railway.yaml` stores DB/logs/session and active media working folders under `/data`.
- Failed-job artifacts are deleted on terminal failure (not persisted under `/data`).
- With MongoDB, request enqueue + worker processing can run on separate hosts sharing the same `DATABASE_URL`.
- For HTTP trigger on Railway, either:
  - use bot DM trigger (recommended with single worker service), or
  - move to shared external DB before splitting API and worker services.

### Render note
Render free web services are HTTP-only and can sleep, so they are not suitable for always-on worker processing.
Use a Render paid worker/background service if deploying on Render.

## Recovery runbook (existing uploads)
After deploying parser compatibility updates, run one backend sync to re-parse historical Bunny title metadata:

1. Deploy `streaming-backend` with KV+CSV title parsing enabled.
2. Trigger `POST /api/admin/sync-bunny` with your `x-admin-token`.
3. Verify metadata fields (`title`, `description`, `creatorSlug`, `categories`, `categorySlugs`) were restored for old uploads.

## Troubleshooting
- `ffmpeg not found` / `ffprobe not found`
  - Install ffmpeg and ensure binaries are in `PATH`, or disable related processing features.

- `Cannot resolve channel ...` / `Cannot find any entity`
  - Ensure Telethon account is a member of the channel.
  - Prefer `@username` when available.
  - Ensure requested channel is in `telegram.allowed_channels`.

- Telethon session unauthorized
  - Authorize the Telethon session first (`python main.py auth`) or provide valid `TELETHON_SESSION` / `TELETHON_SESSION_STRING`.
  - Ensure `TELETHON_API_ID`/`TELETHON_API_HASH` are correct.

- Insufficient free disk space for Telegram download
  - Lower `telegram.download_min_free_bytes` in config, or set `TELEGRAM_DOWNLOAD_MIN_FREE_BYTES=0` in env.

- Bot trigger rejected
  - Add your Telegram numeric user id to `telegram.bot.allowed_user_ids`.

- HTTP enqueue returns 401
  - Verify `X-Admin-Token` matches `ADMIN_TOKEN`.

- `-s sync` returns `ReadTimeout`
  - Increase `ADMIN_SYNC_TIMEOUT_SECONDS` (for long Bunny sync runs).
  - Optionally raise `ADMIN_SYNC_RETRIES` to tolerate transient backend slowness.

- Database path issues
  - Ensure `DATABASE_URL` points to a reachable MongoDB instance.
