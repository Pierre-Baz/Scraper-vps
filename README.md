# Media Pipeline (Telegram -> Local Processing -> CDN)

## Legal and ethical use (required)
This project is intended only for channels where you:
- own/admin the Telegram channel, or
- have explicit permission to download and redistribute the media.

Do not use this pipeline for unauthorized copying or redistribution.

The runtime enforces an explicit legal gate in `config.yaml`:
- `legal.require_explicit_permission: true`
- `legal.permission_acknowledged: false` by default

The app will not start until you intentionally set `permission_acknowledged: true`.

## What this pipeline does
- Watches one configured Telegram channel for new posts with videos.
- Optionally includes document messages when the document is a video file.
- Downloads each video locally.
- Optionally extracts metadata, creates thumbnails, and transcodes (mp4 or HLS).
- Uploads processed output to Bunny Stream API (default) or S3-compatible API.
- Deletes local processed artifacts after successful upload to reduce disk usage.
- Keeps runtime state in memory only (no SQLite/database files).
- Uses worker queues with retries/backoff and status tracking.

## Architecture
- Watcher: polls Telegram source (Bot API mode or Telethon user mode).
- Queue scheduler: scans in-memory state for due jobs and feeds in-process queues.
- Download/processing workers: `NEW -> PROCESSING -> DOWNLOADED -> READY`.
- Upload workers: `READY -> UPLOADING -> UPLOADED`.
- Retry handler: exponential backoff with `retries_count` and `next_attempt_at`.
- Dedupe: in-memory by `telegram_message_id` (optional SHA256 dedupe while process is running).
- Observability: structured logs to console.

## Project layout
```text
media-pipeline/
  incoming/
  processing/
  ready/
  failed/
  src/
    media_pipeline/
      cdn/
      telegram/
      __init__.py
      __main__.py
      cli.py
      config.py
      db.py
      logging_utils.py
      pipeline.py
      processing.py
      types.py
      utils.py
  tests/
  .env
  .env.example
  config.yaml
  main.py
  README.md
  requirements.txt
```

## Requirements
- Python 3.11+
- Optional: `ffmpeg`/`ffprobe` installed and available in `PATH` for metadata/thumbnail/transcode.

## Windows setup (PowerShell)
```powershell
cd a:\Private-Web\media-pipeline
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
```

Edit:
- `.env` for credentials/secrets
- `config.yaml` for channel/mode/paths/workers

Then acknowledge legal permission explicitly:
- set `legal.permission_acknowledged: true` in `config.yaml` only if authorized

Initialize folders:
```powershell
python main.py init
```

Run pipeline:
```powershell
python main.py run
```

## Linux/macOS quick setup
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python main.py init
python main.py run
```

## Render deployment (free-tier web service)
Use a Render **Web Service** (free tier compatible) with a tiny health server wrapper.

Files included for this:
- `render.yaml` (web service blueprint)
- `config.render.yaml` (runtime paths for ephemeral filesystem)
- `run_web.py` (runs `main.py run` + health server)
- `health_server.py` (binds `0.0.0.0:$PORT`, serves `/` and `/health`)

Steps:
1. Push this repo to GitHub/GitLab.
2. In Render, create a new service from `render.yaml` (Blueprint deploy).
3. Set env vars in Render dashboard:
   - `TELEGRAM_MODE` = `bot` (recommended for Render) or `user`
   - `TELEGRAM_CHANNEL` = your channel username/id (example: `-100123...`)
   - Telegram mode:
     - Bot mode: `TELEGRAM_BOT_TOKEN`
     - User mode: `TELETHON_API_ID`, `TELETHON_API_HASH` (optional `TELETHON_SESSION`)
   - Bunny:
     - `BUNNY_STREAM_LIBRARY_ID`
     - `BUNNY_STREAM_API_KEY`
     - optional `BUNNY_STREAM_COLLECTION_ID`
     - optional `BUNNY_STREAM_PLAYBACK_BASE_URL`
4. Keep `legal.permission_acknowledged: true` in `config.render.yaml` only if authorized.
   `TELEGRAM_MODE` and `TELEGRAM_CHANNEL` env vars override file values.
5. Deploy. Service runs:
   - `python run_web.py`
   - starts pipeline (`python main.py run`) and health endpoint in parallel.

Notes:
- Free-tier web services can sleep when idle. Ping `/health` periodically if you need to reduce sleep time.
- Free-tier filesystem is ephemeral. `config.render.yaml` uses `runtime/...` paths that can reset on restart/redeploy.
- If using Telethon file sessions, re-auth may be required after container resets unless you provide `TELETHON_SESSION`.

## Telegram modes

### A) Bot mode (`telegram.mode: bot`)
Use when a bot can receive channel posts from your channel.

High-level setup:
1. Create bot via `@BotFather`.
2. Add bot to your channel.
3. Give bot permission to read channel posts.
4. Put bot token in `.env` as `TELEGRAM_BOT_TOKEN`.
5. Set `telegram.channel` in `config.yaml` to channel username (`@...`) or channel id.

Notes:
- Backfill in Bot mode is limited to what `getUpdates` still holds; it is not full historical fetch.

### B) User session mode (`telegram.mode: user`)
Use when Bot API cannot access channel and you are authorized to access it.

Set in `.env`:
- `TELETHON_API_ID`
- `TELETHON_API_HASH`
- optional `TELETHON_SESSION`

Set in `config.yaml`:
- `telegram.mode: user`
- `telegram.channel: ...`
- `telegram.user.session_name: ...` (used if `TELETHON_SESSION` not set)

If session is not authorized, Telethon mode will fail fast and ask for an authorized session.

## Telegram text commands
- `-t your title`:
  assigns title to the oldest pending video that still has no title.
- `-s sync`:
  triggers your admin sync HTTP endpoint (same effect as running manual PowerShell `Invoke-RestMethod`).

Configure sync trigger in env:
- `ADMIN_SYNC_URL` (example: `https://streaming-backend-vn10.onrender.com/api/admin/sync-bunny`)
- `ADMIN_SYNC_TOKEN` (sent in `x-admin-token` header by default)
- optional `ADMIN_SYNC_HEADER` (default `x-admin-token`)
- optional `ADMIN_SYNC_TIMEOUT_SECONDS` (default `30`)

## CDN adapters
Implemented adapters:
- `BunnyStreamAdapter` (default): Bunny Stream API create + binary upload flow.
- `S3CdnAdapter`: S3-compatible object upload.

### Bunny Stream (default)
Flow used by this project:
1. `POST /library/{libraryId}/videos` to create a video id.
2. `PUT /library/{libraryId}/videos/{videoId}` with binary body to upload media.

Configure in `.env`:
- `BUNNY_STREAM_LIBRARY_ID`
- `BUNNY_STREAM_API_KEY`
- optional `BUNNY_STREAM_COLLECTION_ID`
- optional `BUNNY_STREAM_PLAYBACK_BASE_URL` (defaults to `https://iframe.mediadelivery.net/embed`)

Configure in `config.yaml`:
- `cdn.adapter: bunny_stream`
- `cdn.key_prefix: media`

Notes:
- Bunny Stream handles its own streaming/transcoding pipeline.
- Local `hls` folder output is blocked for Bunny adapter; use `mp4` or disable transcode.

### S3-compatible (optional)
Switch `config.yaml`:
- `cdn.adapter: s3`

Configure in `.env`:
- `CDN_S3_ACCESS_KEY_ID`
- `CDN_S3_SECRET_ACCESS_KEY`
- `CDN_S3_BUCKET`
- `CDN_S3_REGION`
- optional `CDN_S3_ENDPOINT_URL` (for R2/Backblaze/MinIO)
- optional `CDN_S3_PUBLIC_BASE_URL` (custom public domain)

## CLI commands
```powershell
python main.py init
python main.py run
python main.py status
python main.py retry-failed --to NEW
python main.py retry-failed --to READY
python main.py backfill --limit 200
```

## Runtime state
This version does not use SQLite or any SQL database.
Job state, retries, dedupe, and Telegram offsets are in-memory for the active process only.
If the process restarts, runtime state resets.

## Processing behavior
- Metadata extraction: `ffprobe` (skips gracefully if unavailable).
- Thumbnail: `ffmpeg` frame at configured second (skips gracefully if unavailable).
- Transcode: off by default.
- Formats when enabled:
  - `mp4` (H.264/AAC)
  - `hls` output directory with playlist + segments

## Security notes
- Secrets are loaded from `.env`; do not print or commit them.
- Filenames are sanitized before filesystem writes.
- Path joining is guarded to prevent directory traversal.
- Upload uses streaming file handles for large files.
- No arbitrary command execution from user input.

## Troubleshooting
- `Legal gate is not acknowledged`
  - Set `legal.permission_acknowledged: true` only after confirming rights.

- `Missing required environment variable: ...`
  - Fill corresponding key in `.env`.

- Telethon says session unauthorized
  - Use an authorized Telethon session (`TELETHON_SESSION` or configured session name).

- Bot mode sees no channel posts
  - Ensure bot is in the channel and has channel post visibility.
  - Verify `telegram.channel` matches update chat id/username.

- ffmpeg/ffprobe not found
  - Install ffmpeg and make sure binaries are in `PATH`, or keep processing features off.

- Upload failures/retries
  - For Bunny: check `BUNNY_STREAM_LIBRARY_ID` and `BUNNY_STREAM_API_KEY`.
  - For S3 mode: check endpoint/bucket/keys.
  - Use `python main.py status` and `python main.py retry-failed --to READY`.
