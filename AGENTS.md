# AGENTS.md - Garmin Connect MCP & Health Sync Repository

## Repository Purpose
This repository provides the `garmin-connect` MCP server and a local daily sync/export pipeline for Garmin Connect health, sleep, HRV, training load, Move IQ, activity splits, strength sets, and body composition data.

## Key Modules & Entrypoints
- `src/garmin_mcp/server.py` (`garmin-mcp`): Stdio MCP server exposing 20 tools (`get_user_and_devices`, `get_daily_health`, `get_steps_range`, `get_sleep_and_hrv`, `list_activities`, `get_activity_details`, `list_workouts`, `get_training_metrics`, `get_body_and_hydration`, `download_activity_file`, `get_auto_detected_activities`, `get_records_and_gear`, `get_athlete_profile`, `get_historical_wellness_range`, `query_local_health_db`, `log_anthropometrics`, `log_daily_intervention`, `log_lab_results`, `push_structured_workout`, `sync_health_data`), native `garmin://` resources (`brief/latest`, `guide/agents`, `manifest/latest`, `charts/{chart_name}`), and analysis prompts.
- `src/garmin_mcp/annotations.py`: Persistent sidecar SQLite store (`~/garmin-health-data/annotations.db`, auto-attached read-only as `notes` by `query_local_health_db`).
- `src/garmin_mcp/workouts.py`: Structured Garmin Strength workout builder and uploader backed by `garminconnect.exercises` and `garminconnect.workout`.
- `src/garmin_mcp/auth.py` (`garmin-mcp-login`): Interactive Garmin OAuth + MFA token setup (`~/.config/garmin-mcp/tokens/garmin_tokens.json`, `0600`).
- `src/garmin_mcp/sync.py` (`garmin-mcp-sync`): Resumable daily sync into `~/garmin-health-data/`, building sanitized CSV exports, `health_brief.md`, `manifest.json`, `health.db`, and PNG trend charts atomically via staging swap.
- `src/garmin_mcp/db.py`: Atomic builder for `~/garmin-health-data/health.db`.
- `src/garmin_mcp/report.py` (`garmin-mcp-report`): Generates PNG trend charts in `~/garmin-health-data/latest/charts/`.
- `src/garmin_mcp/promote.py` (`garmin-mcp-promote`): Lists unrecorded Move IQ candidates and optionally promotes a single forgotten workout (`--id` + `--confirm`, dry-run by default).
- `src/garmin_mcp/gdrive.py` (`garmin-mcp-gdrive-auth`): Optional Google Drive OAuth2 uploader and `rclone sync` mirror helper.

## Local Health Data Location
Synced personal data lives outside this repository in `~/garmin-health-data/` (override via `GARMIN_DATA_DIR`).
When performing health or training analysis, read `~/garmin-health-data/AGENTS.md` and `~/garmin-health-data/latest/health_brief.md` first.

## Development & Verification Rules
- Run tests in the virtual environment: `.venv/bin/pytest -v`
- Keep all code, documentation, Markdown exports, and terminal output free of UTF-8 icons/emojis.
- Never commit OAuth tokens or personal health exports (`~/garmin-health-data/` or `garmin_tokens.json`) to git.
- Never push manual activities to Garmin Connect automatically; `garmin-mcp-promote` requires explicit `--id` and `--confirm` from the user.
