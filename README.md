# Garmin Connect MCP Server

This MCP server connects Antigravity to your Garmin Connect account over stdio.
It extracts health, sleep, activity, training, body composition, and raw workout files.

## Prerequisites

- Python 3.11 or newer
- A Garmin Connect account

## Install

Create a virtual environment and install the package:

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
```

## Sign In Once

Run the login command in your terminal to create local OAuth tokens.
The command asks for your email, password, and MFA code if enabled.

```bash
.venv/bin/garmin-mcp-login
```

Check your saved session with `--status`:

```bash
.venv/bin/garmin-mcp-login --status
```

The tool writes tokens to `~/.config/garmin-mcp/tokens/garmin_tokens.json` with `0600` file permissions.

## Environment Variables

- `GARMIN_TOKEN_DIR`: Override the default token directory (`~/.config/garmin-mcp/tokens`).
- `GARMIN_EXPORT_DIR`: Override the default activity download folder (`~/Downloads/garmin-exports`).

## Available MCP Tools

| Tool | Purpose |
| :--- | :--- |
| `get_user_and_devices` | Get account name, unit system, and devices |
| `get_daily_health` | Get steps, heart rate, stress, Body Battery, SpO2, respiration, and auto-detected events |
| `get_steps_range` | Get daily step totals for a date range |
| `get_sleep_and_hrv` | Get sleep stages, sleep score, and overnight HRV |
| `list_activities` | List activities by offset, type, or date range |
| `get_activity_details` | Get activity summary, splits, HR zones, and exercise sets |
| `list_workouts` | List saved workouts from your library |
| `get_training_metrics` | Get readiness, status, VO2 max, race predictions, endurance, and hill score |
| `get_body_and_hydration` | Get body composition, weigh-ins, hydration, and blood pressure |
| `download_activity_file` | Save an activity as FIT, ORIGINAL, GPX, TCX, CSV, or KML |
| `get_auto_detected_activities` | Get Move IQ auto-detected activity events for a date |
| `get_records_and_gear` | Get personal records, PR types, gear mileage, lactate threshold, and goals |
| `query_local_health_db` | Run read-only SQL queries against local `health.db` |

## Antigravity Configuration

Add this entry to `~/.gemini/config/mcp_config.json`:

```json
{
  "mcpServers": {
    "garmin-connect": {
      "command": "/path/to/garmin-mcp/.venv/bin/garmin-mcp"
    }
  }
}
```

## Run Tests

```bash
.venv/bin/pytest -v
```

## Daily Health Sync & Gemini-Ready Exports

`garmin-mcp-sync` connects to `garmin-mcp` over stdio, caches raw Garmin JSON locally so finalized past days are not re-fetched, and builds a compact export bundle for analysis in Antigravity or `gemini.google.com`.

Run the initial sync (full activity & body-composition history + last 90 days of daily health/sleep/HRV/training):

```bash
.venv/bin/garmin-mcp-sync --data-dir ~/garmin-health-data --days 90
```

Subsequent incremental runs refresh only the last `--refresh-days` (default `3`), recent activities, and the last 30 days of weigh-ins:

```bash
.venv/bin/garmin-mcp-sync --data-dir ~/garmin-health-data
```

### Export Files (`~/garmin-health-data/`)

| Path | Contents |
| :--- | :--- |
| `latest/health_brief.md` | Profile context, automated alerts, snapshot, rolling averages, body trend, 14d log, Move IQ summary, PRs, and gear |
| `latest/daily_health.csv` | Flattened daily wellness, sleep, HRV, training metrics, and auto-detected Move IQ activity totals |
| `latest/activities.csv` | Unified recorded + unrecorded Move IQ activities (`source` column), pace, load, aerobic decoupling %, and strength summary |
| `latest/move_iq_events.csv` | All raw Move IQ events (both unrecorded and overlapping with recorded workouts via `overlaps_recorded`), with enriched HR and Body Battery delta |
| `latest/body_composition.csv` | All weigh-ins in kg, BMI, body fat %, body water %, muscle mass (kg), and bone mass (kg) |
| `latest/weekly_summary.csv` | ISO-week rollups of wellness, sport mileage/hours, Move IQ volume, and weekly weight change |
| `latest/activity_splits.csv` | Per-lap/km splits and running dynamics for recent workouts |
| `latest/strength_sets.csv` | Set-by-set exercise classification, reps, and weights (kg) for strength sessions |
| `latest/charts/*.png` | 90-day recovery, 90-day training load, body composition history, and running efficiency charts |
| `health.db` | Local SQLite database queried read-only via `query_local_health_db` |
| `profile_context.md` | Optional personal goals, injuries, and notes automatically embedded into `health_brief.md` |
| `AGENTS.md` | Analysis instructions, schema reference, and Garmin caveats for AI agents |

### Useful Commands & Sync Options

- `--export-only`: Rebuild `latest/` CSVs, `health_brief.md`, `health.db`, and charts offline from `raw/`.
- `--detail-days N`: Fetch splits/strength sets for recorded workouts in the last `N` days (default `90`, `0` disables).
- `--skip-auto-events` / `--no-charts`: Skip Move IQ backfill or PNG chart rendering.
- `--start-date YYYY-MM-DD --end-date YYYY-MM-DD`: Backfill an older date range anytime.
- `--full-activities` / `--full-body`: Force a full re-download of activity or weigh-in history.
- `.venv/bin/garmin-mcp-report --data-dir ~/garmin-health-data`: Regenerate PNG charts only.
- `.venv/bin/garmin-mcp-promote --data-dir ~/garmin-health-data`: List unrecorded Move IQ candidates (enriched locally with avg/max HR and Body Battery delta), or selectively push one forgotten workout to Garmin Connect with `--id <auto_id> --confirm` (dry-run by default).
- `.venv/bin/garmin-mcp-gdrive-auth --client-secrets client_secret.json` + `--gdrive-folder "Garmin Health"` (or `--gdrive-remote gdrive:GarminHealth` with `rclone`): Automatically upload `latest/` exports to Google Drive after each sync.

### Automated Daily Timer & Failure Notifications (`systemd --user`)

Unit files in `~/.config/systemd/user/` (`garmin-mcp-sync.service`, `garmin-mcp-sync.timer`, and `garmin-mcp-sync-notify.service`) run `garmin-mcp-sync` daily at `09:00` with `Persistent=true` and send a desktop notification (`notify-send`) if a sync fails or tokens expire:

```bash
systemctl --user status garmin-mcp-sync.timer
systemctl --user start garmin-mcp-sync.service
```
