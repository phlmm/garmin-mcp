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
| `get_athlete_profile` | Get biometrics, HR/power zones, Fitness Age, lifetime totals, goals, fastest splits, courses, and badges |
| `get_historical_wellness_range` | Get multi-day daily steps, RHR, sleep, HRV, readiness, hill score, and VO2 max ranges (max 366d) |
| `query_local_health_db` | Run read-only SQL queries against `health.db` (auto-attaches `annotations.db` read-only as `notes`) |
| `log_anthropometrics` | Upsert waist circumference (cm) and auto-computed WHtR into `annotations.db` (`notes.manual_metrics`) |
| `log_daily_intervention` | Log supplements, alcohol, sleep disruptions, or vitality signals into `annotations.db` (`notes.daily_tags`) |
| `log_lab_results` | Upsert longitudinal hormone/metabolic/micronutrient panels into `annotations.db` (`notes.lab_results`) |
| `push_structured_workout` | Validate and upload/replace a structured Garmin Strength workout template (`dry_run=True` preview supported) |
| `sync_health_data` | Run an atomic Garmin sync, rebuild `health.db`, write `manifest.json`, and mirror `latest/` to Google Drive |

### MCP Resources & Prompts
- `garmin://brief/latest`: Latest `latest/health_brief.md` report.
- `garmin://guide/agents`: Analysis guide and schema caveats (`AGENTS.md`).
- `garmin://manifest/latest`: Latest sync manifest JSON (`sync_utc`, `latest_complete_date`, `git_sha`, row counts, charts).
- `garmin://charts/{chart_name}`: Pre-rendered PNG trend charts from `latest/charts/`.
- Prompts: `daily_recovery_review`, `training_and_body_trend_review`.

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
| `latest/health_brief.md` | Profile context, automated alerts, snapshot, biometrics/zones, Fitness Age, lifetime totals, rolling averages, body trend, 14d log, Move IQ summary, PRs, benchmarks, courses, badges, and gear |
| `latest/daily_health.csv` | Multi-year daily wellness, sleep, HRV, training metrics, and auto-detected Move IQ activity totals (2017-present) |
| `latest/activities.csv` | Unified recorded + unrecorded Move IQ activities (`source` column), pace, load, aerobic decoupling %, weather (C), and strength summary |
| `latest/move_iq_events.csv` | All raw Move IQ events (both unrecorded and overlapping with recorded workouts via `overlaps_recorded`), with enriched HR and Body Battery delta |
| `latest/body_composition.csv` | All weigh-ins in kg, BMI, body fat %, body water %, muscle mass (kg), and bone mass (kg) |
| `latest/weekly_summary.csv` | ISO-week rollups of wellness, sport mileage/hours, Move IQ volume, and weekly weight change |
| `latest/fitness_benchmarks.csv` | 52-week Fitness Age, 12-month race predictions, 52-week endurance score, and fastest running splits |
| `latest/activity_splits.csv` | Per-lap/km splits and running dynamics for recent workouts |
| `latest/strength_sets.csv` | Set-by-set exercise classification, reps, and weights (kg) for strength sessions |
| `latest/manual_metrics.csv`, `latest/daily_tags.csv`, `latest/lab_results.csv` | Copies of the `annotations.db` tables, written only when they have rows (included in any Google Drive mirror unless `[exports] export_annotations_csv = false` is set in `config.toml`) |
| `latest/charts/*.png` | 90-day recovery, 90-day training load, body composition history, running efficiency, and long-term weekly wellness charts |
| `health.db` | Local SQLite database queried read-only via `query_local_health_db` |
| `profile_context.md` | Optional personal goals, injuries, and notes automatically embedded into `health_brief.md` |
| `latest/AGENTS.md` | Analysis instructions, schema reference, and Garmin caveats mirrored for AI agents and Google Drive |

### Useful Commands & Sync Options

- `--export-only`: Rebuild `latest/` CSVs, `health_brief.md`, `health.db`, and charts offline from `raw/`.
- `--detail-days N`: Fetch splits/strength sets for recorded workouts in the last `N` days (default `90`, `0` disables).
- `--skip-auto-events` / `--no-charts`: Skip Move IQ backfill or PNG chart rendering.
- `--start-date YYYY-MM-DD --end-date YYYY-MM-DD`: Backfill an older date range anytime.
- `--full-activities` / `--full-body` / `--full-history`: Force a full re-download of activity, weigh-in, or multi-year historical wellness chunks.
- `.venv/bin/garmin-mcp-report --data-dir ~/garmin-health-data`: Regenerate PNG charts only.
- `.venv/bin/garmin-mcp-promote --data-dir ~/garmin-health-data`: List unrecorded Move IQ candidates (enriched locally with avg/max HR and Body Battery delta), or selectively push one forgotten workout to Garmin Connect with `--id <auto_id> --confirm` (dry-run by default).
- `.venv/bin/garmin-mcp-gdrive-auth --client-secrets client_secret.json` + `--gdrive-folder "Garmin Health"` (or `--gdrive-remote gdrive:GarminHealth` with `rclone`): Automatically upload `latest/` exports to Google Drive after each sync.

### Automated Daily Timer & Failure Notifications (`systemd --user`)

Unit files in `~/.config/systemd/user/` (`garmin-mcp-sync.service`, `garmin-mcp-sync.timer`, and `garmin-mcp-sync-notify.service`) run `garmin-mcp-sync` daily at `09:00` with `Persistent=true` and send a desktop notification (`notify-send`) if a sync fails or tokens expire:

```bash
systemctl --user status garmin-mcp-sync.timer
systemctl --user start garmin-mcp-sync.service
```
