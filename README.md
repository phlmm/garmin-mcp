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
| `get_daily_health` | Get steps, heart rate, stress, Body Battery, SpO2, and respiration |
| `get_steps_range` | Get daily step totals for a date range |
| `get_sleep_and_hrv` | Get sleep stages, sleep score, and overnight HRV |
| `list_activities` | List activities by offset, type, or date range |
| `get_activity_details` | Get activity summary, splits, HR zones, and exercise sets |
| `list_workouts` | List saved workouts from your library |
| `get_training_metrics` | Get readiness, status, VO2 max, race predictions, endurance, and hill score |
| `get_body_and_hydration` | Get body composition, weigh-ins, hydration, and blood pressure |
| `download_activity_file` | Save an activity as FIT, ORIGINAL, GPX, TCX, CSV, or KML |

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
