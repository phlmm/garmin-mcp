from __future__ import annotations

import datetime
import io
import logging
import os
import re
import sqlite3
import sys
import zipfile
from pathlib import Path
from typing import Any, Callable

from garminconnect import (
    Garmin,
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectInvalidFileFormatError,
    GarminConnectNotFoundError,
    GarminConnectTooManyRequestsError,
)
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from garmin_mcp.auth import session

logging.basicConfig(stream=sys.stderr, level=logging.INFO)
logger = logging.getLogger(__name__)

mcp = MCPServer("garmin-connect")

DEFAULT_EXPORT_DIR = "~/Downloads/garmin-exports"
DEFAULT_DATA_DIR = "~/garmin-health-data"
MAX_FIT_BYTES = 100 * 1024 * 1024
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
READ_ONLY_SQL_START = re.compile(
    r"^(?:SELECT|WITH|EXPLAIN|PRAGMA\s+(?:TABLE_INFO|TABLE_LIST)\b)",
    re.IGNORECASE,
)
FORBIDDEN_SQL_KEYWORDS = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|DROP|ALTER|ATTACH|DETACH|CREATE|REPLACE|VACUUM|REINDEX|ANALYZE)\b",
    re.IGNORECASE,
)

TIMESERIES_KEYS = frozenset(
    {
        "heartRateValues",
        "stressValuesArray",
        "bodyBatteryValuesArray",
        "respirationValuesArray",
        "spo2ValuesArray",
        "sleepMovement",
        "sleepHeartRate",
        "sleepBodyBattery",
        "sleepStress",
        "sleepRestlessMoments",
        "hrvReadings",
        "activityDetailMetrics",
        "geoPolylineDTO",
        "polyline",
    }
)


def _parse_date(value: str | None) -> str:
    """Validate an ISO YYYY-MM-DD date string or default to today."""
    if value is None or not value.strip():
        return datetime.date.today().isoformat()
    clean = value.strip()
    if not DATE_PATTERN.match(clean):
        raise ValueError(f"Invalid date '{value}'. Use YYYY-MM-DD format.")
    datetime.date.fromisoformat(clean)
    return clean


def _parse_date_range(start_date: str | None, end_date: str | None) -> tuple[str, str]:
    """Validate a date range and ensure start_date is not after end_date."""
    start = _parse_date(start_date)
    end = _parse_date(end_date)
    if datetime.date.fromisoformat(start) > datetime.date.fromisoformat(end):
        raise ValueError("start_date must not be after end_date.")
    return start, end


def _validate_activity_id(activity_id: int) -> str:
    """Validate a positive integer activity ID and return it as a string."""
    if isinstance(activity_id, bool) or not isinstance(activity_id, int) or activity_id <= 0:
        raise ValueError("activity_id must be a positive integer.")
    return str(activity_id)


def _validate_pagination(start: int, limit: int) -> tuple[int, int]:
    """Validate non-negative start offset and limit between 1 and 100."""
    if isinstance(start, bool) or not isinstance(start, int) or start < 0:
        raise ValueError("start must be a non-negative integer.")
    if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 100):
        raise ValueError("limit must be between 1 and 100.")
    return start, limit


def _safe_section(fn: Callable[..., Any], *args: Any) -> Any:
    """Call a metric endpoint and return an error marker if unsupported."""
    try:
        return fn(*args)
    except (GarminConnectAuthenticationError, GarminConnectTooManyRequestsError):
        raise
    except Exception as exc:
        return {"unavailable": str(exc)}


def _compact_payload(data: Any, include_timeseries: bool) -> Any:
    """Strip large sample arrays unless include_timeseries is True."""
    if include_timeseries:
        return data
    if isinstance(data, dict):
        result: dict[str, Any] = {}
        for key, value in data.items():
            if key in TIMESERIES_KEYS and isinstance(value, list):
                result[key] = (
                    f"<{len(value)} samples omitted - "
                    "set include_timeseries=True to include>"
                )
            else:
                result[key] = _compact_payload(value, include_timeseries)
        return result
    if isinstance(data, list):
        return [_compact_payload(item, include_timeseries) for item in data]
    return data


def _run_tool(fn: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """Execute a tool callback and convert expected failures into ToolError."""
    try:
        return fn()
    except (
        ValueError,
        RuntimeError,
        GarminConnectAuthenticationError,
        GarminConnectTooManyRequestsError,
        GarminConnectConnectionError,
        GarminConnectNotFoundError,
        GarminConnectInvalidFileFormatError,
    ) as exc:
        raise ToolError(str(exc)) from exc


@mcp.tool()
def get_user_and_devices() -> dict[str, Any]:
    """Get Garmin account display name, unit system, and registered devices."""

    def _fetch(client: Any) -> dict[str, Any]:
        return {
            "full_name": _safe_section(client.get_full_name),
            "unit_system": _safe_section(client.get_unit_system),
            "devices": _safe_section(client.get_devices),
        }

    return _run_tool(lambda: session.call(_fetch))


def _parse_gmt_ms(ts: Any) -> int | None:
    """Parse a Garmin GMT timestamp string or epoch ms into epoch milliseconds."""
    if isinstance(ts, (int, float)) and not isinstance(ts, bool):
        return int(ts)
    if not isinstance(ts, str) or not ts.strip():
        return None
    clean = ts.strip().replace("Z", "")
    if "." in clean:
        clean = clean.split(".", 1)[0]
    try:
        dt = datetime.datetime.fromisoformat(clean).replace(tzinfo=datetime.timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _enrich_auto_events(events: Any, hr_data: Any, stress_data: Any) -> Any:
    """Attach avg_hr, max_hr, and body_battery_diff to Move IQ event dicts."""
    if not isinstance(events, list):
        return events

    hr_samples: list[tuple[int, float]] = []
    if isinstance(hr_data, dict):
        for pair in hr_data.get("heartRateValues") or []:
            if (
                isinstance(pair, list)
                and len(pair) >= 2
                and isinstance(pair[0], (int, float))
                and isinstance(pair[1], (int, float))
                and pair[1] > 0
            ):
                hr_samples.append((int(pair[0]), float(pair[1])))

    bb_samples: list[tuple[int, float]] = []
    if isinstance(stress_data, dict):
        for row in stress_data.get("bodyBatteryValuesArray") or []:
            if not isinstance(row, list) or not isinstance(row[0], (int, float)):
                continue
            level: Any = None
            if len(row) >= 3 and isinstance(row[2], (int, float)) and row[2] >= 0:
                level = row[2]
            elif len(row) == 2 and isinstance(row[1], (int, float)) and row[1] >= 0:
                level = row[1]
            if level is not None:
                bb_samples.append((int(row[0]), float(level)))

    enriched: list[Any] = []
    for ev in events:
        if not isinstance(ev, dict):
            enriched.append(ev)
            continue
        item = dict(ev)
        t0 = _parse_gmt_ms(item.get("startTimestampGMT"))
        t1 = _parse_gmt_ms(item.get("endTimestampGMT"))
        if t0 is not None and t1 is None:
            dur_min = item.get("duration")
            if isinstance(dur_min, (int, float)) and dur_min > 0:
                t1 = t0 + int(dur_min * 60_000)

        avg_hr: int | None = None
        max_hr: int | None = None
        hr_count = 0
        bb_diff: int | None = None

        if t0 is not None and t1 is not None:
            hr_win = [v for ts, v in hr_samples if t0 <= ts <= t1]
            hr_count = len(hr_win)
            if hr_win:
                avg_hr = int(round(sum(hr_win) / len(hr_win)))
                max_hr = int(round(max(hr_win)))
            bb_win = [v for ts, v in bb_samples if (t0 - 180_000) <= ts <= (t1 + 180_000)]
            if len(bb_win) >= 2:
                bb_diff = int(round(bb_win[-1] - bb_win[0]))

        item["avg_hr"] = avg_hr
        item["max_hr"] = max_hr
        item["body_battery_diff"] = bb_diff
        item["hr_samples"] = hr_count
        item["hr_enriched"] = True
        enriched.append(item)
    return enriched


@mcp.tool()
def get_daily_health(
    date: str | None = None,
    include_timeseries: bool = False,
) -> dict[str, Any]:
    """Get daily summary, heart rate, stress, Body Battery, SpO2, and respiration."""

    def _run() -> dict[str, Any]:
        target_date = _parse_date(date)

        def _fetch(client: Any) -> dict[str, Any]:
            hr_raw = _safe_section(client.get_heart_rates, target_date)
            stress_raw = _safe_section(client.get_stress_data, target_date)
            events_raw = _safe_section(client.get_all_day_events, target_date)
            payload = {
                "date": target_date,
                "summary": _safe_section(client.get_user_summary, target_date),
                "heart_rate": hr_raw,
                "stress": stress_raw,
                "body_battery": _safe_section(
                    client.get_body_battery, target_date, target_date
                ),
                "spo2": _safe_section(client.get_spo2_data, target_date),
                "respiration": _safe_section(client.get_respiration_data, target_date),
                "auto_detected_events": _enrich_auto_events(
                    events_raw, hr_raw, stress_raw
                ),
            }
            return _compact_payload(payload, include_timeseries)

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def get_steps_range(start_date: str, end_date: str) -> dict[str, Any]:
    """Get daily step totals between start_date and end_date (YYYY-MM-DD)."""

    def _run() -> dict[str, Any]:
        start, end = _parse_date_range(start_date, end_date)
        steps = session.call(lambda client: client.get_daily_steps(start, end))
        return {"start_date": start, "end_date": end, "daily_steps": steps}

    return _run_tool(_run)


@mcp.tool()
def get_sleep_and_hrv(
    date: str | None = None,
    include_timeseries: bool = False,
) -> dict[str, Any]:
    """Get sleep stages, sleep score, duration breakdown, and overnight HRV."""

    def _run() -> dict[str, Any]:
        target_date = _parse_date(date)

        def _fetch(client: Any) -> dict[str, Any]:
            payload = {
                "date": target_date,
                "sleep": _safe_section(client.get_sleep_data, target_date),
                "hrv": _safe_section(client.get_hrv_data, target_date),
            }
            return _compact_payload(payload, include_timeseries)

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def list_activities(
    limit: int = 20,
    start: int = 0,
    activity_type: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict[str, Any]:
    """List activities by offset or date range with optional activity type filter."""

    def _run() -> dict[str, Any]:
        offset, page_limit = _validate_pagination(start, limit)
        clean_type = activity_type.strip() if activity_type and activity_type.strip() else None

        if end_date is not None and start_date is None:
            raise ValueError("start_date is required when end_date is provided.")

        if start_date is not None:
            start_str, end_str = _parse_date_range(start_date, end_date)
            items = session.call(
                lambda client: client.get_activities_by_date(
                    start_str, end_str, activitytype=clean_type
                )
            )
            sliced = items[offset : offset + page_limit]
            return {"count": len(sliced), "activities": sliced}

        items = session.call(
            lambda client: client.get_activities(
                start=offset, limit=page_limit, activitytype=clean_type
            )
        )
        if items is None:
            activity_list = []
        elif isinstance(items, list):
            activity_list = items
        else:
            activity_list = [items]
        return {"count": len(activity_list), "activities": activity_list}

    return _run_tool(_run)


@mcp.tool()
def get_activity_details(
    activity_id: int,
    include_timeseries: bool = False,
) -> dict[str, Any]:
    """Get activity summary, splits, split summaries, HR zones, and exercise sets."""

    def _run() -> dict[str, Any]:
        act_id = _validate_activity_id(activity_id)

        def _fetch(client: Any) -> dict[str, Any]:
            payload: dict[str, Any] = {
                "activity_id": int(act_id),
                "summary": _safe_section(client.get_activity, act_id),
                "splits": _safe_section(client.get_activity_splits, act_id),
                "split_summaries": _safe_section(
                    client.get_activity_split_summaries, act_id
                ),
                "hr_zones": _safe_section(client.get_activity_hr_in_timezones, act_id),
                "exercise_sets": _safe_section(client.get_activity_exercise_sets, act_id),
                "weather": _safe_section(client.get_activity_weather, act_id),
            }
            if include_timeseries:
                payload["details"] = _safe_section(client.get_activity_details, act_id)
            return _compact_payload(payload, include_timeseries)

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def list_workouts(limit: int = 20, start: int = 0) -> dict[str, Any]:
    """List saved workouts from Garmin Connect."""

    def _run() -> dict[str, Any]:
        offset, page_limit = _validate_pagination(start, limit)
        workouts = session.call(
            lambda client: client.get_workouts(start=offset, limit=page_limit)
        )
        workout_list = workouts or []
        return {"count": len(workout_list), "workouts": workout_list}

    return _run_tool(_run)


@mcp.tool()
def get_training_metrics(date: str | None = None) -> dict[str, Any]:
    """Get training readiness, status, VO2 max, race predictions, endurance, and hill score."""

    def _run() -> dict[str, Any]:
        target_date = _parse_date(date)

        def _fetch(client: Any) -> dict[str, Any]:
            return {
                "date": target_date,
                "training_readiness": _safe_section(
                    client.get_training_readiness, target_date
                ),
                "training_status": _safe_section(
                    client.get_training_status, target_date
                ),
                "max_metrics": _safe_section(client.get_max_metrics, target_date),
                "race_predictions": _safe_section(client.get_race_predictions),
                "endurance_score": _safe_section(
                    client.get_endurance_score, target_date
                ),
                "hill_score": _safe_section(client.get_hill_score, target_date),
            }

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def get_body_and_hydration(
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict[str, Any]:
    """Get body composition, weigh-ins, daily hydration, and blood pressure."""

    def _run() -> dict[str, Any]:
        start, end = _parse_date_range(start_date, end_date)

        def _fetch(client: Any) -> dict[str, Any]:
            return {
                "start_date": start,
                "end_date": end,
                "body_composition": _safe_section(
                    client.get_body_composition, start, end
                ),
                "weigh_ins": _safe_section(client.get_weigh_ins, start, end),
                "hydration": _safe_section(client.get_hydration_data, end),
                "blood_pressure": _safe_section(client.get_blood_pressure, start, end),
            }

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def download_activity_file(
    activity_id: int,
    fmt: str = "FIT",
    output_dir: str | None = None,
) -> dict[str, Any]:
    """Download an activity file (FIT, ORIGINAL, GPX, TCX, CSV, or KML) to disk."""

    def _run() -> dict[str, Any]:
        act_id = _validate_activity_id(activity_id)
        fmt_upper = fmt.strip().upper()
        fmt_map = {
            "FIT": (Garmin.ActivityDownloadFormat.ORIGINAL, "fit"),
            "ORIGINAL": (Garmin.ActivityDownloadFormat.ORIGINAL, "zip"),
            "GPX": (Garmin.ActivityDownloadFormat.GPX, "gpx"),
            "TCX": (Garmin.ActivityDownloadFormat.TCX, "tcx"),
            "CSV": (Garmin.ActivityDownloadFormat.CSV, "csv"),
            "KML": (Garmin.ActivityDownloadFormat.KML, "kml"),
        }
        if fmt_upper not in fmt_map:
            raise ValueError(
                "Unsupported format. Use FIT, ORIGINAL, GPX, TCX, CSV, or KML."
            )

        dl_fmt, ext = fmt_map[fmt_upper]
        raw_bytes = session.call(
            lambda client: client.download_activity(act_id, dl_fmt=dl_fmt)
        )
        if not raw_bytes:
            raise ValueError(f"Empty download received for activity {act_id}.")

        payload = raw_bytes
        if fmt_upper == "FIT" and raw_bytes.startswith(b"PK\x03\x04"):
            with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
                fit_entries = [
                    info
                    for info in archive.infolist()
                    if not info.is_dir() and info.filename.lower().endswith(".fit")
                ]
                if not fit_entries:
                    raise ValueError(
                        "Downloaded archive does not contain a .fit file."
                    )
                entry = fit_entries[0]
                if entry.file_size > MAX_FIT_BYTES:
                    raise ValueError("FIT file exceeds 100 MB safety limit.")
                with archive.open(entry) as fit_stream:
                    payload = fit_stream.read(MAX_FIT_BYTES + 1)
                if len(payload) > MAX_FIT_BYTES:
                    raise ValueError("FIT file exceeds 100 MB safety limit.")

        base = output_dir or os.environ.get("GARMIN_EXPORT_DIR") or DEFAULT_EXPORT_DIR
        target_dir = Path(base).expanduser().resolve()
        target_dir.mkdir(parents=True, exist_ok=True)
        out_path = target_dir / f"activity_{act_id}.{ext}"
        out_path.write_bytes(payload)

        return {
            "activity_id": int(act_id),
            "format": fmt_upper,
            "file_path": str(out_path),
            "size_bytes": len(payload),
        }

    return _run_tool(_run)


@mcp.tool()
def get_auto_detected_activities(
    date: str | None = None,
    enrich: bool = False,
) -> dict[str, Any]:
    """Get Garmin Move IQ auto-detected activity events for a date (YYYY-MM-DD)."""

    def _run() -> dict[str, Any]:
        target_date = _parse_date(date)

        def _fetch(client: Any) -> dict[str, Any]:
            events = _safe_section(client.get_all_day_events, target_date)
            if enrich and isinstance(events, list) and events:
                hr_raw = _safe_section(client.get_heart_rates, target_date)
                stress_raw = _safe_section(client.get_stress_data, target_date)
                events = _enrich_auto_events(events, hr_raw, stress_raw)
            return {
                "date": target_date,
                "events": events,
            }

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def get_records_and_gear() -> dict[str, Any]:
    """Get personal records, PR type definitions, gear mileage, lactate threshold, and goals."""

    def _fetch(client: Any) -> dict[str, Any]:
        return {
            "personal_records": _safe_section(client.get_personal_record),
            "personal_record_types": _safe_section(client.get_personal_record_types),
            "gear": _safe_section(client.get_gear_list),
            "lactate_threshold": _safe_section(client.get_lactate_threshold),
            "goals": _safe_section(client.get_goals),
        }

    return _run_tool(lambda: session.call(_fetch))


@mcp.tool()
def get_athlete_profile(date: str | None = None) -> dict[str, Any]:
    """Get biometrics, HR/power zones, Fitness Age, lifetime totals, goals, fastest splits, courses, and badges."""

    def _run() -> dict[str, Any]:
        target_date = _parse_date(date)
        year_ago = (
            datetime.date.fromisoformat(target_date) - datetime.timedelta(days=365)
        ).isoformat()

        def _fetch(client: Any) -> dict[str, Any]:
            personal_info = _safe_section(client.get_personal_information)
            if isinstance(personal_info, dict) and isinstance(
                personal_info.get("userInfo"), dict
            ):
                personal_info = dict(personal_info)
                user_info = dict(personal_info["userInfo"])
                user_info.pop("email", None)
                personal_info["userInfo"] = user_info

            return {
                "date": target_date,
                "personal_info": personal_info,
                "user_settings": _safe_section(client.get_userprofile_settings),
                "heart_rate_zones": _safe_section(client.get_heart_rate_zones),
                "power_zones": _safe_section(client.get_power_zones),
                "cycling_ftp": _safe_section(client.get_cycling_ftp),
                "fitness_age": _safe_section(client.get_fitnessage_data, target_date),
                "fitness_age_weekly": _safe_section(
                    client.get_fitness_age_weekly, target_date, 52
                ),
                "lifetime_totals": _safe_section(client.get_lifetime_totals),
                "user_statistics": _safe_section(client.get_user_statistics),
                "effective_goals": _safe_section(
                    client.get_effective_goals, target_date
                ),
                "fastest_splits_running": _safe_section(
                    client.get_fastest_splits, "2015-01-01", target_date, "running"
                ),
                "courses": _safe_section(client.get_courses),
                "earned_badges": _safe_section(client.get_earned_badges),
                "race_predictions_monthly": _safe_section(
                    client.get_race_predictions, year_ago, target_date, "monthly"
                ),
                "endurance_score_weekly": _safe_section(
                    client.get_endurance_score, year_ago, target_date, "weekly"
                ),
            }

        return session.call(_fetch)

    return _run_tool(_run)


@mcp.tool()
def get_historical_wellness_range(start_date: str, end_date: str) -> dict[str, Any]:
    """Get multi-day daily steps, RHR, sleep, HRV, readiness, hill score, and VO2 max ranges (max 366 days)."""

    def _run() -> dict[str, Any]:
        start, end = _parse_date_range(start_date, end_date)
        span_days = (
            datetime.date.fromisoformat(end) - datetime.date.fromisoformat(start)
        ).days
        if span_days > 366:
            raise ValueError("Date range must not exceed 366 days.")

        def _fetch(client: Any) -> dict[str, Any]:
            return {
                "start_date": start,
                "end_date": end,
                "daily_steps": _safe_section(client.get_daily_steps, start, end),
                "rhr_daily": _safe_section(client.get_rhr_daily, start, end),
                "sleep_daily": _safe_section(client.get_sleep_daily, start, end),
                "hrv_range": _safe_section(client.get_hrv_data_range, start, end),
                "training_readiness_range": _safe_section(
                    client.get_training_readiness_range, start, end
                ),
                "hill_score_range": _safe_section(client.get_hill_score, start, end),
                "vo2_max_range": _safe_section(
                    client.get_max_metrics_range, start, end, "daily"
                ),
            }

        return session.call(_fetch)

    return _run_tool(_run)


def _validate_read_only_sql(sql: str) -> str:
    """Validate that SQL is a single read-only query without write statements."""
    clean = sql.strip()
    if clean.endswith(";"):
        clean = clean[:-1].rstrip()
    if not clean:
        raise ValueError("SQL query must not be empty.")
    stripped_literals = re.sub(r"'(?:''|[^'])*'", "''", clean)
    if ";" in stripped_literals:
        raise ValueError("Multiple SQL statements are not permitted.")
    if not READ_ONLY_SQL_START.match(clean):
        raise ValueError(
            "Only read-only SELECT, WITH, EXPLAIN, or PRAGMA table_info/table_list queries are allowed."
        )
    if FORBIDDEN_SQL_KEYWORDS.search(stripped_literals):
        raise ValueError("Write or schema-modifying SQL statements are not permitted.")
    return clean


@mcp.tool()
def query_local_health_db(
    sql: str,
    max_rows: int = 100,
    data_dir: str | None = None,
) -> dict[str, Any]:
    """Run a read-only SQL query against the local synced Garmin SQLite database (health.db)."""

    def _run() -> dict[str, Any]:
        if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not (1 <= max_rows <= 1000):
            raise ValueError("max_rows must be an integer between 1 and 1000.")
        clean_sql = _validate_read_only_sql(sql)

        base = data_dir or os.environ.get("GARMIN_DATA_DIR") or DEFAULT_DATA_DIR
        db_path = Path(base).expanduser().resolve() / "health.db"
        if not db_path.is_file():
            raise RuntimeError(
                f"Local health database not found at {db_path}. "
                "Run 'garmin-mcp-sync' first to populate it."
            )

        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        except sqlite3.Error as exc:
            raise ValueError(f"Failed to open SQLite database: {exc}") from exc

        try:
            conn.execute("PRAGMA query_only = ON")
            cursor = conn.execute(clean_sql)
            columns = [desc[0] for desc in (cursor.description or [])]
            fetched = cursor.fetchmany(max_rows + 1)
            truncated = len(fetched) > max_rows
            rows_slice = fetched[:max_rows]
            return {
                "db_path": str(db_path),
                "columns": columns,
                "row_count": len(rows_slice),
                "truncated": truncated,
                "rows": [dict(zip(columns, row)) for row in rows_slice],
            }
        except sqlite3.Error as exc:
            raise ValueError(f"SQL query error: {exc}") from exc
        finally:
            conn.close()

    return _run_tool(_run)


def main() -> None:
    """Run the Garmin Connect MCP server over stdio."""
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
