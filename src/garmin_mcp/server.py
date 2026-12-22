from __future__ import annotations

import datetime
import io
import logging
import os
import re
import sqlite3
import sys
import time
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from garminconnect import (
    Garmin,
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectInvalidFileFormatError,
    GarminConnectNotFoundError,
    GarminConnectTooManyRequestsError,
)
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ResourceNotFoundError, ToolError
from mcp.types import ToolAnnotations

from garmin_mcp.annotations import (
    ensure_annotations_db,
    record_anthropometrics,
    record_daily_intervention,
    record_lab_results,
)
from garmin_mcp.auth import session
from garmin_mcp.workouts import build_strength_workout_payload, push_workout_to_garmin

logging.basicConfig(stream=sys.stderr, level=logging.INFO)
logger = logging.getLogger(__name__)

mcp = MCPServer("garmin-connect")

READ_ONLY = ToolAnnotations(read_only_hint=True)
ADDITIVE = ToolAnnotations(read_only_hint=False, destructive_hint=False)
IDEMPOTENT_WRITE = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=True
)

DEFAULT_EXPORT_DIR = "~/Downloads/garmin-exports"
DEFAULT_DATA_DIR = "~/garmin-health-data"
MAX_FIT_BYTES = 100 * 1024 * 1024
SQL_TIMEOUT_SECONDS = 30.0
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
READ_ONLY_SQL_START = re.compile(
    r"^(?:SELECT|WITH|EXPLAIN|PRAGMA\s+(?:TABLE_INFO|TABLE_LIST)\b)",
    re.IGNORECASE,
)
FORBIDDEN_SQL_KEYWORDS = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|DROP|ALTER|ATTACH|DETACH|CREATE|REPLACE(?!\s*\()|VACUUM|REINDEX|ANALYZE)\b",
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
        OSError,
        sqlite3.Error,
        zipfile.BadZipFile,
        GarminConnectAuthenticationError,
        GarminConnectTooManyRequestsError,
        GarminConnectConnectionError,
        GarminConnectNotFoundError,
        GarminConnectInvalidFileFormatError,
    ) as exc:
        raise ToolError(str(exc)) from exc


@mcp.tool(annotations=READ_ONLY)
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
        dt = datetime.datetime.fromisoformat(clean).replace(tzinfo=datetime.UTC)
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
            if not isinstance(row, list) or not row or not isinstance(row[0], (int, float)):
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
def get_steps_range(start_date: str, end_date: str) -> dict[str, Any]:
    """Get daily step totals between start_date and end_date (YYYY-MM-DD)."""

    def _run() -> dict[str, Any]:
        start, end = _parse_date_range(start_date, end_date)
        steps = session.call(lambda client: client.get_daily_steps(start, end))
        return {"start_date": start, "end_date": end, "daily_steps": steps}

    return _run_tool(_run)


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=IDEMPOTENT_WRITE)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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


@mcp.tool(annotations=READ_ONLY)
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

        data_root = _resolve_data_root(data_dir)
        db_path = data_root / "health.db"
        if not db_path.is_file():
            raise RuntimeError(
                f"Local health database not found at {db_path}. "
                "Run 'garmin-mcp-sync' first to populate it."
            )

        notes_db_path = ensure_annotations_db(data_root)

        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        except sqlite3.Error as exc:
            raise ValueError(f"Failed to open SQLite database: {exc}") from exc

        try:
            conn.execute(
                "ATTACH DATABASE ? AS notes",
                (f"file:{notes_db_path}?mode=ro",),
            )
            conn.execute("PRAGMA query_only = ON")
            deadline = time.monotonic() + SQL_TIMEOUT_SECONDS
            conn.set_progress_handler(lambda: time.monotonic() > deadline, 10_000)
            cursor = conn.execute(clean_sql)
            columns = [desc[0] for desc in (cursor.description or [])]
            fetched = cursor.fetchmany(max_rows + 1)
            truncated = len(fetched) > max_rows
            rows_slice = fetched[:max_rows]
            return {
                "db_path": str(db_path),
                "attached_databases": ["notes"],
                "columns": columns,
                "row_count": len(rows_slice),
                "truncated": truncated,
                "rows": [dict(zip(columns, row, strict=False)) for row in rows_slice],
            }
        except sqlite3.Error as exc:
            if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT:
                raise ValueError(
                    f"SQL query exceeded the {SQL_TIMEOUT_SECONDS:g}s time limit."
                ) from exc
            raise ValueError(f"SQL query error: {exc}") from exc
        finally:
            conn.close()

    return _run_tool(_run)


def _resolve_data_root(data_dir: str | None = None) -> Path:
    base = data_dir or os.environ.get("GARMIN_DATA_DIR") or DEFAULT_DATA_DIR
    return Path(base).expanduser().resolve()


@mcp.tool(annotations=IDEMPOTENT_WRITE)
def log_anthropometrics(
    date: str,
    waist_navel_cm: float,
    notes: str = "",
    data_dir: str | None = None,
) -> dict[str, Any]:
    """Log waist circumference (at navel, cm) into persistent annotations.db and compute WHtR."""

    def _run() -> dict[str, Any]:
        return record_anthropometrics(
            _resolve_data_root(data_dir),
            date=date,
            waist_navel_cm=waist_navel_cm,
            notes=notes,
        )

    return _run_tool(_run)


@mcp.tool(annotations=ADDITIVE)
def log_daily_intervention(
    date: str,
    category: str,
    item: str,
    dose: float | None = None,
    unit: str = "",
    time_local: str = "",
    notes: str = "",
    data_dir: str | None = None,
) -> dict[str, Any]:
    """Log a daily intervention or confounder in annotations.db.

    Use one of these category tags so entries group consistently: supplement, alcohol,
    sleep_disruption, vitality. Each call adds a row, so do not repeat a successful call.
    """

    def _run() -> dict[str, Any]:
        return record_daily_intervention(
            _resolve_data_root(data_dir),
            date=date,
            category=category,
            item=item,
            dose=dose,
            unit=unit,
            time_local=time_local,
            notes=notes,
        )

    return _run_tool(_run)


@mcp.tool(annotations=IDEMPOTENT_WRITE)
def log_lab_results(
    draw_date: str,
    fasted: bool,
    washout_days: int = 0,
    markers_json: str = "{}",
    notes: str = "",
    data_dir: str | None = None,
) -> dict[str, Any]:
    """Log longitudinal blood panel markers (hormone, metabolic, micronutrient) into annotations.db."""

    def _run() -> dict[str, Any]:
        return record_lab_results(
            _resolve_data_root(data_dir),
            draw_date=draw_date,
            fasted=fasted,
            washout_days=washout_days,
            markers_json=markers_json,
            notes=notes,
        )

    return _run_tool(_run)


@mcp.tool(annotations=ADDITIVE)
def push_structured_workout(
    workout_name: str,
    exercises_json: str,
    description: str = "",
    replace_existing: bool = True,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Validate and upload/replace a structured Garmin Strength workout template (use dry_run=True to preview)."""

    def _run() -> dict[str, Any]:
        payload = build_strength_workout_payload(
            workout_name=workout_name,
            exercises_json=exercises_json,
            description=description,
        )
        if dry_run:
            return {
                "dry_run": True,
                "workout_name": payload["workoutName"],
                "estimated_duration_secs": payload.get("estimatedDurationInSecs"),
                "payload": payload,
            }
        return session.call(
            lambda client: push_workout_to_garmin(
                client,
                payload,
                replace_existing=replace_existing,
                data_dir=_resolve_data_root(),
            )
        )

    return _run_tool(_run)


@mcp.tool(annotations=IDEMPOTENT_WRITE)
async def sync_health_data(
    days_back: int = 3,
    force_activity_refresh: bool = False,
    mirror_gdrive: bool = True,
    gdrive_remote: str | None = None,
    data_dir: str | None = None,
) -> dict[str, Any]:
    """Run an atomic Garmin sync into data_dir, rebuild health.db, and optionally mirror latest/ to Google Drive."""
    from garmin_mcp import sync as sync_mod

    if isinstance(days_back, bool) or not isinstance(days_back, int) or not (1 <= days_back <= 365):
        raise ToolError("days_back must be an integer between 1 and 365.")

    data_root = _resolve_data_root(data_dir)
    effective_remote: str | None = None
    if mirror_gdrive:
        cfg = sync_mod._load_data_config(data_root)
        effective_remote = (
            (gdrive_remote or "").strip()
            or os.environ.get("GARMIN_GDRIVE_REMOTE", "").strip()
            or str(cfg.get("gdrive_remote") or "").strip()
            or "gdrive:GarminHealth"
        )

    argv = [
        "--data-dir",
        str(data_root),
        "--days",
        str(days_back),
        "--refresh-days",
        str(max(days_back, 2)),
    ]
    if force_activity_refresh:
        argv.append("--force")
    if effective_remote:
        argv.extend(["--gdrive-remote", effective_remote])

    args = sync_mod.build_parser().parse_args(argv)
    try:
        exit_code = await sync_mod.run_sync(args, client=sync_mod.InProcessGarminClient())
    except (
        ValueError,
        RuntimeError,
        OSError,
        GarminConnectAuthenticationError,
        GarminConnectTooManyRequestsError,
        GarminConnectConnectionError,
    ) as exc:
        raise ToolError(str(exc)) from exc

    manifest_path = data_root / "latest" / "manifest.json"
    manifest: dict[str, Any] = {}
    if manifest_path.is_file():
        import json as _json

        manifest = _json.loads(manifest_path.read_text(encoding="utf-8"))
    return {
        "exit_code": exit_code,
        "data_dir": str(data_root),
        "gdrive_remote": effective_remote,
        "manifest": manifest,
    }


def _read_text_resource(rel_path: str) -> str:
    data_root = _resolve_data_root()
    target = (data_root / rel_path).resolve()
    if not target.is_file():
        raise ResourceNotFoundError(f"Resource file not found at {target}. Run sync_health_data first.")
    return target.read_text(encoding="utf-8")


@mcp.resource(
    "garmin://brief/latest",
    name="health_brief",
    description="Latest Gemini-ready Garmin health and training brief.",
    mime_type="text/markdown",
)
def resource_health_brief() -> str:
    """Return latest/health_brief.md."""
    return _read_text_resource("latest/health_brief.md")


@mcp.resource(
    "garmin://guide/agents",
    name="analysis_guide",
    description="Health data analysis rules, schema reference, and Garmin caveats.",
    mime_type="text/markdown",
)
def resource_analysis_guide() -> str:
    """Return AGENTS.md from the synced health data directory."""
    data_root = _resolve_data_root()
    if (data_root / "AGENTS.md").is_file():
        return (data_root / "AGENTS.md").read_text(encoding="utf-8")
    return _read_text_resource("latest/AGENTS.md")


@mcp.resource(
    "garmin://manifest/latest",
    name="sync_manifest",
    description="Latest atomic sync manifest JSON with timestamps, row counts, and charts.",
    mime_type="application/json",
)
def resource_sync_manifest() -> str:
    """Return latest/manifest.json."""
    return _read_text_resource("latest/manifest.json")


@mcp.resource(
    "garmin://charts/{chart_name}",
    name="trend_chart",
    description="Pre-rendered PNG trend chart from latest/charts/.",
    mime_type="image/png",
)
def resource_trend_chart(chart_name: str) -> bytes:
    """Return PNG bytes for a chart name under latest/charts/."""
    clean = str(chart_name or "").strip()
    if not clean or "/" in clean or "\\" in clean or ".." in clean:
        raise ResourceNotFoundError(f"Invalid chart name '{chart_name}'.")
    filename = clean if clean.lower().endswith(".png") else f"{clean}.png"
    charts_dir = (_resolve_data_root() / "latest" / "charts").resolve()
    target = (charts_dir / filename).resolve()
    if target.parent != charts_dir or not target.is_file():
        raise ResourceNotFoundError(f"Chart '{filename}' not found under {charts_dir}.")
    return target.read_bytes()


@mcp.prompt(
    name="daily_recovery_review",
    description="Review overnight recovery, data quality flags, alerts, and sidecar context.",
)
def prompt_daily_recovery_review(focus: str = "readiness and sleep quality") -> str:
    """Prompt guiding daily recovery analysis using MCP resources and SQLite."""
    return (
        "Read garmin://guide/agents and garmin://brief/latest, then use "
        "query_local_health_db (joining notes.daily_tags and notes.manual_metrics when present) "
        f"to evaluate {focus}. Respect data_quality_flags, exclude partial today from cumulative "
        "daytime averages, and report exact dates, numbers, and units with no UTF-8 icons."
    )


@mcp.prompt(
    name="training_and_body_trend_review",
    description="Review 90-day training load, strength tonnage, and fasted weight trend.",
)
def prompt_training_and_body_trend_review(weeks: int = 12) -> str:
    """Prompt guiding multi-week training and body composition analysis."""
    return (
        f"Analyze the last {weeks} weeks using garmin://brief/latest and query_local_health_db "
        "against weekly_summary, activities (separating recorded vs auto_detected), strength_sets, "
        "body_composition (included_in_trend = 1 / weigh_in_context = 'FASTED_MORNING'), and "
        "notes.manual_metrics. Include exact numbers and units with no UTF-8 icons."
    )


def main() -> None:
    """Run the Garmin Connect MCP server over stdio."""
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
