from __future__ import annotations

import argparse
import asyncio
import csv
import datetime
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

import anyio
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from garmin_mcp.annotations import load_recent_annotations
from garmin_mcp.db import build_health_db
from garmin_mcp.gdrive import sync_dir_with_rclone, upload_dir_to_gdrive
from garmin_mcp.report import generate_charts

logger = logging.getLogger(__name__)

DEFAULT_DATA_DIR = "~/garmin-health-data"
DEFAULT_INITIAL_DAYS = 90
DEFAULT_REFRESH_DAYS = 3
DEFAULT_DETAIL_DAYS = 90
DEFAULT_DELAY_SECONDS = 0.25
BODY_HISTORY_START_YEAR = 2015
HISTORICAL_START_YEAR = 2017
RETRY_BACKOFF_SECONDS = (5, 15, 45)
OVERLAP_MIN_SECONDS = 300.0
OVERLAP_MIN_RATIO = 0.25
PACE_ACTIVITY_TYPES = frozenset(
    {"running", "trail_running", "treadmill_running", "walking", "hiking"}
)
DECOUPLING_ACTIVITY_TYPES = frozenset(
    {"running", "trail_running", "treadmill_running", "cycling", "hiking"}
)

DEFAULT_TIMEZONE = "Europe/Sofia"
DEFAULT_TZ = ZoneInfo(DEFAULT_TIMEZONE)
PARTIAL_DAY_DURATION_MS = 82_800_000
DETAIL_INVALIDATE_DAYS = 14
WEIGH_IN_CLUSTER_SECS = 900.0
FASTED_WINDOW_MIN = 120.0
FASTED_EXTENDED_WINDOW_MIN = 210.0
FASTED_EXTENDED_CUTOFF_LOCAL = datetime.time(9, 30)
SCALE_PREFER_WINDOW_DAYS = 30
EWMA_ALPHA_7D = 2.0 / (7.0 + 1.0)
EWMA_MAX_CARRY_DAYS = 14
OMITTED_SAMPLES_RE = re.compile(r"^<(\d+)\s+samples\s+omitted")
RECOVERY_FLAG_BAD_RHR = frozenset(
    {"PROVISIONAL_RHR", "SENSOR_OFF_OVERNIGHT", "UNWORN_GHOST_SLEEP"}
)
DAYTIME_CUMULATIVE_COLS = frozenset(
    {
        "steps",
        "distance_km",
        "floors_ascended",
        "calories_total",
        "calories_active",
        "calories_bmr",
        "moderate_intensity_min",
        "vigorous_intensity_min",
        "stress_avg",
        "stress_max",
        "stress_rest_min",
        "stress_low_min",
        "stress_med_min",
        "stress_high_min",
        "body_battery_high",
        "body_battery_low",
        "body_battery_charged",
        "body_battery_drained",
        "auto_activity_count",
        "auto_activity_min",
    }
)
MORNING_FINALIZED_COLS = frozenset(
    {
        "resting_hr",
        "sleep_hours",
        "deep_min",
        "light_min",
        "rem_min",
        "awake_min",
        "sleep_score",
        "sleep_avg_hr",
        "sleep_avg_stress",
        "sleep_need_min",
        "hrv_last_night_ms",
        "hrv_weekly_avg_ms",
        "hrv_5min_high_ms",
        "body_battery_wake",
        "body_battery_sleep_gain",
        "training_readiness_score",
        "recovery_time_min",
        "recovery_time_hours",
    }
)
ROAD_RUNNING_TYPES = frozenset({"running", "treadmill_running", "track_running", "street_running"})
TRAIL_CLIMB_M_PER_KM = 30.0
STANDARD_RACE_DISTANCES: tuple[tuple[str, float, float], ...] = (
    ("5K", 4950.0, 5300.0),
    ("10K", 9900.0, 10600.0),
    ("Half Marathon", 20900.0, 22200.0),
    ("Marathon", 41900.0, 44500.0),
)

DAILY_HEALTH_COLUMNS = [
    "date",
    "steps",
    "step_goal",
    "distance_km",
    "floors_ascended",
    "calories_total",
    "calories_active",
    "calories_bmr",
    "moderate_intensity_min",
    "vigorous_intensity_min",
    "resting_hr",
    "min_hr",
    "max_hr",
    "rhr_7d_avg",
    "stress_avg",
    "stress_max",
    "stress_rest_min",
    "stress_low_min",
    "stress_med_min",
    "stress_high_min",
    "body_battery_high",
    "body_battery_low",
    "body_battery_charged",
    "body_battery_drained",
    "body_battery_wake",
    "body_battery_sleep_gain",
    "resp_waking_avg",
    "resp_sleep_avg",
    "spo2_avg",
    "spo2_low",
    "sleep_start_utc",
    "sleep_end_utc",
    "sleep_start_local",
    "sleep_end_local",
    "sleep_hours",
    "deep_min",
    "light_min",
    "rem_min",
    "awake_min",
    "sleep_score",
    "sleep_qualifier",
    "sleep_avg_hr",
    "sleep_hr_first_half_avg",
    "sleep_hr_second_half_avg",
    "sleep_hr_min_time_local",
    "final_90m_rem_min",
    "wake_bouts_count",
    "sleep_avg_stress",
    "sleep_need_min",
    "hrv_last_night_ms",
    "hrv_weekly_avg_ms",
    "hrv_5min_high_ms",
    "hrv_status",
    "hrv_baseline_low",
    "hrv_baseline_high",
    "training_readiness_score",
    "training_readiness_level",
    "recovery_time_min",
    "recovery_time_hours",
    "training_status",
    "load_balance_feedback",
    "acute_load",
    "chronic_load",
    "acwr",
    "acwr_status",
    "vo2_max",
    "endurance_score",
    "hill_score",
    "auto_activity_count",
    "auto_activity_min",
    "fasted_weight_7d_ewma_kg",
    "data_quality_flags",
]

ACTIVITIES_COLUMNS = [
    "activity_id",
    "source",
    "date",
    "start_time_utc",
    "start_time_local",
    "name",
    "type",
    "distance_km",
    "duration_min",
    "moving_min",
    "avg_speed_kmh",
    "avg_pace_min_per_km",
    "calories",
    "avg_hr",
    "max_hr",
    "elevation_gain_m",
    "aerobic_te",
    "anaerobic_te",
    "training_load",
    "aerobic_decoupling_pct",
    "te_label",
    "vo2_max",
    "steps",
    "moderate_min",
    "vigorous_min",
    "body_battery_diff",
    "hr_z1_min",
    "hr_z2_min",
    "hr_z3_min",
    "hr_z4_min",
    "hr_z5_min",
    "strength_summary",
    "working_sets",
    "total_reps",
    "tonnage_kg",
    "work_to_rest_ratio",
    "weather_temp_c",
    "weather_feels_like_c",
    "weather_humidity_pct",
    "weather_desc",
]

BODY_COMPOSITION_COLUMNS = [
    "date",
    "timestamp_utc",
    "timestamp_local",
    "weight_kg",
    "bmi",
    "body_fat_pct",
    "body_water_pct",
    "muscle_mass_kg",
    "bone_mass_kg",
    "visceral_fat",
    "metabolic_age",
    "source",
    "weigh_in_context",
    "included_in_trend",
]

ACTIVITY_SPLITS_COLUMNS = [
    "activity_id",
    "date",
    "activity_name",
    "type",
    "lap_index",
    "distance_km",
    "duration_min",
    "moving_min",
    "pace_min_per_km",
    "avg_hr",
    "max_hr",
    "elevation_gain_m",
    "elevation_loss_m",
    "avg_cadence",
    "avg_power",
    "normalized_power",
    "ground_contact_ms",
    "stride_length_cm",
    "vertical_oscillation_cm",
]

STRENGTH_SETS_COLUMNS = [
    "activity_id",
    "date",
    "activity_name",
    "set_index",
    "set_type",
    "category",
    "sub_category",
    "probability",
    "reps",
    "weight_kg",
    "duration_sec",
    "start_time_utc",
    "start_time_local",
]

WEEKLY_SUMMARY_COLUMNS = [
    "week_start",
    "week_end",
    "days_tracked",
    "complete_days",
    "is_partial_week",
    "avg_steps",
    "avg_resting_hr",
    "avg_sleep_hours",
    "avg_sleep_score",
    "avg_hrv_ms",
    "avg_stress",
    "avg_body_battery_wake",
    "avg_active_kcal",
    "recorded_activities",
    "recorded_hours",
    "recorded_distance_km",
    "running_km",
    "cycling_km",
    "hiking_km",
    "strength_sessions",
    "auto_activities",
    "auto_hours",
    "avg_weight_kg",
    "weight_delta_kg",
    "fasted_weight_7d_ewma_kg",
]

PERSONAL_RECORD_COLUMNS = [
    "type_id",
    "record_key",
    "label",
    "activity_type",
    "activity_id",
    "activity_name",
    "date",
    "raw_value",
    "formatted_value",
]

GEAR_COLUMNS = [
    "uuid",
    "gear_type",
    "brand",
    "name",
    "status",
    "first_use_date",
    "activities_linked",
    "distance_km",
    "max_distance_km",
    "usage_pct",
    "duration_hours",
]

MOVE_IQ_COLUMNS = [
    "event_id",
    "date",
    "start_time_utc",
    "end_time_utc",
    "start_time_local",
    "end_time_local",
    "activity_type",
    "activity_sub_type",
    "duration_min",
    "moderate_min",
    "vigorous_min",
    "avg_hr",
    "max_hr",
    "body_battery_diff",
    "hr_samples",
    "overlaps_recorded",
]

FITNESS_BENCHMARKS_COLUMNS = [
    "category",
    "date",
    "metric",
    "value",
    "secondary_value",
    "unit",
    "activity_type",
    "elevation_gain_m",
    "details",
]

HR_ZONES_COLUMNS = [
    "sport",
    "training_method",
    "max_hr",
    "lthr",
    "resting_hr",
    "z1_floor",
    "z2_floor",
    "z3_floor",
    "z4_floor",
    "z5_floor",
]

POWER_ZONES_COLUMNS = [
    "sport",
    "ftp_watts",
    "z1_floor",
    "z2_floor",
    "z3_floor",
    "z4_floor",
    "z5_floor",
    "z6_floor",
    "z7_floor",
]

COURSES_COLUMNS = [
    "course_id",
    "name",
    "activity_type",
    "distance_km",
    "elevation_gain_m",
    "elevation_loss_m",
    "created_date",
]

EARNED_BADGES_COLUMNS = [
    "badge_id",
    "badge_key",
    "name",
    "category_id",
    "difficulty_id",
    "points",
    "earned_date",
    "earned_count",
]

PROFILE_CONTEXT_TEMPLATE = """# Athlete Profile & Context

<!-- Add your personal training context below. Comment lines like this are ignored when embedding into health_brief.md. -->

## Goals
<!-- Example: Target weight 78 kg; run a sub-50 10K in spring -->

## Constraints & Injuries
<!-- Example: Right knee tightness on steep descents; 3-4 training days/week -->

## Notes
<!-- Weekly context, travel, illness, or equipment notes -->
"""


class RateLimitError(RuntimeError):
    """Raised when Garmin Connect rejects requests due to rate limiting."""


def _is_rate_limit_message(message: str) -> bool:
    lower = message.lower()
    return "429" in lower or "too many requests" in lower or "rate limit" in lower


_TRANSIENT_EOF_RE = re.compile(r"\beof\b", re.IGNORECASE)
_PERMANENT_UNAVAILABLE_TOKENS = (
    "not supported",
    "unsupported",
    "not found",
    "404",
    "400",
    "401",
    "403",
    "forbidden",
    "invalid",
    "no data",
)


def _is_transient_message(message: str) -> bool:
    lower = message.lower()
    if any(
        token in lower
        for token in (
            "timeout",
            "timed out",
            "connection",
            "network error",
            "name resolution",
            "temporary failure",
            "unreachable",
            "reset by peer",
            "broken pipe",
            "temporarily unavailable",
            "remote",
            "502",
            "503",
            "504",
        )
    ):
        return True
    return bool(_TRANSIENT_EOF_RE.search(lower))


def _is_transient_unavailable(message: str) -> bool:
    """Return True only when an 'unavailable' marker reflects a temporary failure."""
    lower = message.strip().lower()
    if not lower:
        return False
    if any(tok in lower for tok in _PERMANENT_UNAVAILABLE_TOKENS):
        return False
    return _is_transient_message(lower)


def _has_transient_gap(value: Any) -> bool:
    """Return True if any section failed on a temporary error rather than being unsupported."""
    if not isinstance(value, dict):
        return False
    return _is_transient_unavailable(str(value.get("unavailable") or "")) or any(
        _has_transient_gap(v) for v in value.values()
    )


def _fill_transient_gaps(new: Any, old: Any) -> Any:
    """Keep previously cached sections where the new fetch failed on a temporary error."""
    if not isinstance(new, dict) or old is None:
        return new
    if _is_transient_unavailable(str(new.get("unavailable") or "")):
        return old
    if not isinstance(old, dict):
        return new
    return {k: _fill_transient_gaps(v, old.get(k)) for k, v in new.items()}


def _atomic_write_text(path: Path, text: str) -> None:
    """Write text atomically using a temporary file in the target directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            handle.write(text)
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _atomic_write_json(path: Path, data: Any) -> None:
    """Serialize data as indented JSON and write atomically."""
    _atomic_write_text(path, json.dumps(data, indent=2, sort_keys=False) + "\n")


def _atomic_write_csv(
    path: Path, fieldnames: list[str], rows: list[dict[str, Any]]
) -> None:
    """Write rows to a CSV file atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            for row in rows:
                writer.writerow(
                    {key: ("" if row.get(key) is None else row.get(key)) for key in fieldnames}
                )
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _read_json(path: Path, default: Any = None) -> Any:
    """Read JSON from disk or return default if the file does not exist."""
    if not path.is_file():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def _as_dict(value: Any) -> dict[str, Any]:
    """Return value if it is a valid payload dict (not an unavailable marker)."""
    if isinstance(value, dict) and "unavailable" not in value:
        return value
    return {}


def _as_list(value: Any) -> list[Any]:
    """Return value if it is a list, otherwise an empty list."""
    if isinstance(value, list):
        return value
    return []


def _num(value: Any) -> float | None:
    """Convert numeric values to float, ignoring bools and None."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _safe_div(value: Any, divisor: float, digits: int = 2) -> float | None:
    """Divide numeric value by divisor and round, returning None when absent."""
    n = _num(value)
    if n is None:
        return None
    return round(n / divisor, digits)


def _round_num(value: Any, digits: int = 2) -> float | int | None:
    """Round numeric value cleanly; return int when digits == 0."""
    n = _num(value)
    if n is None:
        return None
    if digits == 0:
        return int(round(n))
    return round(n, digits)


def _non_neg(value: Any, digits: int = 0) -> float | int | None:
    """Return rounded numeric value when >= 0, mapping negative sentinels to None."""
    n = _num(value)
    if n is None or n < 0:
        return None
    return int(round(n)) if digits == 0 else round(n, digits)


def _pos(value: Any, digits: int = 0) -> float | int | None:
    """Return rounded numeric value when > 0, mapping zero/negative sentinels to None."""
    n = _num(value)
    if n is None or n <= 0:
        return None
    return int(round(n)) if digits == 0 else round(n, digits)


def _minutes_to_hours(minutes: int | float) -> float:
    """Convert minutes to hours rounded half-up to 1 decimal place (87 -> 1.5)."""
    q = (Decimal(str(minutes)) / Decimal("60")).quantize(
        Decimal("0.1"), rounding=ROUND_HALF_UP
    )
    return float(q)


def _safe_div_pos(value: Any, divisor: float, digits: int = 2) -> float | None:
    """Divide strictly positive numeric values, mapping <= 0 sentinels to None."""
    n = _num(value)
    if n is None or n <= 0:
        return None
    return round(n / divisor, digits)


def _safe_div_non_neg(value: Any, divisor: float, digits: int = 2) -> float | None:
    """Divide non-negative numeric values, mapping negative sentinels to None."""
    n = _num(value)
    if n is None or n < 0:
        return None
    return round(n / divisor, digits)


def _resolve_timezone(athlete_payload: dict[str, Any] | None = None) -> ZoneInfo:
    """Resolve athlete IANA timezone, defaulting to Europe/Sofia."""
    if isinstance(athlete_payload, dict):
        p_info = _as_dict(athlete_payload.get("personal_info"))
        u_info = _as_dict(p_info.get("userInfo"))
        tz_name = str(u_info.get("timeZone") or p_info.get("timeZone") or "").strip()
        if tz_name:
            try:
                return ZoneInfo(tz_name)
            except ZoneInfoNotFoundError:
                pass
    return DEFAULT_TZ


def _parse_local_dt(ts: Any) -> datetime.datetime | None:
    """Parse Garmin local timestamps ('YYYY-MM-DD HH:MM:SS' or ISO) into naive datetime."""
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts > 0:
        return datetime.datetime.fromtimestamp(
            ts / 1000.0, tz=datetime.UTC
        ).replace(tzinfo=None)
    if not isinstance(ts, str) or not ts.strip():
        return None
    clean = ts.strip().replace("T", " ")
    clean = re.sub(r"(?:Z|[+-]\d{2}:\d{2})$", "", clean)
    if "." in clean:
        clean = clean.split(".", 1)[0]
    try:
        return datetime.datetime.fromisoformat(clean)
    except ValueError:
        return None


def _parse_utc_dt(ts: Any) -> datetime.datetime | None:
    """Parse Garmin GMT timestamps (epoch ms or string) into aware UTC datetime."""
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts > 0:
        return datetime.datetime.fromtimestamp(
            ts / 1000.0, tz=datetime.UTC
        )
    if not isinstance(ts, str) or not ts.strip():
        return None
    clean = ts.strip().replace("T", " ")
    has_tz = bool(re.search(r"(?:Z|[+-]\d{2}:\d{2})$", clean))
    clean = clean.removesuffix("Z")
    if "." in clean and not has_tz:
        clean = clean.split(".", 1)[0]
    try:
        dt = datetime.datetime.fromisoformat(clean)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=datetime.UTC)
    return dt.astimezone(datetime.UTC)


def _format_utc_z(dt: datetime.datetime | None) -> str:
    if dt is None:
        return ""
    utc_dt = dt.astimezone(datetime.UTC) if dt.tzinfo else dt.replace(tzinfo=datetime.UTC)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _format_local_iso(
    dt_utc: datetime.datetime | None,
    tz: ZoneInfo | datetime.timezone = DEFAULT_TZ,
) -> str:
    if dt_utc is None:
        return ""
    aware_utc = (
        dt_utc.astimezone(datetime.UTC)
        if dt_utc.tzinfo
        else dt_utc.replace(tzinfo=datetime.UTC)
    )
    local_dt = aware_utc.astimezone(tz)
    offset = local_dt.strftime("%z")
    offset_fmt = f"{offset[:3]}:{offset[3:]}" if len(offset) == 5 else "+00:00"
    return local_dt.strftime("%Y-%m-%dT%H:%M:%S") + offset_fmt


def _utc_offset(
    utc_dt: datetime.datetime, local_naive: datetime.datetime
) -> datetime.timedelta | None:
    """Derive the UTC offset, snapped to 15 min because Garmin local/GMT pairs can drift by a minute."""
    raw_s = (local_naive - utc_dt.replace(tzinfo=None)).total_seconds()
    offset = datetime.timedelta(minutes=15 * round(raw_s / 900.0))
    return offset if abs(offset) <= datetime.timedelta(hours=14) else None


def _pair_utc_and_local(
    gmt_val: Any,
    local_val: Any,
    default_tz: ZoneInfo,
    offset_override: datetime.timedelta | None = None,
) -> tuple[str, str]:
    """Return paired (iso_utc_Z, iso_local_with_offset) timestamps."""
    utc_dt = _parse_utc_dt(gmt_val)
    local_naive = _parse_local_dt(local_val)

    if utc_dt is not None and local_naive is not None:
        offset = _utc_offset(utc_dt, local_naive)
        if offset is not None:
            tz_obj = datetime.timezone(offset)
            return _format_utc_z(utc_dt), _format_local_iso(utc_dt, tz_obj)

    if utc_dt is not None:
        tz_use: ZoneInfo | datetime.timezone = (
            datetime.timezone(offset_override) if offset_override is not None else default_tz
        )
        return _format_utc_z(utc_dt), _format_local_iso(utc_dt, tz_use)

    if local_naive is not None:
        if offset_override is not None:
            tz_fixed = datetime.timezone(offset_override)
            aware_local = local_naive.replace(tzinfo=tz_fixed)
            return _format_utc_z(aware_local), _format_local_iso(aware_local, tz_fixed)
        aware_local = local_naive.replace(tzinfo=default_tz)
        return _format_utc_z(aware_local), _format_local_iso(aware_local, default_tz)

    return "", ""


def _parse_flags(flags_val: Any) -> list[str]:
    if isinstance(flags_val, list):
        return [str(x) for x in flags_val if x]
    if isinstance(flags_val, str) and flags_val.strip():
        try:
            parsed = json.loads(flags_val)
            if isinstance(parsed, list):
                return [str(x) for x in parsed if x]
        except json.JSONDecodeError:
            return [p.strip() for p in flags_val.split(",") if p.strip()]
    return []


def _format_flags(flags: list[str] | set[str]) -> str:
    clean = sorted({str(f) for f in flags if f})
    return json.dumps(clean)


def _git_short_sha() -> str:
    repo_root = Path(__file__).resolve().parents[2]
    if not (repo_root / ".git").exists():
        return ""
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return ""


def _activity_fingerprint(act: dict[str, Any]) -> str:
    """Compute a stable SHA-256 fingerprint for 14-day activity_details cache invalidation."""
    payload = {
        "activityName": act.get("activityName"),
        "lastModified": act.get("lastModified") or act.get("updateDate") or act.get("lastUpdateDate"),
        "duration": _round_num(act.get("duration"), 1),
        "calories": _round_num(act.get("calories"), 0),
        "totalSets": act.get("totalSets"),
        "activeSets": act.get("activeSets"),
        "totalExerciseReps": act.get("totalExerciseReps"),
        "summarizedExerciseSets": act.get("summarizedExerciseSets"),
    }
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    return digest[:16]


def _extract_hr_sample_count(hr: dict[str, Any]) -> int:
    vals = hr.get("heartRateValues")
    if isinstance(vals, list):
        return sum(
            1
            for pair in vals
            if isinstance(pair, list)
            and len(pair) >= 2
            and isinstance(pair[1], (int, float))
            and pair[1] > 0
        )
    if isinstance(vals, str):
        m = OMITTED_SAMPLES_RE.match(vals.strip())
        if m:
            return int(m.group(1))
    return 0


def _load_data_config(data_dir: Path) -> dict[str, Any]:
    """Load alert-hygiene and gdrive config from config.toml and profile_context.md."""
    cfg: dict[str, Any] = {
        "muted_gear_uuids": set(),
        "ignore_max_distance": False,
        "ignore_max_distance_types": set(),
        "gdrive_remote": "",
        "export_annotations_csv": True,
    }
    toml_path = data_dir / "config.toml"
    if toml_path.is_file():
        try:
            raw_cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError) as exc:
            logger.warning("Failed to parse %s: %s", toml_path, exc)
            raw_cfg = {}
        alerts_sec = raw_cfg.get("alerts") if isinstance(raw_cfg.get("alerts"), dict) else raw_cfg
        muted = alerts_sec.get("muted_gear_uuids") if isinstance(alerts_sec, dict) else None
        if isinstance(muted, list):
            cfg["muted_gear_uuids"].update(str(u).strip() for u in muted if str(u).strip())
        imd = alerts_sec.get("ignore_max_distance") if isinstance(alerts_sec, dict) else None
        if isinstance(imd, bool):
            cfg["ignore_max_distance"] = imd
        elif isinstance(imd, list):
            cfg["ignore_max_distance_types"].update(str(x).strip().upper() for x in imd if str(x).strip())
        gdrive_sec = raw_cfg.get("gdrive")
        if isinstance(gdrive_sec, dict) and gdrive_sec.get("remote"):
            cfg["gdrive_remote"] = str(gdrive_sec["remote"]).strip()
        exports_sec = raw_cfg.get("exports")
        if isinstance(exports_sec, dict) and isinstance(
            exports_sec.get("export_annotations_csv"), bool
        ):
            cfg["export_annotations_csv"] = exports_sec["export_annotations_csv"]

    ctx_path = data_dir / "profile_context.md"
    if ctx_path.is_file():
        raw_ctx = re.sub(r"<!--.*?-->", "", ctx_path.read_text(encoding="utf-8"), flags=re.DOTALL)
        for line in raw_ctx.splitlines():
            m_uuid = re.match(r"^\s*muted_gear_uuids\s*[:=]\s*(.+)$", line, re.IGNORECASE)
            if m_uuid:
                parts = re.split(r"[\s,;\"'\[\]]+", m_uuid.group(1))
                cfg["muted_gear_uuids"].update(p for p in parts if len(p) >= 4)
            m_imd = re.match(r"^\s*ignore_max_distance\s*[:=]\s*(.+)$", line, re.IGNORECASE)
            if m_imd:
                val = m_imd.group(1).strip().lower()
                if val in {"true", "1", "yes"}:
                    cfg["ignore_max_distance"] = True
                elif val not in {"false", "0", "no", ""}:
                    parts = re.split(r"[\s,;\"'\[\]]+", m_imd.group(1))
                    cfg["ignore_max_distance_types"].update(p.upper() for p in parts if p)
    return cfg


def _first_present(*values: Any) -> Any:
    """Return the first value that is not None."""
    for value in values:
        if value is not None:
            return value
    return None


def _fmt_hms(seconds_val: Any) -> str:
    """Format duration in seconds as H:MM:SS or M:SS."""
    n = _num(seconds_val)
    if n is None or n <= 0:
        return "-"
    total = int(round(n))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def _fmt_pace(speed_mps: Any, distance_m: Any, duration_s: Any) -> str:
    """Format running/walking pace as M:SS per km."""
    speed = _num(speed_mps)
    if speed is None or speed <= 0:
        dist = _num(distance_m)
        dur = _num(duration_s)
        if dist and dist > 0 and dur and dur > 0:
            speed = dist / dur
        else:
            return ""
    secs_per_km = 1000.0 / speed
    if secs_per_km <= 0 or secs_per_km > 3600:
        return ""
    mins, secs = divmod(int(round(secs_per_km)), 60)
    return f"{mins}:{secs:02d}"


class InProcessGarminClient:
    """Async client calling garmin_mcp.server tool functions directly without spawning a subprocess."""

    def __init__(self, backoff_seconds: tuple[int, ...] = RETRY_BACKOFF_SECONDS) -> None:
        self._backoff_seconds = backoff_seconds

    async def __aenter__(self) -> InProcessGarminClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    async def _call_once(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        from garmin_mcp import server as mcp_server

        fn = getattr(mcp_server, name, None)
        if fn is None or not callable(fn):
            raise RuntimeError(f"Unknown Garmin MCP tool: {name}")
        try:
            result = await anyio.to_thread.run_sync(lambda: fn(**arguments))
        except Exception as exc:
            message = str(exc) or f"Tool {name} failed."
            if _is_rate_limit_message(message):
                raise RateLimitError(message) from exc
            raise RuntimeError(message) from exc
        if isinstance(result, dict):
            return result
        return {"result": result}

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        args = arguments or {}
        attempts = len(self._backoff_seconds) + 1
        for attempt in range(attempts):
            try:
                return await self._call_once(name, args)
            except RateLimitError as exc:
                if attempt >= len(self._backoff_seconds):
                    raise
                wait_s = self._backoff_seconds[attempt]
                logger.warning(
                    "Rate limited calling %s (%s). Sleeping %ss before retry.",
                    name,
                    exc,
                    wait_s,
                )
                await asyncio.sleep(wait_s)
            except RuntimeError as exc:
                if not _is_transient_message(str(exc)) or attempt >= len(
                    self._backoff_seconds
                ):
                    raise
                wait_s = self._backoff_seconds[attempt]
                logger.warning(
                    "Transient error calling %s (%s). Sleeping %ss before retry.",
                    name,
                    exc,
                    wait_s,
                )
                await asyncio.sleep(wait_s)
        raise RuntimeError(f"Exhausted retries calling {name}.")


class McpGarminClient:
    """Async context manager invoking the garmin-mcp server over stdio."""

    def __init__(
        self,
        server_command: str | None = None,
        token_dir: str | None = None,
        backoff_seconds: tuple[int, ...] = RETRY_BACKOFF_SECONDS,
    ) -> None:
        self._server_command = server_command or str(
            Path(sys.executable).with_name("garmin-mcp")
        )
        self._token_dir = token_dir
        self._backoff_seconds = backoff_seconds
        self._stdio_cm: Any = None
        self._session_cm: Any = None
        self._session: ClientSession | None = None

    async def __aenter__(self) -> McpGarminClient:
        env: dict[str, str] = {
            key: val
            for key, val in os.environ.items()
            if key in {"PATH", "HOME", "GARMIN_TOKEN_DIR", "GARMIN_EXPORT_DIR", "GARMIN_DATA_DIR"}
        }
        if self._token_dir:
            env["GARMIN_TOKEN_DIR"] = str(Path(self._token_dir).expanduser())
        params = StdioServerParameters(command=self._server_command, env=env)
        self._stdio_cm = stdio_client(params)
        read_stream, write_stream = await self._stdio_cm.__aenter__()
        try:
            self._session_cm = ClientSession(read_stream, write_stream)
            self._session = await self._session_cm.__aenter__()
            await self._session.initialize()
        except BaseException:
            await self.__aexit__(None, None, None)
            raise
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            if self._session_cm is not None:
                session_cm = self._session_cm
                self._session_cm = None
                self._session = None
                await session_cm.__aexit__(None, None, None)
        finally:
            if self._stdio_cm is not None:
                stdio_cm = self._stdio_cm
                self._stdio_cm = None
                await stdio_cm.__aexit__(None, None, None)

    async def _call_once(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if self._session is None:
            raise RuntimeError("McpGarminClient is not entered.")
        result = await self._session.call_tool(name, arguments)
        if result.is_error:
            parts = [
                getattr(block, "text", str(block))
                for block in (result.content or [])
            ]
            message = " ".join(p for p in parts if p).strip() or f"Tool {name} failed."
            if _is_rate_limit_message(message):
                raise RateLimitError(message)
            raise RuntimeError(message)
        if result.structured_content is not None:
            return dict(result.structured_content)
        for block in result.content or []:
            text = getattr(block, "text", None)
            if text:
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    return parsed
                return {"result": parsed}
        return {}

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Call an MCP tool with exponential backoff on rate limits or transient errors."""
        args = arguments or {}
        attempts = len(self._backoff_seconds) + 1
        for attempt in range(attempts):
            try:
                return await self._call_once(name, args)
            except RateLimitError as exc:
                if attempt >= len(self._backoff_seconds):
                    raise
                wait_s = self._backoff_seconds[attempt]
                logger.warning(
                    "Rate limited calling %s (%s). Sleeping %ss before retry.",
                    name,
                    exc,
                    wait_s,
                )
                await asyncio.sleep(wait_s)
            except RuntimeError as exc:
                if not _is_transient_message(str(exc)) or attempt >= len(
                    self._backoff_seconds
                ):
                    raise
                wait_s = self._backoff_seconds[attempt]
                logger.warning(
                    "Transient error calling %s (%s). Sleeping %ss before retry.",
                    name,
                    exc,
                    wait_s,
                )
                await asyncio.sleep(wait_s)
        raise RuntimeError(f"Exhausted retries calling {name}.")


def ensure_profile_context(data_dir: Path) -> Path:
    """Create starter profile_context.md if missing without overwriting user edits."""
    path = data_dir / "profile_context.md"
    if not path.exists():
        _atomic_write_text(path, PROFILE_CONTEXT_TEMPLATE)
    return path


def _load_active_profile_context(data_dir: Path) -> str:
    """Return user-written content from profile_context.md, stripping comments/empty headings."""
    path = data_dir / "profile_context.md"
    if not path.is_file():
        return ""
    raw = path.read_text(encoding="utf-8")
    without_comments = re.sub(r"<!--.*?-->", "", raw, flags=re.DOTALL)
    kept_blocks: list[str] = []
    current_heading: str | None = None
    current_body: list[str] = []

    def _flush() -> None:
        nonlocal current_heading, current_body
        body = "\n".join(line for line in current_body if line.strip())
        if body:
            if current_heading:
                kept_blocks.append(f"{current_heading}\n{body}")
            else:
                kept_blocks.append(body)
        current_heading = None
        current_body = []

    for line in without_comments.splitlines():
        stripped = line.strip()
        if stripped.startswith("# ") and current_heading is None and not current_body:
            # Skip top-level template title if no body precedes it
            continue
        if stripped.startswith("## "):
            _flush()
            current_heading = stripped
        else:
            current_body.append(line.rstrip())
    _flush()
    return "\n\n".join(kept_blocks).strip()


def _pick_device_entry(container: Any) -> dict[str, Any]:
    """Select the primaryTrainingDevice entry from a device-keyed dict."""
    mapping = _as_dict(container)
    if not mapping:
        return {}
    first_dict: dict[str, Any] = {}
    for value in mapping.values():
        if isinstance(value, dict):
            if not first_dict:
                first_dict = value
            if value.get("primaryTrainingDevice") is True:
                return value
    return first_dict


def _pick_training_readiness(raw_readiness: Any) -> dict[str, Any]:
    """Pick the morning wakeup readiness entry or first dict from the list."""
    entries = [item for item in _as_list(raw_readiness) if isinstance(item, dict)]
    if not entries:
        return _as_dict(raw_readiness)
    for entry in entries:
        if entry.get("inputContext") == "AFTER_WAKEUP_RESET":
            return entry
    return entries[0]


def _extract_vo2_max(training_status: dict[str, Any], max_metrics: Any) -> float | None:
    """Extract VO2 max from training_status or fallback max_metrics."""
    most_recent = _as_dict(training_status.get("mostRecentVO2Max"))
    generic = _as_dict(most_recent.get("generic"))
    val = _first_present(generic.get("vo2MaxPreciseValue"), generic.get("vo2MaxValue"))
    if val is not None:
        return _round_num(val, 1)
    if isinstance(max_metrics, list):
        for item in max_metrics:
            if isinstance(item, dict):
                g = _as_dict(item.get("generic"))
                v = _first_present(g.get("vo2MaxPreciseValue"), g.get("vo2MaxValue"))
                if v is not None:
                    return _round_num(v, 1)
    elif isinstance(max_metrics, dict):
        g = _as_dict(max_metrics.get("generic"))
        v = _first_present(g.get("vo2MaxPreciseValue"), g.get("vo2MaxValue"))
        if v is not None:
            return _round_num(v, 1)
    return None


def _compute_sleep_architecture(
    sleep: dict[str, Any],
    sleep_dto: dict[str, Any],
    default_tz: ZoneInfo,
) -> dict[str, Any]:
    """Extract sleep window UTC/local timestamps, biphasic HR, final-90m REM, and wake bouts."""
    s_gmt = sleep_dto.get("sleepStartTimestampGMT")
    e_gmt = sleep_dto.get("sleepEndTimestampGMT")
    s_loc = sleep_dto.get("sleepStartTimestampLocal")
    e_loc = sleep_dto.get("sleepEndTimestampLocal")

    start_utc, start_local = _pair_utc_and_local(s_gmt, s_loc, default_tz)
    end_utc, end_local = _pair_utc_and_local(e_gmt, e_loc, default_tz)

    start_dt = _parse_utc_dt(s_gmt)
    end_dt = _parse_utc_dt(e_gmt)
    tz_offset: datetime.timedelta | None = None
    if start_dt is not None:
        sl_naive = _parse_local_dt(s_loc)
        if sl_naive is not None:
            tz_offset = _utc_offset(start_dt, sl_naive)

    hr_first: float | None = None
    hr_second: float | None = None
    hr_min_local = ""

    raw_sleep_hr = sleep.get("sleepHeartRate")
    if isinstance(raw_sleep_hr, list) and start_dt is not None and end_dt is not None:
        start_ms = int(start_dt.timestamp() * 1000)
        end_ms = int(end_dt.timestamp() * 1000)
        mid_ms = (start_ms + end_ms) // 2
        samples: list[tuple[int, float]] = []
        for entry in raw_sleep_hr:
            if not isinstance(entry, dict):
                continue
            ts = entry.get("startGMT")
            val = _num(entry.get("value"))
            if isinstance(ts, (int, float)) and val is not None and val > 0:
                ts_int = int(ts)
                if start_ms <= ts_int <= end_ms:
                    samples.append((ts_int, val))
        if samples:
            h1 = [v for ts, v in samples if ts <= mid_ms]
            h2 = [v for ts, v in samples if ts > mid_ms]
            if h1:
                hr_first = round(sum(h1) / len(h1), 1)
            if h2:
                hr_second = round(sum(h2) / len(h2), 1)
            min_ts, _ = min(samples, key=lambda pair: (pair[1], pair[0]))
            _, hr_min_local = _pair_utc_and_local(min_ts, None, default_tz, offset_override=tz_offset)

    final_90m_rem: float | None = None
    wake_bouts: int | None = None
    levels = [lv for lv in _as_list(sleep.get("sleepLevels")) if isinstance(lv, dict)]
    if levels and end_dt is not None:
        win_start = end_dt - datetime.timedelta(minutes=90)
        rem_secs = 0.0
        wake_runs: list[tuple[datetime.datetime, datetime.datetime]] = []
        cur_w_start: datetime.datetime | None = None
        cur_w_end: datetime.datetime | None = None

        parsed_levels: list[tuple[datetime.datetime, datetime.datetime, float]] = []
        for lv in levels:
            lv_s = _parse_utc_dt(lv.get("startGMT"))
            lv_e = _parse_utc_dt(lv.get("endGMT"))
            act_lv = _num(lv.get("activityLevel"))
            if lv_s is not None and lv_e is not None and lv_e > lv_s and act_lv is not None:
                parsed_levels.append((lv_s, lv_e, act_lv))
        parsed_levels.sort(key=lambda item: item[0])

        for lv_s, lv_e, act_lv in parsed_levels:
            if abs(act_lv - 2.0) < 0.01:
                ov_s = max(lv_s, win_start)
                ov_e = min(lv_e, end_dt)
                if ov_e > ov_s:
                    rem_secs += (ov_e - ov_s).total_seconds()
            if abs(act_lv - 3.0) < 0.01:
                if cur_w_end is not None and abs((lv_s - cur_w_end).total_seconds()) <= 5.0:
                    cur_w_end = lv_e
                else:
                    if cur_w_start is not None and cur_w_end is not None:
                        wake_runs.append((cur_w_start, cur_w_end))
                    cur_w_start, cur_w_end = lv_s, lv_e
            else:
                if cur_w_start is not None and cur_w_end is not None:
                    wake_runs.append((cur_w_start, cur_w_end))
                    cur_w_start, cur_w_end = None, None
        if cur_w_start is not None and cur_w_end is not None:
            wake_runs.append((cur_w_start, cur_w_end))

        final_90m_rem = round(rem_secs / 60.0, 1)
        interior_wakes = 0
        for ws, we in wake_runs:
            # Exclude terminal awake padding running all the way to sleep_end
            if we >= end_dt - datetime.timedelta(seconds=5):
                continue
            if (we - ws).total_seconds() >= 120.0:
                interior_wakes += 1
        wake_bouts = interior_wakes
    else:
        raw_awake_cnt = _non_neg(sleep_dto.get("awakeCount"), 0)
        if raw_awake_cnt is not None:
            wake_bouts = int(raw_awake_cnt)

    return {
        "sleep_start_utc": start_utc,
        "sleep_end_utc": end_utc,
        "sleep_start_local": start_local,
        "sleep_end_local": end_local,
        "sleep_hr_first_half_avg": hr_first,
        "sleep_hr_second_half_avg": hr_second,
        "sleep_hr_min_time_local": hr_min_local,
        "final_90m_rem_min": final_90m_rem,
        "wake_bouts_count": wake_bouts,
    }


def _apply_quality_flags_and_sanitize(
    row: dict[str, Any],
    *,
    is_per_day: bool,
    summary: dict[str, Any] | None = None,
    hr: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Detect sensor-off, provisional RHR, and unworn ghost-sleep anomalies."""
    flags = set(_parse_flags(row.get("data_quality_flags")))
    sleep_h = _num(row.get("sleep_hours"))
    sleep_avg_hr = _num(row.get("sleep_avg_hr"))
    hrv = _num(row.get("hrv_last_night_ms"))
    sleep_score = _num(row.get("sleep_score"))
    steps = _num(row.get("steps")) or 0.0
    deep_m = _num(row.get("deep_min")) or 0.0
    light_m = _num(row.get("light_min")) or 0.0
    rem_m = _num(row.get("rem_min")) or 0.0
    awake_m = _num(row.get("awake_min")) or 0.0

    # UNWORN_GHOST_SLEEP: timer-based sleep with zero HR/HRV/score and unworn stage signature
    if (
        sleep_h is not None
        and sleep_avg_hr is None
        and hrv is None
        and sleep_score is None
    ):
        total_m = max(sleep_h * 60.0, 1.0)
        single_stage_dominant = (
            rem_m == 0.0
            and awake_m == 0.0
            and (deep_m == 0.0 or light_m == 0.0 or max(deep_m, light_m) >= 0.9 * total_m)
        )
        if steps == 0.0 or (steps < 100.0 and sleep_h >= 9.5 and single_stage_dominant):
            flags.add("UNWORN_GHOST_SLEEP")
            for col in (
                "sleep_hours",
                "deep_min",
                "light_min",
                "rem_min",
                "awake_min",
                "sleep_hr_first_half_avg",
                "sleep_hr_second_half_avg",
                "final_90m_rem_min",
                "wake_bouts_count",
            ):
                row[col] = None
            for col in (
                "sleep_start_utc",
                "sleep_end_utc",
                "sleep_start_local",
                "sleep_end_local",
                "sleep_hr_min_time_local",
            ):
                row[col] = ""
            sleep_h = None

    if is_per_day:
        sum_d = summary or {}
        hr_d = hr or {}
        meas_awake = _num(sum_d.get("measurableAwakeDuration"))
        meas_asleep = _num(sum_d.get("measurableAsleepDuration"))
        if (
            sleep_h is None
            and hrv is None
            and (meas_asleep == 0.0 or row.get("body_battery_wake") is None)
            and (steps > 500.0 or (meas_awake is not None and meas_awake > 0.0))
        ):
            flags.add("SENSOR_OFF_OVERNIGHT")

        if row.get("resting_hr") is not None and sleep_h is None:
            hr_cov_hours: float | None = None
            if meas_awake is not None or meas_asleep is not None:
                hr_cov_hours = ((meas_awake or 0.0) + (meas_asleep or 0.0)) / 3600.0
            else:
                sample_cnt = _extract_hr_sample_count(hr_d)
                if sample_cnt > 0:
                    hr_cov_hours = (sample_cnt * 2.0) / 60.0
            if (hr_cov_hours is not None and hr_cov_hours < 6.0) or (
                "SENSOR_OFF_OVERNIGHT" in flags
            ):
                flags.add("PROVISIONAL_RHR")

    row["data_quality_flags"] = _format_flags(flags)
    return row


def _flatten_daily_record(
    record: dict[str, Any],
    auto_stats_by_date: dict[str, tuple[int, float]],
    default_tz: ZoneInfo | None = None,
) -> dict[str, Any]:
    """Flatten one cached raw daily JSON record into a daily_health.csv row."""
    tz = default_tz or ZoneInfo(DEFAULT_TIMEZONE)
    date_str = str(record.get("date") or "")
    dh = _as_dict(record.get("daily_health"))
    summary = _as_dict(dh.get("summary"))
    hr = _as_dict(dh.get("heart_rate"))
    stress = _as_dict(dh.get("stress"))
    bb_list = [b for b in _as_list(dh.get("body_battery")) if isinstance(b, dict)]
    bb = bb_list[0] if bb_list else {}
    spo2 = _as_dict(dh.get("spo2"))
    resp = _as_dict(dh.get("respiration"))

    sh = _as_dict(record.get("sleep_and_hrv"))
    sleep = _as_dict(sh.get("sleep"))
    sleep_dto = _as_dict(sleep.get("dailySleepDTO"))
    sleep_scores = _as_dict(sleep_dto.get("sleepScores"))
    sleep_overall = _as_dict(sleep_scores.get("overall"))
    sleep_need = _as_dict(sleep_dto.get("sleepNeed"))
    hrv = _as_dict(sh.get("hrv"))
    hrv_summary = _as_dict(hrv.get("hrvSummary"))
    hrv_baseline = _as_dict(hrv_summary.get("baseline"))

    tm = _as_dict(record.get("training_metrics"))
    readiness = _pick_training_readiness(tm.get("training_readiness"))
    ts_root = _as_dict(tm.get("training_status"))
    latest_ts = _pick_device_entry(
        _as_dict(ts_root.get("mostRecentTrainingStatus")).get("latestTrainingStatusData")
    )
    acwr_dto = _as_dict(latest_ts.get("acuteTrainingLoadDTO"))
    load_bal = _pick_device_entry(
        _as_dict(ts_root.get("mostRecentTrainingLoadBalance")).get(
            "metricsTrainingLoadBalanceDTOMap"
        )
    )
    endurance = _as_dict(tm.get("endurance_score"))
    hill = _as_dict(tm.get("hill_score"))

    auto_cnt, auto_min = auto_stats_by_date.get(date_str, (0, 0.0))
    rt_min = _non_neg(readiness.get("recoveryTime"), 0)
    rt_hours = _minutes_to_hours(rt_min) if rt_min is not None else None
    sleep_arch = _compute_sleep_architecture(sleep, sleep_dto, tz)

    row: dict[str, Any] = {
        "date": date_str,
        "steps": _non_neg(summary.get("totalSteps"), 0),
        "step_goal": _pos(summary.get("dailyStepGoal"), 0),
        "distance_km": _safe_div_non_neg(summary.get("totalDistanceMeters"), 1000.0, 2),
        "floors_ascended": _non_neg(summary.get("floorsAscended"), 1),
        "calories_total": _non_neg(summary.get("totalKilocalories"), 0),
        "calories_active": _non_neg(summary.get("activeKilocalories"), 0),
        "calories_bmr": _non_neg(summary.get("bmrKilocalories"), 0),
        "moderate_intensity_min": _non_neg(
            summary.get("moderateIntensityMinutes"), 0
        ),
        "vigorous_intensity_min": _non_neg(
            summary.get("vigorousIntensityMinutes"), 0
        ),
        "resting_hr": _pos(
            _first_present(summary.get("restingHeartRate"), hr.get("restingHeartRate")),
            0,
        ),
        "min_hr": _pos(
            _first_present(summary.get("minHeartRate"), hr.get("minHeartRate")), 0
        ),
        "max_hr": _pos(
            _first_present(summary.get("maxHeartRate"), hr.get("maxHeartRate")), 0
        ),
        "rhr_7d_avg": _pos(
            _first_present(
                summary.get("lastSevenDaysAvgRestingHeartRate"),
                hr.get("lastSevenDaysAvgRestingHeartRate"),
            ),
            0,
        ),
        "stress_avg": _non_neg(
            _first_present(
                summary.get("averageStressLevel"), stress.get("avgStressLevel")
            ),
            0,
        ),
        "stress_max": _non_neg(
            _first_present(summary.get("maxStressLevel"), stress.get("maxStressLevel")),
            0,
        ),
        "stress_rest_min": _safe_div_non_neg(summary.get("restStressDuration"), 60.0, 1),
        "stress_low_min": _safe_div_non_neg(summary.get("lowStressDuration"), 60.0, 1),
        "stress_med_min": _safe_div_non_neg(summary.get("mediumStressDuration"), 60.0, 1),
        "stress_high_min": _safe_div_non_neg(summary.get("highStressDuration"), 60.0, 1),
        "body_battery_high": _non_neg(summary.get("bodyBatteryHighestValue"), 0),
        "body_battery_low": _non_neg(summary.get("bodyBatteryLowestValue"), 0),
        "body_battery_charged": _non_neg(
            _first_present(summary.get("bodyBatteryChargedValue"), bb.get("charged")),
            0,
        ),
        "body_battery_drained": _non_neg(
            _first_present(summary.get("bodyBatteryDrainedValue"), bb.get("drained")),
            0,
        ),
        "body_battery_wake": _non_neg(summary.get("bodyBatteryAtWakeTime"), 0),
        "body_battery_sleep_gain": _round_num(
            _first_present(
                summary.get("bodyBatteryDuringSleep"), sleep.get("bodyBatteryChange")
            ),
            0,
        ),
        "resp_waking_avg": _pos(
            _first_present(
                summary.get("avgWakingRespirationValue"),
                resp.get("avgWakingRespirationValue"),
            ),
            1,
        ),
        "resp_sleep_avg": _pos(
            _first_present(
                resp.get("avgSleepRespirationValue"),
                sleep_dto.get("averageRespirationValue"),
            ),
            1,
        ),
        "spo2_avg": _pos(
            _first_present(
                summary.get("averageSpo2"),
                spo2.get("averageSpO2"),
                spo2.get("avgSleepSpO2"),
            ),
            1,
        ),
        "spo2_low": _pos(
            _first_present(summary.get("lowestSpo2"), spo2.get("lowestSpO2")), 1
        ),
        "sleep_start_utc": sleep_arch["sleep_start_utc"],
        "sleep_end_utc": sleep_arch["sleep_end_utc"],
        "sleep_start_local": sleep_arch["sleep_start_local"],
        "sleep_end_local": sleep_arch["sleep_end_local"],
        "sleep_hours": _safe_div_pos(sleep_dto.get("sleepTimeSeconds"), 3600.0, 2),
        "deep_min": _safe_div_non_neg(sleep_dto.get("deepSleepSeconds"), 60.0, 1),
        "light_min": _safe_div_non_neg(sleep_dto.get("lightSleepSeconds"), 60.0, 1),
        "rem_min": _safe_div_non_neg(sleep_dto.get("remSleepSeconds"), 60.0, 1),
        "awake_min": _safe_div_non_neg(sleep_dto.get("awakeSleepSeconds"), 60.0, 1),
        "sleep_score": _pos(sleep_overall.get("value"), 0),
        "sleep_qualifier": sleep_overall.get("qualifierKey") or "",
        "sleep_avg_hr": _pos(sleep_dto.get("avgHeartRate"), 0),
        "sleep_hr_first_half_avg": sleep_arch["sleep_hr_first_half_avg"],
        "sleep_hr_second_half_avg": sleep_arch["sleep_hr_second_half_avg"],
        "sleep_hr_min_time_local": sleep_arch["sleep_hr_min_time_local"],
        "final_90m_rem_min": sleep_arch["final_90m_rem_min"],
        "wake_bouts_count": sleep_arch["wake_bouts_count"],
        "sleep_avg_stress": _non_neg(sleep_dto.get("avgSleepStress"), 1),
        "sleep_need_min": _pos(sleep_need.get("actual"), 0),
        "hrv_last_night_ms": _pos(
            _first_present(
                hrv_summary.get("lastNightAvg"), sleep.get("avgOvernightHrv")
            ),
            0,
        ),
        "hrv_weekly_avg_ms": _pos(hrv_summary.get("weeklyAvg"), 0),
        "hrv_5min_high_ms": _pos(hrv_summary.get("lastNight5MinHigh"), 0),
        "hrv_status": _first_present(
            hrv_summary.get("status"), sleep.get("hrvStatus"), ""
        ),
        "hrv_baseline_low": _pos(hrv_baseline.get("balancedLow"), 0),
        "hrv_baseline_high": _pos(hrv_baseline.get("balancedUpper"), 0),
        "training_readiness_score": _non_neg(readiness.get("score"), 0),
        "training_readiness_level": readiness.get("level") or "",
        "recovery_time_min": rt_min,
        "recovery_time_hours": rt_hours,
        "training_status": latest_ts.get("trainingStatusFeedbackPhrase") or "",
        "load_balance_feedback": load_bal.get("trainingBalanceFeedbackPhrase") or "",
        "acute_load": _non_neg(
            _first_present(
                acwr_dto.get("dailyTrainingLoadAcute"), readiness.get("acuteLoad")
            ),
            1,
        ),
        "chronic_load": _non_neg(acwr_dto.get("dailyTrainingLoadChronic"), 1),
        "acwr": _non_neg(acwr_dto.get("dailyAcuteChronicWorkloadRatio"), 2),
        "acwr_status": acwr_dto.get("acwrStatus") or "",
        "vo2_max": _pos(_extract_vo2_max(ts_root, tm.get("max_metrics")), 1),
        "endurance_score": _pos(endurance.get("overallScore"), 0),
        "hill_score": _pos(hill.get("overallScore"), 0),
        "auto_activity_count": auto_cnt,
        "auto_activity_min": round(auto_min, 1),
        "fasted_weight_7d_ewma_kg": None,
        "data_quality_flags": "[]",
    }
    return _apply_quality_flags_and_sanitize(row, is_per_day=True, summary=summary, hr=hr)


def _fmt_weight_tag(weight_kg: float | None) -> str:
    if weight_kg is None or weight_kg <= 0:
        return ""
    if abs(weight_kg - round(weight_kg)) < 0.01:
        return f"@{int(round(weight_kg))}kg"
    return f"@{weight_kg:.1f}kg"


def _format_strength_summary(sets: Any) -> str:
    """Format summarizedExerciseSets into compact 'CATEGORY:SxR@Wkg; ...' text."""
    parts: list[str] = []
    for entry in _as_list(sets):
        if not isinstance(entry, dict):
            continue
        category = str(entry.get("category") or entry.get("subCategory") or "").strip()
        if not category:
            continue
        set_count = _round_num(entry.get("sets"), 0)
        reps = _round_num(entry.get("reps"), 0)
        raw_max_w = _num(entry.get("maxWeight"))
        w_kg = (raw_max_w / 1000.0) if raw_max_w and raw_max_w > 0 else None
        w_tag = _fmt_weight_tag(w_kg)
        if set_count is not None and reps is not None:
            parts.append(f"{category}:{set_count}x{reps}{w_tag}")
        elif reps is not None:
            parts.append(f"{category}:{reps}reps{w_tag}")
        else:
            parts.append(f"{category}{w_tag}")
    return "; ".join(parts)


def _is_ghost_active_set(ex_set: dict[str, Any]) -> bool:
    """Return True for trailing 0-rep <5.0s ACTIVE sets created when stopping a timer."""
    if str(ex_set.get("setType") or "").upper() != "ACTIVE":
        return False
    reps = _num(ex_set.get("repetitionCount")) or 0.0
    dur = _num(ex_set.get("duration")) or 0.0
    return reps == 0.0 and dur < 5.0


def _build_strength_summary_from_sets(cleaned_active_sets: list[dict[str, Any]]) -> str:
    """Build compact strength_summary preserving exercise name, reps, and load."""
    groups: list[tuple[str, int | None, float | None, int]] = []
    for s in cleaned_active_sets:
        sub = str(s.get("sub_category") or "").strip()
        cat = str(s.get("category") or "").strip()
        label = sub if (sub and sub != "UNKNOWN") else (cat or "UNKNOWN")
        reps_v = int(s["reps"]) if s.get("reps") is not None else None
        w_raw = _num(s.get("weight_kg"))
        w_v = round(w_raw, 1) if (w_raw is not None and w_raw > 0) else None
        if groups and groups[-1][0] == label and groups[-1][1] == reps_v and groups[-1][2] == w_v:
            prev = groups[-1]
            groups[-1] = (prev[0], prev[1], prev[2], prev[3] + 1)
        else:
            groups.append((label, reps_v, w_v, 1))
    parts: list[str] = []
    for label, reps_v, w_v, cnt in groups:
        w_tag = _fmt_weight_tag(w_v)
        if reps_v is not None:
            parts.append(f"{label}:{cnt}x{reps_v}{w_tag}")
        else:
            parts.append(f"{label}:{cnt}sets{w_tag}")
    return "; ".join(parts)


def _compute_aerobic_decoupling(
    laps: list[dict[str, Any]],
    act_type: str,
    duration_min: float | None,
) -> float | None:
    """Compute cardiac drift / aerobic decoupling (%) across valid laps."""
    if act_type not in DECOUPLING_ACTIVITY_TYPES:
        return None
    if duration_min is None or duration_min < 20.0:
        return None
    efs: list[float] = []
    for lap in laps:
        if not isinstance(lap, dict):
            continue
        speed = _num(lap.get("averageSpeed"))
        hr = _num(lap.get("averageHR"))
        if speed and speed > 0 and hr and hr > 0:
            efs.append(speed / hr)
    if len(efs) < 4:
        return None
    mid = len(efs) // 2
    ef1 = sum(efs[:mid]) / mid
    ef2 = sum(efs[mid:]) / (len(efs) - mid)
    if ef1 <= 0:
        return None
    return round(((ef1 - ef2) / ef1) * 100.0, 1)


def _fallback_strength_metrics(sets: Any) -> dict[str, Any]:
    """Compute fallback strength metrics from summarizedExerciseSets."""
    items = [s for s in _as_list(sets) if isinstance(s, dict)]
    if not items:
        return {
            "working_sets": None,
            "total_reps": None,
            "tonnage_kg": None,
            "work_to_rest_ratio": None,
        }
    total_sets = 0
    total_reps = 0
    tonnage_kg = 0.0
    has_vol = False
    for entry in items:
        sc = _non_neg(entry.get("sets"), 0)
        rp = _non_neg(entry.get("reps"), 0)
        vol = _non_neg(entry.get("volume"))
        if sc is not None:
            total_sets += int(sc)
        if rp is not None:
            total_reps += int(rp)
        if vol is not None and vol > 0:
            tonnage_kg += float(vol) / 1000.0
            has_vol = True
    return {
        "working_sets": total_sets if total_sets > 0 else None,
        "total_reps": total_reps if total_reps > 0 else None,
        "tonnage_kg": round(tonnage_kg, 1) if has_vol else None,
        "work_to_rest_ratio": None,
    }


def _flatten_activity(
    activity: dict[str, Any],
    decoupling_by_id: dict[str, float] | None = None,
    weather_by_id: dict[str, dict[str, Any]] | None = None,
    strength_metrics_by_id: dict[str, dict[str, Any]] | None = None,
    default_tz: ZoneInfo | None = None,
) -> dict[str, Any]:
    """Flatten one Garmin recorded activity JSON object into an activities.csv row."""
    tz = default_tz or ZoneInfo(DEFAULT_TIMEZONE)
    start_local_raw = activity.get("startTimeLocal")
    start_gmt_raw = activity.get("startTimeGMT")
    if start_gmt_raw is None and activity.get("beginTimestamp"):
        start_gmt_raw = activity.get("beginTimestamp")
    start_utc, start_local = _pair_utc_and_local(start_gmt_raw, start_local_raw, tz)
    date_part = (start_local or str(start_local_raw or ""))[:10]
    act_type_obj = activity.get("activityType")
    if isinstance(act_type_obj, dict):
        act_type = str(act_type_obj.get("typeKey") or "")
    else:
        act_type = str(act_type_obj or "")

    dist_m = _num(activity.get("distance"))
    dur_s = _num(activity.get("duration"))
    dur_min = _safe_div(dur_s, 60.0, 1)
    speed_mps = _num(activity.get("averageSpeed"))
    pace = ""
    if act_type in PACE_ACTIVITY_TYPES and dist_m and dist_m > 0:
        pace = _fmt_pace(speed_mps, dist_m, dur_s)

    act_id = activity.get("activityId")
    aid_str = str(act_id) if act_id is not None else ""
    decoupling = decoupling_by_id.get(aid_str) if decoupling_by_id and aid_str else None
    w = (weather_by_id.get(aid_str) if weather_by_id and aid_str else None) or {}
    sm = (strength_metrics_by_id.get(aid_str) if strength_metrics_by_id and aid_str else None)
    if sm:
        strength_summary = str(sm.get("strength_summary") or "") or _format_strength_summary(
            activity.get("summarizedExerciseSets")
        )
        working_sets = sm.get("working_sets")
        total_reps = sm.get("total_reps")
        tonnage_kg = sm.get("tonnage_kg")
        work_to_rest_ratio = sm.get("work_to_rest_ratio")
    else:
        strength_summary = _format_strength_summary(activity.get("summarizedExerciseSets"))
        fb = _fallback_strength_metrics(activity.get("summarizedExerciseSets"))
        working_sets = fb["working_sets"]
        total_reps = fb["total_reps"]
        tonnage_kg = fb["tonnage_kg"]
        work_to_rest_ratio = fb["work_to_rest_ratio"]

    return {
        "activity_id": aid_str,
        "source": "recorded",
        "date": date_part,
        "start_time_utc": start_utc,
        "start_time_local": start_local,
        "name": activity.get("activityName") or "",
        "type": act_type,
        "distance_km": _safe_div(dist_m, 1000.0, 2),
        "duration_min": dur_min,
        "moving_min": _safe_div(activity.get("movingDuration"), 60.0, 1),
        "avg_speed_kmh": (
            round(speed_mps * 3.6, 2) if speed_mps is not None else None
        ),
        "avg_pace_min_per_km": pace,
        "calories": _round_num(activity.get("calories"), 0),
        "avg_hr": _pos(activity.get("averageHR"), 0),
        "max_hr": _pos(activity.get("maxHR"), 0),
        "elevation_gain_m": _round_num(activity.get("elevationGain"), 1),
        "aerobic_te": _round_num(activity.get("aerobicTrainingEffect"), 1),
        "anaerobic_te": _round_num(activity.get("anaerobicTrainingEffect"), 1),
        "training_load": _round_num(activity.get("activityTrainingLoad"), 1),
        "aerobic_decoupling_pct": decoupling,
        "te_label": activity.get("trainingEffectLabel") or "",
        "vo2_max": _pos(activity.get("vO2MaxValue"), 1),
        "steps": _non_neg(activity.get("steps"), 0),
        "moderate_min": _non_neg(activity.get("moderateIntensityMinutes"), 0),
        "vigorous_min": _non_neg(activity.get("vigorousIntensityMinutes"), 0),
        "body_battery_diff": _round_num(activity.get("differenceBodyBattery"), 0),
        "hr_z1_min": _safe_div_non_neg(activity.get("hrTimeInZone_1"), 60.0, 1),
        "hr_z2_min": _safe_div_non_neg(activity.get("hrTimeInZone_2"), 60.0, 1),
        "hr_z3_min": _safe_div_non_neg(activity.get("hrTimeInZone_3"), 60.0, 1),
        "hr_z4_min": _safe_div_non_neg(activity.get("hrTimeInZone_4"), 60.0, 1),
        "hr_z5_min": _safe_div_non_neg(activity.get("hrTimeInZone_5"), 60.0, 1),
        "strength_summary": strength_summary,
        "working_sets": working_sets,
        "total_reps": total_reps,
        "tonnage_kg": tonnage_kg,
        "work_to_rest_ratio": work_to_rest_ratio,
        "weather_temp_c": w.get("temp_c"),
        "weather_feels_like_c": w.get("feels_like_c"),
        "weather_humidity_pct": w.get("humidity_pct"),
        "weather_desc": w.get("desc") or "",
    }


def _recorded_intervals(
    raw_activities: list[dict[str, Any]],
) -> list[tuple[datetime.datetime, datetime.datetime]]:
    """Build [start, end] local datetime intervals for all recorded activities."""
    intervals: list[tuple[datetime.datetime, datetime.datetime]] = []
    for act in raw_activities:
        start_dt = _parse_local_dt(act.get("startTimeLocal"))
        if start_dt is None:
            continue
        dur_s = _num(act.get("elapsedDuration")) or _num(act.get("duration")) or 60.0
        end_dt = start_dt + datetime.timedelta(seconds=max(dur_s, 60.0))
        intervals.append((start_dt, end_dt))
    return intervals


def _recorded_intervals_utc(
    raw_activities: list[dict[str, Any]],
    default_tz: ZoneInfo,
) -> list[tuple[datetime.datetime, datetime.datetime]]:
    """Build [start, end] aware UTC datetime intervals for all recorded activities."""
    intervals: list[tuple[datetime.datetime, datetime.datetime]] = []
    for act in raw_activities:
        s_utc_str, _ = _pair_utc_and_local(
            act.get("startTimeGMT") or act.get("beginTimestamp"),
            act.get("startTimeLocal"),
            default_tz,
        )
        start_dt = _parse_utc_dt(s_utc_str)
        if start_dt is None:
            continue
        dur_s = _num(act.get("elapsedDuration")) or _num(act.get("duration")) or 60.0
        end_dt = start_dt + datetime.timedelta(seconds=max(dur_s, 60.0))
        intervals.append((start_dt, end_dt))
    return intervals


def _extract_unrecorded_auto_events(
    daily_records: list[dict[str, Any]],
    raw_activities: list[dict[str, Any]],
    default_tz: ZoneInfo | None = None,
) -> tuple[list[dict[str, Any]], dict[str, tuple[int, float]], list[dict[str, Any]]]:
    """Extract all Move IQ events (with overlap flag) plus unrecorded activity rows and daily totals."""
    tz = default_tz or ZoneInfo(DEFAULT_TIMEZONE)
    rec_intervals = _recorded_intervals(raw_activities)
    seen_events: set[tuple[str, str, str]] = set()
    auto_rows: list[dict[str, Any]] = []
    all_move_iq_rows: list[dict[str, Any]] = []
    daily_counts: dict[str, list[float]] = {}

    for rec in daily_records:
        dh = _as_dict(rec.get("daily_health"))
        events = [e for e in _as_list(dh.get("auto_detected_events")) if isinstance(e, dict)]
        for ev in events:
            start_raw = str(ev.get("startTimestampLocal") or "")
            act_main = str(ev.get("activityType") or "").strip().lower()
            act_sub = str(ev.get("activitySubType") or "").strip().lower()
            dedup_key = (start_raw, act_main, act_sub)
            if not start_raw or dedup_key in seen_events:
                continue
            seen_events.add(dedup_key)

            start_dt = _parse_local_dt(start_raw)
            end_dt = _parse_local_dt(ev.get("endTimestampLocal"))
            dur_min = _num(ev.get("duration"))
            if start_dt is not None and end_dt is None and dur_min is not None:
                end_dt = start_dt + datetime.timedelta(minutes=max(dur_min, 1.0))

            overlaps = False
            if start_dt is not None and end_dt is not None:
                ev_secs = max((end_dt - start_dt).total_seconds(), 60.0)
                for r_start, r_end in rec_intervals:
                    ov = min(end_dt, r_end) - max(start_dt, r_start)
                    ov_secs = ov.total_seconds()
                    if ov_secs > 0 and (
                        ov_secs >= OVERLAP_MIN_SECONDS
                        or (ov_secs / ev_secs) >= OVERLAP_MIN_RATIO
                    ):
                        overlaps = True
                        break
                if dur_min is None:
                    dur_min = round(ev_secs / 60.0, 1)

            date_str = str(ev.get("calendarDate") or start_raw[:10] or "")
            eff_type = act_sub or act_main or "other"
            display_type = eff_type.replace("_", " ").title()
            start_utc, start_local_iso = _pair_utc_and_local(
                ev.get("startTimestampGMT"), start_raw, tz
            )
            end_gmt_raw = ev.get("endTimestampGMT")
            end_local_raw = ev.get("endTimestampLocal")
            if end_gmt_raw is None and start_utc and dur_min is not None:
                s_utc_dt = _parse_utc_dt(start_utc)
                if s_utc_dt is not None:
                    end_gmt_raw = _format_utc_z(
                        s_utc_dt + datetime.timedelta(minutes=max(dur_min, 1.0))
                    )
            if end_local_raw is None and end_dt is not None:
                end_local_raw = end_dt.strftime("%Y-%m-%d %H:%M:%S")
            end_utc, end_local_iso = _pair_utc_and_local(end_gmt_raw, end_local_raw, tz)
            start_compact = (
                start_dt.strftime("%Y%m%dT%H%M%S")
                if start_dt is not None
                else re.sub(r"[^0-9T]", "", start_raw)[:15]
            )
            dur_val = round(dur_min, 1) if dur_min is not None else None
            mod_min = _non_neg(ev.get("moderateIntensityMinutes"), 0)
            vig_min = _non_neg(ev.get("vigorousIntensityMinutes"), 0)
            avg_hr = _pos(ev.get("avg_hr"), 0)
            max_hr = _pos(ev.get("max_hr"), 0)
            bb_diff = _round_num(ev.get("body_battery_diff"), 0)
            hr_samples = _non_neg(ev.get("hr_samples"), 0)
            event_id = f"auto_{start_compact}_{eff_type}"

            all_move_iq_rows.append(
                {
                    "event_id": event_id,
                    "date": date_str,
                    "start_time_utc": start_utc,
                    "end_time_utc": end_utc,
                    "start_time_local": start_local_iso,
                    "end_time_local": end_local_iso,
                    "activity_type": act_main,
                    "activity_sub_type": act_sub,
                    "duration_min": dur_val,
                    "moderate_min": mod_min,
                    "vigorous_min": vig_min,
                    "avg_hr": avg_hr,
                    "max_hr": max_hr,
                    "body_battery_diff": bb_diff,
                    "hr_samples": hr_samples,
                    "overlaps_recorded": 1 if overlaps else 0,
                }
            )

            if overlaps:
                continue

            auto_rows.append(
                {
                    "activity_id": event_id,
                    "source": "auto_detected",
                    "date": date_str,
                    "start_time_utc": start_utc,
                    "start_time_local": start_local_iso,
                    "name": f"Auto-detected {display_type}",
                    "type": eff_type,
                    "distance_km": None,
                    "duration_min": dur_val,
                    "moving_min": dur_val,
                    "avg_speed_kmh": None,
                    "avg_pace_min_per_km": "",
                    "calories": None,
                    "avg_hr": avg_hr,
                    "max_hr": max_hr,
                    "elevation_gain_m": None,
                    "aerobic_te": None,
                    "anaerobic_te": None,
                    "training_load": None,
                    "aerobic_decoupling_pct": None,
                    "te_label": "MOVE_IQ",
                    "vo2_max": None,
                    "steps": None,
                    "moderate_min": mod_min,
                    "vigorous_min": vig_min,
                    "body_battery_diff": bb_diff,
                    "hr_z1_min": None,
                    "hr_z2_min": None,
                    "hr_z3_min": None,
                    "hr_z4_min": None,
                    "hr_z5_min": None,
                    "strength_summary": "",
                    "working_sets": None,
                    "total_reps": None,
                    "tonnage_kg": None,
                    "work_to_rest_ratio": None,
                    "weather_temp_c": None,
                    "weather_feels_like_c": None,
                    "weather_humidity_pct": None,
                    "weather_desc": "",
                }
            )
            if date_str:
                bucket = daily_counts.setdefault(date_str, [0.0, 0.0])
                bucket[0] += 1.0
                bucket[1] += dur_val or 0.0

    all_move_iq_rows.sort(
        key=lambda r: (str(r.get("start_time_local") or ""), str(r.get("event_id") or "")),
        reverse=True,
    )
    daily_stats = {
        d: (int(vals[0]), round(vals[1], 1)) for d, vals in daily_counts.items()
    }
    return auto_rows, daily_stats, all_move_iq_rows


def _flatten_weigh_in(
    entry: dict[str, Any],
    default_tz: ZoneInfo | None = None,
) -> dict[str, Any]:
    """Flatten one Garmin weigh-in/body composition entry (grams -> kg, sanitize 0.0 sentinels)."""
    tz = default_tz or ZoneInfo(DEFAULT_TIMEZONE)
    date_str = str(entry.get("calendarDate") or "")
    ts_gmt = entry.get("timestampGMT")
    ts_date_local = entry.get("date")
    ts_utc, ts_local = _pair_utc_and_local(
        ts_gmt if ts_gmt is not None else ts_date_local,
        None,
        tz,
    )

    return {
        "date": date_str,
        "timestamp_utc": ts_utc,
        "timestamp_local": ts_local,
        "weight_kg": _safe_div_pos(entry.get("weight"), 1000.0, 2),
        "bmi": _pos(entry.get("bmi"), 1),
        "body_fat_pct": _pos(entry.get("bodyFat"), 1),
        "body_water_pct": _pos(entry.get("bodyWater"), 1),
        "muscle_mass_kg": _safe_div_pos(entry.get("muscleMass"), 1000.0, 2),
        "bone_mass_kg": _safe_div_pos(entry.get("boneMass"), 1000.0, 2),
        "visceral_fat": _pos(entry.get("visceralFat"), 1),
        "metabolic_age": _pos(entry.get("metabolicAge"), 0),
        "source": str(entry.get("sourceType") or ""),
        "weigh_in_context": "",
        "included_in_trend": 1,
    }


def _process_weigh_ins(
    raw_weigh_ins: list[dict[str, Any]],
    default_tz: ZoneInfo,
    sleep_end_by_date: dict[str, datetime.datetime],
    act_intervals_utc: list[tuple[datetime.datetime, datetime.datetime]],
) -> list[dict[str, Any]]:
    """Flatten, deduplicate 15-min clusters, classify context, and set included_in_trend."""
    flattened: list[tuple[datetime.datetime | None, dict[str, Any]]] = []
    for entry in raw_weigh_ins:
        if not entry.get("calendarDate"):
            continue
        row = _flatten_weigh_in(entry, default_tz=default_tz)
        ts_dt = _parse_utc_dt(row["timestamp_utc"])
        flattened.append((ts_dt, row))

    flattened.sort(
        key=lambda item: (
            item[1]["date"],
            item[1]["timestamp_utc"],
            item[1]["source"],
        )
    )

    # 1. Collapse <= 15 min same-source clusters to minimum weight (tie-break latest)
    deduped: list[tuple[datetime.datetime | None, dict[str, Any]]] = []
    cluster: list[tuple[datetime.datetime | None, dict[str, Any]]] = []

    def _flush_cluster() -> None:
        nonlocal cluster
        if not cluster:
            return
        if len(cluster) == 1:
            deduped.append(cluster[0])
        else:
            best = min(
                cluster,
                key=lambda item: (
                    _num(item[1].get("weight_kg")) if _num(item[1].get("weight_kg")) is not None else 1e9,
                    -(item[0].timestamp() if item[0] is not None else 0.0),
                ),
            )
            deduped.append(best)
        cluster = []

    for ts_dt, row in flattened:
        if not cluster:
            cluster.append((ts_dt, row))
            continue
        prev_dt, prev_row = cluster[-1]
        same_source = row["source"] == prev_row["source"]
        within_window = (
            ts_dt is not None
            and prev_dt is not None
            and 0.0 <= (ts_dt - prev_dt).total_seconds() <= WEIGH_IN_CLUSTER_SECS
        )
        if same_source and within_window:
            cluster.append((ts_dt, row))
        else:
            _flush_cluster()
            cluster.append((ts_dt, row))
    _flush_cluster()

    # 2. Classify context: INTRA_WORKOUT, FASTED_MORNING, FED_DAYTIME
    for ts_dt, row in deduped:
        in_workout = False
        if ts_dt is not None:
            for a_start, a_end in act_intervals_utc:
                if (a_start - datetime.timedelta(minutes=5)) <= ts_dt <= (
                    a_end + datetime.timedelta(minutes=15)
                ):
                    in_workout = True
                    break
        if in_workout:
            row["weigh_in_context"] = "INTRA_WORKOUT"
            continue

        sleep_end_dt = sleep_end_by_date.get(row["date"])
        loc_dt = _parse_local_dt(row["timestamp_local"])
        is_fasted = False
        if ts_dt is not None and sleep_end_dt is not None:
            delta_min = (ts_dt - sleep_end_dt).total_seconds() / 60.0
            if -30.0 <= delta_min <= FASTED_WINDOW_MIN:
                is_fasted = True
            elif FASTED_WINDOW_MIN < delta_min <= FASTED_EXTENDED_WINDOW_MIN:
                is_fasted = (
                    loc_dt is not None
                    and loc_dt.time() < FASTED_EXTENDED_CUTOFF_LOCAL
                    and not any(sleep_end_dt <= a_start < ts_dt for a_start, _ in act_intervals_utc)
                )
        else:
            if loc_dt is not None:
                hm = loc_dt.hour * 60 + loc_dt.minute
                if 270 <= hm <= 600:
                    is_fasted = True
        row["weigh_in_context"] = "FASTED_MORNING" if is_fasted else "FED_DAYTIME"

    # 3. Prefer INDEX_SCALE within +-30 days and FASTED_MORNING when present on same date
    scale_dates: list[datetime.date] = []
    for _, row in deduped:
        if row["source"] == "INDEX_SCALE":
            try:
                scale_dates.append(datetime.date.fromisoformat(row["date"]))
            except ValueError:
                pass

    fasted_eligible_dates: set[str] = set()
    for _, row in deduped:
        eligible_source = True
        if row["source"] != "INDEX_SCALE" and scale_dates:
            try:
                r_date = datetime.date.fromisoformat(row["date"])
                if any(abs((r_date - sd).days) <= SCALE_PREFER_WINDOW_DAYS for sd in scale_dates):
                    eligible_source = False
            except ValueError:
                pass
        loc_dt = _parse_local_dt(row["timestamp_local"])
        if row["weigh_in_context"] == "INTRA_WORKOUT" or (
            row["weigh_in_context"] == "FED_DAYTIME" and loc_dt is not None and loc_dt.hour >= 12
        ):
            eligible_source = False
        row["included_in_trend"] = 1 if eligible_source else 0
        if eligible_source and row["weigh_in_context"] == "FASTED_MORNING":
            fasted_eligible_dates.add(row["date"])

    for _, row in deduped:
        if (
            row["included_in_trend"] == 1
            and row["date"] in fasted_eligible_dates
            and row["weigh_in_context"] != "FASTED_MORNING"
        ):
            row["included_in_trend"] = 0

    return [row for _, row in deduped]


def _compute_fasted_weight_ewma(
    daily_rows: list[dict[str, Any]],
    body_rows: list[dict[str, Any]],
) -> None:
    """Populate fasted_weight_7d_ewma_kg on daily_rows (carry forward up to 14 days)."""
    fasted_by_date: dict[str, list[float]] = {}
    for b in body_rows:
        if b.get("included_in_trend") == 1 and b.get("weigh_in_context") == "FASTED_MORNING":
            w = _num(b.get("weight_kg"))
            if w is not None:
                fasted_by_date.setdefault(str(b["date"]), []).append(w)

    ewma: float | None = None
    last_obs_date: datetime.date | None = None
    for row in daily_rows:
        d_str = str(row.get("date") or "")
        try:
            d = datetime.date.fromisoformat(d_str)
        except ValueError:
            row["fasted_weight_7d_ewma_kg"] = None
            continue
        vals = fasted_by_date.get(d_str)
        if vals:
            obs = sum(vals) / len(vals)
            ewma = obs if ewma is None else (EWMA_ALPHA_7D * obs + (1.0 - EWMA_ALPHA_7D) * ewma)
            last_obs_date = d
            row["fasted_weight_7d_ewma_kg"] = round(ewma, 2)
        elif ewma is not None and last_obs_date is not None and (d - last_obs_date).days <= EWMA_MAX_CARRY_DAYS:
            row["fasted_weight_7d_ewma_kg"] = round(ewma, 2)
        else:
            row["fasted_weight_7d_ewma_kg"] = None


def _flatten_activity_details(
    raw_dir: Path,
    raw_activities: list[dict[str, Any]],
    default_tz: ZoneInfo | None = None,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    dict[str, float],
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
]:
    """Flatten cached activity_details/*.json into splits, strength_sets, decoupling, weather, and strength metrics."""
    tz = default_tz or ZoneInfo(DEFAULT_TIMEZONE)
    details_dir = raw_dir / "activity_details"
    if not details_dir.is_dir():
        return [], [], {}, {}, {}

    act_meta: dict[str, tuple[str, str, str, float | None, datetime.timedelta | None]] = {}
    for act in raw_activities:
        aid = act.get("activityId")
        if aid is None:
            continue
        start_local = str(act.get("startTimeLocal") or "")
        start_gmt = act.get("startTimeGMT") or act.get("beginTimestamp")
        offset_td: datetime.timedelta | None = None
        g_dt = _parse_utc_dt(start_gmt)
        l_dt = _parse_local_dt(start_local)
        if g_dt is not None and l_dt is not None:
            offset_td = _utc_offset(g_dt, l_dt)
        act_type_obj = act.get("activityType")
        act_type = (
            str(act_type_obj.get("typeKey") or "")
            if isinstance(act_type_obj, dict)
            else str(act_type_obj or "")
        )
        act_meta[str(aid)] = (
            start_local[:10] if len(start_local) >= 10 else "",
            str(act.get("activityName") or ""),
            act_type,
            _safe_div(act.get("duration"), 60.0, 1),
            offset_td,
        )

    split_rows: list[dict[str, Any]] = []
    strength_rows: list[dict[str, Any]] = []
    decoupling_by_id: dict[str, float] = {}
    weather_by_id: dict[str, dict[str, Any]] = {}
    strength_metrics_by_id: dict[str, dict[str, Any]] = {}

    for path in sorted(details_dir.glob("*.json")):
        detail = _read_json(path)
        if not isinstance(detail, dict):
            continue
        aid_str = str(detail.get("activity_id") or path.stem)
        act_date, act_name, act_type, dur_min, offset_td = act_meta.get(
            aid_str, ("", "", "", None, None)
        )
        summary = _as_dict(detail.get("summary"))
        s_dto = _as_dict(summary.get("summaryDTO"))
        if not act_date:
            start_l = str(summary.get("startTimeLocal") or s_dto.get("startTimeLocal") or "")
            act_date = start_l[:10] if len(start_l) >= 10 else ""
            act_name = act_name or str(summary.get("activityName") or "")
        if offset_td is None:
            g_dt = _parse_utc_dt(summary.get("startTimeGMT") or s_dto.get("startTimeGMT"))
            l_dt = _parse_local_dt(summary.get("startTimeLocal") or s_dto.get("startTimeLocal"))
            if g_dt is not None and l_dt is not None:
                offset_td = _utc_offset(g_dt, l_dt)

        weather = _as_dict(detail.get("weather"))
        if weather:
            temp_f = _num(weather.get("temp"))
            feels_f = _num(weather.get("apparentTemp"))
            w_type = _as_dict(weather.get("weatherTypeDTO"))
            weather_by_id[aid_str] = {
                "temp_c": round((temp_f - 32.0) * 5.0 / 9.0, 1) if temp_f is not None else None,
                "feels_like_c": round((feels_f - 32.0) * 5.0 / 9.0, 1) if feels_f is not None else None,
                "humidity_pct": _round_num(weather.get("relativeHumidity"), 0),
                "desc": str(w_type.get("desc") or ""),
            }

        splits = _as_dict(detail.get("splits"))
        laps = [lap for lap in _as_list(splits.get("lapDTOs")) if isinstance(lap, dict)]
        decoupling = _compute_aerobic_decoupling(laps, act_type, dur_min)
        if decoupling is not None:
            decoupling_by_id[aid_str] = decoupling

        for idx, lap in enumerate(laps, start=1):
            dist_m = _num(lap.get("distance"))
            lap_dur_s = _num(lap.get("duration"))
            speed = _num(lap.get("averageSpeed"))
            pace = (
                _fmt_pace(speed, dist_m, lap_dur_s)
                if act_type in PACE_ACTIVITY_TYPES and dist_m and dist_m > 0
                else ""
            )
            cadence = _first_present(
                lap.get("averageRunCadence"),
                lap.get("averageBikeCadence"),
                lap.get("averageSwimCadence"),
            )
            split_rows.append(
                {
                    "activity_id": aid_str,
                    "date": act_date,
                    "activity_name": act_name,
                    "type": act_type,
                    "lap_index": lap.get("lapIndex") or idx,
                    "distance_km": _safe_div(dist_m, 1000.0, 2),
                    "duration_min": _safe_div(lap_dur_s, 60.0, 2),
                    "moving_min": _safe_div(lap.get("movingDuration"), 60.0, 2),
                    "pace_min_per_km": pace,
                    "avg_hr": _pos(lap.get("averageHR"), 0),
                    "max_hr": _pos(lap.get("maxHR"), 0),
                    "elevation_gain_m": _round_num(lap.get("elevationGain"), 1),
                    "elevation_loss_m": _round_num(lap.get("elevationLoss"), 1),
                    "avg_cadence": _round_num(cadence, 1),
                    "avg_power": _round_num(lap.get("averagePower"), 0),
                    "normalized_power": _round_num(lap.get("normalizedPower"), 0),
                    "ground_contact_ms": _round_num(lap.get("groundContactTime"), 1),
                    "stride_length_cm": _round_num(lap.get("strideLength"), 1),
                    "vertical_oscillation_cm": _round_num(
                        lap.get("verticalOscillation"), 2
                    ),
                }
            )

        ex_sets_root = _as_dict(detail.get("exercise_sets"))
        ex_sets = [
            s for s in _as_list(ex_sets_root.get("exerciseSets")) if isinstance(s, dict)
        ]
        # Strip trailing 0-rep <5.0s ACTIVE ghost sets created on timer stop
        while ex_sets and _is_ghost_active_set(ex_sets[-1]):
            ex_sets.pop()

        active_cleaned: list[dict[str, Any]] = []
        active_sec = 0.0
        rest_sec = 0.0
        total_reps = 0
        tonnage_kg = 0.0

        for idx, ex_set in enumerate(ex_sets, start=1):
            candidates = [
                e for e in _as_list(ex_set.get("exercises")) if isinstance(e, dict)
            ]
            best: dict[str, Any] = {}
            if candidates:
                best = max(
                    candidates,
                    key=lambda e: _num(e.get("probability")) or -1.0,
                )
            raw_weight = _num(ex_set.get("weight"))
            weight_kg = (
                round(raw_weight / 1000.0, 2)
                if raw_weight is not None and raw_weight > 0
                else (0.0 if raw_weight == 0 else None)
            )
            st_utc, st_local = _pair_utc_and_local(
                ex_set.get("startTime"),
                None,
                tz,
                offset_override=offset_td,
            )
            reps_val = _round_num(ex_set.get("repetitionCount"), 0)
            dur_val = _round_num(ex_set.get("duration"), 1)
            set_type = str(ex_set.get("setType") or "")
            row_set = {
                "activity_id": aid_str,
                "date": act_date,
                "activity_name": act_name,
                "set_index": idx,
                "set_type": set_type,
                "category": best.get("category") or "",
                "sub_category": best.get("name") or "",
                "probability": _round_num(best.get("probability"), 1),
                "reps": reps_val,
                "weight_kg": weight_kg,
                "duration_sec": dur_val,
                "start_time_utc": st_utc,
                "start_time_local": st_local,
            }
            strength_rows.append(row_set)
            if set_type.upper() == "ACTIVE":
                active_cleaned.append(row_set)
                active_sec += _num(dur_val) or 0.0
                r_n = int(reps_val) if reps_val is not None else 0
                total_reps += r_n
                tonnage_kg += r_n * (_num(weight_kg) or 0.0)
            elif set_type.upper() == "REST":
                rest_sec += _num(dur_val) or 0.0

        if ex_sets:
            strength_metrics_by_id[aid_str] = {
                "working_sets": len(active_cleaned),
                "total_reps": total_reps,
                "tonnage_kg": round(tonnage_kg, 1),
                "work_to_rest_ratio": round(active_sec / rest_sec, 2) if rest_sec > 0 else None,
                "strength_summary": _build_strength_summary_from_sets(active_cleaned),
            }

    split_rows.sort(
        key=lambda r: (str(r.get("date") or ""), str(r.get("activity_id") or ""), int(r.get("lap_index") or 0)),
        reverse=True,
    )
    strength_rows.sort(
        key=lambda r: (str(r.get("date") or ""), str(r.get("activity_id") or ""), -int(r.get("set_index") or 0)),
        reverse=True,
    )
    return split_rows, strength_rows, decoupling_by_id, weather_by_id, strength_metrics_by_id


def _build_historical_daily_rows(
    raw_dir: Path,
    default_tz: ZoneInfo | None = None,
) -> dict[str, dict[str, Any]]:
    """Merge multi-year historical wellness range chunks into daily_health-shaped rows by date."""
    tz = default_tz or ZoneInfo(DEFAULT_TIMEZONE)
    hist_dir = raw_dir / "historical_wellness"
    if not hist_dir.is_dir():
        return {}

    by_date: dict[str, dict[str, Any]] = {}

    def _row(d: str) -> dict[str, Any]:
        if d not in by_date:
            base = {col: None for col in DAILY_HEALTH_COLUMNS}
            base["date"] = d
            base["auto_activity_count"] = 0
            base["auto_activity_min"] = 0.0
            base["data_quality_flags"] = "[]"
            by_date[d] = base
        return by_date[d]

    for path in sorted(hist_dir.glob("*.json")):
        chunk = _read_json(path)
        if not isinstance(chunk, dict):
            continue

        for entry in _as_list(chunk.get("daily_steps")):
            if not isinstance(entry, dict) or not entry.get("calendarDate"):
                continue
            r = _row(str(entry["calendarDate"]))
            r["steps"] = _first_present(_non_neg(entry.get("totalSteps"), 0), r["steps"])
            r["step_goal"] = _first_present(_pos(entry.get("stepGoal"), 0), r["step_goal"])
            r["distance_km"] = _first_present(
                _safe_div_non_neg(entry.get("totalDistance"), 1000.0, 2), r["distance_km"]
            )

        for entry in _as_list(chunk.get("rhr_daily")):
            if not isinstance(entry, dict) or not entry.get("calendarDate"):
                continue
            r = _row(str(entry["calendarDate"]))
            vals = _as_dict(entry.get("values"))
            rhr = _first_present(entry.get("value"), vals.get("restingHeartRate"))
            r["resting_hr"] = _first_present(_pos(rhr, 0), r["resting_hr"])

        for entry in _as_list(chunk.get("sleep_daily")):
            if not isinstance(entry, dict) or not entry.get("calendarDate"):
                continue
            r = _row(str(entry["calendarDate"]))
            vals = _as_dict(entry.get("values"))
            if not vals:
                continue
            s_utc, s_loc = _pair_utc_and_local(
                vals.get("gmtSleepStartTimeInMillis"),
                vals.get("localSleepStartTimeInMillis"),
                tz,
            )
            e_utc, e_loc = _pair_utc_and_local(
                vals.get("gmtSleepEndTimeInMillis"),
                vals.get("localSleepEndTimeInMillis"),
                tz,
            )
            r["sleep_start_utc"] = r["sleep_start_utc"] or s_utc
            r["sleep_start_local"] = r["sleep_start_local"] or s_loc
            r["sleep_end_utc"] = r["sleep_end_utc"] or e_utc
            r["sleep_end_local"] = r["sleep_end_local"] or e_loc
            r["sleep_hours"] = _first_present(
                _safe_div_pos(vals.get("totalSleepTimeInSeconds"), 3600.0, 2), r["sleep_hours"]
            )
            r["deep_min"] = _first_present(_safe_div_non_neg(vals.get("deepTime"), 60.0, 1), r["deep_min"])
            r["light_min"] = _first_present(_safe_div_non_neg(vals.get("lightTime"), 60.0, 1), r["light_min"])
            r["rem_min"] = _first_present(_safe_div_non_neg(vals.get("remTime"), 60.0, 1), r["rem_min"])
            r["awake_min"] = _first_present(_safe_div_non_neg(vals.get("awakeTime"), 60.0, 1), r["awake_min"])
            r["sleep_score"] = _first_present(_pos(vals.get("sleepScore"), 0), r["sleep_score"])
            r["sleep_qualifier"] = _first_present(vals.get("sleepScoreQuality"), r["sleep_qualifier"])
            r["sleep_avg_hr"] = _first_present(_pos(vals.get("avgHeartRate"), 0), r["sleep_avg_hr"])
            r["sleep_need_min"] = _first_present(_pos(vals.get("sleepNeed"), 0), r["sleep_need_min"])
            r["body_battery_sleep_gain"] = _first_present(
                _round_num(vals.get("bodyBatteryChange"), 0), r["body_battery_sleep_gain"]
            )
            r["resp_sleep_avg"] = _first_present(_pos(vals.get("respiration"), 1), r["resp_sleep_avg"])
            r["spo2_avg"] = _first_present(_pos(vals.get("spO2"), 1), r["spo2_avg"])
            r["resting_hr"] = _first_present(_pos(vals.get("restingHeartRate"), 0), r["resting_hr"])
            r["hrv_last_night_ms"] = _first_present(
                _pos(vals.get("avgOvernightHrv"), 0), r["hrv_last_night_ms"]
            )
            r["hrv_weekly_avg_ms"] = _first_present(
                _pos(vals.get("hrv7dAverage"), 0), r["hrv_weekly_avg_ms"]
            )
            r["hrv_status"] = _first_present(vals.get("hrvStatus"), r["hrv_status"])

        hrv_root = _as_dict(chunk.get("hrv_range"))
        for entry in _as_list(hrv_root.get("hrvSummaries")):
            if not isinstance(entry, dict) or not entry.get("calendarDate"):
                continue
            r = _row(str(entry["calendarDate"]))
            base = _as_dict(entry.get("baseline"))
            r["hrv_last_night_ms"] = _first_present(
                _pos(entry.get("lastNightAvg"), 0), r["hrv_last_night_ms"]
            )
            r["hrv_weekly_avg_ms"] = _first_present(
                _pos(entry.get("weeklyAvg"), 0), r["hrv_weekly_avg_ms"]
            )
            r["hrv_5min_high_ms"] = _first_present(
                _pos(entry.get("lastNight5MinHigh"), 0), r["hrv_5min_high_ms"]
            )
            r["hrv_status"] = _first_present(entry.get("status"), r["hrv_status"])
            r["hrv_baseline_low"] = _first_present(
                _pos(base.get("balancedLow"), 0), r["hrv_baseline_low"]
            )
            r["hrv_baseline_high"] = _first_present(
                _pos(base.get("balancedUpper"), 0), r["hrv_baseline_high"]
            )

        tr_by_date: dict[str, list[dict[str, Any]]] = {}
        for entry in _as_list(chunk.get("training_readiness_range")):
            if isinstance(entry, dict) and entry.get("calendarDate"):
                tr_by_date.setdefault(str(entry["calendarDate"]), []).append(entry)
        for d, entries in tr_by_date.items():
            picked = _pick_training_readiness(entries)
            r = _row(d)
            r["training_readiness_score"] = _first_present(
                _non_neg(picked.get("score"), 0), r["training_readiness_score"]
            )
            r["training_readiness_level"] = _first_present(
                picked.get("level"), r["training_readiness_level"]
            )
            rt_min = _non_neg(picked.get("recoveryTime"), 0)
            if rt_min is not None:
                r["recovery_time_min"] = _first_present(rt_min, r["recovery_time_min"])
                r["recovery_time_hours"] = _first_present(
                    _minutes_to_hours(rt_min), r["recovery_time_hours"]
                )
            r["acute_load"] = _first_present(
                _non_neg(picked.get("acuteLoad"), 1), r["acute_load"]
            )

        hill_root = _as_dict(chunk.get("hill_score_range"))
        for entry in _as_list(hill_root.get("hillScoreDTOList")):
            if not isinstance(entry, dict) or not entry.get("calendarDate"):
                continue
            r = _row(str(entry["calendarDate"]))
            r["hill_score"] = _first_present(_pos(entry.get("overallScore"), 0), r["hill_score"])
            r["vo2_max"] = _first_present(
                _pos(_first_present(entry.get("vo2MaxPreciseValue"), entry.get("vo2Max")), 1),
                r["vo2_max"],
            )

        for entry in _as_list(chunk.get("vo2_max_range")):
            if not isinstance(entry, dict):
                continue
            gen = _as_dict(entry.get("generic"))
            cdate = gen.get("calendarDate")
            if not cdate:
                continue
            r = _row(str(cdate))
            r["vo2_max"] = _first_present(
                _pos(_first_present(gen.get("vo2MaxPreciseValue"), gen.get("vo2MaxValue")), 1),
                r["vo2_max"],
            )

    return by_date


def _merge_daily_rows(
    hist_by_date: dict[str, dict[str, Any]],
    per_day_rows: list[dict[str, Any]],
    recorded_dates: set[str],
) -> list[dict[str, Any]]:
    """Overlay detailed per-day rows onto historical range rows and sort ascending by date."""
    per_day_map = {str(r["date"]): r for r in per_day_rows if r.get("date")}
    merged: list[dict[str, Any]] = []
    for d in sorted(set(hist_by_date) | set(per_day_map)):
        base = dict(hist_by_date.get(d) or {col: None for col in DAILY_HEALTH_COLUMNS})
        base["date"] = d
        base["data_quality_flags"] = base.get("data_quality_flags") or "[]"
        if d in per_day_map:
            p_row = per_day_map[d]
            p_flags = set(_parse_flags(p_row.get("data_quality_flags")))
            for k, v in p_row.items():
                if k == "data_quality_flags":
                    combined = set(_parse_flags(base.get("data_quality_flags"))) | p_flags
                    base["data_quality_flags"] = _format_flags(combined)
                elif v is not None and v != "":
                    base[k] = v
                elif k in {"auto_activity_count", "auto_activity_min"} and v is not None:
                    base[k] = v
            if "UNWORN_GHOST_SLEEP" in p_flags:
                for col in (
                    "sleep_hours",
                    "deep_min",
                    "light_min",
                    "rem_min",
                    "awake_min",
                    "sleep_hr_first_half_avg",
                    "sleep_hr_second_half_avg",
                    "final_90m_rem_min",
                    "wake_bouts_count",
                ):
                    base[col] = None
                for col in (
                    "sleep_start_utc",
                    "sleep_end_utc",
                    "sleep_start_local",
                    "sleep_end_local",
                    "sleep_hr_min_time_local",
                ):
                    base[col] = ""
        _apply_quality_flags_and_sanitize(base, is_per_day=False)
        # Watch not worn: any resting HR on such a day is residual, not measured.
        if (
            base.get("resting_hr") is not None
            and base.get("steps") == 0
            and base.get("sleep_hours") is None
            and d not in recorded_dates
        ):
            base["data_quality_flags"] = _format_flags(
                [*_parse_flags(base["data_quality_flags"]), "PROVISIONAL_RHR"]
            )
        merged.append(base)
    return merged


def _running_surface(activity_type: str, elevation_gain_m: Any, distance_m: Any) -> str:
    """Classify a run as road or trail; steep runs count as trail whatever the watch profile."""
    if activity_type == "trail_running":
        return "trail"
    if activity_type not in ROAD_RUNNING_TYPES:
        return ""
    climb = _num(elevation_gain_m) or 0.0
    dist_km = (_num(distance_m) or 0.0) / 1000.0
    return "trail" if climb > TRAIL_CLIMB_M_PER_KM * dist_km > 0 else "road"


def _flatten_athlete_profile(
    athlete_payload: dict[str, Any],
    raw_activities: list[dict[str, Any]] | None = None,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    dict[str, Any],
]:
    """Flatten athlete_profile.json into benchmarks, zones, courses, badges, and summary."""
    benchmarks: list[dict[str, Any]] = []
    hr_zone_rows: list[dict[str, Any]] = []
    power_zone_rows: list[dict[str, Any]] = []
    course_rows: list[dict[str, Any]] = []
    badge_rows: list[dict[str, Any]] = []

    act_lookup: dict[str, tuple[str, float | None, str]] = {}
    for act in raw_activities or []:
        aid = act.get("activityId")
        if aid is None:
            continue
        at_obj = act.get("activityType")
        at_key = str(at_obj.get("typeKey") or "") if isinstance(at_obj, dict) else str(at_obj or "")
        act_lookup[str(aid)] = (
            at_key,
            _round_num(act.get("elevationGain"), 0),
            _running_surface(at_key, act.get("elevationGain"), act.get("distance")),
        )

    for item in _as_list(athlete_payload.get("fitness_age_weekly")):
        if not isinstance(item, dict):
            continue
        vals = _as_dict(item.get("values"))
        fa = _round_num(vals.get("fitnessAge"), 2)
        if fa is None:
            continue
        bf = _round_num(vals.get("bodyFat"), 1)
        vig_days = _round_num(vals.get("vigorousDaysAvg"), 1)
        benchmarks.append(
            {
                "category": "fitness_age_weekly",
                "date": str(item.get("calendarDate") or ""),
                "metric": "fitness_age",
                "value": fa,
                "secondary_value": _round_num(vals.get("rhr"), 1),
                "unit": "years",
                "activity_type": "",
                "elevation_gain_m": None,
                "details": f"body_fat={_fmt_val(bf, '%')} vigorous_days={_fmt_val(vig_days)}",
            }
        )

    for item in _as_list(athlete_payload.get("race_predictions_monthly")):
        if not isinstance(item, dict):
            continue
        cdate = str(item.get("calendarDate") or "")
        for metric_label, key in (
            ("5K", "time5K"),
            ("10K", "time10K"),
            ("Half Marathon", "timeHalfMarathon"),
            ("Marathon", "timeMarathon"),
        ):
            secs = _round_num(item.get(key), 0)
            if secs is not None:
                benchmarks.append(
                    {
                        "category": "race_predictions_monthly",
                        "date": cdate,
                        "metric": metric_label,
                        "value": secs,
                        "secondary_value": None,
                        "unit": "sec",
                        "activity_type": "running",
                        "elevation_gain_m": None,
                        "details": _fmt_hms(secs),
                    }
                )

    endurance_root = _as_dict(athlete_payload.get("endurance_score_weekly"))
    for date_k, entry in sorted(_as_dict(endurance_root.get("groupMap")).items()):
        if not isinstance(entry, dict):
            continue
        avg_sc = _round_num(entry.get("groupAverage"), 0)
        max_sc = _round_num(entry.get("groupMax"), 0)
        if avg_sc is not None:
            benchmarks.append(
                {
                    "category": "endurance_score_weekly",
                    "date": str(date_k),
                    "metric": "endurance_score",
                    "value": avg_sc,
                    "secondary_value": max_sc,
                    "unit": "score",
                    "activity_type": "",
                    "elevation_gain_m": None,
                    "details": f"max={_fmt_val(max_sc)}",
                }
            )

    split_labels = {
        1000: "1K",
        1609: "1 Mile",
        5000: "5K",
        10000: "10K",
        21098: "Half Marathon",
        21097: "Half Marathon",
        42195: "Marathon",
    }
    for item in _as_list(athlete_payload.get("fastest_splits_running")):
        if not isinstance(item, dict):
            continue
        dist_m = _round_num(item.get("distance"), 0)
        secs = _round_num(item.get("time"), 2)
        if dist_m is None or secs is None:
            continue
        dist_int = int(dist_m)
        label = split_labels.get(dist_int, f"{dist_int}m")
        pace = _fmt_pace(None, dist_int, secs)
        aid_str = str(item.get("activityId") or "")
        act_type, elev_m, surface = act_lookup.get(aid_str, ("", None, ""))
        benchmarks.append(
            {
                "category": "fastest_splits_running",
                "date": str(item.get("activityDate") or ""),
                "metric": label,
                "value": secs,
                "secondary_value": dist_int,
                "unit": "sec",
                "activity_type": act_type,
                "surface": surface,  # used by the brief only, not an exported column
                "elevation_gain_m": elev_m,
                "details": f"{_fmt_hms(secs)} ({pace}/km) activity={aid_str or '-'}",
            }
        )

    # Derive surface-specific best road vs trail activity benchmarks when available
    if raw_activities:
        best_surface: dict[tuple[str, str], dict[str, Any]] = {}
        for act in raw_activities:
            at_obj = act.get("activityType")
            at_key = str(at_obj.get("typeKey") or "") if isinstance(at_obj, dict) else str(at_obj or "")
            surface = _running_surface(at_key, act.get("elevationGain"), act.get("distance"))
            if not surface:
                continue
            cat = f"{surface}_activity_best"
            dist_m = _num(act.get("distance"))
            dur_s = _num(act.get("duration"))
            if not dist_m or not dur_s or dur_s <= 0:
                continue
            for label, lo_m, hi_m in STANDARD_RACE_DISTANCES:
                if lo_m <= dist_m <= hi_m:
                    prev = best_surface.get((cat, label))
                    if prev is None or dur_s < float(prev["value"]):
                        aid_str = str(act.get("activityId") or "")
                        elev_m = _round_num(act.get("elevationGain"), 0)
                        pace = _fmt_pace(None, dist_m, dur_s)
                        best_surface[(cat, label)] = {
                            "category": cat,
                            "date": str(act.get("startTimeLocal") or "")[:10],
                            "metric": label,
                            "value": round(dur_s, 1),
                            "secondary_value": int(round(dist_m)),
                            "unit": "sec",
                            "activity_type": at_key,
                            "elevation_gain_m": elev_m,
                            "details": f"{_fmt_hms(dur_s)} ({pace}/km) activity={aid_str or '-'}",
                        }
        for (_, _), row in sorted(best_surface.items()):
            benchmarks.append(row)

    for z in _as_list(athlete_payload.get("heart_rate_zones")):
        if isinstance(z, dict):
            hr_zone_rows.append(
                {
                    "sport": z.get("sport") or "DEFAULT",
                    "training_method": z.get("trainingMethod") or "",
                    "max_hr": _round_num(z.get("maxHeartRateUsed"), 0),
                    "lthr": _round_num(z.get("lactateThresholdHeartRateUsed"), 0),
                    "resting_hr": _round_num(z.get("restingHeartRateUsed"), 0),
                    "z1_floor": _round_num(z.get("zone1Floor"), 0),
                    "z2_floor": _round_num(z.get("zone2Floor"), 0),
                    "z3_floor": _round_num(z.get("zone3Floor"), 0),
                    "z4_floor": _round_num(z.get("zone4Floor"), 0),
                    "z5_floor": _round_num(z.get("zone5Floor"), 0),
                }
            )

    for p in _as_list(athlete_payload.get("power_zones")):
        if isinstance(p, dict):
            power_zone_rows.append(
                {
                    "sport": p.get("sport") or "",
                    "ftp_watts": _round_num(p.get("functionalThresholdPower"), 0),
                    "z1_floor": _round_num(p.get("zone1Floor"), 0),
                    "z2_floor": _round_num(p.get("zone2Floor"), 0),
                    "z3_floor": _round_num(p.get("zone3Floor"), 0),
                    "z4_floor": _round_num(p.get("zone4Floor"), 0),
                    "z5_floor": _round_num(p.get("zone5Floor"), 0),
                    "z6_floor": _round_num(p.get("zone6Floor"), 0),
                    "z7_floor": _round_num(p.get("zone7Floor"), 0),
                }
            )

    for c in _as_list(athlete_payload.get("courses")):
        if not isinstance(c, dict):
            continue
        act_type = _as_dict(c.get("activityType")).get("typeKey") or ""
        created = str(_first_present(c.get("createDate"), c.get("updateDate"), ""))[:10]
        course_rows.append(
            {
                "course_id": str(c.get("courseId") or ""),
                "name": str(c.get("courseName") or ""),
                "activity_type": str(act_type),
                "distance_km": _safe_div(c.get("distanceMeters"), 1000.0, 2),
                "elevation_gain_m": _round_num(c.get("elevationGainMeters"), 0),
                "elevation_loss_m": _round_num(c.get("elevationLossMeters"), 0),
                "created_date": created,
            }
        )

    for b in _as_list(athlete_payload.get("earned_badges")):
        if not isinstance(b, dict):
            continue
        earned_raw = str(
            _first_present(b.get("badgeEarnedDate"), b.get("badgeStartDate"), b.get("earnedDate"), "")
        )
        badge_rows.append(
            {
                "badge_id": _round_num(b.get("badgeId"), 0),
                "badge_key": str(b.get("badgeKey") or ""),
                "name": str(b.get("badgeName") or ""),
                "category_id": _round_num(b.get("badgeCategoryId"), 0),
                "difficulty_id": _round_num(b.get("badgeDifficultyId"), 0),
                "points": _round_num(b.get("badgePoints"), 0),
                "earned_date": earned_raw[:10],
                "earned_count": _round_num(
                    _first_present(b.get("badgeEarnedNumber"), b.get("earnedNumber"), 1), 0
                ),
            }
        )
    badge_rows.sort(key=lambda r: (str(r.get("earned_date") or ""), int(r.get("badge_id") or 0)), reverse=True)

    p_info = _as_dict(athlete_payload.get("personal_info"))
    u_info = _as_dict(p_info.get("userInfo"))
    bio = _as_dict(p_info.get("biometricProfile"))
    fa = _as_dict(athlete_payload.get("fitness_age"))
    lt = _as_dict(athlete_payload.get("lifetime_totals"))
    goals = [g for g in _as_list(athlete_payload.get("effective_goals")) if isinstance(g, dict)]
    cyc_ftp = _as_dict(athlete_payload.get("cycling_ftp"))

    summary = {
        "age": _round_num(u_info.get("age"), 0),
        "gender": str(u_info.get("genderType") or ""),
        "height_cm": _round_num(bio.get("height"), 1),
        "cycling_ftp": _round_num(cyc_ftp.get("functionalThresholdPower"), 0),
        "cycling_ftp_stale": cyc_ftp.get("isStale"),
        "fitness_age": _round_num(fa.get("fitnessAge"), 1),
        "chronological_age": _round_num(fa.get("chronologicalAge"), 0),
        "achievable_fitness_age": _round_num(fa.get("achievableFitnessAge"), 1),
        "fitness_age_components": _as_dict(fa.get("components")),
        "lifetime_distance_km": _safe_div(lt.get("totalDistance"), 1000.0, 1),
        "lifetime_steps": _round_num(lt.get("totalSteps"), 0),
        "lifetime_active_days": _round_num(lt.get("totalActiveDays"), 0),
        "lifetime_goals_met_days": _round_num(lt.get("totalGoalsMetInDays"), 0),
        "effective_goals": goals,
        "race_predictions_monthly": [
            r for r in _as_list(athlete_payload.get("race_predictions_monthly")) if isinstance(r, dict)
        ],
    }

    return benchmarks, hr_zone_rows, power_zone_rows, course_rows, badge_rows, summary


PR_TIME_TYPES = frozenset({1, 2, 3, 4, 5, 6, 11})
PR_DISTANCE_TYPES = frozenset({7, 8})
PR_ELEV_TYPES = frozenset({9})
PR_POWER_TYPES = frozenset({10})
PR_COUNT_TYPES = frozenset({12, 13, 14, 15})
PR_LABEL_OVERRIDES = {
    "pr.label.1k.run": "1K Run",
    "pr.label.1mile.run": "1 Mile Run",
    "pr.label.5k.run": "5K Run",
    "pr.label.10k.run": "10K Run",
    "pr.label.half.marathon": "Half Marathon",
    "pr.label.full.marathon": "Full Marathon",
    "pr.label.farthest.run": "Farthest Run",
    "pr.label.farthest.cycle": "Farthest Cycle",
    "pr.label.max.elev": "Max Cycling Elevation",
    "pr.label.max.power": "Max Cycling Power",
    "pr.label.40k.cycle": "40K Cycle",
    "pr.label.steps.best.day": "Best Day Steps",
    "pr.label.steps.best.week": "Best Week Steps",
    "pr.label.steps.best.month": "Best Month Steps",
    "pr.label.steps.goal.streak": "Step Goal Streak",
}


def _flatten_records_and_gear(
    records_payload: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    """Flatten personal records, gear, and lactate threshold into table rows and summary."""
    type_map: dict[int, str] = {}
    for item in _as_list(records_payload.get("personal_record_types")):
        if isinstance(item, dict) and item.get("id") is not None:
            type_map[int(item["id"])] = str(item.get("key") or "")

    pr_rows: list[dict[str, Any]] = []
    for pr in _as_list(records_payload.get("personal_records")):
        if not isinstance(pr, dict):
            continue
        tid = pr.get("typeId")
        tid_int = int(tid) if tid is not None else -1
        key = type_map.get(tid_int, f"type_{tid_int}")
        label = PR_LABEL_OVERRIDES.get(
            key, key.replace("pr.label.", "").replace(".", " ").title()
        )
        val = _num(pr.get("value"))
        if val is None or (tid_int == 16 and val == 0):
            continue
        if tid_int in PR_TIME_TYPES:
            fmt = _fmt_hms(val)
        elif tid_int in PR_DISTANCE_TYPES:
            fmt = f"{val / 1000.0:.2f} km"
        elif tid_int in PR_ELEV_TYPES:
            fmt = f"{val:.0f} m"
        elif tid_int in PR_POWER_TYPES:
            fmt = f"{val:.0f} W"
        elif tid_int == 15:
            fmt = f"{int(round(val))} days"
        elif tid_int in PR_COUNT_TYPES:
            fmt = f"{int(round(val)):,} steps"
        else:
            fmt = f"{val:g}"

        dt_str = str(pr.get("activityStartDateTimeLocalFormatted") or "")
        pr_rows.append(
            {
                "type_id": tid_int,
                "record_key": key,
                "label": label,
                "activity_type": pr.get("activityType") or "",
                "activity_id": str(pr.get("activityId") or ""),
                "activity_name": pr.get("activityName") or "",
                "date": dt_str[:10] if len(dt_str) >= 10 else "",
                "raw_value": round(val, 2),
                "formatted_value": fmt,
            }
        )

    gear_rows: list[dict[str, Any]] = []
    for g in _as_list(records_payload.get("gear")):
        if not isinstance(g, dict):
            continue
        dist_km = _safe_div(g.get("distanceUsedMeters"), 1000.0, 1)
        max_km = _safe_div(g.get("maxUsageDistanceMeters"), 1000.0, 1)
        usage_pct = (
            round((dist_km / max_km) * 100.0, 1)
            if dist_km is not None and max_km and max_km > 0
            else None
        )
        gear_rows.append(
            {
                "uuid": str(g.get("uuid") or ""),
                "gear_type": g.get("gearType") or "",
                "brand": g.get("brand") or "",
                "name": g.get("name") or "",
                "status": g.get("status") or "",
                "first_use_date": g.get("firstUseDate") or "",
                "activities_linked": _round_num(g.get("numActivitiesLinked"), 0),
                "distance_km": dist_km,
                "max_distance_km": max_km,
                "usage_pct": usage_pct,
                "duration_hours": _safe_div(g.get("durationUsedSeconds"), 3600.0, 1),
            }
        )

    lt = _as_dict(records_payload.get("lactate_threshold"))
    lt_shr = _as_dict(lt.get("speed_and_heart_rate"))
    lt_pow = _as_dict(lt.get("power"))
    lt_speed = _num(lt_shr.get("speed"))
    # Garmin lactate threshold endpoint returns speed in 10 m/s units when < 1.5
    lt_speed_mps = lt_speed * 10.0 if lt_speed and lt_speed < 1.5 else lt_speed
    lt_summary = {
        "pace_per_km": _fmt_pace(lt_speed_mps, None, None) if lt_speed_mps else "",
        "hr_bpm": _round_num(lt_shr.get("heartRate"), 0),
        "ftp_watts": _round_num(lt_pow.get("functionalThresholdPower"), 0),
        "power_to_weight": _round_num(lt_pow.get("powerToWeight"), 2),
        "date": str(lt_shr.get("calendarDate") or lt_pow.get("calendarDate") or "")[:10],
    }
    return pr_rows, gear_rows, lt_summary


def _mean_col(rows: list[dict[str, Any]], key: str, digits: int = 1) -> float | int | None:
    vals = [_num(r.get(key)) for r in rows]
    present = [v for v in vals if v is not None]
    if not present:
        return None
    avg = sum(present) / len(present)
    return int(round(avg)) if digits == 0 else round(avg, digits)


def _is_row_partial(
    row: dict[str, Any],
    ref_today_str: str,
    partial_dates: set[str],
) -> bool:
    d_str = str(row.get("date") or "")
    return d_str >= ref_today_str or d_str in partial_dates


def _build_weekly_summary(
    daily_rows: list[dict[str, Any]],
    activity_rows: list[dict[str, Any]],
    body_rows: list[dict[str, Any]],
    *,
    ref_today: datetime.date | None = None,
    partial_dates: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Aggregate daily, activity, and body composition metrics by ISO week (Monday start)."""
    today_d = ref_today or datetime.date.today()
    today_str = today_d.isoformat()
    p_dates = partial_dates or set()
    daily_by_week: dict[datetime.date, list[dict[str, Any]]] = {}
    acts_by_week: dict[datetime.date, list[dict[str, Any]]] = {}
    body_by_week: dict[datetime.date, list[dict[str, Any]]] = {}

    def _week_monday(date_str: str) -> datetime.date | None:
        if len(date_str) < 10:
            return None
        try:
            d = datetime.date.fromisoformat(date_str[:10])
        except ValueError:
            return None
        return d - datetime.timedelta(days=d.weekday())

    for row in daily_rows:
        wk = _week_monday(str(row.get("date") or ""))
        if wk is not None:
            daily_by_week.setdefault(wk, []).append(row)
    for row in activity_rows:
        wk = _week_monday(str(row.get("date") or ""))
        if wk is not None:
            acts_by_week.setdefault(wk, []).append(row)
    for row in body_rows:
        wk = _week_monday(str(row.get("date") or ""))
        if wk is not None:
            body_by_week.setdefault(wk, []).append(row)

    all_weeks = sorted(
        set(daily_by_week.keys()) | set(acts_by_week.keys()) | set(body_by_week.keys())
    )

    weekly_rows: list[dict[str, Any]] = []
    prev_avg_weight: float | None = None

    for wk in all_weeks:
        wk_end = wk + datetime.timedelta(days=6)
        d_rows = daily_by_week.get(wk, [])
        complete_d_rows = [
            r for r in d_rows if not _is_row_partial(r, today_str, p_dates)
        ]
        morning_d_rows = [
            r
            for r in d_rows
            if (not _is_row_partial(r, today_str, p_dates)) or r.get("sleep_hours") is not None
        ]
        rhr_rows = [
            r
            for r in morning_d_rows
            if not (set(_parse_flags(r.get("data_quality_flags"))) & RECOVERY_FLAG_BAD_RHR)
        ]
        is_partial_week = 1 if (wk_end >= today_d or len(complete_d_rows) < len(d_rows)) else 0

        a_rows = acts_by_week.get(wk, [])
        b_rows = body_by_week.get(wk, [])
        eligible_b = [b for b in b_rows if b.get("included_in_trend", 1) == 1]
        fasted_b = [b for b in eligible_b if b.get("weigh_in_context") == "FASTED_MORNING"]
        weight_src = fasted_b if fasted_b else eligible_b

        rec_acts = [a for a in a_rows if (a.get("source") or "recorded") == "recorded"]
        auto_acts = [a for a in a_rows if a.get("source") == "auto_detected"]

        rec_hours = round(sum((_num(a.get("duration_min")) or 0.0) / 60.0 for a in rec_acts), 2)
        rec_dist = round(sum(_num(a.get("distance_km")) or 0.0 for a in rec_acts), 2)
        run_km = round(
            sum(
                _num(a.get("distance_km")) or 0.0
                for a in rec_acts
                if a.get("type") in {"running", "trail_running", "treadmill_running"}
            ),
            2,
        )
        cyc_km = round(
            sum(
                _num(a.get("distance_km")) or 0.0
                for a in rec_acts
                if "cycling" in str(a.get("type") or "")
            ),
            2,
        )
        hike_km = round(
            sum(
                _num(a.get("distance_km")) or 0.0
                for a in rec_acts
                if a.get("type") == "hiking"
            ),
            2,
        )
        strength_cnt = sum(1 for a in rec_acts if a.get("type") == "strength_training")
        auto_hours = round(sum((_num(a.get("duration_min")) or 0.0) / 60.0 for a in auto_acts), 2)

        avg_weight = _mean_col(weight_src, "weight_kg", 2)
        weight_delta: float | None = None
        if avg_weight is not None and prev_avg_weight is not None:
            weight_delta = round(float(avg_weight) - prev_avg_weight, 2)
        if avg_weight is not None:
            prev_avg_weight = float(avg_weight)

        ewma_vals = [
            _num(r.get("fasted_weight_7d_ewma_kg"))
            for r in d_rows
            if _num(r.get("fasted_weight_7d_ewma_kg")) is not None
        ]
        wk_ewma = round(float(ewma_vals[-1]), 2) if ewma_vals else None

        weekly_rows.append(
            {
                "week_start": wk.isoformat(),
                "week_end": wk_end.isoformat(),
                "days_tracked": len(d_rows),
                "complete_days": len(complete_d_rows),
                "is_partial_week": is_partial_week,
                "avg_steps": _mean_col(complete_d_rows, "steps", 0),
                "avg_resting_hr": _mean_col(rhr_rows, "resting_hr", 1),
                "avg_sleep_hours": _mean_col(morning_d_rows, "sleep_hours", 2),
                "avg_sleep_score": _mean_col(morning_d_rows, "sleep_score", 0),
                "avg_hrv_ms": _mean_col(morning_d_rows, "hrv_last_night_ms", 1),
                "avg_stress": _mean_col(complete_d_rows, "stress_avg", 1),
                "avg_body_battery_wake": _mean_col(morning_d_rows, "body_battery_wake", 0),
                "avg_active_kcal": _mean_col(complete_d_rows, "calories_active", 0),
                "recorded_activities": len(rec_acts),
                "recorded_hours": rec_hours,
                "recorded_distance_km": rec_dist,
                "running_km": run_km,
                "cycling_km": cyc_km,
                "hiking_km": hike_km,
                "strength_sessions": strength_cnt,
                "auto_activities": len(auto_acts),
                "auto_hours": auto_hours,
                "avg_weight_kg": avg_weight,
                "weight_delta_kg": weight_delta,
                "fasted_weight_7d_ewma_kg": wk_ewma,
            }
        )

    return weekly_rows


def _avg_field(rows: list[dict[str, Any]], key: str, digits: int = 1) -> str:
    """Compute formatted average of non-None values for a column."""
    avg = _mean_col(rows, key, digits)
    if avg is None:
        return "-"
    if digits == 0:
        return str(int(avg))
    return f"{avg:.{digits}f}"


def _fmt_val(val: Any, suffix: str = "") -> str:
    if val is None or val == "":
        return "-"
    return f"{val}{suffix}"


def _compute_alerts(
    daily_rows: list[dict[str, Any]],
    activity_rows: list[dict[str, Any]],
    gear_rows: list[dict[str, Any]],
    *,
    hr_zone_rows: list[dict[str, Any]] | None = None,
    config: dict[str, Any] | None = None,
    stale_activity_ids: list[str] | None = None,
    ref_today: datetime.date | None = None,
    partial_dates: set[str] | None = None,
) -> list[str]:
    """Generate automated health, recovery, quality, and pipeline alerts."""
    alerts: list[str] = []
    cfg = config or {}
    muted_uuids: set[str] = set(cfg.get("muted_gear_uuids") or ())
    ignore_max_all = bool(cfg.get("ignore_max_distance", False))
    ignore_max_types: set[str] = set(cfg.get("ignore_max_distance_types") or ())
    today_str = (ref_today or datetime.date.today()).isoformat()
    p_dates = partial_dates or set()

    if daily_rows:
        complete_rows = [
            r for r in daily_rows if not _is_row_partial(r, today_str, p_dates)
        ]
        last7_complete = complete_rows[-7:]
        last30_complete = complete_rows[-30:]
        last7 = daily_rows[-7:]
        last14 = complete_rows[-14:]
        last30 = daily_rows[-30:]
        latest = daily_rows[-1]

        sensor_off_days = [
            r["date"]
            for r in last7
            if "SENSOR_OFF_OVERNIGHT" in _parse_flags(r.get("data_quality_flags"))
        ]
        if sensor_off_days:
            alerts.append(
                f"sensor_disabled_overnight: wrist HR/sleep sensor missing overnight on {', '.join(sensor_off_days)} (provisional RHR suppressed from alerts)."
            )

        low_hrv_days = [
            r["date"]
            for r in last7
            if _num(r.get("hrv_last_night_ms")) is not None
            and _num(r.get("hrv_baseline_low")) is not None
            and float(r["hrv_last_night_ms"]) < float(r["hrv_baseline_low"])
        ]
        if len(low_hrv_days) >= 3:
            alerts.append(
                f"Low HRV streak: overnight HRV fell below personal baseline on {len(low_hrv_days)} of the last 7 days ({', '.join(low_hrv_days)})."
            )

        valid_rhr_30 = [
            r
            for r in last30
            if not (set(_parse_flags(r.get("data_quality_flags"))) & RECOVERY_FLAG_BAD_RHR)
        ]
        valid_rhr_7 = [
            r
            for r in last7
            if not (set(_parse_flags(r.get("data_quality_flags"))) & RECOVERY_FLAG_BAD_RHR)
        ]
        latest_flags = set(_parse_flags(latest.get("data_quality_flags")))
        rhr_30 = _mean_col(valid_rhr_30, "resting_hr", 1)
        rhr_7 = _mean_col(valid_rhr_7, "resting_hr", 1)
        latest_rhr = _num(latest.get("resting_hr")) if not (latest_flags & RECOVERY_FLAG_BAD_RHR) else None
        if rhr_30 is not None:
            if rhr_7 is not None and float(rhr_7) - float(rhr_30) > 4.0:
                alerts.append(
                    f"Elevated resting HR: 7-day average ({rhr_7} bpm) is > 4 bpm above 30-day average ({rhr_30} bpm)."
                )
            elif latest_rhr is not None and latest_rhr - float(rhr_30) > 4.0:
                alerts.append(
                    f"Elevated resting HR on {latest['date']}: {int(latest_rhr)} bpm vs 30-day average {rhr_30} bpm."
                )

        sleep_hr_30 = _mean_col(valid_rhr_30, "sleep_avg_hr", 1)
        latest_sleep_hr = _num(latest.get("sleep_avg_hr"))
        if sleep_hr_30 is not None and latest_sleep_hr is not None and (latest_sleep_hr - float(sleep_hr_30)) > 4.0:
            alerts.append(
                f"sleep_hr_elevation_gt_4bpm: {latest['date']} overnight sleep avg HR is {int(latest_sleep_hr)} bpm vs 30-day average {sleep_hr_30} bpm (+{latest_sleep_hr - float(sleep_hr_30):.1f} bpm)."
            )

        steps_7 = _mean_col(last7_complete, "steps", 0)
        steps_30 = _mean_col(last30_complete, "steps", 0)
        if steps_7 is not None and steps_30 is not None and float(steps_30) > 0:
            drop_pct = ((float(steps_30) - float(steps_7)) / float(steps_30)) * 100.0
            if drop_pct > 25.0:
                alerts.append(
                    f"neat_7d_drop_gt_25pct: 7-day complete step average ({int(steps_7):,}) dropped {drop_pct:.1f}% below 30-day average ({int(steps_30):,})."
                )

        short_sleep_days = [
            f"{r['date']} ({r['sleep_hours']} h)"
            for r in last7
            if _num(r.get("sleep_hours")) is not None and float(r["sleep_hours"]) < 6.0
        ]
        if len(short_sleep_days) >= 2:
            alerts.append(
                f"Sleep debt warning: {len(short_sleep_days)} nights under 6.0 h in the last 7 days ({', '.join(short_sleep_days)})."
            )

        acwr = _num(latest.get("acwr"))
        t_status = str(latest.get("training_status") or "")
        if acwr is not None and acwr > 1.3:
            alerts.append(
                f"Training load spike: ACWR is {acwr} (> 1.3 optimal upper bound)."
            )
        elif t_status.startswith("DETRAINING") or (acwr is not None and acwr < 0.8):
            alerts.append(
                f"Low training load / detraining signal on {latest['date']}: status={t_status or '-'}, ACWR={_fmt_val(acwr)}."
            )

        recorded_dates = {
            r["date"]
            for r in activity_rows
            if (r.get("source") or "recorded") == "recorded" and r.get("date")
        }
        unlogged_high = [
            f"{r['date']} ({int(r['steps']):,} steps, {r.get('auto_activity_min') or 0} min Move IQ)"
            for r in last14
            if _num(r.get("steps")) is not None
            and float(r["steps"]) >= 15000
            and r["date"] not in recorded_dates
        ]
        if unlogged_high:
            alerts.append(
                f"High-activity days without manual workout recording (last 14d): {'; '.join(unlogged_high)}."
            )

    for z in hr_zone_rows or []:
        if str(z.get("training_method") or "").upper() != "LACTATE_THRESHOLD":
            continue
        lthr = _num(z.get("lthr"))
        z4 = _num(z.get("z4_floor"))
        z5 = _num(z.get("z5_floor"))
        if lthr is None or lthr <= 0:
            continue
        exp_z4 = round(lthr * 0.90)
        exp_z5 = round(lthr)
        issues: list[str] = []
        if z4 is not None and abs(z4 - exp_z4) > 2.0:
            issues.append(f"z4_floor={int(z4)} vs ~{int(exp_z4)} (90% LTHR)")
        if z5 is not None and (z5 > lthr or abs(z5 - exp_z5) > 2.0):
            issues.append(f"z5_floor={int(z5)} vs {int(exp_z5)} (100% LTHR)")
        if issues:
            alerts.append(
                f"hr_zone_lthr_mismatch ({z.get('sport') or 'DEFAULT'} LTHR={int(lthr)} bpm): {', '.join(issues)}."
            )

    if stale_activity_ids:
        sample = ", ".join(stale_activity_ids[:5])
        more = f" (+{len(stale_activity_ids) - 5} more)" if len(stale_activity_ids) > 5 else ""
        alerts.append(
            f"stale_activity_details: {len(stale_activity_ids)} recent activity detail cache(s) missing or modified ({sample}{more}). Re-run sync to refresh."
        )

    for g in gear_rows:
        g_uuid = str(g.get("uuid") or "").strip()
        g_type = str(g.get("gear_type") or "").strip().upper()
        g_brand = str(g.get("brand") or "").strip().upper()
        if ignore_max_all or g_uuid in muted_uuids or g_type in ignore_max_types or g_brand in ignore_max_types:
            continue
        pct = _num(g.get("usage_pct"))
        if g.get("status") == "ACTIVE" and pct is not None and pct >= 85.0:
            label = f"{g.get('brand', '')} {g.get('name', '')}".strip() or str(g.get("gear_type"))
            alerts.append(
                f"Gear maintenance/replacement threshold: {label} ({g.get('gear_type')}) is at {pct}% of max distance ({g.get('distance_km')}/{g.get('max_distance_km')} km)."
            )

    return alerts


def _build_health_brief(
    *,
    user_data: dict[str, Any],
    profile_context: str,
    daily_records: list[dict[str, Any]],
    daily_rows: list[dict[str, Any]],
    activity_rows: list[dict[str, Any]],
    body_rows: list[dict[str, Any]],
    pr_rows: list[dict[str, Any]],
    gear_rows: list[dict[str, Any]],
    lt_summary: dict[str, Any],
    alerts: list[str],
    hr_zone_rows: list[dict[str, Any]] | None = None,
    power_zone_rows: list[dict[str, Any]] | None = None,
    course_rows: list[dict[str, Any]] | None = None,
    badge_rows: list[dict[str, Any]] | None = None,
    benchmark_rows: list[dict[str, Any]] | None = None,
    profile_summary: dict[str, Any] | None = None,
    ref_today: datetime.date | None = None,
    partial_dates: set[str] | None = None,
    recent_annotations: dict[str, list[dict[str, Any]]] | None = None,
) -> str:
    """Generate the compact Gemini-ready health_brief.md report (ASCII/no icons)."""
    now_str = datetime.datetime.now().astimezone().strftime("%Y-%m-%d %H:%M %Z")
    full_name = user_data.get("full_name")
    if isinstance(full_name, dict) or not full_name:
        full_name = "Garmin User"
    unit_system = user_data.get("unit_system")
    if isinstance(unit_system, dict) or not unit_system:
        unit_system = "metric"

    devices = [
        str(d.get("productDisplayName") or d.get("applicationKey") or "Unknown device")
        for d in _as_list(user_data.get("devices"))
        if isinstance(d, dict)
    ]

    recorded_acts = [r for r in activity_rows if (r.get("source") or "recorded") == "recorded"]
    auto_acts = [r for r in activity_rows if r.get("source") == "auto_detected"]

    daily_range = (
        f"{daily_rows[0]['date']} to {daily_rows[-1]['date']} ({len(daily_rows)} days)"
        if daily_rows
        else "none"
    )
    act_range = (
        f"{recorded_acts[-1]['date']} to {recorded_acts[0]['date']} ({len(recorded_acts)} recorded, {len(auto_acts)} auto-detected)"
        if recorded_acts
        else f"{len(auto_acts)} auto-detected"
    )
    body_range = (
        f"{body_rows[0]['date']} to {body_rows[-1]['date']} ({len(body_rows)} weigh-ins)"
        if body_rows
        else "none"
    )

    lines: list[str] = [
        "# Garmin Health & Training Brief",
        "",
        f"- Generated: {now_str}",
        f"- Athlete: {full_name} (units: {unit_system})",
        f"- Devices: {', '.join(devices) if devices else 'none'}",
        f"- Daily health coverage: {daily_range}",
        f"- Activities coverage: {act_range}",
        f"- Body composition coverage: {body_range}",
        "",
        "Attach `AGENTS.md`, `daily_health.csv`, `weekly_summary.csv`, `activities.csv`, `body_composition.csv`, and `fitness_benchmarks.csv` (plus `move_iq_events.csv`, `activity_splits.csv`, `strength_sets.csv`, or the sidecar `manual_metrics.csv`, `daily_tags.csv`, and `lab_results.csv` when present) alongside this file when uploading to gemini.google.com.",
        "",
    ]

    if profile_context:
        lines.extend(["## Athlete Context & Goals", "", profile_context, ""])

    lines.extend(["## Automated Alerts & Signals", ""])
    if alerts:
        for alert in alerts:
            lines.append(f"- {alert}")
    else:
        lines.append("- No active alerts.")
    lines.append("")

    # Current Snapshot
    lines.append("## Current Snapshot")
    lines.append("")
    if daily_rows:
        latest_row = daily_rows[-1]
        latest_raw = daily_records[-1] if daily_records else {}
        tm = _as_dict(latest_raw.get("training_metrics"))
        race = _as_dict(tm.get("race_predictions"))
        rt_h_fmt = (
            f"{latest_row['recovery_time_hours']} h"
            if latest_row.get("recovery_time_hours") is not None
            else "-"
        )
        flags_list = _parse_flags(latest_row.get("data_quality_flags"))
        flags_note = f" [flags: {', '.join(flags_list)}]" if flags_list else ""
        lines.extend(
            [
                f"- Latest daily record: **{latest_row['date']}**{flags_note}",
                f"- Training Readiness: **{_fmt_val(latest_row['training_readiness_score'])}** ({_fmt_val(latest_row['training_readiness_level'])}), recovery time: {rt_h_fmt}",
                f"- Training Status: **{_fmt_val(latest_row['training_status'])}** | ACWR: {_fmt_val(latest_row['acwr'])} ({_fmt_val(latest_row['acwr_status'])}) | Acute/Chronic load: {_fmt_val(latest_row['acute_load'])} / {_fmt_val(latest_row['chronic_load'])}",
                f"- Load Balance: {_fmt_val(latest_row['load_balance_feedback'])}",
                f"- VO2 Max: **{_fmt_val(latest_row['vo2_max'])}** | Endurance Score: {_fmt_val(latest_row['endurance_score'])} | Hill Score: {_fmt_val(latest_row['hill_score'])}",
                f"- Overnight HRV: **{_fmt_val(latest_row['hrv_last_night_ms'], ' ms')}** (7d avg: {_fmt_val(latest_row['hrv_weekly_avg_ms'], ' ms')}, status: {_fmt_val(latest_row['hrv_status'])}, baseline: {_fmt_val(latest_row['hrv_baseline_low'])}-{_fmt_val(latest_row['hrv_baseline_high'])} ms)",
                f"- Sleep: **{_fmt_val(latest_row['sleep_hours'], ' h')}** (score: {_fmt_val(latest_row['sleep_score'])} {_fmt_val(latest_row['sleep_qualifier'])}) | Resting HR: {_fmt_val(latest_row['resting_hr'], ' bpm')}",
                f"- Race Predictions: 5K `{_fmt_hms(race.get('time5K'))}` | 10K `{_fmt_hms(race.get('time10K'))}` | Half `{_fmt_hms(race.get('timeHalfMarathon'))}` | Marathon `{_fmt_hms(race.get('timeMarathon'))}`",
            ]
        )
    else:
        lines.append("- No daily health records available yet.")

    if lt_summary.get("pace_per_km") or lt_summary.get("hr_bpm") or lt_summary.get("ftp_watts"):
        lines.append(
            f"- Lactate Threshold ({lt_summary.get('date') or '-'}): Pace `{_fmt_val(lt_summary.get('pace_per_km'), '/km')}` | HR {_fmt_val(lt_summary.get('hr_bpm'), ' bpm')} | Running FTP {_fmt_val(lt_summary.get('ftp_watts'), ' W')} ({_fmt_val(lt_summary.get('power_to_weight'), ' W/kg')})"
        )

    if body_rows:
        trend_body = [b for b in body_rows if b.get("included_in_trend", 1) == 1] or body_rows
        latest_body = trend_body[-1]
        ewma_str = ""
        if daily_rows and daily_rows[-1].get("fasted_weight_7d_ewma_kg") is not None:
            ewma_str = f" | 7d Fasted EWMA: {daily_rows[-1]['fasted_weight_7d_ewma_kg']} kg"
        lines.append(
            f"- Latest Weigh-in ({latest_body['date']} [{latest_body.get('weigh_in_context') or '-'}]): **{_fmt_val(latest_body['weight_kg'], ' kg')}** | BMI {_fmt_val(latest_body['bmi'])} | Body Fat {_fmt_val(latest_body['body_fat_pct'], '%')} | Muscle {_fmt_val(latest_body['muscle_mass_kg'], ' kg')}{ewma_str}"
        )
    lines.append("")

    # Rolling Averages (daytime cumulative excludes partial current day; morning-finalized includes today when sleep_hours is present)
    lines.append("## Rolling Daily Averages")
    lines.append("")
    if daily_rows:
        today_str = (ref_today or datetime.date.today()).isoformat()
        p_dates = partial_dates or set()
        complete_rows = [
            r for r in daily_rows if not _is_row_partial(r, today_str, p_dates)
        ]
        morning_rows = [
            r
            for r in daily_rows
            if (not _is_row_partial(r, today_str, p_dates)) or r.get("sleep_hours") is not None
        ]
        anchor_day_str = complete_rows[-1]["date"] if complete_rows else daily_rows[-1]["date"]
        anchor_morn_str = morning_rows[-1]["date"] if morning_rows else daily_rows[-1]["date"]
        anchor_day = datetime.date.fromisoformat(anchor_day_str)
        anchor_morn = datetime.date.fromisoformat(anchor_morn_str)

        def _window_rows(rows: list[dict[str, Any]], anchor: datetime.date, days: int) -> list[dict[str, Any]]:
            cutoff = (anchor - datetime.timedelta(days=days - 1)).isoformat()
            return [r for r in rows if cutoff <= r["date"] <= anchor.isoformat()]

        if len(complete_rows) < len(daily_rows):
            lines.append(
                f"Cumulative daytime metrics exclude incomplete current day (`{daily_rows[-1]['date']}`); "
                f"windows end on `{anchor_day_str}`."
            )
            lines.append("")

        metrics_spec = [
            ("Steps", "steps", 0, False),
            ("Resting HR (bpm)", "resting_hr", 1, True),
            ("Sleep (hours)", "sleep_hours", 2, True),
            ("Sleep Score", "sleep_score", 0, True),
            ("Overnight HRV (ms)", "hrv_last_night_ms", 1, True),
            ("Stress Avg", "stress_avg", 1, False),
            ("Body Battery Wake", "body_battery_wake", 0, True),
            ("Body Battery High", "body_battery_high", 0, False),
            ("Active Calories (kcal)", "calories_active", 0, False),
            ("Vigorous Intensity (min)", "vigorous_intensity_min", 1, False),
            ("Auto-Detected Activity (min)", "auto_activity_min", 1, False),
        ]
        lines.append("| Metric | 7-Day Avg | 30-Day Avg | 90-Day Avg |")
        lines.append("| :--- | ---: | ---: | ---: |")
        for label, key, digits, is_morning in metrics_spec:
            src = morning_rows if is_morning else complete_rows
            anc = anchor_morn if is_morning else anchor_day
            if key == "resting_hr":
                src = [
                    r
                    for r in src
                    if not (set(_parse_flags(r.get("data_quality_flags"))) & RECOVERY_FLAG_BAD_RHR)
                ]
            w7 = _window_rows(src, anc, 7)
            w30 = _window_rows(src, anc, 30)
            w90 = _window_rows(src, anc, 90)
            lines.append(
                f"| {label} | {_avg_field(w7, key, digits)} | {_avg_field(w30, key, digits)} | {_avg_field(w90, key, digits)} |"
            )
    else:
        lines.append("No daily rows available.")
    lines.append("")

    # Body Composition Trend
    lines.append("## Body Composition Trend")
    lines.append("")
    trend_body_rows = [b for b in body_rows if b.get("included_in_trend", 1) == 1] or body_rows
    if trend_body_rows:
        latest_b = trend_body_rows[-1]
        latest_b_date = datetime.date.fromisoformat(latest_b["date"])

        def _nearest_before(days_ago: int) -> dict[str, Any] | None:
            target = (latest_b_date - datetime.timedelta(days=days_ago)).isoformat()
            candidates = [r for r in trend_body_rows if r["date"] <= target]
            return candidates[-1] if candidates else None

        checkpoints: list[tuple[str, dict[str, Any] | None]] = [
            ("Latest", latest_b),
            ("~30d ago", _nearest_before(30)),
            ("~90d ago", _nearest_before(90)),
            ("~1y ago", _nearest_before(365)),
            ("Earliest", trend_body_rows[0]),
        ]
        lines.append("| Checkpoint | Date | Weight (kg) | Body Fat (%) | Muscle (kg) | BMI |")
        lines.append("| :--- | :--- | ---: | ---: | ---: | ---: |")
        seen_dates: set[str] = set()
        for label, row in checkpoints:
            if row is None:
                continue
            if label != "Latest" and row["date"] in seen_dates:
                continue
            seen_dates.add(row["date"])
            lines.append(
                f"| {label} | {row['date']} | {_fmt_val(row['weight_kg'])} | {_fmt_val(row['body_fat_pct'])} | {_fmt_val(row['muscle_mass_kg'])} | {_fmt_val(row['bmi'])} |"
            )
    else:
        lines.append("No weigh-in records available.")
    lines.append("")

    # Last 14 Days Daily Log
    lines.append("## Last 14 Days Daily Log")
    lines.append("")
    if daily_rows:
        lines.append(
            "| Date | Steps | RHR | Sleep (h) | Sleep Score | HRV (ms) | Stress | BB Wake/High | Readiness | Auto Min |"
        )
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for row in reversed(daily_rows[-14:]):
            bb_pair = f"{_fmt_val(row['body_battery_wake'])}/{_fmt_val(row['body_battery_high'])}"
            lines.append(
                f"| {row['date']} | {_fmt_val(row['steps'])} | {_fmt_val(row['resting_hr'])} | {_fmt_val(row['sleep_hours'])} | {_fmt_val(row['sleep_score'])} | {_fmt_val(row['hrv_last_night_ms'])} | {_fmt_val(row['stress_avg'])} | {bb_pair} | {_fmt_val(row['training_readiness_score'])} | {_fmt_val(row['auto_activity_min'])} |"
            )
    else:
        lines.append("No daily rows available.")
    lines.append("")

    # Recent 15 Recorded Workouts
    lines.append("## Recent 15 Recorded Workouts")
    lines.append("")
    if recorded_acts:
        lines.append(
            "| Date | Type | Name | Duration (min) | Distance (km) | Avg/Max HR | Load | Decoupling | Details |"
        )
        lines.append(
            "| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |"
        )
        for act in recorded_acts[:15]:
            hr_pair = (
                f"{_fmt_val(act['avg_hr'])}/{_fmt_val(act['max_hr'])}"
                if act.get("avg_hr") is not None
                else "-"
            )
            dec_str = (
                f"{act['aerobic_decoupling_pct']}%"
                if act.get("aerobic_decoupling_pct") is not None
                else "-"
            )
            name = str(act["name"]).replace("|", "/")
            details = str(act["strength_summary"]).replace("|", "/") or "-"
            lines.append(
                f"| {act['date']} | {act['type']} | {name} | {_fmt_val(act['duration_min'])} | {_fmt_val(act['distance_km'])} | {hr_pair} | {_fmt_val(act['training_load'])} | {dec_str} | {details} |"
            )
    else:
        lines.append("No recorded workouts available.")
    lines.append("")

    # Recent 15 Unrecorded Move IQ Activities
    lines.append("## Recent 15 Unrecorded Move IQ Activities")
    lines.append("")
    if auto_acts:
        lines.append(
            "| Date | Type | Duration (min) | Avg/Max HR | BB Diff | Intensity |"
        )
        lines.append(
            "| :--- | :--- | ---: | ---: | ---: | :--- |"
        )
        for act in auto_acts[:15]:
            hr_pair = (
                f"{_fmt_val(act['avg_hr'])}/{_fmt_val(act['max_hr'])}"
                if act.get("avg_hr") is not None
                else "-"
            )
            bb_str = _fmt_val(act.get("body_battery_diff"))
            mod_m = act.get("moderate_min") or 0
            vig_m = act.get("vigorous_min") or 0
            intensity = f"mod:{mod_m}m vig:{vig_m}m" if (mod_m or vig_m) else "-"
            lines.append(
                f"| {act['date']} | {act['type']} | {_fmt_val(act['duration_min'])} | {hr_pair} | {bb_str} | {intensity} |"
            )
    else:
        lines.append("No unrecorded Move IQ activities available.")
    lines.append("")

    # Activity Summary by Type
    lines.append("## Activity Summary by Type")
    lines.append("")
    if recorded_acts:
        ref_date = datetime.date.fromisoformat(activity_rows[0]["date"])
        cutoff_90 = (ref_date - datetime.timedelta(days=89)).isoformat()

        def _summarize_types(rows: list[dict[str, Any]]) -> list[tuple[str, int, float, float]]:
            agg: dict[str, list[float]] = {}
            for r in rows:
                t = str(r.get("type") or "unknown")
                bucket = agg.setdefault(t, [0.0, 0.0, 0.0])
                bucket[0] += 1.0
                bucket[1] += (_num(r.get("duration_min")) or 0.0) / 60.0
                bucket[2] += _num(r.get("distance_km")) or 0.0
            return sorted(
                [(k, int(v[0]), round(v[1], 1), round(v[2], 1)) for k, v in agg.items()],
                key=lambda item: (-item[1], -item[2]),
            )

        recent_rec = [r for r in recorded_acts if r["date"] >= cutoff_90]
        lines.append("### Recorded Workouts (Last 90 Days)")
        lines.append("")
        lines.append("| Type | Count | Total Hours | Total Distance (km) |")
        lines.append("| :--- | ---: | ---: | ---: |")
        for t, cnt, hrs, km in _summarize_types(recent_rec):
            lines.append(f"| {t} | {cnt} | {hrs:.1f} | {km:.1f} |")
        lines.append("")

        lines.append("### Recorded Workouts (All-Time)")
        lines.append("")
        lines.append("| Type | Count | Total Hours | Total Distance (km) |")
        lines.append("| :--- | ---: | ---: | ---: |")
        for t, cnt, hrs, km in _summarize_types(recorded_acts):
            lines.append(f"| {t} | {cnt} | {hrs:.1f} | {km:.1f} |")
        lines.append("")

    # Unrecorded / Auto-Detected Activity Summary
    lines.append("### Unrecorded / Auto-Detected Move IQ (Last 90 Days)")
    lines.append("")
    if auto_acts:
        ref_auto = datetime.date.fromisoformat(auto_acts[0]["date"])
        cutoff_auto = (ref_auto - datetime.timedelta(days=89)).isoformat()
        recent_auto = [r for r in auto_acts if r["date"] >= cutoff_auto]
        agg_auto: dict[str, list[float]] = {}
        hr_auto: dict[str, list[float]] = {}
        for r in recent_auto:
            t = str(r.get("type") or "other")
            b = agg_auto.setdefault(t, [0.0, 0.0, 0.0, 0.0])
            b[0] += 1.0
            b[1] += (_num(r.get("duration_min")) or 0.0) / 60.0
            b[2] += _num(r.get("moderate_min")) or 0.0
            b[3] += _num(r.get("vigorous_min")) or 0.0
            hr_v = _num(r.get("avg_hr"))
            if hr_v is not None:
                hr_auto.setdefault(t, []).append(hr_v)
        lines.append("| Type | Count | Total Hours | Avg HR | Moderate Min | Vigorous Min |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: |")
        for t, vals in sorted(agg_auto.items(), key=lambda kv: -kv[1][1]):
            hr_list = hr_auto.get(t, [])
            avg_hr_str = str(int(round(sum(hr_list) / len(hr_list)))) if hr_list else "-"
            lines.append(
                f"| {t} | {int(vals[0])} | {vals[1]:.1f} | {avg_hr_str} | {int(round(vals[2]))} | {int(round(vals[3]))} |"
            )
    else:
        lines.append("No unrecorded auto-detected activities found in the synced window.")
    lines.append("")

    # Personal Records & Gear
    if pr_rows or gear_rows:
        lines.append("## Personal Records & Gear")
        lines.append("")
        if pr_rows:
            lines.append("### Personal Records")
            lines.append("")
            lines.append("| Record | Value | Date | Activity |")
            lines.append("| :--- | ---: | :--- | :--- |")
            for pr in pr_rows:
                act_name = str(pr.get("activity_name") or "-").replace("|", "/")
                lines.append(
                    f"| {pr['label']} | {pr['formatted_value']} | {pr['date'] or '-'} | {act_name} |"
                )
            lines.append("")
        if gear_rows:
            lines.append("### Active Gear")
            lines.append("")
            lines.append("| Type | Brand / Name | Status | Activities | Distance (km) | Max (km) | Usage |")
            lines.append("| :--- | :--- | :--- | ---: | ---: | ---: | ---: |")
            for g in gear_rows:
                label = f"{g.get('brand', '')} {g.get('name', '')}".strip() or "-"
                usage = f"{g['usage_pct']}%" if g.get("usage_pct") is not None else "-"
                lines.append(
                    f"| {g['gear_type']} | {label} | {g['status']} | {_fmt_val(g['activities_linked'])} | {_fmt_val(g['distance_km'])} | {_fmt_val(g['max_distance_km'])} | {usage} |"
                )
            lines.append("")

    # Athlete Biometrics, Zones, Fitness Age & Lifetime Totals
    p_sum = profile_summary or {}
    hr_zones = hr_zone_rows or []
    pow_zones = power_zone_rows or []
    courses = course_rows or []
    badges = badge_rows or []
    benchmarks = benchmark_rows or []

    if p_sum or hr_zones or pow_zones:
        lines.append("## Athlete Biometrics, Zones & Lifetime Totals")
        lines.append("")
        bio_parts = []
        if p_sum.get("age") is not None:
            bio_parts.append(f"Age {p_sum['age']}")
        if p_sum.get("gender"):
            bio_parts.append(str(p_sum["gender"]))
        if p_sum.get("height_cm") is not None:
            bio_parts.append(f"Height {p_sum['height_cm']} cm")
        if bio_parts:
            lines.append(f"- Biometrics: {' | '.join(bio_parts)}")
        if p_sum.get("fitness_age") is not None:
            fa_line = (
                f"- Fitness Age: **{p_sum['fitness_age']}** "
                f"(chronological: {_fmt_val(p_sum.get('chronological_age'))}, "
                f"achievable: {_fmt_val(p_sum.get('achievable_fitness_age'))})"
            )
            comps = _as_dict(p_sum.get("fitness_age_components"))
            comp_notes: list[str] = []
            for cname, clabel, unit in (
                ("bodyFat", "body fat", "%"),
                ("vigorousDaysAvg", "vigorous days/wk", ""),
            ):
                cobj = _as_dict(comps.get(cname))
                if cobj.get("value") is not None and cobj.get("targetValue") is not None:
                    comp_notes.append(
                        f"{clabel} {round(float(cobj['value']), 1)}{unit} -> target {round(float(cobj['targetValue']), 1)}{unit}"
                    )
            if comp_notes:
                fa_line += f" | Targets: {'; '.join(comp_notes)}"
            lines.append(fa_line)
        if p_sum.get("lifetime_distance_km") is not None or p_sum.get("lifetime_steps") is not None:
            steps_val = p_sum.get("lifetime_steps")
            steps_fmt = f"{int(steps_val):,}" if steps_val is not None else "-"
            lines.append(
                f"- Lifetime Totals: {_fmt_val(p_sum.get('lifetime_distance_km'), ' km')} | {steps_fmt} steps | {_fmt_val(p_sum.get('lifetime_active_days'))} active days | {_fmt_val(p_sum.get('lifetime_goals_met_days'))} step goals met"
            )
        goals = p_sum.get("effective_goals") or []
        if goals:
            goal_str = ", ".join(
                f"{g.get('goalType')}: {g.get('goalValue')}" for g in goals if isinstance(g, dict)
            )
            if goal_str:
                lines.append(f"- Active Goals: {goal_str}")
        if p_sum.get("cycling_ftp") is not None:
            stale_note = " (stale)" if p_sum.get("cycling_ftp_stale") else ""
            lines.append(f"- Cycling FTP: {p_sum['cycling_ftp']} W{stale_note}")
        lines.append("")

        if hr_zones:
            lines.append("### Heart Rate Zones")
            lines.append("")
            lines.append("| Sport | Method | Max HR | LTHR | Z1 | Z2 | Z3 | Z4 | Z5 |")
            lines.append("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
            for z in hr_zones:
                lines.append(
                    f"| {z['sport']} | {z['training_method']} | {_fmt_val(z['max_hr'])} | {_fmt_val(z['lthr'])} | {_fmt_val(z['z1_floor'])} | {_fmt_val(z['z2_floor'])} | {_fmt_val(z['z3_floor'])} | {_fmt_val(z['z4_floor'])} | {_fmt_val(z['z5_floor'])} |"
                )
            lines.append("")

        if pow_zones:
            lines.append("### Power Zones")
            lines.append("")
            lines.append("| Sport | FTP (W) | Z1 | Z2 | Z3 | Z4 | Z5 | Z6 | Z7 |")
            lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
            for p in pow_zones:
                lines.append(
                    f"| {p['sport']} | {_fmt_val(p['ftp_watts'])} | {_fmt_val(p['z1_floor'])} | {_fmt_val(p['z2_floor'])} | {_fmt_val(p['z3_floor'])} | {_fmt_val(p['z4_floor'])} | {_fmt_val(p['z5_floor'])} | {_fmt_val(p['z6_floor'])} | {_fmt_val(p['z7_floor'])} |"
                )
            lines.append("")

    # Fastest Running Splits & Monthly Race Predictions
    fastest_splits = [b for b in benchmarks if b.get("category") == "fastest_splits_running"]
    monthly_preds = p_sum.get("race_predictions_monthly") or []
    if fastest_splits or monthly_preds:
        lines.append("## Benchmarks & Predictions Trend")
        lines.append("")
        if fastest_splits:
            road_splits = [r for r in fastest_splits if r.get("surface") == "road"]
            trail_splits = [r for r in fastest_splits if r.get("surface") == "trail"]
            other_splits = [r for r in fastest_splits if not r.get("surface")]

            def _render_best_table(title: str, rows_in: list[dict[str, Any]]) -> None:
                best_by_metric: dict[str, dict[str, Any]] = {}
                for row in rows_in:
                    m = str(row.get("metric") or "")
                    cur = best_by_metric.get(m)
                    if cur is None or (_num(row.get("value")) or 1e9) < (_num(cur.get("value")) or 1e9):
                        best_by_metric[m] = row
                if not best_by_metric:
                    return
                lines.append(title)
                lines.append("")
                lines.append("| Distance | Best Time | Date | Elev Gain (m) | Details |")
                lines.append("| :--- | ---: | :--- | ---: | :--- |")
                for row in best_by_metric.values():
                    lines.append(
                        f"| {row['metric']} | {_fmt_hms(row['value'])} | {row['date'] or '-'} | {_fmt_val(row.get('elevation_gain_m'))} | {row['details']} |"
                    )
                lines.append("")

            road_act_best = [b for b in benchmarks if b.get("category") == "road_activity_best"]
            trail_act_best = [b for b in benchmarks if b.get("category") == "trail_activity_best"]
            if road_splits or road_act_best:
                _render_best_table("### Fastest Road Running Splits & Efforts", road_splits + road_act_best)
            if trail_splits or trail_act_best:
                _render_best_table("### Fastest Trail Running Splits & Efforts", trail_splits + trail_act_best)
            if other_splits:
                _render_best_table("### Fastest Recorded Running Splits", other_splits)
        if monthly_preds:
            lines.append("### Monthly Race Predictions (Recent Months)")
            lines.append("")
            lines.append("| Month | 5K | 10K | Half Marathon | Marathon |")
            lines.append("| :--- | ---: | ---: | ---: | ---: |")
            for rp in monthly_preds[-6:]:
                lines.append(
                    f"| {str(rp.get('calendarDate') or '')[:10]} | `{_fmt_hms(rp.get('time5K'))}` | `{_fmt_hms(rp.get('time10K'))}` | `{_fmt_hms(rp.get('timeHalfMarathon'))}` | `{_fmt_hms(rp.get('timeMarathon'))}` |"
                )
            lines.append("")

    if courses:
        lines.append("## Saved Courses")
        lines.append("")
        lines.append("| Name | Type | Distance (km) | Elev Gain (m) | Elev Loss (m) |")
        lines.append("| :--- | :--- | ---: | ---: | ---: |")
        for c in courses[:15]:
            cname = str(c["name"]).replace("|", "/")
            lines.append(
                f"| {cname} | {c['activity_type']} | {_fmt_val(c['distance_km'])} | {_fmt_val(c['elevation_gain_m'])} | {_fmt_val(c['elevation_loss_m'])} |"
            )
        lines.append("")

    if badges:
        total_pts = sum(int(_num(b.get("points")) or 0) * int(_num(b.get("earned_count")) or 1) for b in badges)
        lines.append("## Earned Badges Summary")
        lines.append("")
        lines.append(f"- Total distinct badges: {len(badges)} (earned points: {total_pts})")
        lines.append("")
        lines.append("| Date | Badge | Points | Count |")
        lines.append("| :--- | :--- | ---: | ---: |")
        for b in badges[:10]:
            bname = str(b["name"]).replace("|", "/")
            lines.append(
                f"| {b['earned_date'] or '-'} | {bname} | {_fmt_val(b['points'])} | {_fmt_val(b['earned_count'])} |"
            )
        lines.append("")

    ann = recent_annotations or {}
    if any(ann.get(k) for k in ("manual_metrics", "daily_tags", "lab_results")):
        lines.append("## Sidecar Context & Annotations (`annotations.db`)")
        lines.append("")
        if ann.get("manual_metrics"):
            m0 = ann["manual_metrics"][0]
            lines.append(
                f"- Latest Waist Measurement ({m0['date']}): **{m0['waist_navel_cm']} cm** (WHtR: `{m0['whtr']}` at {m0['height_cm']} cm)"
            )
        if ann.get("daily_tags"):
            tag_preview = ", ".join(
                f"{t['date']} {t['category']}:{t['item']}"
                for t in ann["daily_tags"][:6]
            )
            lines.append(f"- Recent Interventions/Tags: {tag_preview}")
        if ann.get("lab_results"):
            lab_dates = sorted({str(r["draw_date"]) for r in ann["lab_results"]}, reverse=True)
            lines.append(f"- Logged Lab Panels: {', '.join(lab_dates[:5])} ({len(ann['lab_results'])} recent marker rows)")
        lines.append("")

    # Suggested Analysis Prompts for Gemini
    lines.extend(
        [
            "## Suggested Analysis Prompts for Gemini",
            "",
            "1. Review `daily_health.csv`, `weekly_summary.csv`, and `activities.csv` (both `recorded` and `auto_detected` sessions): identify what combination of sleep, HRV, and activity load maximizes my readiness.",
            "2. Check `activity_splits.csv` (including `aerobic_decoupling_pct`) and `strength_sets.csv` to evaluate my pacing durability and strength progression.",
            "3. Inspect `body_composition.csv` alongside `weekly_summary.csv` to identify what training and step volume best improves body fat % and muscle mass.",
            "4. Review the Automated Alerts section above and propose concrete adjustments for the next 2-4 weeks.",
            "",
        ]
    )

    return "\n".join(lines)


def generate_exports(
    data_dir: Path,
    skip_charts: bool = False,
    *,
    today: datetime.date | None = None,
) -> dict[str, Any]:
    """Build CSV exports, health_brief.md, manifest.json, charts atomically, and rebuild health.db."""
    raw_dir = data_dir / "raw"
    final_latest_dir = data_dir / "latest"
    staging_dir = Path(tempfile.mkdtemp(prefix=".latest.staging.", dir=str(data_dir)))
    old_latest_dir = data_dir / f".latest.old.{os.getpid()}"
    ensure_profile_context(data_dir)
    profile_context = _load_active_profile_context(data_dir)
    data_config = _load_data_config(data_dir)

    user_data = _read_json(raw_dir / "user_and_devices.json", default={}) or {}
    records_payload = _read_json(raw_dir / "records_and_gear.json", default={}) or {}
    athlete_payload = _read_json(raw_dir / "athlete_profile.json", default={}) or {}
    default_tz = _resolve_timezone(athlete_payload)

    # Daily health raw records
    daily_dir = raw_dir / "daily"
    daily_records: list[dict[str, Any]] = []
    partial_dates: set[str] = set()
    if daily_dir.is_dir():
        for path in sorted(daily_dir.glob("*.json")):
            rec = _read_json(path)
            if isinstance(rec, dict) and rec.get("date"):
                daily_records.append(rec)
    daily_records.sort(key=lambda r: str(r.get("date") or ""))

    ref_today = today or (
        datetime.date.today()
    )
    if daily_records:
        last_rec = daily_records[-1]
        last_sum = _as_dict(_as_dict(last_rec.get("daily_health")).get("summary"))
        dur_ms = _num(last_sum.get("durationInMilliseconds"))
        if dur_ms is not None and dur_ms < PARTIAL_DAY_DURATION_MS:
            partial_dates.add(str(last_rec.get("date")))

    # Recorded activities
    acts_payload = _read_json(raw_dir / "activities.json", default={}) or {}
    acts_map = acts_payload.get("activities") if isinstance(acts_payload, dict) else {}
    raw_activities = [
        v for v in (acts_map.values() if isinstance(acts_map, dict) else []) if isinstance(v, dict)
    ]

    # Detect stale/missing recent (14d) activity details for alert hygiene
    stale_activity_ids: list[str] = []
    details_dir = raw_dir / "activity_details"
    max_act_date_str = max(
        (str(a.get("startTimeLocal") or "")[:10] for a in raw_activities if a.get("startTimeLocal")),
        default="",
    )
    if max_act_date_str:
        try:
            inv_ref = datetime.date.fromisoformat(max_act_date_str)
            inv_cutoff = (inv_ref - datetime.timedelta(days=DETAIL_INVALIDATE_DAYS - 1)).isoformat()
            for act in raw_activities:
                aid = act.get("activityId")
                adate = str(act.get("startTimeLocal") or "")[:10]
                if aid is None or not adate or adate < inv_cutoff:
                    continue
                dp = details_dir / f"{aid}.json"
                if not dp.is_file():
                    stale_activity_ids.append(str(aid))
                    continue
                cached_d = _read_json(dp)
                if not isinstance(cached_d, dict):
                    stale_activity_ids.append(str(aid))
                    continue
                saved_fp = cached_d.get("_activity_fingerprint")
                if cached_d.get("incomplete") is True or (
                    "_activity_fingerprint" in cached_d
                    and saved_fp != _activity_fingerprint(act)
                ):
                    stale_activity_ids.append(str(aid))
        except ValueError:
            pass

    # Activity splits, strength sets, aerobic decoupling, weather, and strength metrics
    (
        split_rows,
        strength_rows,
        decoupling_by_id,
        weather_by_id,
        strength_metrics_by_id,
    ) = _flatten_activity_details(raw_dir, raw_activities, default_tz=default_tz)

    # Move IQ events (all raw events + non-overlapping unrecorded activity rows)
    auto_rows, auto_stats_by_date, all_move_iq_rows = _extract_unrecorded_auto_events(
        daily_records, raw_activities, default_tz=default_tz
    )

    recorded_rows = [
        _flatten_activity(
            act,
            decoupling_by_id,
            weather_by_id,
            strength_metrics_by_id=strength_metrics_by_id,
            default_tz=default_tz,
        )
        for act in raw_activities
    ]
    hist_by_date = _build_historical_daily_rows(raw_dir, default_tz=default_tz)
    per_day_rows = [
        _flatten_daily_record(rec, auto_stats_by_date, default_tz=default_tz)
        for rec in daily_records
    ]
    daily_rows = _merge_daily_rows(
        hist_by_date,
        per_day_rows,
        recorded_dates={str(r["date"]) for r in recorded_rows if r.get("date")},
    )
    activity_rows = recorded_rows + auto_rows
    activity_rows.sort(
        key=lambda r: (
            str(r.get("start_time_local") or ""),
            str(r.get("activity_id") or ""),
        ),
        reverse=True,
    )

    # Body composition: dedup 15-min clusters, classify context, prefer INDEX_SCALE & FASTED_MORNING
    sleep_end_by_date: dict[str, datetime.datetime] = {}
    for row in daily_rows:
        se_utc = _parse_utc_dt(row.get("sleep_end_utc"))
        if se_utc is not None:
            sleep_end_by_date[str(row["date"])] = se_utc
    act_intervals_utc = _recorded_intervals_utc(raw_activities, default_tz)

    body_payload = _read_json(raw_dir / "body_composition.json", default={}) or {}
    weigh_map = body_payload.get("weigh_ins") if isinstance(body_payload, dict) else {}
    raw_weigh_ins = [
        v for v in (weigh_map.values() if isinstance(weigh_map, dict) else []) if isinstance(v, dict)
    ]
    body_rows = _process_weigh_ins(
        raw_weigh_ins, default_tz, sleep_end_by_date, act_intervals_utc
    )
    _compute_fasted_weight_ewma(daily_rows, body_rows)

    # Weekly rollup (excludes partial day from cumulative daytime averages)
    weekly_rows = _build_weekly_summary(
        daily_rows,
        activity_rows,
        body_rows,
        ref_today=ref_today,
        partial_dates=partial_dates,
    )

    # Athlete profile benchmarks, zones, courses, badges
    (
        benchmark_rows,
        hr_zone_rows,
        power_zone_rows,
        course_rows,
        badge_rows,
        profile_summary,
    ) = _flatten_athlete_profile(athlete_payload, raw_activities=raw_activities)

    # Personal records & gear
    pr_rows, gear_rows, lt_summary = _flatten_records_and_gear(records_payload)
    alerts = _compute_alerts(
        daily_rows,
        activity_rows,
        gear_rows,
        hr_zone_rows=hr_zone_rows,
        config=data_config,
        stale_activity_ids=stale_activity_ids,
        ref_today=ref_today,
        partial_dates=partial_dates,
    )

    recent_annotations = load_recent_annotations(data_dir)
    brief = _build_health_brief(
        user_data=user_data,
        profile_context=profile_context,
        daily_records=daily_records,
        daily_rows=daily_rows,
        activity_rows=activity_rows,
        body_rows=body_rows,
        pr_rows=pr_rows,
        gear_rows=gear_rows,
        lt_summary=lt_summary,
        alerts=alerts,
        hr_zone_rows=hr_zone_rows,
        power_zone_rows=power_zone_rows,
        course_rows=course_rows,
        badge_rows=badge_rows,
        benchmark_rows=benchmark_rows,
        profile_summary=profile_summary,
        ref_today=ref_today,
        partial_dates=partial_dates,
        recent_annotations=recent_annotations,
    )

    complete_dates = [
        str(r["date"]) for r in daily_rows if not _is_row_partial(r, ref_today.isoformat(), partial_dates)
    ]
    latest_date_str = str(daily_rows[-1]["date"]) if daily_rows else None
    latest_complete_date = complete_dates[-1] if complete_dates else latest_date_str

    try:
        csv_specs: list[tuple[str, list[str], list[dict[str, Any]]]] = [
            ("activity_splits.csv", ACTIVITY_SPLITS_COLUMNS, split_rows),
            ("strength_sets.csv", STRENGTH_SETS_COLUMNS, strength_rows),
            ("move_iq_events.csv", MOVE_IQ_COLUMNS, all_move_iq_rows),
            ("daily_health.csv", DAILY_HEALTH_COLUMNS, daily_rows),
            ("activities.csv", ACTIVITIES_COLUMNS, activity_rows),
            ("body_composition.csv", BODY_COMPOSITION_COLUMNS, body_rows),
            ("weekly_summary.csv", WEEKLY_SUMMARY_COLUMNS, weekly_rows),
            ("fitness_benchmarks.csv", FITNESS_BENCHMARKS_COLUMNS, benchmark_rows),
        ]
        sidecar_tables: dict[str, list[dict[str, Any]]] = {}
        if data_config.get("export_annotations_csv", True):
            sidecar_tables = {
                name: rows
                for name, rows in load_recent_annotations(data_dir, limit=None).items()
                if rows
            }
        csv_specs += [(f"{name}.csv", list(rows[0]), rows) for name, rows in sidecar_tables.items()]
        for fname, cols, rows in csv_specs:
            _atomic_write_csv(staging_dir / fname, cols, rows)

        _atomic_write_text(staging_dir / "health_brief.md", brief)

        agents_src = data_dir / "AGENTS.md"
        if agents_src.is_file():
            _atomic_write_text(staging_dir / "AGENTS.md", agents_src.read_text(encoding="utf-8"))

        chart_paths: list[Path] = []
        if not skip_charts:
            chart_paths = generate_charts(data_dir, latest_dir=staging_dir)

        # Validate staging exports before swapping into latest/
        for fname, cols, _ in csv_specs:
            fpath = staging_dir / fname
            if not fpath.is_file():
                raise RuntimeError(f"Staging validation failed: missing {fname}")
            with fpath.open("r", encoding="utf-8", newline="") as handle:
                header = next(csv.reader(handle), None)
            if header != cols:
                raise RuntimeError(f"Staging validation failed: header mismatch in {fname}")
        if (daily_records or hist_by_date) and not daily_rows:
            raise RuntimeError("Staging validation failed: daily_health.csv is unexpectedly empty.")

        manifest = {
            "sync_utc": datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "latest_date": latest_date_str,
            "latest_complete_date": latest_complete_date,
            "git_sha": _git_short_sha(),
            "row_counts": {
                "daily_health": len(daily_rows),
                "activities": len(activity_rows),
                "recorded_activities": len(recorded_rows),
                "auto_detected_activities": len(auto_rows),
                "move_iq_events": len(all_move_iq_rows),
                "activity_splits": len(split_rows),
                "strength_sets": len(strength_rows),
                "fitness_benchmarks": len(benchmark_rows),
                "weekly_summary": len(weekly_rows),
                "body_composition": len(body_rows),
                **{name: len(rows) for name, rows in sidecar_tables.items()},
            },
            "charts": [p.name for p in chart_paths],
        }
        _atomic_write_json(staging_dir / "manifest.json", manifest)

        # Atomic swap staging_dir -> final_latest_dir
        if old_latest_dir.exists():
            shutil.rmtree(old_latest_dir)
        had_existing = final_latest_dir.exists()
        if had_existing:
            os.replace(final_latest_dir, old_latest_dir)
        try:
            os.replace(staging_dir, final_latest_dir)
        except BaseException:
            if had_existing and old_latest_dir.exists() and not final_latest_dir.exists():
                os.replace(old_latest_dir, final_latest_dir)
            raise
        if old_latest_dir.exists():
            shutil.rmtree(old_latest_dir)
    except BaseException:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    # Local SQLite DB (deterministically rebuilt from raw/ exports)
    build_health_db(
        data_dir,
        {
            "daily_health": (DAILY_HEALTH_COLUMNS, daily_rows),
            "activities": (ACTIVITIES_COLUMNS, activity_rows),
            "move_iq_events": (MOVE_IQ_COLUMNS, all_move_iq_rows),
            "body_composition": (BODY_COMPOSITION_COLUMNS, body_rows),
            "weekly_summary": (WEEKLY_SUMMARY_COLUMNS, weekly_rows),
            "activity_splits": (ACTIVITY_SPLITS_COLUMNS, split_rows),
            "strength_sets": (STRENGTH_SETS_COLUMNS, strength_rows),
            "fitness_benchmarks": (FITNESS_BENCHMARKS_COLUMNS, benchmark_rows),
            "personal_records": (PERSONAL_RECORD_COLUMNS, pr_rows),
            "gear": (GEAR_COLUMNS, gear_rows),
            "hr_zones": (HR_ZONES_COLUMNS, hr_zone_rows),
            "power_zones": (POWER_ZONES_COLUMNS, power_zone_rows),
            "courses": (COURSES_COLUMNS, course_rows),
            "earned_badges": (EARNED_BADGES_COLUMNS, badge_rows),
        },
    )

    return {
        "daily_count": len(daily_rows),
        "historical_daily_count": len(hist_by_date),
        "daily_start": daily_rows[0]["date"] if daily_rows else None,
        "daily_end": latest_date_str,
        "latest_complete_date": latest_complete_date,
        "activity_count": len(activity_rows),
        "recorded_activity_count": len(recorded_rows),
        "auto_activity_count": len(auto_rows),
        "move_iq_total_count": len(all_move_iq_rows),
        "split_count": len(split_rows),
        "strength_set_count": len(strength_rows),
        "benchmark_count": len(benchmark_rows),
        "weekly_count": len(weekly_rows),
        "body_count": len(body_rows),
        "chart_count": len(chart_paths),
        "manifest": manifest,
    }


async def sync_user_and_workouts(
    client: McpGarminClient, raw_dir: Path, delay: float
) -> None:
    """Refresh user/devices and saved workout library."""
    user_path = raw_dir / "user_and_devices.json"
    user_info = await client.call_tool("get_user_and_devices")
    _atomic_write_json(user_path, _fill_transient_gaps(user_info, _read_json(user_path)))

    workouts_path = raw_dir / "workouts.json"
    workouts: list[dict[str, Any]] = []
    start = 0
    page_size = 100
    had_gap = False
    while True:
        if start > 0 and delay > 0:
            await asyncio.sleep(delay)
        page = await client.call_tool("list_workouts", {"start": start, "limit": page_size})
        if _has_transient_gap(page):
            had_gap = True
            break
        items = [w for w in _as_list(page.get("workouts")) if isinstance(w, dict)]
        workouts.extend(items)
        if len(items) < page_size:
            break
        start += page_size
    if had_gap and workouts_path.is_file():
        logger.warning("Transient error fetching workouts; preserving cached workouts.json.")
    else:
        _atomic_write_json(workouts_path, {"workouts": workouts})


async def sync_records_and_gear(
    client: McpGarminClient, raw_dir: Path
) -> None:
    """Refresh personal records, gear mileage, lactate threshold, and goals."""
    rec_path = raw_dir / "records_and_gear.json"
    payload = await client.call_tool("get_records_and_gear")
    _atomic_write_json(rec_path, _fill_transient_gaps(payload, _read_json(rec_path)))


async def sync_athlete_profile(
    client: McpGarminClient, raw_dir: Path, today: datetime.date
) -> None:
    """Refresh biometrics, HR/power zones, Fitness Age, lifetime totals, courses, and badges."""
    prof_path = raw_dir / "athlete_profile.json"
    payload = await client.call_tool("get_athlete_profile", {"date": today.isoformat()})
    _atomic_write_json(prof_path, _fill_transient_gaps(payload, _read_json(prof_path)))


async def sync_historical_wellness(
    client: McpGarminClient,
    raw_dir: Path,
    full_history: bool,
    refresh_days: int,
    delay: float,
    today: datetime.date,
    force: bool = False,
) -> dict[str, int]:
    """Sync half-year historical wellness chunks (2017..present) and cache finalized chunks."""
    hist_dir = raw_dir / "historical_wellness"
    hist_dir.mkdir(parents=True, exist_ok=True)
    today_str = today.isoformat()
    finalize_cutoff = (today - datetime.timedelta(days=refresh_days)).isoformat()
    now_utc = datetime.datetime.now(datetime.UTC)

    chunks: list[tuple[str, str, str]] = []
    for year in range(today.year, HISTORICAL_START_YEAR - 1, -1):
        for half, (s_suffix, e_suffix) in (
            ("H2", ("07-01", "12-31")),
            ("H1", ("01-01", "06-30")),
        ):
            start_str = f"{year}-{s_suffix}"
            if start_str > today_str:
                continue
            end_str = min(f"{year}-{e_suffix}", today_str)
            chunks.append((f"{year}_{half}", start_str, end_str))

    fetched = 0
    skipped = 0
    for name, start_str, end_str in chunks:
        chunk_path = hist_dir / f"{name}.json"
        cached = _read_json(chunk_path)
        is_finalized_period = end_str < finalize_cutoff

        if not force and not full_history and isinstance(cached, dict):
            cached_complete = not cached.get("incomplete") and not _has_transient_gap(cached)
            if cached_complete:
                if cached.get("finalized") is True and is_finalized_period:
                    skipped += 1
                    continue
                fetched_at_str = str(cached.get("fetched_at") or "")
                if fetched_at_str:
                    try:
                        fetched_dt = datetime.datetime.strptime(
                            fetched_at_str, "%Y-%m-%dT%H:%M:%SZ"
                        ).replace(tzinfo=datetime.UTC)
                        if (now_utc - fetched_dt).days < 7:
                            skipped += 1
                            continue
                    except ValueError:
                        pass

        if fetched > 0 and delay > 0:
            await asyncio.sleep(delay)
        try:
            payload = await client.call_tool(
                "get_historical_wellness_range",
                {"start_date": start_str, "end_date": end_str},
            )
        except RateLimitError as exc:
            logger.warning(
                "Rate limited fetching historical wellness chunk %s (%s). Stopping early.",
                name,
                exc,
            )
            break

        has_gap = _has_transient_gap(payload)
        merged = _fill_transient_gaps(payload, cached)
        if has_gap:
            merged["fetched_at"] = (
                str(cached.get("fetched_at") or "") if isinstance(cached, dict) else ""
            )
            merged["finalized"] = False
            merged["incomplete"] = True
        else:
            merged["fetched_at"] = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
            merged["finalized"] = is_finalized_period
            merged.pop("incomplete", None)
        _atomic_write_json(chunk_path, merged)
        fetched += 1
        if fetched % 4 == 0:
            logger.info("Historical wellness sync progress: fetched=%d (at %s)", fetched, name)

    return {"fetched": fetched, "skipped": skipped}


async def sync_activities(
    client: McpGarminClient,
    raw_dir: Path,
    full: bool,
    delay: float,
    today: datetime.date,
) -> int:
    """Sync all activities initially, or incrementally until caught up."""
    acts_path = raw_dir / "activities.json"
    existing_payload = _read_json(acts_path, default={}) or {}
    existing_map: dict[str, dict[str, Any]] = {}
    if isinstance(existing_payload, dict) and isinstance(
        existing_payload.get("activities"), dict
    ):
        existing_map = {
            str(k): v
            for k, v in existing_payload["activities"].items()
            if isinstance(v, dict)
        }

    is_full = full or len(existing_map) == 0
    recent_cutoff = (today - datetime.timedelta(days=7)).isoformat()
    start = 0
    page_size = 100
    fetched_count = 0

    while True:
        if start > 0 and delay > 0:
            await asyncio.sleep(delay)
        page = await client.call_tool(
            "list_activities", {"start": start, "limit": page_size}
        )
        items = [a for a in _as_list(page.get("activities")) if isinstance(a, dict)]
        if not items:
            break

        all_known_and_old = True
        for act in items:
            act_id = act.get("activityId")
            if act_id is None:
                continue
            key = str(act_id)
            act_date = str(act.get("startTimeLocal") or "")[:10]
            if key not in existing_map or (act_date and act_date >= recent_cutoff):
                all_known_and_old = False
            existing_map[key] = act
            fetched_count += 1

        _atomic_write_json(acts_path, {"activities": existing_map})

        if len(items) < page_size:
            break
        if not is_full and all_known_and_old:
            break
        start += page_size

    return fetched_count


async def sync_activity_details(
    client: McpGarminClient,
    raw_dir: Path,
    detail_days: int,
    delay: float,
    force: bool,
    today: datetime.date,
) -> int:
    """Fetch and cache splits/exercise_sets for recent recorded activities."""
    if detail_days <= 0:
        return 0
    acts_payload = _read_json(raw_dir / "activities.json", default={}) or {}
    acts_map = acts_payload.get("activities") if isinstance(acts_payload, dict) else {}
    if not isinstance(acts_map, dict):
        return 0

    cutoff = (today - datetime.timedelta(days=detail_days - 1)).isoformat()
    invalidate_cutoff = (today - datetime.timedelta(days=DETAIL_INVALIDATE_DAYS - 1)).isoformat()
    details_dir = raw_dir / "activity_details"
    details_dir.mkdir(parents=True, exist_ok=True)

    candidates: list[tuple[str, int, dict[str, Any]]] = []
    for key, act in acts_map.items():
        if not isinstance(act, dict):
            continue
        act_date = str(act.get("startTimeLocal") or "")[:10]
        if act_date and act_date >= cutoff:
            try:
                candidates.append((act_date, int(key), act))
            except ValueError:
                continue
    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)

    fetched = 0
    for act_date, act_id, act in candidates:
        detail_path = details_dir / f"{act_id}.json"
        fp = _activity_fingerprint(act)
        cached_detail = _read_json(detail_path)
        if not force:
            if (
                isinstance(cached_detail, dict)
                and "weather" in cached_detail
                and not cached_detail.get("incomplete")
                and not _has_transient_gap(cached_detail)
                and not (
                    "_activity_fingerprint" in cached_detail
                    and cached_detail.get("_activity_fingerprint") is None
                )
            ):
                in_invalidate_win = act_date >= invalidate_cutoff
                cached_fp = cached_detail.get("_activity_fingerprint")
                if not in_invalidate_win or cached_fp == fp:
                    continue
        if fetched > 0 and delay > 0:
            await asyncio.sleep(delay)
        try:
            detail = await client.call_tool(
                "get_activity_details",
                {"activity_id": act_id, "include_timeseries": False},
            )
        except RateLimitError as exc:
            logger.warning(
                "Rate limited fetching activity details for %s (%s). Stopping detail fetch early.",
                act_id,
                exc,
            )
            break
        has_gap = _has_transient_gap(detail)
        merged = _fill_transient_gaps(detail, cached_detail)
        # No fingerprint on an incomplete fetch, so the next sync retries it.
        merged["_activity_fingerprint"] = None if has_gap else fp
        if has_gap:
            merged["incomplete"] = True
        else:
            merged.pop("incomplete", None)
        _atomic_write_json(detail_path, merged)
        fetched += 1
        if fetched % 15 == 0:
            logger.info("Activity details sync progress: fetched=%d", fetched)

    return fetched


def _extract_weigh_ins(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract weigh-in entries from get_body_and_hydration response."""
    entries: list[dict[str, Any]] = []
    bc = _as_dict(payload.get("body_composition"))
    for item in _as_list(bc.get("dateWeightList")):
        if isinstance(item, dict):
            entries.append(item)

    wi = _as_dict(payload.get("weigh_ins"))
    for summary in _as_list(wi.get("dailyWeightSummaries")):
        if not isinstance(summary, dict):
            continue
        latest_w = summary.get("latestWeight")
        if isinstance(latest_w, dict):
            entries.append(latest_w)
        all_metrics = summary.get("allWeightMetrics")
        if isinstance(all_metrics, list):
            entries.extend(m for m in all_metrics if isinstance(m, dict))
        if summary.get("calendarDate") and summary.get("weight") is not None:
            entries.append(summary)
    return entries


def _weigh_in_key(entry: dict[str, Any]) -> str | None:
    pk = entry.get("samplePk")
    if pk is not None:
        return str(pk)
    cdate = entry.get("calendarDate")
    if not cdate:
        return None
    ts = entry.get("timestampGMT") or entry.get("date") or ""
    return f"{cdate}_{ts}"


async def sync_body_composition(
    client: McpGarminClient,
    raw_dir: Path,
    full: bool,
    delay: float,
    today: datetime.date,
) -> int:
    """Sync full body composition in yearly chunks or incremental 30-day window."""
    body_path = raw_dir / "body_composition.json"
    existing_payload = _read_json(body_path, default={}) or {}
    weigh_map: dict[str, dict[str, Any]] = {}
    bp_list: list[dict[str, Any]] = []
    if isinstance(existing_payload, dict):
        if isinstance(existing_payload.get("weigh_ins"), dict):
            weigh_map = {
                str(k): v
                for k, v in existing_payload["weigh_ins"].items()
                if isinstance(v, dict)
            }
        if isinstance(existing_payload.get("blood_pressure"), list):
            bp_list = [
                b for b in existing_payload["blood_pressure"] if isinstance(b, dict)
            ]

    is_full = full or len(weigh_map) == 0
    if is_full:
        ranges: list[tuple[str, str]] = []
        for year in range(today.year, BODY_HISTORY_START_YEAR - 1, -1):
            start_str = f"{year}-01-01"
            end_str = today.isoformat() if year == today.year else f"{year}-12-31"
            ranges.append((start_str, end_str))
    else:
        start_str = (today - datetime.timedelta(days=30)).isoformat()
        ranges = [(start_str, today.isoformat())]

    merged_count = 0
    bp_seen = {json.dumps(item, sort_keys=True) for item in bp_list}

    for idx, (start_str, end_str) in enumerate(ranges):
        if idx > 0 and delay > 0:
            await asyncio.sleep(delay)
        resp = await client.call_tool(
            "get_body_and_hydration",
            {"start_date": start_str, "end_date": end_str},
        )
        for entry in _extract_weigh_ins(resp):
            key = _weigh_in_key(entry)
            if key:
                weigh_map[key] = entry
                merged_count += 1
        bp_section = _as_dict(resp.get("blood_pressure"))
        for item in _as_list(bp_section.get("measurementSummaries")):
            if isinstance(item, dict):
                sig = json.dumps(item, sort_keys=True)
                if sig not in bp_seen:
                    bp_seen.add(sig)
                    bp_list.append(item)

        _atomic_write_json(
            body_path, {"weigh_ins": weigh_map, "blood_pressure": bp_list}
        )

    return merged_count


def _build_date_list(
    today: datetime.date,
    daily_dir: Path,
    days: int | None,
    refresh_days: int,
    start_date: str | None,
    end_date: str | None,
) -> list[datetime.date]:
    """Resolve ordered list of dates to inspect (newest first)."""
    if end_date is not None and start_date is None:
        raise ValueError("--start-date is required when --end-date is provided.")

    if start_date is not None:
        start = datetime.date.fromisoformat(start_date)
        end = datetime.date.fromisoformat(end_date) if end_date else today
        if start > end:
            raise ValueError("start_date must not be after end_date.")
        span = (end - start).days + 1
        return [end - datetime.timedelta(days=i) for i in range(span)]

    if days is not None:
        if days < 1:
            raise ValueError("--days must be >= 1.")
        target_days = days
    else:
        has_cached = daily_dir.is_dir() and any(daily_dir.glob("*.json"))
        target_days = refresh_days if has_cached else DEFAULT_INITIAL_DAYS

    base_dates = [today - datetime.timedelta(days=i) for i in range(target_days)]
    seen = set(base_dates)
    extra_dates: list[datetime.date] = []
    if daily_dir.is_dir():
        finalize_cutoff = today - datetime.timedelta(days=refresh_days)
        for path in sorted(daily_dir.glob("*.json"), reverse=True):
            try:
                day = datetime.date.fromisoformat(path.stem)
            except ValueError:
                continue
            if day > today or day in seen:
                continue
            rec = _read_json(path)
            if not isinstance(rec, dict):
                continue
            needs_retry = (
                rec.get("incomplete") is True
                or _has_transient_gap(rec)
                or (days is None and day <= finalize_cutoff and rec.get("finalized") is False)
            )
            if needs_retry:
                extra_dates.append(day)
                seen.add(day)
    return base_dates + extra_dates


async def sync_daily_records(
    client: McpGarminClient,
    raw_dir: Path,
    today: datetime.date,
    dates: list[datetime.date],
    refresh_days: int,
    delay: float,
    force: bool,
    skip_auto_events: bool = False,
) -> dict[str, Any]:
    """Fetch/cache daily metrics and selectively backfill Move IQ events on older cached days."""
    daily_dir = raw_dir / "daily"
    daily_dir.mkdir(parents=True, exist_ok=True)
    finalize_cutoff = today - datetime.timedelta(days=refresh_days)

    fetched = 0
    backfilled_events = 0
    skipped = 0
    rate_limited = False

    for idx, day in enumerate(dates):
        day_str = day.isoformat()
        day_path = daily_dir / f"{day_str}.json"
        cached = _read_json(day_path)

        is_finalized_cached = (
            not force
            and isinstance(cached, dict)
            and day <= finalize_cutoff
            and cached.get("finalized") is True
            and not cached.get("incomplete")
            and not _has_transient_gap(cached)
        )

        if is_finalized_cached:
            dh = cached.get("daily_health")
            sh = cached.get("sleep_and_hrv")
            events_val = dh.get("auto_detected_events") if isinstance(dh, dict) else None
            needs_enrich_backfill = isinstance(events_val, list) and any(
                isinstance(ev, dict) and not ev.get("hr_enriched")
                for ev in events_val
            )
            needs_auto_backfill = (
                not skip_auto_events
                and isinstance(dh, dict)
                and ("auto_detected_events" not in dh or needs_enrich_backfill)
            )
            sleep_obj = _as_dict(_as_dict(sh).get("sleep")) if isinstance(sh, dict) else {}
            sleep_dto = _as_dict(sleep_obj.get("dailySleepDTO"))
            needs_sleep_hr_backfill = (
                not skip_auto_events
                and (_num(sleep_dto.get("sleepTimeSeconds")) or 0.0) > 0.0
                and isinstance(sleep_obj.get("sleepHeartRate"), str)
            )
            if not needs_auto_backfill and not needs_sleep_hr_backfill:
                skipped += 1
                continue

            if (fetched + backfilled_events) > 0 and delay > 0:
                await asyncio.sleep(delay)
            try:
                if needs_auto_backfill:
                    ev_resp = await client.call_tool(
                        "get_auto_detected_activities",
                        {"date": day_str, "enrich": True},
                    )
                    if _has_transient_gap(ev_resp):
                        cached["finalized"] = False
                        cached["incomplete"] = True
                    else:
                        dh["auto_detected_events"] = ev_resp.get("events")
                if needs_sleep_hr_backfill:
                    new_sh = await client.call_tool(
                        "get_sleep_and_hrv",
                        {"date": day_str, "include_timeseries": True},
                    )
                    if _has_transient_gap(new_sh):
                        cached["finalized"] = False
                        cached["incomplete"] = True
                    cached["sleep_and_hrv"] = _fill_transient_gaps(
                        new_sh, cached.get("sleep_and_hrv")
                    )
            except RateLimitError as exc:
                logger.warning(
                    "Rate limit persisted backfilling cached day %s (%s). Stopping early.",
                    day_str,
                    exc,
                )
                rate_limited = True
                break
            _atomic_write_json(day_path, cached)
            backfilled_events += 1
            if backfilled_events % 20 == 0:
                logger.info(
                    "Cached day backfill progress: backfilled=%d (at %s)",
                    backfilled_events,
                    day_str,
                )
            continue

        if (fetched + backfilled_events) > 0 and delay > 0:
            await asyncio.sleep(delay)

        try:
            daily_health = await client.call_tool(
                "get_daily_health", {"date": day_str, "include_timeseries": False}
            )
            sleep_hrv = await client.call_tool(
                "get_sleep_and_hrv", {"date": day_str, "include_timeseries": True}
            )
            training = await client.call_tool(
                "get_training_metrics", {"date": day_str}
            )
        except RateLimitError as exc:
            logger.warning(
                "Rate limit persisted on %s (%s). Stopping daily fetch early; cached days remain saved.",
                day_str,
                exc,
            )
            rate_limited = True
            break

        record = {
            "date": day_str,
            "fetched_at": datetime.datetime.now(datetime.UTC).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "finalized": day <= finalize_cutoff,
            "daily_health": daily_health,
            "sleep_and_hrv": sleep_hrv,
            "training_metrics": training,
        }
        has_gap = _has_transient_gap(record)
        merged = _fill_transient_gaps(record, cached)
        if has_gap:
            logger.warning("Incomplete fetch for %s; a later sync will retry it.", day_str)
            merged["finalized"] = False
            merged["incomplete"] = True
        else:
            merged["finalized"] = day <= finalize_cutoff
            merged.pop("incomplete", None)
        _atomic_write_json(day_path, merged)
        fetched += 1
        if fetched % 15 == 0 or idx == len(dates) - 1:
            logger.info(
                "Daily sync progress: fetched=%d, backfilled_events=%d, skipped=%d (at %s)",
                fetched,
                backfilled_events,
                skipped,
                day_str,
            )

    return {
        "fetched": fetched,
        "backfilled_events": backfilled_events,
        "skipped": skipped,
        "rate_limited": rate_limited,
    }


async def run_sync(args: argparse.Namespace, *, client: Any | None = None) -> int:
    """Run the sync pipeline, refusing to overlap another sync of the same data directory."""
    data_dir = Path(args.data_dir).expanduser().resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    with (data_dir / ".sync.lock").open("a", encoding="utf-8") as lock:
        if fcntl is not None:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(f"Another sync is already running for {data_dir}.") from exc
        return await _run_sync_locked(args, client=client)


async def _run_sync_locked(args: argparse.Namespace, *, client: Any | None = None) -> int:
    """Execute the full or incremental Garmin sync and export pipeline."""
    data_dir = Path(args.data_dir).expanduser().resolve()
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    today = datetime.date.today()

    if args.export_only:
        summary = generate_exports(data_dir, skip_charts=args.no_charts, today=today)
        print(
            f"[OK] Regenerated exports in {data_dir / 'latest'} "
            f"(daily={summary['daily_count']}, recorded={summary['recorded_activity_count']}, "
            f"auto={summary['auto_activity_count']}, splits={summary['split_count']}, "
            f"sets={summary['strength_set_count']}, weigh_ins={summary['body_count']}, "
            f"charts={summary['chart_count']})"
        )
        return 0

    dates = _build_date_list(
        today=today,
        daily_dir=raw_dir / "daily",
        days=args.days,
        refresh_days=args.refresh_days,
        start_date=args.start_date,
        end_date=args.end_date,
    )

    daily_stats = {
        "fetched": 0,
        "backfilled_events": 0,
        "skipped": 0,
        "rate_limited": False,
    }
    activities_fetched = 0
    details_fetched = 0
    body_merged = 0
    hist_stats = {"fetched": 0, "skipped": 0}
    fatal_rate_limit = False

    client_cm = client if client is not None else McpGarminClient(token_dir=args.token_dir)
    async with client_cm as active_client:
        try:
            await sync_user_and_workouts(active_client, raw_dir, delay=args.delay)
            await sync_records_and_gear(active_client, raw_dir)
            await sync_athlete_profile(active_client, raw_dir, today=today)
            activities_fetched = await sync_activities(
                active_client,
                raw_dir,
                full=args.full_activities,
                delay=args.delay,
                today=today,
            )
            details_fetched = await sync_activity_details(
                active_client,
                raw_dir,
                detail_days=args.detail_days,
                delay=args.delay,
                force=args.force,
                today=today,
            )
            body_merged = await sync_body_composition(
                active_client,
                raw_dir,
                full=args.full_body,
                delay=args.delay,
                today=today,
            )
            hist_stats = await sync_historical_wellness(
                active_client,
                raw_dir,
                full_history=args.full_history,
                refresh_days=args.refresh_days,
                delay=args.delay,
                today=today,
                force=args.force,
            )
            daily_stats = await sync_daily_records(
                active_client,
                raw_dir,
                today=today,
                dates=dates,
                refresh_days=args.refresh_days,
                delay=args.delay,
                force=args.force,
                skip_auto_events=args.skip_auto_events,
            )
        except RateLimitError as exc:
            logger.warning("Rate limited during sync: %s", exc)
            fatal_rate_limit = True

    # Worker threads keep the MCP server responsive during exports and uploads.
    export_summary = await anyio.to_thread.run_sync(
        lambda: generate_exports(data_dir, skip_charts=args.no_charts, today=today)
    )

    gdrive_summary: dict[str, Any] | None = None
    if args.gdrive_folder:
        token_path = Path(args.gdrive_token_file).expanduser() if args.gdrive_token_file else None
        gdrive_summary = await anyio.to_thread.run_sync(
            lambda: upload_dir_to_gdrive(
                data_dir / "latest",
                folder_name=args.gdrive_folder,
                token_file=token_path,
            )
        )
    if args.gdrive_remote:
        await anyio.to_thread.run_sync(
            sync_dir_with_rclone, data_dir / "latest", args.gdrive_remote
        )

    state = {
        "last_sync_utc": datetime.datetime.now(datetime.UTC).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "data_dir": str(data_dir),
        "last_run": {
            "activities_processed": activities_fetched,
            "activity_details_fetched": details_fetched,
            "weigh_ins_processed": body_merged,
            "historical_chunks_fetched": hist_stats["fetched"],
            "historical_chunks_skipped": hist_stats["skipped"],
            "daily_fetched": daily_stats["fetched"],
            "auto_events_backfilled": daily_stats["backfilled_events"],
            "daily_skipped": daily_stats["skipped"],
            "rate_limited": daily_stats["rate_limited"] or fatal_rate_limit,
            "gdrive_upload": gdrive_summary,
        },
        "exports": export_summary,
    }
    _atomic_write_json(data_dir / "state.json", state)

    (data_dir / "last_error.log").unlink(missing_ok=True)

    print(
        f"[OK] Sync complete in {data_dir / 'latest'}: "
        f"daily={export_summary['daily_count']} (hist_chunks={hist_stats['fetched']}, "
        f"fetched={daily_stats['fetched']}, auto_backfilled={daily_stats['backfilled_events']}, "
        f"skipped={daily_stats['skipped']}), "
        f"recorded={export_summary['recorded_activity_count']}, "
        f"auto_detected={export_summary['auto_activity_count']}, "
        f"splits={export_summary['split_count']}, "
        f"sets={export_summary['strength_set_count']}, "
        f"benchmarks={export_summary['benchmark_count']}, "
        f"weigh_ins={export_summary['body_count']}, "
        f"charts={export_summary['chart_count']}"
    )

    if (
        (daily_stats["rate_limited"] or fatal_rate_limit)
        and daily_stats["fetched"] == 0
        and daily_stats["backfilled_events"] == 0
        and activities_fetched == 0
    ):
        return 2
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="garmin-mcp-sync",
        description="Sync Garmin Connect health data via garmin-mcp and generate Gemini-ready exports, SQLite DB, and charts.",
    )
    parser.add_argument(
        "--data-dir",
        default=os.environ.get("GARMIN_DATA_DIR") or DEFAULT_DATA_DIR,
        help=f"Target data directory (default: {DEFAULT_DATA_DIR}).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help=f"Number of daily health days to check/fetch (default: {DEFAULT_INITIAL_DAYS} on first sync, else --refresh-days).",
    )
    parser.add_argument(
        "--refresh-days",
        type=int,
        default=DEFAULT_REFRESH_DAYS,
        help=f"Recent days to always re-fetch before finalizing (default: {DEFAULT_REFRESH_DAYS}).",
    )
    parser.add_argument(
        "--detail-days",
        type=int,
        default=DEFAULT_DETAIL_DAYS,
        help=f"Fetch activity splits & strength sets for recorded workouts in the last N days (default: {DEFAULT_DETAIL_DAYS}, 0 disables).",
    )
    parser.add_argument("--start-date", help="Explicit start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", help="Explicit end date (YYYY-MM-DD).")
    parser.add_argument(
        "--full-activities",
        action="store_true",
        help="Re-paginate all activities from Garmin Connect.",
    )
    parser.add_argument(
        "--full-body",
        action="store_true",
        help="Re-fetch full body composition history in yearly chunks.",
    )
    parser.add_argument(
        "--full-history",
        action="store_true",
        help="Re-fetch all multi-year historical wellness range chunks (2017-present).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_DELAY_SECONDS,
        help=f"Seconds to pause between API requests (default: {DEFAULT_DELAY_SECONDS}).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-fetch even finalized cached daily records and activity details.",
    )
    parser.add_argument(
        "--skip-auto-events",
        action="store_true",
        help="Skip backfilling Move IQ auto-detected events on already-finalized cached days.",
    )
    parser.add_argument(
        "--no-charts",
        action="store_true",
        help="Skip generating PNG trend charts under latest/charts/.",
    )
    parser.add_argument(
        "--export-only",
        action="store_true",
        help="Regenerate latest/ exports, health.db, and charts from cached raw/ files without calling Garmin.",
    )
    parser.add_argument(
        "--token-dir",
        help="Override GARMIN_TOKEN_DIR passed to the garmin-mcp server.",
    )
    parser.add_argument(
        "--gdrive-folder",
        help="Optional Google Drive folder name to upload latest/ exports to after sync.",
    )
    parser.add_argument(
        "--gdrive-token-file",
        help="Override Google Drive OAuth token file path.",
    )
    parser.add_argument(
        "--gdrive-remote",
        help="Optional rclone remote destination (e.g. gdrive:GarminHealth) to copy latest/ exports to.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for garmin-mcp-sync."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        stream=sys.stderr,
    )
    parser = build_parser()
    args = parser.parse_args(argv)
    data_dir = Path(args.data_dir).expanduser().resolve()
    try:
        return asyncio.run(run_sync(args))
    except (ValueError, RuntimeError, OSError) as exc:
        msg = str(exc)
        try:
            ts = datetime.datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
            _atomic_write_text(data_dir / "last_error.log", f"[{ts}] {msg}\n")
        except OSError:
            pass
        print(f"[ERROR] {msg}", file=sys.stderr)
        lower = msg.lower()
        if "garmin-mcp-login" in lower or "session expired" in lower or "tokens not found" in lower:
            return 3
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
