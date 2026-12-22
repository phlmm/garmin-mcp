from __future__ import annotations

import argparse
import csv
import datetime
import os
import re
import sys
from pathlib import Path
from typing import Any

from garminconnect import (
    GarminConnectAuthenticationError,
    GarminConnectConnectionError,
    GarminConnectTooManyRequestsError,
)

from garmin_mcp import auth

DEFAULT_DATA_DIR = "~/garmin-health-data"
DEFAULT_LIST_DAYS = 30
DEFAULT_MIN_MINUTES = 15


def _detect_local_timezone() -> str:
    """Best-effort detection of local IANA timezone name."""
    tz_env = (os.environ.get("TZ") or "").strip().lstrip(":")
    if tz_env and "/" in tz_env:
        return tz_env
    localtime = Path("/etc/localtime")
    if localtime.is_symlink():
        target = str(localtime.resolve())
        marker = "/zoneinfo/"
        if marker in target:
            return target.split(marker, 1)[1]
    return "UTC"


def _load_auto_activities(data_dir: Path) -> list[dict[str, str]]:
    csv_path = data_dir / "latest" / "activities.csv"
    if not csv_path.is_file():
        raise RuntimeError(
            f"Activities export not found at {csv_path}. Run 'garmin-mcp-sync' first."
        )
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    return [row for row in rows if row.get("source") == "auto_detected"]


def _to_float(val: str | None) -> float:
    if val is None or not val.strip():
        return 0.0
    try:
        return float(val)
    except ValueError:
        return 0.0


def list_candidates(
    rows: list[dict[str, str]],
    *,
    days: int,
    min_minutes: int,
    type_filter: str | None,
    today: datetime.date | None = None,
) -> list[dict[str, str]]:
    """Filter auto-detected activities by recency, minimum duration, and type."""
    ref_today = today or datetime.date.today()
    cutoff = (ref_today - datetime.timedelta(days=max(days - 1, 0))).isoformat()
    clean_type = type_filter.strip().lower() if type_filter and type_filter.strip() else None

    matches: list[dict[str, str]] = []
    for row in rows:
        date_str = row.get("date") or ""
        dur_min = _to_float(row.get("duration_min"))
        row_type = (row.get("type") or "").strip().lower()
        if date_str < cutoff:
            continue
        if dur_min < min_minutes:
            continue
        if clean_type and row_type != clean_type:
            continue
        matches.append(row)
    return matches


def _format_garmin_start(start_time_local: str) -> str:
    clean = start_time_local.strip().replace(" ", "T")
    clean = re.sub(r"(?:Z|[+-]\d{2}:\d{2})$", "", clean)
    if len(clean) == 19:
        return f"{clean}.000"
    return clean


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="garmin-mcp-promote",
        description="Inspect unrecorded Move IQ activities and optionally promote one to a manual Garmin Connect activity.",
    )
    parser.add_argument(
        "--data-dir",
        default=os.environ.get("GARMIN_DATA_DIR") or DEFAULT_DATA_DIR,
        help=f"Data directory containing latest/activities.csv (default: {DEFAULT_DATA_DIR}).",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List unrecorded Move IQ candidate activities (default when --id is omitted).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=DEFAULT_LIST_DAYS,
        help=f"Lookback days when listing candidates (default: {DEFAULT_LIST_DAYS}).",
    )
    parser.add_argument(
        "--min-minutes",
        type=int,
        default=DEFAULT_MIN_MINUTES,
        help=f"Minimum duration in minutes when listing candidates (default: {DEFAULT_MIN_MINUTES}).",
    )
    parser.add_argument(
        "--type",
        dest="activity_type",
        help="Filter by type when listing, or override Garmin type_key when promoting with --id.",
    )
    parser.add_argument(
        "--id",
        dest="activity_id",
        help="Specific auto_... activity_id from activities.csv to promote.",
    )
    parser.add_argument(
        "--name",
        help="Custom activity title when promoting (defaults to activities.csv name).",
    )
    parser.add_argument(
        "--distance-km",
        type=float,
        default=0.0,
        help="Distance in kilometers to record when promoting (default: 0.0).",
    )
    parser.add_argument(
        "--timezone",
        default=_detect_local_timezone(),
        help="IANA timezone name (default: detected local timezone).",
    )
    parser.add_argument(
        "--token-dir",
        help="Override GARMIN_TOKEN_DIR for Garmin authentication.",
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Actually create the activity in Garmin Connect (without this, runs in dry-run mode).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for inspecting or selectively promoting Move IQ activities."""
    parser = build_parser()
    args = parser.parse_args(argv)
    data_dir = Path(args.data_dir).expanduser().resolve()

    try:
        auto_rows = _load_auto_activities(data_dir)
        if not args.activity_id or args.list:
            candidates = list_candidates(
                auto_rows,
                days=args.days,
                min_minutes=args.min_minutes,
                type_filter=args.activity_type,
            )
            if not candidates:
                print(
                    f"No unrecorded Move IQ candidates found in the last {args.days} days (>= {args.min_minutes} min)."
                )
                return 0
            print(
                f"Unrecorded Move IQ candidates (last {args.days} days, >= {args.min_minutes} min): {len(candidates)}"
            )
            for row in candidates:
                hr = (
                    f"{row['avg_hr']}/{row['max_hr']} bpm"
                    if row.get("avg_hr")
                    else "- bpm"
                )
                bb = row.get("body_battery_diff") or "-"
                print(
                    f"  {row['activity_id']} | {row['start_time_local']} | "
                    f"{row['type']} | {row['duration_min']} min | HR {hr} | BB {bb}"
                )
            return 0

        matches = [r for r in auto_rows if r.get("activity_id") == args.activity_id]
        if not matches:
            raise ValueError(
                f"Auto-detected activity '{args.activity_id}' not found in {data_dir / 'latest' / 'activities.csv'}."
            )
        target = matches[0]
        type_key = (args.activity_type or target.get("type") or "other").strip()
        act_name = (args.name or target.get("name") or f"Manual {type_key}").strip()
        duration_min = max(1, int(round(_to_float(target.get("duration_min")))))
        start_dt = _format_garmin_start(target.get("start_time_local") or "")

        if not args.confirm:
            print(
                "[DRY-RUN] Would create private Garmin Connect activity:\n"
                f"  source_id:    {args.activity_id}\n"
                f"  start_local:  {start_dt}\n"
                f"  timezone:     {args.timezone}\n"
                f"  type_key:     {type_key}\n"
                f"  name:         {act_name}\n"
                f"  duration_min: {duration_min}\n"
                f"  distance_km:  {args.distance_km}\n"
                "Re-run with --confirm to push this activity to Garmin Connect."
            )
            return 0

        session_obj = (
            auth.GarminSession(token_dir_override=args.token_dir)
            if args.token_dir
            else auth.session
        )
        created = session_obj.call(
            lambda client: client.create_manual_activity(
                start_datetime=start_dt,
                time_zone=args.timezone,
                type_key=type_key,
                distance_km=args.distance_km,
                duration_min=duration_min,
                activity_name=act_name,
            )
        )
        new_id = created.get("activityId") if isinstance(created, dict) else created
        print(
            f"[OK] Created private Garmin activity (id={new_id}): {act_name} ({type_key}, {duration_min} min at {start_dt})"
        )
        return 0
    except (
        ValueError,
        RuntimeError,
        GarminConnectAuthenticationError,
        GarminConnectConnectionError,
        GarminConnectTooManyRequestsError,
    ) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
