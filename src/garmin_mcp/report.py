from __future__ import annotations

import argparse
import csv
import datetime
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

DEFAULT_DATA_DIR = "~/garmin-health-data"
RUNNING_TYPES = frozenset({"running", "trail_running", "treadmill_running"})


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _to_float(val: str | None) -> float | None:
    if val is None or val.strip() == "":
        return None
    try:
        return float(val)
    except ValueError:
        return None


def _to_date(val: str | None) -> datetime.date | None:
    if not val or len(val) < 10:
        return None
    try:
        return datetime.date.fromisoformat(val[:10])
    except ValueError:
        return None


def _save_fig_atomic(fig: Any, out_path: Path) -> None:
    """Save a matplotlib figure atomically via a temporary PNG file."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{out_path.name}.", suffix=".tmp.png", dir=str(out_path.parent)
    )
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        fig.savefig(tmp_path, dpi=140, bbox_inches="tight")
        os.replace(tmp_path, out_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        plt.close(fig)


def _format_date_axis(ax: Any) -> None:
    locator = mdates.AutoDateLocator(minticks=4, maxticks=8)
    ax.xaxis.set_major_locator(locator)
    ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    ax.grid(True, linestyle="--", alpha=0.35)


def _plot_recovery_90d(
    daily_rows: list[dict[str, str]], charts_dir: Path
) -> Path | None:
    recent = daily_rows[-90:]
    parsed: list[tuple[datetime.date, dict[str, str]]] = []
    for row in recent:
        d = _to_date(row.get("date"))
        if d is not None:
            parsed.append((d, row))
    if len(parsed) < 2:
        return None

    dates = [d for d, _ in parsed]
    hrv = [_to_float(r.get("hrv_last_night_ms")) for _, r in parsed]
    hrv_7d = [_to_float(r.get("hrv_weekly_avg_ms")) for _, r in parsed]
    hrv_low = [_to_float(r.get("hrv_baseline_low")) for _, r in parsed]
    hrv_high = [_to_float(r.get("hrv_baseline_high")) for _, r in parsed]
    rhr = [
        None
        if "PROVISIONAL_RHR" in (r.get("data_quality_flags") or "")
        else _to_float(r.get("resting_hr"))
        for _, r in parsed
    ]
    rhr_7d = [_to_float(r.get("rhr_7d_avg")) for _, r in parsed]
    sleep_h = [_to_float(r.get("sleep_hours")) for _, r in parsed]
    bb_wake = [_to_float(r.get("body_battery_wake")) for _, r in parsed]

    fig, axes = plt.subplots(3, 1, figsize=(11, 9), sharex=True)

    # Panel 1: HRV
    ax0 = axes[0]
    band_idx = [
        i
        for i, (lo, hi) in enumerate(zip(hrv_low, hrv_high, strict=False))
        if lo is not None and hi is not None
    ]
    if band_idx:
        ax0.fill_between(
            [dates[i] for i in band_idx],
            [hrv_low[i] for i in band_idx],  # type: ignore[misc]
            [hrv_high[i] for i in band_idx],  # type: ignore[misc]
            color="#a7f3d0",
            alpha=0.45,
            label="Balanced baseline",
        )
    hrv_pts = [(d, v) for d, v in zip(dates, hrv, strict=False) if v is not None]
    if hrv_pts:
        ax0.plot(
            [p[0] for p in hrv_pts],
            [p[1] for p in hrv_pts],
            color="#059669",
            marker="o",
            markersize=3,
            linewidth=1.1,
            label="Overnight HRV (ms)",
        )
    hrv7_pts = [(d, v) for d, v in zip(dates, hrv_7d, strict=False) if v is not None]
    if hrv7_pts:
        ax0.plot(
            [p[0] for p in hrv7_pts],
            [p[1] for p in hrv7_pts],
            color="#065f46",
            linewidth=2.0,
            label="HRV 7d avg",
        )
    ax0.set_ylabel("HRV (ms)")
    ax0.set_title("Recovery Trends (Last 90 Days)")
    ax0.legend(loc="upper left", fontsize=8)
    _format_date_axis(ax0)

    # Panel 2: Resting HR
    ax1 = axes[1]
    rhr_pts = [(d, v) for d, v in zip(dates, rhr, strict=False) if v is not None]
    if rhr_pts:
        ax1.plot(
            [p[0] for p in rhr_pts],
            [p[1] for p in rhr_pts],
            color="#ef4444",
            alpha=0.65,
            linewidth=1.1,
            label="Resting HR (bpm)",
        )
    rhr7_pts = [(d, v) for d, v in zip(dates, rhr_7d, strict=False) if v is not None]
    if rhr7_pts:
        ax1.plot(
            [p[0] for p in rhr7_pts],
            [p[1] for p in rhr7_pts],
            color="#991b1b",
            linewidth=2.0,
            label="RHR 7d avg",
        )
    ax1.set_ylabel("Resting HR (bpm)")
    ax1.legend(loc="upper left", fontsize=8)
    _format_date_axis(ax1)

    # Panel 3: Sleep + Body Battery Wake
    ax2 = axes[2]
    sleep_pts = [(d, v) for d, v in zip(dates, sleep_h, strict=False) if v is not None]
    if sleep_pts:
        ax2.bar(
            [p[0] for p in sleep_pts],
            [p[1] for p in sleep_pts],
            color="#60a5fa",
            alpha=0.65,
            width=0.7,
            label="Sleep (hours)",
        )
    ax2.set_ylabel("Sleep (h)")
    ax2.set_ylim(0, max([p[1] for p in sleep_pts], default=9.0) + 1.5)
    _format_date_axis(ax2)

    bb_pts = [(d, v) for d, v in zip(dates, bb_wake, strict=False) if v is not None]
    if bb_pts:
        ax2b = ax2.twinx()
        ax2b.plot(
            [p[0] for p in bb_pts],
            [p[1] for p in bb_pts],
            color="#f59e0b",
            linewidth=1.8,
            label="Body Battery Wake",
        )
        ax2b.set_ylabel("Body Battery Wake")
        ax2b.set_ylim(0, 105)
        h1, l1 = ax2.get_legend_handles_labels()
        h2, l2 = ax2b.get_legend_handles_labels()
        ax2.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=8)
    else:
        ax2.legend(loc="upper left", fontsize=8)

    out_path = charts_dir / "recovery_trends_90d.png"
    _save_fig_atomic(fig, out_path)
    return out_path


def _plot_training_load_90d(
    daily_rows: list[dict[str, str]],
    activity_rows: list[dict[str, str]],
    charts_dir: Path,
) -> Path | None:
    recent = daily_rows[-90:]
    parsed: list[tuple[datetime.date, dict[str, str]]] = []
    for row in recent:
        d = _to_date(row.get("date"))
        if d is not None:
            parsed.append((d, row))
    if len(parsed) < 2:
        return None

    recorded_min_by_day: dict[str, float] = {}
    for act in activity_rows:
        if (act.get("source") or "recorded") != "recorded":
            continue
        day = act.get("date") or ""
        dur = _to_float(act.get("duration_min")) or 0.0
        if day:
            recorded_min_by_day[day] = recorded_min_by_day.get(day, 0.0) + dur

    dates = [d for d, _ in parsed]
    acute = [_to_float(r.get("acute_load")) for _, r in parsed]
    chronic = [_to_float(r.get("chronic_load")) for _, r in parsed]
    acwr = [_to_float(r.get("acwr")) for _, r in parsed]
    rec_min = [recorded_min_by_day.get(r.get("date", ""), 0.0) for _, r in parsed]
    auto_min = [_to_float(r.get("auto_activity_min")) or 0.0 for _, r in parsed]

    fig, axes = plt.subplots(2, 1, figsize=(11, 7), sharex=True)

    ax0 = axes[0]
    acute_pts = [(d, v) for d, v in zip(dates, acute, strict=False) if v is not None]
    chronic_pts = [(d, v) for d, v in zip(dates, chronic, strict=False) if v is not None]
    if acute_pts:
        ax0.plot(
            [p[0] for p in acute_pts],
            [p[1] for p in acute_pts],
            color="#2563eb",
            linewidth=1.8,
            label="Acute Load",
        )
    if chronic_pts:
        ax0.plot(
            [p[0] for p in chronic_pts],
            [p[1] for p in chronic_pts],
            color="#475569",
            linewidth=1.8,
            linestyle="--",
            label="Chronic Load",
        )
    ax0.set_ylabel("Training Load")
    ax0.set_title("Training Load, ACWR, and Daily Activity Minutes (Last 90 Days)")
    _format_date_axis(ax0)

    acwr_pts = [(d, v) for d, v in zip(dates, acwr, strict=False) if v is not None]
    if acwr_pts:
        ax0b = ax0.twinx()
        ax0b.axhspan(0.8, 1.3, color="#bbf7d0", alpha=0.3, label="ACWR Optimal (0.8-1.3)")
        ax0b.plot(
            [p[0] for p in acwr_pts],
            [p[1] for p in acwr_pts],
            color="#d97706",
            linewidth=1.4,
            label="ACWR",
        )
        ax0b.set_ylabel("ACWR")
        h1, l1 = ax0.get_legend_handles_labels()
        h2, l2 = ax0b.get_legend_handles_labels()
        ax0.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=8)
    else:
        ax0.legend(loc="upper left", fontsize=8)

    ax1 = axes[1]
    ax1.bar(dates, rec_min, color="#1d4ed8", alpha=0.8, width=0.75, label="Recorded Workouts (min)")
    ax1.bar(
        dates,
        auto_min,
        bottom=rec_min,
        color="#14b8a6",
        alpha=0.75,
        width=0.75,
        label="Unrecorded Move IQ (min)",
    )
    ax1.set_ylabel("Activity Minutes")
    ax1.legend(loc="upper left", fontsize=8)
    _format_date_axis(ax1)

    out_path = charts_dir / "training_load_90d.png"
    _save_fig_atomic(fig, out_path)
    return out_path


def _plot_body_composition(
    body_rows: list[dict[str, str]],
    charts_dir: Path,
    daily_rows: list[dict[str, str]] | None = None,
) -> Path | None:
    pts: list[tuple[datetime.date, float | None, float | None, float | None]] = []
    for row in body_rows:
        if row.get("included_in_trend") not in ("1", "", None):
            continue
        d = _to_date(row.get("date"))
        w = _to_float(row.get("weight_kg"))
        if d is not None and w is not None:
            pts.append(
                (
                    d,
                    w,
                    _to_float(row.get("muscle_mass_kg")),
                    _to_float(row.get("body_fat_pct")),
                )
            )
    if len(pts) < 2:
        return None

    dates = [p[0] for p in pts]
    weights = [p[1] for p in pts]
    muscle = [(d, m) for d, _, m, _ in pts if m is not None]
    bf = [(d, f) for d, _, _, f in pts if f is not None]

    fig, ax0 = plt.subplots(figsize=(11, 5.5))
    ax0.plot(dates, weights, color="#1d4ed8", linewidth=1.4, alpha=0.65, marker="o", markersize=2.5, label="Weight (kg)")
    ewma_pts: list[tuple[datetime.date, float]] = []
    for row in (daily_rows or []):
        d = _to_date(row.get("date"))
        ew = _to_float(row.get("fasted_weight_7d_ewma_kg"))
        if d is not None and ew is not None:
            ewma_pts.append((d, ew))
    if len(ewma_pts) >= 2:
        ax0.plot(
            [p[0] for p in ewma_pts],
            [p[1] for p in ewma_pts],
            color="#1e3a8a",
            linewidth=2.0,
            label="Fasted Weight 7d EWMA (kg)",
        )
    if muscle:
        ax0.plot(
            [p[0] for p in muscle],
            [p[1] for p in muscle],
            color="#059669",
            linewidth=1.5,
            label="Muscle Mass (kg)",
        )
    ax0.set_ylabel("Mass (kg)")
    ax0.set_title("Body Composition History")
    _format_date_axis(ax0)

    if bf:
        ax1 = ax0.twinx()
        ax1.plot(
            [p[0] for p in bf],
            [p[1] for p in bf],
            color="#dc2626",
            linewidth=1.4,
            alpha=0.8,
            label="Body Fat (%)",
        )
        ax1.set_ylabel("Body Fat (%)")
        h1, l1 = ax0.get_legend_handles_labels()
        h2, l2 = ax1.get_legend_handles_labels()
        ax0.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=8)
    else:
        ax0.legend(loc="upper left", fontsize=8)

    out_path = charts_dir / "body_composition_history.png"
    _save_fig_atomic(fig, out_path)
    return out_path


def _plot_running_efficiency(
    activity_rows: list[dict[str, str]], charts_dir: Path
) -> Path | None:
    runs: list[tuple[datetime.date, float, float, float | None]] = []
    for row in activity_rows:
        if (row.get("source") or "recorded") != "recorded":
            continue
        if row.get("type") not in RUNNING_TYPES:
            continue
        d = _to_date(row.get("date"))
        dist = _to_float(row.get("distance_km"))
        speed_kmh = _to_float(row.get("avg_speed_kmh"))
        hr = _to_float(row.get("avg_hr"))
        vo2 = _to_float(row.get("vo2_max"))
        if d and dist and dist >= 2.0 and speed_kmh and speed_kmh > 0 and hr and hr > 0:
            pace_min_km = 60.0 / speed_kmh
            efficiency = (speed_kmh * 1000.0 / 60.0) / hr
            runs.append((d, pace_min_km, efficiency, vo2))

    if len(runs) < 2:
        return None
    runs.sort(key=lambda r: r[0])

    dates = [r[0] for r in runs]
    paces = [r[1] for r in runs]
    effs = [r[2] for r in runs]
    vo2_pts = [(r[0], r[3]) for r in runs if r[3] is not None]

    fig, axes = plt.subplots(2, 1, figsize=(11, 7), sharex=True)

    ax0 = axes[0]
    ax0.scatter(dates, effs, color="#0284c7", s=24, alpha=0.8, label="Speed / HR (m/beat)")
    ax0.set_ylabel("Aerobic Efficiency (m/beat)")
    ax0.set_title("Running Pace, Aerobic Efficiency, and VO2 Max")
    _format_date_axis(ax0)

    if vo2_pts:
        ax0b = ax0.twinx()
        ax0b.plot(
            [p[0] for p in vo2_pts],
            [p[1] for p in vo2_pts],
            color="#7c3aed",
            linewidth=1.5,
            alpha=0.8,
            label="VO2 Max",
        )
        ax0b.set_ylabel("VO2 Max")
        h1, l1 = ax0.get_legend_handles_labels()
        h2, l2 = ax0b.get_legend_handles_labels()
        ax0.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=8)
    else:
        ax0.legend(loc="upper left", fontsize=8)

    ax1 = axes[1]
    ax1.scatter(dates, paces, color="#ea580c", s=24, alpha=0.8, label="Avg Pace (min/km)")
    ax1.invert_yaxis()
    ax1.set_ylabel("Pace (min/km, faster up)")
    ax1.legend(loc="upper left", fontsize=8)
    _format_date_axis(ax1)

    out_path = charts_dir / "running_efficiency.png"
    _save_fig_atomic(fig, out_path)
    return out_path


def _plot_long_term_wellness(
    weekly_rows: list[dict[str, str]], charts_dir: Path
) -> Path | None:
    parsed: list[tuple[datetime.date, dict[str, str]]] = []
    for row in weekly_rows:
        d = _to_date(row.get("week_start"))
        if d is not None:
            parsed.append((d, row))
    if len(parsed) < 4:
        return None

    dates = [d for d, _ in parsed]
    steps = [_to_float(r.get("avg_steps")) for _, r in parsed]
    rhr = [_to_float(r.get("avg_resting_hr")) for _, r in parsed]
    hrv = [_to_float(r.get("avg_hrv_ms")) for _, r in parsed]
    sleep_h = [_to_float(r.get("avg_sleep_hours")) for _, r in parsed]
    rec_hrs = [_to_float(r.get("recorded_hours")) for _, r in parsed]

    if not any(v is not None for v in steps + rhr + sleep_h):
        return None

    fig, axes = plt.subplots(3, 1, figsize=(12, 9), sharex=True)

    # Panel 1: Weekly Avg Steps
    ax0 = axes[0]
    step_pts = [(d, v) for d, v in zip(dates, steps, strict=False) if v is not None]
    if step_pts:
        ax0.plot(
            [p[0] for p in step_pts],
            [p[1] for p in step_pts],
            color="#2563eb",
            linewidth=1.5,
            label="Weekly Avg Steps",
        )
    ax0.set_ylabel("Steps / day")
    ax0.set_title("Long-Term Weekly Wellness & Activity History")
    ax0.legend(loc="upper left", fontsize=8)
    _format_date_axis(ax0)

    # Panel 2: Weekly Avg Resting HR + HRV
    ax1 = axes[1]
    rhr_pts = [(d, v) for d, v in zip(dates, rhr, strict=False) if v is not None]
    if rhr_pts:
        ax1.plot(
            [p[0] for p in rhr_pts],
            [p[1] for p in rhr_pts],
            color="#dc2626",
            linewidth=1.5,
            label="Weekly Avg RHR (bpm)",
        )
    ax1.set_ylabel("Resting HR (bpm)")
    _format_date_axis(ax1)
    hrv_pts = [(d, v) for d, v in zip(dates, hrv, strict=False) if v is not None]
    if hrv_pts:
        ax1b = ax1.twinx()
        ax1b.plot(
            [p[0] for p in hrv_pts],
            [p[1] for p in hrv_pts],
            color="#059669",
            linewidth=1.5,
            label="Weekly Avg HRV (ms)",
        )
        ax1b.set_ylabel("HRV (ms)")
        h1, l1 = ax1.get_legend_handles_labels()
        h2, l2 = ax1b.get_legend_handles_labels()
        ax1.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=8)
    else:
        ax1.legend(loc="upper left", fontsize=8)

    # Panel 3: Weekly Avg Sleep + Recorded Activity Hours
    ax2 = axes[2]
    sleep_pts = [(d, v) for d, v in zip(dates, sleep_h, strict=False) if v is not None]
    if sleep_pts:
        ax2.plot(
            [p[0] for p in sleep_pts],
            [p[1] for p in sleep_pts],
            color="#0284c7",
            linewidth=1.5,
            label="Weekly Avg Sleep (h)",
        )
    ax2.set_ylabel("Sleep (h)")
    _format_date_axis(ax2)
    rec_pts = [(d, v) for d, v in zip(dates, rec_hrs, strict=False) if v is not None and v > 0]
    if rec_pts:
        ax2b = ax2.twinx()
        ax2b.bar(
            [p[0] for p in rec_pts],
            [p[1] for p in rec_pts],
            color="#f59e0b",
            alpha=0.45,
            width=5.0,
            label="Recorded Workout Hours / wk",
        )
        ax2b.set_ylabel("Workout Hours / wk")
        h1, l1 = ax2.get_legend_handles_labels()
        h2, l2 = ax2b.get_legend_handles_labels()
        ax2.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=8)
    else:
        ax2.legend(loc="upper left", fontsize=8)

    out_path = charts_dir / "long_term_wellness_history.png"
    _save_fig_atomic(fig, out_path)
    return out_path


def generate_charts(data_dir: Path, latest_dir: Path | None = None) -> list[Path]:
    """Generate PNG trend charts into latest_dir/charts from exported CSVs."""
    target_latest = latest_dir if latest_dir is not None else (data_dir / "latest")
    charts_dir = target_latest / "charts"
    daily_rows = _read_csv_rows(target_latest / "daily_health.csv")
    activity_rows = _read_csv_rows(target_latest / "activities.csv")
    body_rows = _read_csv_rows(target_latest / "body_composition.csv")
    weekly_rows = _read_csv_rows(target_latest / "weekly_summary.csv")

    generated: list[Path] = []
    for builder in (
        lambda: _plot_recovery_90d(daily_rows, charts_dir),
        lambda: _plot_training_load_90d(daily_rows, activity_rows, charts_dir),
        lambda: _plot_body_composition(body_rows, charts_dir, daily_rows=daily_rows),
        lambda: _plot_running_efficiency(activity_rows, charts_dir),
        lambda: _plot_long_term_wellness(weekly_rows, charts_dir),
    ):
        path = builder()
        if path is not None:
            generated.append(path)
    return generated


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for generating trend charts from synced CSV exports."""
    parser = argparse.ArgumentParser(
        prog="garmin-mcp-report",
        description="Generate PNG health and training trend charts from synced Garmin CSVs.",
    )
    parser.add_argument(
        "--data-dir",
        default=os.environ.get("GARMIN_DATA_DIR") or DEFAULT_DATA_DIR,
        help=f"Data directory containing latest/ CSVs (default: {DEFAULT_DATA_DIR}).",
    )
    args = parser.parse_args(argv)
    data_dir = Path(args.data_dir).expanduser().resolve()
    charts = generate_charts(data_dir)
    if not charts:
        print(f"[WARN] Not enough data in {data_dir / 'latest'} to generate charts.", file=sys.stderr)
        return 0
    print(f"[OK] Generated {len(charts)} chart(s) in {data_dir / 'latest' / 'charts'}:")
    for path in charts:
        print(f"  - {path.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
