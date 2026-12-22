from __future__ import annotations

import datetime
import json
import re
import sqlite3
from pathlib import Path
from typing import Any

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DEFAULT_HEIGHT_CM = 178.0


def _validate_date(value: str, field_name: str = "date") -> str:
    clean = str(value or "").strip()
    if not DATE_PATTERN.match(clean):
        raise ValueError(f"Invalid {field_name} '{value}'. Use YYYY-MM-DD format.")
    datetime.date.fromisoformat(clean)
    return clean


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def annotations_db_path(data_dir: Path) -> Path:
    """Return the path to the persistent sidecar annotations.db file."""
    return data_dir / "annotations.db"


def ensure_annotations_db(data_dir: Path) -> Path:
    """Create annotations.db and its tables/indexes if missing."""
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = annotations_db_path(data_dir)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS manual_metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                date TEXT NOT NULL UNIQUE,
                waist_navel_cm REAL NOT NULL,
                height_cm REAL NOT NULL,
                whtr REAL NOT NULL,
                notes TEXT NOT NULL DEFAULT '',
                updated_at_utc TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_manual_metrics_date ON manual_metrics (date)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_tags (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                date TEXT NOT NULL,
                category TEXT NOT NULL,
                item TEXT NOT NULL,
                dose REAL,
                unit TEXT NOT NULL DEFAULT '',
                time_local TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                created_at_utc TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_daily_tags_date_cat ON daily_tags (date, category)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS lab_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                draw_date TEXT NOT NULL,
                fasted INTEGER NOT NULL,
                washout_days INTEGER NOT NULL DEFAULT 0,
                marker TEXT NOT NULL,
                value REAL,
                value_text TEXT NOT NULL DEFAULT '',
                unit TEXT NOT NULL DEFAULT '',
                ref_low REAL,
                ref_high REAL,
                notes TEXT NOT NULL DEFAULT '',
                raw_json TEXT NOT NULL DEFAULT '',
                updated_at_utc TEXT NOT NULL,
                UNIQUE(draw_date, marker)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_lab_results_draw_date ON lab_results (draw_date)"
        )
        conn.commit()
    finally:
        conn.close()
    return db_path


def resolve_athlete_height_cm(data_dir: Path, default: float = DEFAULT_HEIGHT_CM) -> float:
    """Resolve height in cm from raw/athlete_profile.json, falling back to default."""
    profile_path = data_dir / "raw" / "athlete_profile.json"
    if not profile_path.is_file():
        return default
    try:
        payload = json.loads(profile_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default
    if not isinstance(payload, dict):
        return default
    p_info = payload.get("personal_info")
    if not isinstance(p_info, dict):
        return default
    bio = p_info.get("biometricProfile")
    if not isinstance(bio, dict):
        return default
    raw_h = bio.get("height")
    if isinstance(raw_h, (int, float)) and not isinstance(raw_h, bool) and float(raw_h) > 50.0:
        return round(float(raw_h), 1)
    return default


def record_anthropometrics(
    data_dir: Path,
    *,
    date: str,
    waist_navel_cm: float,
    notes: str = "",
    height_cm: float | None = None,
) -> dict[str, Any]:
    """Upsert waist circumference and computed waist-to-height ratio (WHtR)."""
    clean_date = _validate_date(date, "date")
    if isinstance(waist_navel_cm, bool) or not isinstance(waist_navel_cm, (int, float)):
        raise ValueError("waist_navel_cm must be a number.")
    waist_val = round(float(waist_navel_cm), 2)
    if not (30.0 <= waist_val <= 250.0):
        raise ValueError("waist_navel_cm must be between 30.0 and 250.0 cm.")

    h_cm = float(height_cm) if height_cm is not None else resolve_athlete_height_cm(data_dir)
    if h_cm <= 50.0:
        raise ValueError("height_cm must be greater than 50.0 cm.")
    h_cm = round(h_cm, 1)
    whtr = round(waist_val / h_cm, 4)
    clean_notes = str(notes or "").strip()
    now_iso = _utc_now_iso()

    db_path = ensure_annotations_db(data_dir)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            INSERT INTO manual_metrics (date, waist_navel_cm, height_cm, whtr, notes, updated_at_utc)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(date) DO UPDATE SET
                waist_navel_cm = excluded.waist_navel_cm,
                height_cm = excluded.height_cm,
                whtr = excluded.whtr,
                notes = excluded.notes,
                updated_at_utc = excluded.updated_at_utc
            """,
            (clean_date, waist_val, h_cm, whtr, clean_notes, now_iso),
        )
        conn.commit()
    finally:
        conn.close()

    return {
        "db_path": str(db_path),
        "date": clean_date,
        "waist_navel_cm": waist_val,
        "height_cm": h_cm,
        "whtr": whtr,
        "notes": clean_notes,
        "updated_at_utc": now_iso,
    }


def record_daily_intervention(
    data_dir: Path,
    *,
    date: str,
    category: str,
    item: str,
    dose: float | None = None,
    unit: str = "",
    time_local: str = "",
    notes: str = "",
) -> dict[str, Any]:
    """Insert a daily intervention, tag, or confounder entry into daily_tags."""
    clean_date = _validate_date(date, "date")
    clean_cat = str(category or "").strip()
    clean_item = str(item or "").strip()
    if not clean_cat:
        raise ValueError("category must not be empty.")
    if not clean_item:
        raise ValueError("item must not be empty.")

    dose_val: float | None = None
    if dose is not None:
        if isinstance(dose, bool) or not isinstance(dose, (int, float)):
            raise ValueError("dose must be a number or null.")
        dose_val = float(dose)

    clean_unit = str(unit or "").strip()
    clean_time = str(time_local or "").strip()
    clean_notes = str(notes or "").strip()
    now_iso = _utc_now_iso()

    db_path = ensure_annotations_db(data_dir)
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.execute(
            """
            INSERT INTO daily_tags (date, category, item, dose, unit, time_local, notes, created_at_utc)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (clean_date, clean_cat, clean_item, dose_val, clean_unit, clean_time, clean_notes, now_iso),
        )
        row_id = int(cursor.lastrowid or 0)
        conn.commit()
    finally:
        conn.close()

    return {
        "db_path": str(db_path),
        "id": row_id,
        "date": clean_date,
        "category": clean_cat,
        "item": clean_item,
        "dose": dose_val,
        "unit": clean_unit,
        "time_local": clean_time,
        "notes": clean_notes,
        "created_at_utc": now_iso,
    }


def _parse_numeric_or_text(raw: Any) -> tuple[float | None, str]:
    if raw is None:
        return None, ""
    if isinstance(raw, bool):
        return None, str(raw)
    if isinstance(raw, (int, float)):
        return float(raw), ""
    text = str(raw).strip()
    if not text:
        return None, ""
    try:
        return float(text), ""
    except ValueError:
        return None, text


def _normalize_marker_entry(marker: str, spec: Any, fallback_notes: str) -> dict[str, Any]:
    clean_marker = str(marker or "").strip()
    if not clean_marker:
        raise ValueError("Lab marker name must not be empty.")
    if isinstance(spec, dict):
        val_num, val_text = _parse_numeric_or_text(
            spec.get("value") if "value" in spec else spec.get("value_text")
        )
        ref_low_num, _ = _parse_numeric_or_text(spec.get("ref_low"))
        ref_high_num, _ = _parse_numeric_or_text(spec.get("ref_high"))
        unit = str(spec.get("unit") or "").strip()
        notes = str(spec.get("notes") or fallback_notes or "").strip()
        raw_json = json.dumps(spec, sort_keys=True)
        return {
            "marker": clean_marker,
            "value": val_num,
            "value_text": val_text,
            "unit": unit,
            "ref_low": ref_low_num,
            "ref_high": ref_high_num,
            "notes": notes,
            "raw_json": raw_json,
        }
    val_num, val_text = _parse_numeric_or_text(spec)
    return {
        "marker": clean_marker,
        "value": val_num,
        "value_text": val_text,
        "unit": "",
        "ref_low": None,
        "ref_high": None,
        "notes": fallback_notes,
        "raw_json": json.dumps(spec),
    }


def record_lab_results(
    data_dir: Path,
    *,
    draw_date: str,
    fasted: bool,
    washout_days: int = 0,
    markers_json: str | dict[str, Any] | list[dict[str, Any]] = "{}",
    notes: str = "",
) -> dict[str, Any]:
    """Upsert hormone, metabolic, or micronutrient lab results on (draw_date, marker)."""
    clean_date = _validate_date(draw_date, "draw_date")
    if isinstance(washout_days, bool) or not isinstance(washout_days, int) or washout_days < 0:
        raise ValueError("washout_days must be a non-negative integer.")
    if isinstance(markers_json, str):
        try:
            parsed = json.loads(markers_json)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid markers_json: {exc}") from exc
    else:
        parsed = markers_json

    clean_notes = str(notes or "").strip()
    entries: list[dict[str, Any]] = []
    if isinstance(parsed, dict):
        for k, v in parsed.items():
            entries.append(_normalize_marker_entry(k, v, clean_notes))
    elif isinstance(parsed, list):
        for item in parsed:
            if not isinstance(item, dict):
                raise ValueError("List entries in markers_json must be JSON objects.")
            marker_name = str(item.get("marker") or item.get("name") or "").strip()
            if not marker_name:
                raise ValueError("Each marker object must include a 'marker' field.")
            entries.append(_normalize_marker_entry(marker_name, item, clean_notes))
    else:
        raise ValueError("markers_json must be a JSON object or array of marker objects.")

    if not entries:
        raise ValueError("markers_json must contain at least one lab marker.")

    fasted_int = 1 if fasted else 0
    now_iso = _utc_now_iso()
    db_path = ensure_annotations_db(data_dir)
    conn = sqlite3.connect(db_path)
    try:
        for entry in entries:
            conn.execute(
                """
                INSERT INTO lab_results (
                    draw_date, fasted, washout_days, marker, value, value_text,
                    unit, ref_low, ref_high, notes, raw_json, updated_at_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(draw_date, marker) DO UPDATE SET
                    fasted = excluded.fasted,
                    washout_days = excluded.washout_days,
                    value = excluded.value,
                    value_text = excluded.value_text,
                    unit = excluded.unit,
                    ref_low = excluded.ref_low,
                    ref_high = excluded.ref_high,
                    notes = excluded.notes,
                    raw_json = excluded.raw_json,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    clean_date,
                    fasted_int,
                    washout_days,
                    entry["marker"],
                    entry["value"],
                    entry["value_text"],
                    entry["unit"],
                    entry["ref_low"],
                    entry["ref_high"],
                    entry["notes"],
                    entry["raw_json"],
                    now_iso,
                ),
            )
        conn.commit()
    finally:
        conn.close()

    return {
        "db_path": str(db_path),
        "draw_date": clean_date,
        "fasted": bool(fasted_int),
        "washout_days": washout_days,
        "markers_logged": len(entries),
        "markers": [
            {
                "marker": e["marker"],
                "value": e["value"],
                "value_text": e["value_text"],
                "unit": e["unit"],
                "ref_low": e["ref_low"],
                "ref_high": e["ref_high"],
            }
            for e in entries
        ],
        "updated_at_utc": now_iso,
    }


def load_recent_annotations(
    data_dir: Path, limit: int | None = 15
) -> dict[str, list[dict[str, Any]]]:
    """Read recent rows from annotations.db if it exists, without creating it."""
    empty: dict[str, list[dict[str, Any]]] = {
        "manual_metrics": [],
        "daily_tags": [],
        "lab_results": [],
    }
    db_path = annotations_db_path(data_dir)
    if not db_path.is_file():
        return empty
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
    except sqlite3.Error:
        return empty

    try:
        out = dict(empty)
        for table, order_by in (
            ("manual_metrics", "date DESC"),
            ("daily_tags", "date DESC, id DESC"),
            ("lab_results", "draw_date DESC, marker ASC"),
        ):
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (table,),
            ).fetchone()
            if not exists:
                continue
            if limit == 0:
                out[table] = []
                continue
            if limit is None or limit < 0:
                rows = conn.execute(
                    f"SELECT * FROM {table} ORDER BY {order_by}"
                ).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT * FROM {table} ORDER BY {order_by} LIMIT ?",
                    (limit,),
                ).fetchall()
            out[table] = [dict(r) for r in rows]
        return out
    except sqlite3.Error:
        return empty
    finally:
        conn.close()
