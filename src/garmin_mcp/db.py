from __future__ import annotations

import os
import re
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

INDEX_CANDIDATES = frozenset({"date", "activity_id", "week_start", "source", "type"})
IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _safe_ident(name: str) -> str:
    """Validate and quote a SQLite table or column identifier."""
    if not IDENTIFIER_RE.match(name):
        raise ValueError(f"Unsafe SQLite identifier: {name}")
    return f'"{name}"'


def _infer_column_type(rows: list[dict[str, Any]], col: str) -> str:
    """Infer SQLite column affinity (INTEGER, REAL, TEXT) from non-empty row values."""
    seen_int = False
    seen_real = False
    for row in rows:
        val = row.get(col)
        if val is None or val == "":
            continue
        if isinstance(val, bool):
            return "TEXT"
        if isinstance(val, int):
            seen_int = True
        elif isinstance(val, float):
            seen_real = True
        else:
            return "TEXT"
    if seen_real:
        return "REAL"
    if seen_int:
        return "INTEGER"
    return "TEXT"


def _coerce_cell(val: Any, col_type: str) -> Any:
    """Normalize empty strings to None and match SQLite affinity."""
    if val is None or val == "":
        return None
    if col_type == "INTEGER" and isinstance(val, (int, float)) and not isinstance(val, bool):
        return int(val)
    if col_type == "REAL" and isinstance(val, (int, float)) and not isinstance(val, bool):
        return float(val)
    return str(val) if not isinstance(val, (int, float, str)) else val


def build_health_db(
    data_dir: Path,
    tables: dict[str, tuple[list[str], list[dict[str, Any]]]],
) -> Path:
    """Atomically build health.db from flattened export tables."""
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "health.db"
    fd, tmp_name = tempfile.mkstemp(
        prefix=".health.db.", suffix=".tmp", dir=str(data_dir)
    )
    os.close(fd)
    tmp_path = Path(tmp_name)

    try:
        conn = sqlite3.connect(tmp_path)
        try:
            for table_name, (columns, rows) in tables.items():
                quoted_table = _safe_ident(table_name)
                col_types = {col: _infer_column_type(rows, col) for col in columns}
                col_defs = ", ".join(
                    f"{_safe_ident(col)} {col_types[col]}" for col in columns
                )
                conn.execute(f"CREATE TABLE {quoted_table} ({col_defs})")

                if rows and columns:
                    placeholders = ", ".join("?" for _ in columns)
                    col_list = ", ".join(_safe_ident(col) for col in columns)
                    values = [
                        tuple(_coerce_cell(row.get(col), col_types[col]) for col in columns)
                        for row in rows
                    ]
                    conn.executemany(
                        f"INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders})",
                        values,
                    )

                for col in columns:
                    if col in INDEX_CANDIDATES:
                        idx_name = _safe_ident(f"idx_{table_name}_{col}")
                        conn.execute(
                            f"CREATE INDEX {idx_name} ON {quoted_table} ({_safe_ident(col)})"
                        )
            conn.commit()
        finally:
            conn.close()
        os.replace(tmp_path, db_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    return db_path
