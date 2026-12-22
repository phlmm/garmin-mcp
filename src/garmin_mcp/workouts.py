from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

from garminconnect import exercises as gc_exercises
from garminconnect.workout import (
    SportType,
    StrengthWorkout,
    WorkoutSegment,
    create_strength_set,
    create_strength_timed_set,
)

logger = logging.getLogger(__name__)


def _format_suggestions(query: str) -> str:
    matches = gc_exercises.find(query) if query else []
    if not matches:
        return ""
    sample = ", ".join(
        f"({m['category']}, {m['exercise']})" for m in matches[:5]
    )
    return f" Closest matches: {sample}."


def resolve_garmin_exercise(
    category: str | None, exercise_name: str | None
) -> tuple[str, str]:
    """Validate or resolve a Garmin (category, exercise_name) enum pair."""
    raw_cat = str(category or "").strip()
    raw_ex = str(exercise_name or "").strip()
    cat_upper = raw_cat.upper()
    ex_upper = raw_ex.upper()

    if not raw_cat and not raw_ex:
        raise ValueError("Each exercise must specify 'category' and/or 'exercise_name'.")

    # 1. Exact display-name match via garminconnect.exercises.resolve
    if raw_ex:
        resolved = gc_exercises.resolve(raw_ex)
        if resolved is not None:
            r_cat = str(resolved["category"])
            r_ex = str(resolved["exercise"])
            if not cat_upper or cat_upper == r_cat:
                return r_cat, r_ex

    # 2. Exact enum match on (category, exercise_name)
    if cat_upper and cat_upper in gc_exercises.CATEGORIES:
        if not ex_upper:
            return cat_upper, ""
        valid_pairs = {
            (str(e["category"]), str(e["exercise"]))
            for e in gc_exercises.EXERCISES
        }
        if (cat_upper, ex_upper) in valid_pairs:
            return cat_upper, ex_upper
        # Try case-insensitive match by exercise display name within category
        for e in gc_exercises.EXERCISES:
            if str(e["category"]) == cat_upper and str(e["name"]).lower() == raw_ex.lower():
                return cat_upper, str(e["exercise"])
        raise ValueError(
            f"Unknown exercise '{raw_ex}' for category '{cat_upper}'."
            + _format_suggestions(raw_ex)
        )

    # 3. Resolve by exercise enum or display name when category was omitted
    if not cat_upper and raw_ex:
        enum_matches = [
            e for e in gc_exercises.EXERCISES if str(e["exercise"]) == ex_upper
        ]
        if len(enum_matches) == 1:
            return str(enum_matches[0]["category"]), str(enum_matches[0]["exercise"])
        name_matches = [
            e for e in gc_exercises.EXERCISES if str(e["name"]).lower() == raw_ex.lower()
        ]
        if len(name_matches) == 1:
            return str(name_matches[0]["category"]), str(name_matches[0]["exercise"])
        if len(enum_matches) > 1:
            cats = ", ".join(sorted(str(m["category"]) for m in enum_matches[:5]))
            raise ValueError(
                f"Exercise '{raw_ex}' exists in multiple categories ({cats}). Specify 'category'."
            )
        raise ValueError(
            f"Unknown Garmin exercise '{raw_ex}'." + _format_suggestions(raw_ex)
        )

    # 4. Invalid category supplied
    raise ValueError(
        f"Unknown Garmin exercise category '{raw_cat}'."
        + _format_suggestions(raw_ex or raw_cat)
    )


def build_strength_workout_payload(
    workout_name: str,
    exercises_json: str | list[dict[str, Any]],
    description: str = "",
) -> dict[str, Any]:
    """Build a Garmin StrengthWorkout JSON payload from validated exercise blocks."""
    clean_name = str(workout_name or "").strip()
    if not clean_name:
        raise ValueError("workout_name must not be empty.")

    if isinstance(exercises_json, str):
        try:
            items = json.loads(exercises_json)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid exercises_json: {exc}") from exc
    else:
        items = exercises_json

    if not isinstance(items, list) or not items:
        raise ValueError("exercises_json must be a non-empty JSON array of exercise blocks.")

    steps: list[Any] = []
    step_order = 1
    estimated_secs = 0.0

    for idx, item in enumerate(items, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"Exercise block #{idx} must be a JSON object.")

        cat_in = item.get("category")
        ex_in = (
            item.get("exercise_name")
            if "exercise_name" in item
            else item.get("sub_category")
            if "sub_category" in item
            else item.get("exercise")
            if "exercise" in item
            else item.get("name")
        )
        cat, ex_name = resolve_garmin_exercise(cat_in, ex_in)

        sets_raw = item.get("sets", 1)
        if isinstance(sets_raw, bool) or not isinstance(sets_raw, int) or sets_raw < 1:
            raise ValueError(f"Exercise block #{idx}: 'sets' must be a positive integer.")

        rest_raw = item.get("rest_seconds", 90.0)
        if isinstance(rest_raw, bool) or not isinstance(rest_raw, (int, float)) or float(rest_raw) < 0:
            raise ValueError(f"Exercise block #{idx}: 'rest_seconds' must be >= 0.")
        rest_seconds = float(rest_raw)

        weight_raw = item.get("weight_kg")
        weight_kg: float | None = None
        if weight_raw is not None:
            if isinstance(weight_raw, bool) or not isinstance(weight_raw, (int, float)) or float(weight_raw) < 0:
                raise ValueError(f"Exercise block #{idx}: 'weight_kg' must be >= 0 or null.")
            weight_kg = float(weight_raw)

        notes = str(item.get("description") or item.get("notes") or "").strip() or None

        reps_raw = item.get("reps")
        dur_raw = item.get("duration_seconds")
        if reps_raw is not None and dur_raw is not None:
            raise ValueError(
                f"Exercise block #{idx}: specify either 'reps' or 'duration_seconds', not both."
            )
        if dur_raw is not None:
            if isinstance(dur_raw, bool) or not isinstance(dur_raw, (int, float)) or float(dur_raw) <= 0:
                raise ValueError(f"Exercise block #{idx}: 'duration_seconds' must be > 0.")
            dur_secs = float(dur_raw)
            block = create_strength_timed_set(
                cat,
                step_order=step_order,
                sets=sets_raw,
                duration_seconds=dur_secs,
                rest_seconds=rest_seconds,
                exercise_name=ex_name,
                weight_kg=weight_kg,
                description=notes,
            )
            estimated_secs += sets_raw * (dur_secs + rest_seconds)
        else:
            reps_val = 10 if reps_raw is None else reps_raw
            if isinstance(reps_val, bool) or not isinstance(reps_val, int) or reps_val < 1:
                raise ValueError(f"Exercise block #{idx}: 'reps' must be a positive integer.")
            block = create_strength_set(
                cat,
                step_order=step_order,
                sets=sets_raw,
                reps=reps_val,
                rest_seconds=rest_seconds,
                exercise_name=ex_name,
                weight_kg=weight_kg,
                description=notes,
            )
            estimated_secs += sets_raw * (max(reps_val * 4.0, 20.0) + rest_seconds)

        steps.append(block)
        step_order += 3

    workout = StrengthWorkout(
        workoutName=clean_name,
        estimatedDurationInSecs=int(round(estimated_secs)),
        workoutSegments=[
            WorkoutSegment(
                segmentOrder=1,
                sportType={
                    "sportTypeId": SportType.STRENGTH_TRAINING,
                    "sportTypeKey": "strength_training",
                    "displayOrder": 5,
                },
                workoutSteps=steps,
            )
        ],
    )
    payload = workout.to_dict()
    clean_desc = str(description or "").strip()
    if clean_desc:
        payload["description"] = clean_desc
    return payload


def push_workout_to_garmin(
    client: Any,
    payload: dict[str, Any],
    *,
    replace_existing: bool = True,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    """Upload or replace a structured workout template on Garmin Connect."""
    workout_name = str(payload.get("workoutName") or "")
    existing_match: dict[str, Any] | None = None

    if replace_existing:
        listed = client.get_workouts(start=0, limit=100) or []
        for w in listed:
            if not isinstance(w, dict):
                continue
            sport = w.get("sportType")
            sport_key = sport.get("sportTypeKey") if isinstance(sport, dict) else ""
            if sport_key == "strength_training" and w.get("workoutName") == workout_name:
                existing_match = w
                break

    if existing_match and existing_match.get("workoutId"):
        existing_id = int(existing_match["workoutId"])
        update_payload = dict(payload)
        update_payload["workoutId"] = existing_id
        if existing_match.get("ownerId") is not None:
            update_payload["ownerId"] = existing_match["ownerId"]
        resp = client.update_workout(existing_id, update_payload)
        action = "updated"
        workout_id = existing_id
    else:
        resp = client.upload_workout(payload)
        action = "created"
        workout_id = int(resp["workoutId"]) if isinstance(resp, dict) and resp.get("workoutId") else None

    if data_dir is not None:
        workouts_path = data_dir / "raw" / "workouts.json"
        if workouts_path.is_file():
            try:
                refreshed = client.get_workouts(start=0, limit=100) or []
                fd, tmp_name = tempfile.mkstemp(
                    prefix=".workouts.json.",
                    suffix=".tmp",
                    dir=str(workouts_path.parent),
                )
                tmp_path = Path(tmp_name)
                try:
                    with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
                        handle.write(json.dumps({"workouts": refreshed}, indent=2) + "\n")
                    os.replace(tmp_path, workouts_path)
                except BaseException:
                    tmp_path.unlink(missing_ok=True)
                    raise
            except Exception as exc:
                logger.warning("Failed to refresh cached workouts.json: %s", exc)

    return {
        "action": action,
        "workout_id": workout_id,
        "workout_name": workout_name,
        "response": resp,
    }
