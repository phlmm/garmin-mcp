from __future__ import annotations

import asyncio
import csv
import datetime
import fcntl
import json
import stat
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from garmin_mcp import annotations, auth, gdrive, promote, report, server, sync


class FakeMcpClient:
    """In-memory fake matching McpGarminClient.call_tool for sync tests."""

    def __init__(
        self,
        *,
        today: datetime.date,
        activities_pages: dict[int, list[dict[str, Any]]] | None = None,
        weigh_ins_by_year: dict[str, list[dict[str, Any]]] | None = None,
        rate_limit_on_dates: set[str] | None = None,
        auto_events_by_date: dict[str, list[dict[str, Any]]] | None = None,
        activity_details_by_id: dict[int, dict[str, Any]] | None = None,
    ) -> None:
        self.today = today
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.activities_pages = activities_pages or {}
        self.weigh_ins_by_year = weigh_ins_by_year or {}
        self.rate_limit_on_dates = rate_limit_on_dates or set()
        self.auto_events_by_date = auto_events_by_date or {}
        self.activity_details_by_id = activity_details_by_id or {}

    async def __aenter__(self) -> FakeMcpClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        args = dict(arguments or {})
        self.calls.append((name, args))

        if name == "get_user_and_devices":
            return {
                "full_name": "Philipm",
                "unit_system": "metric",
                "devices": [
                    {"productDisplayName": "fenix 7X Sapphire Solar"},
                    {"productDisplayName": "Index S2 Smart Scale"},
                ],
            }

        if name == "list_workouts":
            return {"count": 1, "workouts": [{"workoutId": 1, "workoutName": "Base Run"}]}

        if name == "get_records_and_gear":
            return {
                "personal_records": [
                    {
                        "typeId": 3,
                        "activityType": "running",
                        "activityId": 1,
                        "activityName": "Sofia Base",
                        "activityStartDateTimeLocalFormatted": "2026-12-04T07:30:00.0",
                        "value": 1380.0,
                    },
                    {
                        "typeId": 12,
                        "activityType": None,
                        "activityId": None,
                        "activityName": None,
                        "activityStartDateTimeLocalFormatted": None,
                        "value": 39681.0,
                    },
                ],
                "personal_record_types": [
                    {"id": 3, "key": "pr.label.5k.run"},
                    {"id": 12, "key": "pr.label.steps.best.day"},
                ],
                "gear": [
                    {
                        "uuid": "g-1",
                        "gearType": "BIKE",
                        "brand": "scott",
                        "name": "",
                        "status": "ACTIVE",
                        "firstUseDate": "2017-05-05",
                        "numActivitiesLinked": 500,
                        "distanceUsedMeters": 900000.0,
                        "maxUsageDistanceMeters": 1000000.0,
                        "durationUsedSeconds": 360000,
                    }
                ],
                "lactate_threshold": {
                    "speed_and_heart_rate": {
                        "calendarDate": "2026-11-07T15:36:46.394",
                        "speed": 0.3333324,
                        "heartRate": 173,
                    },
                    "power": {
                        "functionalThresholdPower": 387,
                        "powerToWeight": 4.7,
                    },
                },
                "goals": [],
            }

        if name == "list_activities":
            start = int(args.get("start", 0))
            items = self.activities_pages.get(start, [])
            return {"count": len(items), "activities": items}

        if name == "get_activity_details":
            act_id = int(args["activity_id"])
            if act_id in self.activity_details_by_id:
                return self.activity_details_by_id[act_id]
            return {
                "activity_id": act_id,
                "summary": {"activityId": act_id},
                "splits": {"lapDTOs": []},
                "exercise_sets": {"exerciseSets": []},
                "weather": None,
            }

        if name == "get_athlete_profile":
            target_d = str(args.get("date") or self.today.isoformat())
            return {
                "date": target_d,
                "personal_info": {
                    "userInfo": {"age": 39, "genderType": "MALE"},
                    "biometricProfile": {"height": 178.0},
                },
                "user_settings": {"measurementSystem": "metric"},
                "heart_rate_zones": [
                    {
                        "sport": "DEFAULT",
                        "trainingMethod": "HR_MAX",
                        "maxHeartRateUsed": 195,
                        "lactateThresholdHeartRateUsed": 173,
                        "zone1Floor": 96,
                        "zone2Floor": 115,
                        "zone3Floor": 137,
                        "zone4Floor": 156,
                        "zone5Floor": 176,
                    }
                ],
                "power_zones": [
                    {
                        "sport": "CYCLING",
                        "functionalThresholdPower": 211.0,
                        "zone1Floor": 0.0,
                        "zone2Floor": 116.0,
                        "zone3Floor": 158.0,
                        "zone4Floor": 190.0,
                        "zone5Floor": 222.0,
                        "zone6Floor": 253.0,
                        "zone7Floor": 317.0,
                    }
                ],
                "cycling_ftp": {"functionalThresholdPower": 211, "isStale": True},
                "fitness_age": {
                    "chronologicalAge": 39,
                    "fitnessAge": 37.2,
                    "achievableFitnessAge": 33.6,
                    "components": {
                        "bodyFat": {"value": 24.4, "targetValue": 17.0},
                        "vigorousDaysAvg": {"value": 1.8, "targetValue": 3},
                    },
                },
                "fitness_age_weekly": [
                    {"calendarDate": "2026-11-24", "values": {"fitnessAge": 37.2, "rhr": 60.0, "bodyFat": 24.4, "vigorousDaysAvg": 1.8}}
                ],
                "lifetime_totals": {
                    "totalDistance": 39177603,
                    "totalSteps": 42753228,
                    "totalActiveDays": 3078,
                    "totalGoalsMetInDays": 1641,
                },
                "user_statistics": {},
                "effective_goals": [{"goalType": "INTENSITY_MINUTES", "goalValue": 150.0}],
                "fastest_splits_running": [
                    {"distance": 1000, "activityId": 1, "activityDate": "2026-12-04", "time": 271.85}
                ],
                "courses": [
                    {
                        "courseId": 10,
                        "courseName": "Vitosha Loop",
                        "activityType": {"typeKey": "trail_running"},
                        "distanceMeters": 12500.0,
                        "elevationGainMeters": 600,
                        "elevationLossMeters": 600,
                        "createDate": "2025-06-01",
                    }
                ],
                "earned_badges": [
                    {
                        "badgeId": 1822,
                        "badgeKey": "sleep_30_days",
                        "badgeName": "Sleep Savant",
                        "badgeCategoryId": 7,
                        "badgeDifficultyId": 1,
                        "badgePoints": 2,
                        "badgeStartDate": "2026-11-01T00:00:00.0",
                        "badgeEarnedNumber": 1,
                    }
                ],
                "race_predictions_monthly": [
                    {
                        "calendarDate": "2026-11-30",
                        "time5K": 1469,
                        "time10K": 3179,
                        "timeHalfMarathon": 7259,
                        "timeMarathon": 16406,
                    }
                ],
                "endurance_score_weekly": {
                    "groupMap": {
                        "2026-11-24": {"groupAverage": 5600, "groupMax": 5700}
                    }
                },
            }

        if name == "get_historical_wellness_range":
            start_d = str(args["start_date"])
            return {
                "start_date": start_d,
                "end_date": str(args["end_date"]),
                "daily_steps": [
                    {"calendarDate": start_d, "totalSteps": 8400, "stepGoal": 10000, "totalDistance": 6700}
                ],
                "rhr_daily": [{"calendarDate": start_d, "value": 58.0}],
                "sleep_daily": [
                    {
                        "calendarDate": start_d,
                        "values": {
                            "totalSleepTimeInSeconds": 25200,
                            "deepTime": 4200,
                            "lightTime": 16200,
                            "remTime": 4800,
                            "awakeTime": 300,
                            "sleepScore": 79,
                            "sleepScoreQuality": "GOOD",
                            "avgHeartRate": 57.0,
                            "sleepNeed": 480,
                        },
                    }
                ],
                "hrv_range": {
                    "hrvSummaries": [
                        {
                            "calendarDate": start_d,
                            "lastNightAvg": 52,
                            "weeklyAvg": 50,
                            "status": "BALANCED",
                            "baseline": {"balancedLow": 42, "balancedUpper": 65},
                        }
                    ]
                },
                "training_readiness_range": [
                    {"calendarDate": start_d, "inputContext": "AFTER_WAKEUP_RESET", "score": 81, "level": "HIGH"}
                ],
                "hill_score_range": {"hillScoreDTOList": []},
                "vo2_max_range": [{"generic": {"calendarDate": start_d, "vo2MaxPreciseValue": 48.5}}],
            }

        if name == "get_body_and_hydration":
            start_date = str(args.get("start_date", ""))
            year = start_date[:4]
            entries = self.weigh_ins_by_year.get(year, [])
            return {
                "start_date": start_date,
                "end_date": args.get("end_date"),
                "body_composition": {"dateWeightList": entries},
                "weigh_ins": {"dailyWeightSummaries": []},
                "hydration": {"valueInML": 2100},
                "blood_pressure": {"measurementSummaries": []},
            }

        target_date = str(args.get("date") or self.today.isoformat())
        if target_date in self.rate_limit_on_dates:
            raise sync.RateLimitError("429 Too Many Requests")

        if name == "get_auto_detected_activities":
            events = [dict(e) for e in self.auto_events_by_date.get(target_date, [])]
            if args.get("enrich"):
                for e in events:
                    e.setdefault("avg_hr", 104)
                    e.setdefault("max_hr", 122)
                    e.setdefault("body_battery_diff", -4)
                    e["hr_enriched"] = True
            return {
                "date": target_date,
                "events": events,
            }

        if name == "get_daily_health":
            return {
                "date": target_date,
                "summary": {
                    "totalSteps": 9500,
                    "dailyStepGoal": 10000,
                    "totalDistanceMeters": 7650,
                    "floorsAscended": 12.0,
                    "totalKilocalories": 2450.0,
                    "activeKilocalories": 620.0,
                    "bmrKilocalories": 1830.0,
                    "moderateIntensityMinutes": 25,
                    "vigorousIntensityMinutes": 35,
                    "restingHeartRate": 54,
                    "minHeartRate": 50,
                    "maxHeartRate": 172,
                    "lastSevenDaysAvgRestingHeartRate": 55,
                    "averageStressLevel": 26,
                    "maxStressLevel": 82,
                    "restStressDuration": 36000,
                    "lowStressDuration": 18000,
                    "mediumStressDuration": 3600,
                    "highStressDuration": 900,
                    "bodyBatteryHighestValue": 88,
                    "bodyBatteryLowestValue": 22,
                    "bodyBatteryChargedValue": 64,
                    "bodyBatteryDrainedValue": 55,
                    "bodyBatteryAtWakeTime": 85,
                    "bodyBatteryDuringSleep": 60,
                    "avgWakingRespirationValue": 14.2,
                },
                "heart_rate": {"restingHeartRate": 54},
                "stress": {"avgStressLevel": 26},
                "body_battery": [{"charged": 64, "drained": 55}],
                "spo2": {"averageSpO2": 97.5, "lowestSpo2": 93.0},
                "respiration": {"avgWakingRespirationValue": 14.2, "avgSleepRespirationValue": 13.8},
                "auto_detected_events": self.auto_events_by_date.get(target_date, []),
            }

        if name == "get_sleep_and_hrv":
            return {
                "date": target_date,
                "sleep": {
                    "dailySleepDTO": {
                        "sleepTimeSeconds": 27000,
                        "deepSleepSeconds": 4500,
                        "lightSleepSeconds": 17100,
                        "remSleepSeconds": 5400,
                        "awakeSleepSeconds": 600,
                        "avgHeartRate": 56.0,
                        "avgSleepStress": 14.5,
                        "sleepScores": {
                            "overall": {"value": 82, "qualifierKey": "GOOD"}
                        },
                        "sleepNeed": {"actual": 480},
                    }
                },
                "hrv": {
                    "hrvSummary": {
                        "lastNightAvg": 58,
                        "weeklyAvg": 55,
                        "lastNight5MinHigh": 82,
                        "status": "BALANCED",
                        "baseline": {"balancedLow": 45, "balancedUpper": 68},
                    }
                },
            }

        if name == "get_training_metrics":
            return {
                "date": target_date,
                "training_readiness": [
                    {
                        "inputContext": "BEFORE_SLEEP",
                        "score": 50,
                        "level": "MODERATE",
                    },
                    {
                        "inputContext": "AFTER_WAKEUP_RESET",
                        "score": 84,
                        "level": "HIGH",
                        "recoveryTime": 6,
                        "acuteLoad": 140,
                    },
                ],
                "training_status": {
                    "mostRecentVO2Max": {
                        "generic": {"vo2MaxPreciseValue": 49.4, "vo2MaxValue": 49.0}
                    },
                    "mostRecentTrainingLoadBalance": {
                        "metricsTrainingLoadBalanceDTOMap": {
                            "111": {
                                "primaryTrainingDevice": True,
                                "trainingBalanceFeedbackPhrase": "BALANCED",
                            }
                        }
                    },
                    "mostRecentTrainingStatus": {
                        "latestTrainingStatusData": {
                            "111": {
                                "primaryTrainingDevice": True,
                                "trainingStatusFeedbackPhrase": "PRODUCTIVE",
                                "acuteTrainingLoadDTO": {
                                    "dailyTrainingLoadAcute": 180,
                                    "dailyTrainingLoadChronic": 160,
                                    "dailyAcuteChronicWorkloadRatio": 1.12,
                                    "acwrStatus": "OPTIMAL",
                                },
                            }
                        }
                    },
                },
                "max_metrics": [],
                "race_predictions": {
                    "time5K": 1320,
                    "time10K": 2820,
                    "timeHalfMarathon": 6420,
                    "timeMarathon": 14400,
                },
                "endurance_score": {"overallScore": 5900},
                "hill_score": {"unavailable": "not supported"},
            }

        raise AssertionError(f"Unexpected tool call: {name}")


def _make_activity(
    act_id: int,
    start_local: str,
    act_type: str = "running",
    name: str = "Morning Run",
    duration_s: float = 3000.0,
) -> dict[str, Any]:
    return {
        "activityId": act_id,
        "activityName": name,
        "startTimeLocal": start_local,
        "activityType": {"typeKey": act_type},
        "distance": 10000.0 if act_type == "running" else 0.0,
        "duration": duration_s,
        "elapsedDuration": duration_s,
        "movingDuration": duration_s - 50.0,
        "averageSpeed": 3.333 if act_type == "running" else 0.0,
        "calories": 650.0,
        "averageHR": 152.0,
        "maxHR": 176.0,
        "elevationGain": 85.0,
        "aerobicTrainingEffect": 3.6,
        "anaerobicTrainingEffect": 0.9,
        "activityTrainingLoad": 125.5,
        "trainingEffectLabel": "AEROBIC_BASE",
        "vO2MaxValue": 49.0,
        "steps": 9800,
        "moderateIntensityMinutes": 10,
        "vigorousIntensityMinutes": 40,
        "differenceBodyBattery": -18,
        "hrTimeInZone_1": 120.0,
        "hrTimeInZone_2": 1200.0,
        "hrTimeInZone_3": 1400.0,
        "hrTimeInZone_4": 280.0,
        "hrTimeInZone_5": 0.0,
        "summarizedExerciseSets": (
            [
                {"category": "PUSH_UP", "sets": 3, "reps": 20},
                {"category": "PULL_UP", "sets": 3, "reps": 10},
            ]
            if act_type == "strength_training"
            else None
        ),
    }


def test_incremental_daily_sync_skips_finalized_and_backfills_auto_events(
    tmp_path: Path,
) -> None:
    today = datetime.date(2026, 12, 5)
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)
    client = FakeMcpClient(
        today=today,
        auto_events_by_date={
            "2026-11-30": [
                {
                    "calendarDate": "2026-11-30",
                    "activityType": "walking",
                    "duration": 22,
                    "startTimestampLocal": "2026-11-30T12:00:00.0",
                    "endTimestampLocal": "2026-11-30T12:22:00.0",
                }
            ]
        },
    )

    dates = [today - datetime.timedelta(days=i) for i in range(6)]
    first = asyncio.run(
        sync.sync_daily_records(
            client,
            raw_dir,
            today=today,
            dates=dates,
            refresh_days=3,
            delay=0.0,
            force=False,
        )
    )
    assert first == {
        "fetched": 6,
        "backfilled_events": 0,
        "skipped": 0,
        "rate_limited": False,
    }

    # Simulate an older cached finalized file from before Move IQ enrichment existed
    old_path = raw_dir / "daily" / "2026-11-30.json"
    old_rec = json.loads(old_path.read_text(encoding="utf-8"))
    del old_rec["daily_health"]["auto_detected_events"]
    old_path.write_text(json.dumps(old_rec), encoding="utf-8")

    # Also simulate a finalized cached day that has Move IQ events WITHOUT hr_enriched
    old2_path = raw_dir / "daily" / "2026-12-01.json"
    old2_rec = json.loads(old2_path.read_text(encoding="utf-8"))
    old2_rec["daily_health"]["auto_detected_events"] = [
        {
            "calendarDate": "2026-12-01",
            "activityType": "walking",
            "duration": 15,
            "startTimestampLocal": "2026-12-01T10:00:00.0",
            "endTimestampLocal": "2026-12-01T10:15:00.0",
        }
    ]
    old2_path.write_text(json.dumps(old2_rec), encoding="utf-8")

    # Second run backfills Move IQ + enrichment for 2026-11-30 and 2026-12-01, skips 2026-12-02, refreshes recent 3
    client.calls.clear()
    second = asyncio.run(
        sync.sync_daily_records(
            client,
            raw_dir,
            today=today,
            dates=dates,
            refresh_days=3,
            delay=0.0,
            force=False,
        )
    )
    assert second == {
        "fetched": 3,
        "backfilled_events": 2,
        "skipped": 1,
        "rate_limited": False,
    }
    auto_calls = [c for c in client.calls if c[0] == "get_auto_detected_activities"]
    assert len(auto_calls) == 2
    assert {c[1]["date"] for c in auto_calls} == {"2026-11-30", "2026-12-01"}
    assert all(c[1].get("enrich") is True for c in auto_calls)

    # Third run skips all 3 finalized days cleanly
    third = asyncio.run(
        sync.sync_daily_records(
            client,
            raw_dir,
            today=today,
            dates=dates,
            refresh_days=3,
            delay=0.0,
            force=False,
        )
    )
    assert third["skipped"] == 3
    assert third["backfilled_events"] == 0


def test_activities_full_then_incremental_early_stop(tmp_path: Path) -> None:
    today = datetime.date(2026, 12, 5)
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    page0 = [_make_activity(1000 + i, "2026-10-01 08:00:00") for i in range(100)]
    page1 = [_make_activity(2000, "2026-09-15 08:00:00")]
    client = FakeMcpClient(
        today=today,
        activities_pages={0: page0, 100: page1},
    )

    count1 = asyncio.run(
        sync.sync_activities(client, raw_dir, full=False, delay=0.0, today=today)
    )
    assert count1 == 101
    list_calls = [c for c in client.calls if c[0] == "list_activities"]
    assert [c[1]["start"] for c in list_calls] == [0, 100]

    client.calls.clear()
    count2 = asyncio.run(
        sync.sync_activities(client, raw_dir, full=False, delay=0.0, today=today)
    )
    assert count2 == 100
    list_calls2 = [c for c in client.calls if c[0] == "list_activities"]
    assert [c[1]["start"] for c in list_calls2] == [0]


def test_body_composition_yearly_chunking_dedup_and_kg_conversion(
    tmp_path: Path,
) -> None:
    today = datetime.date(2026, 12, 5)
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    client = FakeMcpClient(
        today=today,
        weigh_ins_by_year={
            "2026": [
                {
                    "samplePk": 101,
                    "calendarDate": "2026-12-02",
                    "timestampGMT": 1796187443000,
                    "weight": 82419.0,
                    "bmi": 26.0,
                    "bodyFat": 24.4,
                    "bodyWater": 55.2,
                    "muscleMass": 33369,
                    "boneMass": 4929,
                    "sourceType": "INDEX_SCALE",
                }
            ],
            "2020": [
                {
                    "samplePk": 55,
                    "calendarDate": "2020-01-08",
                    "timestampGMT": 1578470000000,
                    "weight": 80000.0,
                    "bmi": 25.2,
                    "bodyFat": 22.0,
                    "bodyWater": 56.0,
                    "muscleMass": 34000,
                    "boneMass": 5000,
                    "sourceType": "INDEX_SCALE",
                },
                {
                    "samplePk": 55,
                    "calendarDate": "2020-01-08",
                    "timestampGMT": 1578470000000,
                    "weight": 80000.0,
                    "bmi": 25.2,
                    "bodyFat": 22.0,
                    "bodyWater": 56.0,
                    "muscleMass": 34000,
                    "boneMass": 5000,
                    "sourceType": "INDEX_SCALE",
                },
            ],
        },
    )

    asyncio.run(
        sync.sync_body_composition(client, raw_dir, full=False, delay=0.0, today=today)
    )
    body_calls = [c for c in client.calls if c[0] == "get_body_and_hydration"]
    assert len(body_calls) == (today.year - sync.BODY_HISTORY_START_YEAR + 1)

    summary = sync.generate_exports(tmp_path, skip_charts=True)
    assert summary["body_count"] == 2

    with (tmp_path / "latest" / "body_composition.csv").open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 2
    assert rows[0]["date"] == "2020-01-08"
    assert rows[0]["weight_kg"] == "80.0"
    assert rows[1]["date"] == "2026-12-02"
    assert rows[1]["weight_kg"] == "82.42"
    assert rows[1]["muscle_mass_kg"] == "33.37"
    assert rows[1]["bone_mass_kg"] == "4.93"


def test_full_pipeline_move_iq_dedup_splits_sets_weekly_db_charts_and_context(
    tmp_path: Path,
) -> None:
    today = datetime.date(2026, 12, 5)
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    # Pre-populate profile_context.md and AGENTS.md to test embedding and latest/ mirroring
    (tmp_path / "profile_context.md").write_text(
        "# Athlete Profile & Context\n"
        "<!-- hidden comment -->\n"
        "## Goals\n"
        "Run 10K under 48 minutes.\n",
        encoding="utf-8",
    )
    (tmp_path / "AGENTS.md").write_text("# Test Health Analysis Guide\n", encoding="utf-8")

    client = FakeMcpClient(
        today=today,
        activities_pages={
            0: [
                _make_activity(1, "2026-12-04 07:30:00", "running", "Sofia Base", duration_s=3600.0),
                _make_activity(2, "2026-11-27 14:49:41", "strength_training", "Strength", duration_s=611.0),
            ]
        },
        activity_details_by_id={
            1: {
                "activity_id": 1,
                "summary": {"activityId": 1, "startTimeLocal": "2026-12-04 07:30:00"},
                "splits": {
                    "lapDTOs": [
                        {"lapIndex": 1, "distance": 1000.0, "duration": 300.0, "movingDuration": 300.0, "averageSpeed": 3.33, "averageHR": 140.0, "averageRunCadence": 170.0, "strideLength": 105.0, "verticalOscillation": 8.5, "groundContactTime": 260.0},
                        {"lapIndex": 2, "distance": 1000.0, "duration": 300.0, "movingDuration": 300.0, "averageSpeed": 3.33, "averageHR": 140.0},
                        {"lapIndex": 3, "distance": 1000.0, "duration": 300.0, "movingDuration": 300.0, "averageSpeed": 3.33, "averageHR": 154.0},
                        {"lapIndex": 4, "distance": 1000.0, "duration": 300.0, "movingDuration": 300.0, "averageSpeed": 3.33, "averageHR": 154.0},
                    ]
                },
                "exercise_sets": {"exerciseSets": []},
                "weather": {
                    "temp": 50.0,
                    "apparentTemp": 48.2,
                    "relativeHumidity": 72,
                    "weatherTypeDTO": {"desc": "Mostly Cloudy"},
                },
            },
            2: {
                "activity_id": 2,
                "summary": {"activityId": 2, "startTimeLocal": "2026-11-27 14:49:41"},
                "splits": {"lapDTOs": []},
                "exercise_sets": {
                    "exerciseSets": [
                        {
                            "setType": "ACTIVE",
                            "duration": 42.5,
                            "repetitionCount": 12,
                            "weight": 20000.0,
                            "startTime": "2026-11-27T12:49:41.0",
                            "exercises": [
                                {"category": "UNKNOWN", "name": None, "probability": 25.0},
                                {"category": "PULL_UP", "name": "WIDE_GRIP", "probability": 75.0},
                            ],
                        }
                    ]
                },
            },
        },
        auto_events_by_date={
            "2026-12-04": [
                # Overlaps recorded run 07:30-08:30 -> must be excluded
                {
                    "calendarDate": "2026-12-04",
                    "activityType": "running",
                    "duration": 55,
                    "startTimestampLocal": "2026-12-04T07:32:00.0",
                    "endTimestampLocal": "2026-12-04T08:27:00.0",
                    "moderateIntensityMinutes": 5,
                    "vigorousIntensityMinutes": 50,
                },
                # Separate unrecorded afternoon walk -> must be kept
                {
                    "calendarDate": "2026-12-04",
                    "activityType": "walking",
                    "duration": 32,
                    "startTimestampLocal": "2026-12-04T16:00:00.0",
                    "endTimestampLocal": "2026-12-04T16:32:00.0",
                    "moderateIntensityMinutes": 10,
                    "vigorousIntensityMinutes": 2,
                    "avg_hr": 106,
                    "max_hr": 124,
                    "body_battery_diff": -4,
                    "hr_enriched": True,
                },
            ],
            "2026-12-05": [
                {
                    "calendarDate": "2026-12-05",
                    "activityType": "fitness_equipment",
                    "activitySubType": "elliptical",
                    "duration": 25,
                    "startTimestampLocal": "2026-12-05T08:00:00.0",
                    "endTimestampLocal": "2026-12-05T08:25:00.0",
                    "moderateIntensityMinutes": 4,
                    "vigorousIntensityMinutes": 18,
                    "avg_hr": 128,
                    "max_hr": 149,
                    "body_battery_diff": -7,
                    "hr_enriched": True,
                }
            ],
        },
        weigh_ins_by_year={
            "2026": [
                {
                    "samplePk": 900,
                    "calendarDate": "2026-12-02",
                    "timestampGMT": 1796187443000,
                    "weight": 82419.0,
                    "bmi": 26.0,
                    "bodyFat": 24.4,
                    "muscleMass": 33369,
                    "boneMass": 4929,
                    "sourceType": "INDEX_SCALE",
                },
                {
                    "samplePk": 899,
                    "calendarDate": "2026-11-25",
                    "timestampGMT": 1795582643000,
                    "weight": 83000.0,
                    "bmi": 26.2,
                    "bodyFat": 24.9,
                    "muscleMass": 33200,
                    "boneMass": 4920,
                    "sourceType": "INDEX_SCALE",
                },
            ]
        },
    )

    asyncio.run(sync.sync_user_and_workouts(client, raw_dir, delay=0.0))
    asyncio.run(sync.sync_records_and_gear(client, raw_dir))
    asyncio.run(sync.sync_athlete_profile(client, raw_dir, today=today))
    asyncio.run(sync.sync_activities(client, raw_dir, full=True, delay=0.0, today=today))
    asyncio.run(
        sync.sync_activity_details(
            client, raw_dir, detail_days=90, delay=0.0, force=False, today=today
        )
    )
    asyncio.run(sync.sync_body_composition(client, raw_dir, full=True, delay=0.0, today=today))
    hist_res = asyncio.run(
        sync.sync_historical_wellness(
            client,
            raw_dir,
            full_history=False,
            refresh_days=3,
            delay=0.0,
            today=today,
        )
    )
    assert hist_res["fetched"] >= 1
    asyncio.run(
        sync.sync_daily_records(
            client,
            raw_dir,
            today=today,
            dates=[today, today - datetime.timedelta(days=1)],
            refresh_days=3,
            delay=0.0,
            force=False,
        )
    )

    rc = sync.main(["--data-dir", str(tmp_path), "--export-only"])
    assert rc == 0

    with (tmp_path / "latest" / "activities.csv").open(encoding="utf-8") as fh:
        act_rows = list(csv.DictReader(fh))
    assert len(act_rows) == 4  # 2 recorded + 2 unrecorded Move IQ (overlapping run excluded!)
    by_id = {r["activity_id"]: r for r in act_rows}
    assert by_id["1"]["source"] == "recorded"
    assert by_id["1"]["aerobic_decoupling_pct"] == "9.1"
    assert by_id["1"]["weather_temp_c"] == "10.0"
    assert by_id["1"]["weather_feels_like_c"] == "9.0"
    assert by_id["1"]["weather_humidity_pct"] == "72"
    assert by_id["1"]["weather_desc"] == "Mostly Cloudy"
    auto_types = {r["type"] for r in act_rows if r["source"] == "auto_detected"}
    assert auto_types == {"walking", "elliptical"}
    assert by_id["auto_20261205T080000_elliptical"]["avg_hr"] == "128"
    assert by_id["auto_20261205T080000_elliptical"]["max_hr"] == "149"
    assert by_id["auto_20261205T080000_elliptical"]["body_battery_diff"] == "-7"

    with (tmp_path / "latest" / "move_iq_events.csv").open(encoding="utf-8") as fh:
        miq_rows = list(csv.DictReader(fh))
    assert len(miq_rows) == 3
    assert sum(1 for r in miq_rows if r["overlaps_recorded"] == "1") == 1
    assert sum(1 for r in miq_rows if r["overlaps_recorded"] == "0") == 2

    with (tmp_path / "latest" / "daily_health.csv").open(encoding="utf-8") as fh:
        daily_rows = list(csv.DictReader(fh))
    assert len(daily_rows) >= 20  # Merged multi-year historical range + per-day records
    assert daily_rows[0]["date"] == "2017-01-01"
    assert daily_rows[0]["steps"] == "8400"
    assert daily_rows[-2]["date"] == "2026-12-04"
    assert daily_rows[-2]["auto_activity_count"] == "1"
    assert daily_rows[-2]["auto_activity_min"] == "32.0"
    assert daily_rows[-1]["auto_activity_count"] == "1"
    assert daily_rows[-1]["auto_activity_min"] == "25.0"

    with (tmp_path / "latest" / "fitness_benchmarks.csv").open(encoding="utf-8") as fh:
        bench_rows = list(csv.DictReader(fh))
    assert {r["category"] for r in bench_rows} == {
        "fitness_age_weekly",
        "race_predictions_monthly",
        "endurance_score_weekly",
        "fastest_splits_running",
        "road_activity_best",
    }
    assert (tmp_path / "latest" / "AGENTS.md").read_text(encoding="utf-8") == "# Test Health Analysis Guide\n"

    with (tmp_path / "latest" / "activity_splits.csv").open(encoding="utf-8") as fh:
        splits = list(csv.DictReader(fh))
    assert len(splits) == 4
    assert splits[-1]["stride_length_cm"] == "105.0"

    with (tmp_path / "latest" / "strength_sets.csv").open(encoding="utf-8") as fh:
        sets = list(csv.DictReader(fh))
    assert len(sets) == 1
    assert sets[0]["category"] == "PULL_UP"
    assert sets[0]["weight_kg"] == "20.0"

    with (tmp_path / "latest" / "weekly_summary.csv").open(encoding="utf-8") as fh:
        weekly = list(csv.DictReader(fh))
    assert len(weekly) >= 2
    assert weekly[-1]["weight_delta_kg"] == "-0.58"

    brief = (tmp_path / "latest" / "health_brief.md").read_text(encoding="utf-8")
    assert "Run 10K under 48 minutes." in brief
    assert "hidden comment" not in brief
    assert "Gear maintenance/replacement threshold: scott (BIKE) is at 90.0%" in brief
    assert "## Recent 15 Recorded Workouts" in brief
    assert "## Recent 15 Unrecorded Move IQ Activities" in brief
    assert "128/149" in brief
    assert "Unrecorded / Auto-Detected Move IQ" in brief
    assert "5K Run | 23:00" in brief
    assert "Pace `5:00/km` | HR 173 bpm | Running FTP 387 W" in brief
    assert "## Athlete Biometrics, Zones & Lifetime Totals" in brief
    assert "Fitness Age: **37.2**" in brief
    assert "Vitosha Loop" in brief
    assert "Sleep Savant" in brief

    # Verify SQLite health.db is queryable via server.query_local_health_db
    db_res = asyncio.run(
        server.mcp.call_tool(
            "query_local_health_db",
            {
                "sql": "SELECT source, COUNT(*) AS cnt FROM activities GROUP BY source ORDER BY source",
                "data_dir": str(tmp_path),
            },
        )
    )
    assert db_res.structured_content["rows"] == [
        {"source": "auto_detected", "cnt": 2},
        {"source": "recorded", "cnt": 2},
    ]

    miq_db_res = asyncio.run(
        server.mcp.call_tool(
            "query_local_health_db",
            {
                "sql": "SELECT overlaps_recorded, COUNT(*) AS cnt FROM move_iq_events GROUP BY overlaps_recorded ORDER BY overlaps_recorded",
                "data_dir": str(tmp_path),
            },
        )
    )
    assert miq_db_res.structured_content["rows"] == [
        {"overlaps_recorded": 0, "cnt": 2},
        {"overlaps_recorded": 1, "cnt": 1},
    ]

    badges_res = asyncio.run(
        server.mcp.call_tool(
            "query_local_health_db",
            {"sql": "SELECT name, points FROM earned_badges", "data_dir": str(tmp_path)},
        )
    )
    assert badges_res.structured_content["rows"] == [{"name": "Sleep Savant", "points": 2}]

    # Verify PNG charts were generated
    charts_dir = tmp_path / "latest" / "charts"
    assert (charts_dir / "recovery_trends_90d.png").is_file()
    assert (charts_dir / "training_load_90d.png").is_file()
    assert (charts_dir / "body_composition_history.png").is_file()
    assert (charts_dir / "long_term_wellness_history.png").is_file()
    # CLI report runner should also succeed
    assert report.main(["--data-dir", str(tmp_path)]) == 0


def test_rate_limit_gracefully_saves_partial_exports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    today = datetime.date(2026, 12, 5)
    client = FakeMcpClient(
        today=today,
        rate_limit_on_dates={"2026-12-04"},
    )
    monkeypatch.setattr(sync, "McpGarminClient", lambda **_: client)

    args = sync.build_parser().parse_args(
        ["--data-dir", str(tmp_path), "--days", "3", "--delay", "0", "--no-charts"]
    )
    monkeypatch.setattr(
        sync,
        "_build_date_list",
        lambda **_: [
            datetime.date(2026, 12, 5),
            datetime.date(2026, 12, 4),
            datetime.date(2026, 12, 3),
        ],
    )

    rc = asyncio.run(sync.run_sync(args))
    assert rc == 0
    assert (tmp_path / "raw" / "daily" / "2026-12-05.json").is_file()
    assert not (tmp_path / "raw" / "daily" / "2026-12-04.json").is_file()
    assert (tmp_path / "latest" / "daily_health.csv").is_file()
    assert (tmp_path / "latest" / "health_brief.md").is_file()
    assert (tmp_path / "health.db").is_file()


def test_gdrive_refresh_upsert_and_rclone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token_file = tmp_path / "tokens" / "gdrive_tokens.json"
    gdrive._atomic_write_secret_json(
        token_file,
        {
            "client_id": "cid",
            "client_secret": "csec",
            "access_token": "expired",
            "refresh_token": "rtok",
            "expires_at": 0,
        },
    )
    assert stat.S_IMODE(token_file.stat().st_mode) == 0o600

    local_dir = tmp_path / "latest"
    (local_dir / "charts").mkdir(parents=True)
    (local_dir / "health_brief.md").write_text("# Brief\n", encoding="utf-8")
    (local_dir / "charts" / "recovery_trends_90d.png").write_bytes(b"\x89PNG\r\n")

    requests_seen: list[tuple[str, str]] = []

    class FakeResp:
        def __init__(self, payload: dict[str, Any]) -> None:
            self._data = json.dumps(payload).encode("utf-8")

        def read(self) -> bytes:
            return self._data

        def __enter__(self) -> FakeResp:
            return self

        def __exit__(self, *_: Any) -> None:
            return None

    def fake_urlopen(req: Any, timeout: int = 60) -> FakeResp:
        requests_seen.append((req.get_method(), req.full_url))
        if "oauth2.googleapis.com/token" in req.full_url:
            return FakeResp({"access_token": "fresh-tok", "expires_in": 3600})
        if req.get_method() == "GET" and "q=" in req.full_url:
            if "health_brief.md" in req.full_url:
                return FakeResp({"files": [{"id": "existing-brief-id", "name": "health_brief.md"}]})
            return FakeResp({"files": []})
        if req.get_method() == "POST":
            return FakeResp({"id": "created-id"})
        if req.get_method() == "PATCH":
            return FakeResp({"id": "existing-brief-id"})
        raise AssertionError(f"Unexpected request: {req.get_method()} {req.full_url}")

    monkeypatch.setattr(gdrive.urllib.request, "urlopen", fake_urlopen)
    summary = gdrive.upload_dir_to_gdrive(
        local_dir, folder_name="Garmin Health", token_file=token_file
    )
    assert summary == {
        "folder_name": "Garmin Health",
        "uploaded": 2,
        "updated": 1,
        "created": 1,
    }
    assert any(m == "PATCH" for m, _ in requests_seen)

    # rclone missing raises clear RuntimeError
    monkeypatch.setattr(gdrive.shutil, "which", lambda _name: None)
    with pytest.raises(RuntimeError, match="rclone is not installed"):
        gdrive.sync_dir_with_rclone(local_dir, "gdrive:GarminHealth")


def test_mcp_client_backoff_retries_and_handshake(tmp_path: Path) -> None:
    async def _handshake() -> dict[str, Any]:
        async with sync.McpGarminClient(
            token_dir=str(tmp_path / "tokens"),
            backoff_seconds=(0, 0),
        ) as client:
            assert client._session is not None
            listed = await client._session.list_tools()
            return {"tools": {t.name for t in listed.tools}}

    res = asyncio.run(_handshake())
    assert "get_daily_health" in res["tools"]
    assert "get_auto_detected_activities" in res["tools"]
    assert "query_local_health_db" in res["tools"]

    attempts = 0

    async def _flaky_call(_name: str, _args: dict[str, Any]) -> dict[str, Any]:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise sync.RateLimitError("429 Too Many Requests")
        return {"ok": True}

    client = sync.McpGarminClient(backoff_seconds=(0, 0, 0))
    client._call_once = _flaky_call  # type: ignore[method-assign]
    out = asyncio.run(client.call_tool("get_daily_health", {}))
    assert out == {"ok": True}
    assert attempts == 3


def test_promote_list_dry_run_and_confirm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    latest_dir = tmp_path / "latest"
    latest_dir.mkdir(parents=True)
    today_str = datetime.date.today().isoformat()
    old_str = (datetime.date.today() - datetime.timedelta(days=45)).isoformat()
    with (latest_dir / "activities.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "activity_id",
                "source",
                "date",
                "start_time_local",
                "name",
                "type",
                "duration_min",
                "avg_hr",
                "max_hr",
                "body_battery_diff",
            ],
        )
        writer.writeheader()
        writer.writerow(
            {
                "activity_id": "rec_1",
                "source": "recorded",
                "date": today_str,
                "start_time_local": f"{today_str} 07:00:00",
                "name": "Run",
                "type": "running",
                "duration_min": "40.0",
            }
        )
        writer.writerow(
            {
                "activity_id": f"auto_{today_str.replace('-', '')}T090000_elliptical",
                "source": "auto_detected",
                "date": today_str,
                "start_time_local": f"{today_str} 09:00:00",
                "name": "Auto-detected Elliptical",
                "type": "elliptical",
                "duration_min": "30.0",
                "avg_hr": "132",
                "max_hr": "151",
                "body_battery_diff": "-6",
            }
        )
        writer.writerow(
            {
                "activity_id": f"auto_{old_str.replace('-', '')}T100000_walking",
                "source": "auto_detected",
                "date": old_str,
                "start_time_local": f"{old_str} 10:00:00",
                "name": "Auto-detected Walking",
                "type": "walking",
                "duration_min": "10.0",
            }
        )

    assert promote.main(["--data-dir", str(tmp_path), "--days", "30", "--min-minutes", "15"]) == 0
    list_out = capsys.readouterr().out
    assert "elliptical" in list_out
    assert "walking" not in list_out

    called: list[dict[str, Any]] = []

    class FakePromoteClient:
        def create_manual_activity(self, **kwargs: Any) -> dict[str, Any]:
            called.append(kwargs)
            return {"activityId": 999888}

    monkeypatch.setattr(auth.session, "call", lambda fn: fn(FakePromoteClient()))

    target_id = f"auto_{today_str.replace('-', '')}T090000_elliptical"
    assert promote.main(["--data-dir", str(tmp_path), "--id", target_id]) == 0
    dry_out = capsys.readouterr().out
    assert "[DRY-RUN]" in dry_out
    assert called == []

    assert (
        promote.main(
            [
                "--data-dir",
                str(tmp_path),
                "--id",
                target_id,
                "--type",
                "cycling",
                "--name",
                "Forgotten Ride",
                "--distance-km",
                "12.5",
                "--timezone",
                "Europe/Sofia",
                "--confirm",
            ]
        )
        == 0
    )
    confirm_out = capsys.readouterr().out
    assert "[OK] Created private Garmin activity (id=999888)" in confirm_out
    assert len(called) == 1
    assert called[0]["type_key"] == "cycling"
    assert called[0]["distance_km"] == 12.5
    assert called[0]["duration_min"] == 30
    assert called[0]["activity_name"] == "Forgotten Ride"
    assert called[0]["time_zone"] == "Europe/Sofia"


def test_is_transient_message_matches_network_errors() -> None:
    assert sync._is_transient_message(
        "Error executing tool get_user_and_devices: Login failed: Failed to retrieve social profile: network error"
    )
    assert sync._is_transient_message("Temporary failure in name resolution")
    assert sync._is_transient_message("Network is unreachable")
    assert sync._is_transient_message("Connection reset by peer")
    assert not sync._is_transient_message("Garmin tokens not found")


def test_mcp_client_exits_cleanly_on_tool_error(tmp_path: Path) -> None:
    empty_tokens = tmp_path / "empty_tokens"
    empty_tokens.mkdir()

    async def _run() -> None:
        async with sync.McpGarminClient(
            token_dir=str(empty_tokens), backoff_seconds=()
        ) as client:
            await asyncio.wait_for(
                client.call_tool("get_user_and_devices"), timeout=5.0
            )

    with pytest.raises(RuntimeError, match="Garmin tokens not found"):
        asyncio.run(_run())


def test_p0_recovery_time_sentinels_ghost_sleep_and_partial_day(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    daily_dir = raw_dir / "daily"
    hist_dir = raw_dir / "historical_wellness"
    daily_dir.mkdir(parents=True)
    hist_dir.mkdir(parents=True)

    # Historical ghost sleep row (2019-10-25: 0 steps, 41340s light, 0 deep/rem/hr/score)
    (hist_dir / "2019_H2.json").write_text(
        json.dumps(
            {
                "daily_steps": [{"calendarDate": "2019-10-25", "totalSteps": 0}],
                "sleep_daily": [
                    {
                        "calendarDate": "2019-10-25",
                        "values": {
                            "totalSleepTimeInSeconds": 41340,
                            "deepTime": 0,
                            "lightTime": 41340,
                            "remTime": 0,
                            "awakeTime": 0,
                            "gmtSleepStartTimeInMillis": 1571956020000,
                            "localSleepStartTimeInMillis": 1571966820000,
                            "gmtSleepEndTimeInMillis": 1571997360000,
                            "localSleepEndTimeInMillis": 1572008160000,
                        },
                    }
                ],
                "training_readiness_range": [
                    {"calendarDate": "2024-07-20", "inputContext": "AFTER_WAKEUP_RESET", "score": 10, "recoveryTime": 5760}
                ],
            }
        ),
        encoding="utf-8",
    )

    # Dec 19: sensor off overnight, -1 stress sentinel, provisional midday RHR
    (daily_dir / "2026-12-19.json").write_text(
        json.dumps(
            {
                "date": "2026-12-19",
                "daily_health": {
                    "summary": {
                        "totalSteps": 10258,
                        "restingHeartRate": 76,
                        "averageStressLevel": -1,
                        "measurableAwakeDuration": 10000,
                        "measurableAsleepDuration": 0,
                        "bodyBatteryHighestValue": 39,
                        "bodyBatteryAtWakeTime": None,
                        "activeKilocalories": 300,
                    },
                    "stress": {"avgStressLevel": -1},
                },
                "sleep_and_hrv": {"sleep": {"dailySleepDTO": {}}, "hrv": {"hrvSummary": {}}},
                "training_metrics": {"training_readiness": [{"score": 50, "recoveryTime": 1066}]},
            }
        ),
        encoding="utf-8",
    )

    # Dec 21: complete day with normal sleep and recoveryTime=1066 min (17.8 h)
    (daily_dir / "2026-12-21.json").write_text(
        json.dumps(
            {
                "date": "2026-12-21",
                "daily_health": {
                    "summary": {
                        "totalSteps": 9000,
                        "restingHeartRate": 62,
                        "averageStressLevel": 25,
                        "bodyBatteryHighestValue": 70,
                        "bodyBatteryAtWakeTime": 68,
                        "activeKilocalories": 500,
                        "durationInMilliseconds": 86400000,
                    }
                },
                "sleep_and_hrv": {
                    "sleep": {
                        "dailySleepDTO": {
                            "sleepTimeSeconds": 25200,
                            "avgHeartRate": 60,
                            "sleepScores": {"overall": {"value": 80}},
                        }
                    },
                    "hrv": {"hrvSummary": {"lastNightAvg": 50}},
                },
                "training_metrics": {"training_readiness": [{"score": 70, "recoveryTime": 1066}]},
            }
        ),
        encoding="utf-8",
    )

    # Dec 22: partial current morning (373 steps, durationInMilliseconds < 23h, recoveryTime=87 min -> 1.5 h)
    (daily_dir / "2026-12-22.json").write_text(
        json.dumps(
            {
                "date": "2026-12-22",
                "daily_health": {
                    "summary": {
                        "totalSteps": 373,
                        "restingHeartRate": 62,
                        "averageStressLevel": 24,
                        "bodyBatteryHighestValue": 38,
                        "bodyBatteryAtWakeTime": 37,
                        "activeKilocalories": 174,
                        "durationInMilliseconds": 31080000,
                    }
                },
                "sleep_and_hrv": {
                    "sleep": {
                        "dailySleepDTO": {
                            "sleepTimeSeconds": 23820,
                            "avgHeartRate": 61,
                            "sleepScores": {"overall": {"value": 74}},
                            "sleepStartTimestampGMT": 1797887991000,
                            "sleepStartTimestampLocal": 1797895191000,
                            "sleepEndTimestampGMT": 1797916311000,
                            "sleepEndTimestampLocal": 1797923511000,
                        },
                        "sleepHeartRate": [
                            {"startGMT": 1797890000000, "value": 64},
                            {"startGMT": 1797895000000, "value": 60},
                            {"startGMT": 1797908000000, "value": 56},
                            {"startGMT": 1797915000000, "value": 62},
                        ],
                        "sleepLevels": [
                            {"startGMT": "2026-12-21T21:30:00.0", "endGMT": "2026-12-21T21:35:00.0", "activityLevel": 3.0},
                            {"startGMT": "2026-12-22T04:00:00.0", "endGMT": "2026-12-22T04:20:00.0", "activityLevel": 2.0},
                            {"startGMT": "2026-12-22T04:50:00.0", "endGMT": "2026-12-22T05:11:51.0", "activityLevel": 3.0},
                        ],
                    },
                    "hrv": {"hrvSummary": {"lastNightAvg": 48}},
                },
                "training_metrics": {"training_readiness": [{"score": 60, "recoveryTime": 87}]},
            }
        ),
        encoding="utf-8",
    )

    # Zeroed BIA row on 2025-11-18
    (raw_dir / "body_composition.json").write_text(
        json.dumps(
            {
                "weigh_ins": {
                    "bad_bia": {
                        "samplePk": 1,
                        "calendarDate": "2025-11-18",
                        "timestampGMT": 1763446592000,
                        "weight": 79640.0,
                        "bmi": 25.1,
                        "bodyFat": 0.0,
                        "bodyWater": 0.0,
                        "muscleMass": 0.0,
                        "boneMass": 0.0,
                        "sourceType": "INDEX_SCALE",
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    summary = sync.generate_exports(
        tmp_path, skip_charts=True, today=datetime.date(2026, 12, 22)
    )
    assert summary["manifest"]["latest_complete_date"] == "2026-12-21"

    with (tmp_path / "latest" / "daily_health.csv").open(encoding="utf-8") as fh:
        daily = {r["date"]: r for r in csv.DictReader(fh)}

    # Recovery time unit fix
    assert daily["2024-07-20"]["recovery_time_min"] == "5760"
    assert daily["2024-07-20"]["recovery_time_hours"] == "96.0"
    assert daily["2026-12-21"]["recovery_time_hours"] == "17.8"
    assert daily["2026-12-22"]["recovery_time_min"] == "87"
    assert daily["2026-12-22"]["recovery_time_hours"] == "1.5"

    # Ghost sleep nullified
    assert "UNWORN_GHOST_SLEEP" in json.loads(daily["2019-10-25"]["data_quality_flags"])
    assert daily["2019-10-25"]["sleep_hours"] == ""

    # -1 sentinel sanitized & provisional RHR flagged
    assert daily["2026-12-19"]["stress_avg"] == ""
    dec19_flags = set(json.loads(daily["2026-12-19"]["data_quality_flags"]))
    assert {"SENSOR_OFF_OVERNIGHT", "PROVISIONAL_RHR"} <= dec19_flags

    # Sleep architecture metrics
    assert daily["2026-12-22"]["sleep_start_utc"].endswith("Z")
    assert daily["2026-12-22"]["sleep_start_local"].endswith("+02:00")
    assert daily["2026-12-22"]["sleep_hr_first_half_avg"] == "62.0"
    assert daily["2026-12-22"]["sleep_hr_second_half_avg"] == "59.0"
    assert daily["2026-12-22"]["sleep_hr_min_time_local"].endswith("+02:00")
    assert daily["2026-12-22"]["final_90m_rem_min"] == "20.0"
    assert daily["2026-12-22"]["wake_bouts_count"] == "1"

    # Zeroed BIA row mapped to empty/NULL
    with (tmp_path / "latest" / "body_composition.csv").open(encoding="utf-8") as fh:
        bc = list(csv.DictReader(fh))
    assert bc[0]["weight_kg"] == "79.64"
    assert bc[0]["body_fat_pct"] == ""
    assert bc[0]["body_water_pct"] == ""
    assert bc[0]["muscle_mass_kg"] == ""
    assert bc[0]["bone_mass_kg"] == ""

    # Partial week excludes today's 373 steps from avg_steps
    with (tmp_path / "latest" / "weekly_summary.csv").open(encoding="utf-8") as fh:
        wk = list(csv.DictReader(fh))[-1]
    assert wk["is_partial_week"] == "1"
    assert wk["complete_days"] == "1"
    assert wk["avg_steps"] == "9000"

    brief = (tmp_path / "latest" / "health_brief.md").read_text(encoding="utf-8")
    assert "recovery time: 1.5 h" in brief
    assert "sensor_disabled_overnight" in brief
    assert "Elevated resting HR on 2026-12-19" not in brief
    assert "| Steps | 9629 |" in brief


def test_p1_strength_ghost_set_weigh_in_dedup_zone_drift_and_rclone_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    (raw_dir / "activity_details").mkdir(parents=True)
    (raw_dir / "daily").mkdir(parents=True)

    # Config muting scott BIKE
    (tmp_path / "config.toml").write_text(
        '[alerts]\nmuted_gear_uuids = ["bike-uuid"]\n',
        encoding="utf-8",
    )

    (raw_dir / "activities.json").write_text(
        json.dumps(
            {
                "activities": {
                    "100": {
                        "activityId": 100,
                        "activityName": "Strength",
                        "startTimeLocal": "2026-12-22 07:40:53",
                        "startTimeGMT": "2026-12-22 05:40:53",
                        "activityType": {"typeKey": "strength_training"},
                        "duration": 1158.0,
                        "elapsedDuration": 1158.0,
                    },
                    "200": {
                        "activityId": 200,
                        "activityName": "Road 10K",
                        "startTimeLocal": "2026-11-22 14:54:00",
                        "startTimeGMT": "2026-11-22 12:54:00",
                        "activityType": {"typeKey": "running"},
                        "distance": 10050.0,
                        "duration": 3600.0,
                        "elevationGain": 45.0,
                    },
                }
            }
        ),
        encoding="utf-8",
    )

    (raw_dir / "activity_details" / "100.json").write_text(
        json.dumps(
            {
                "activity_id": 100,
                "summary": {
                    "activityId": 100,
                    "summaryDTO": {
                        "startTimeLocal": "2026-12-22T07:40:53.0",
                        "startTimeGMT": "2026-12-22T05:40:53.0",
                    },
                },
                "splits": {"lapDTOs": []},
                "exercise_sets": {
                    "exerciseSets": [
                        {
                            "setType": "ACTIVE",
                            "duration": 90.0,
                            "repetitionCount": 5,
                            "weight": 28000.0,
                            "startTime": "2026-12-22T05:40:53.0",
                            "exercises": [{"category": "TOTAL_BODY", "name": "MAN_MAKERS", "probability": 100.0}],
                        },
                        {
                            "setType": "REST",
                            "duration": 90.0,
                            "repetitionCount": None,
                            "weight": None,
                            "startTime": "2026-12-22T05:42:23.0",
                            "exercises": [],
                        },
                        {
                            "setType": "ACTIVE",
                            "duration": 90.0,
                            "repetitionCount": 5,
                            "weight": 28000.0,
                            "startTime": "2026-12-22T05:43:53.0",
                            "exercises": [{"category": "TOTAL_BODY", "name": "MAN_MAKERS", "probability": 100.0}],
                        },
                        # Trailing 0-rep < 5s ghost ACTIVE set -> MUST be stripped
                        {
                            "setType": "ACTIVE",
                            "duration": 2.4,
                            "repetitionCount": 0,
                            "weight": 28000.0,
                            "startTime": "2026-12-22T05:45:23.0",
                            "exercises": [{"category": "TOTAL_BODY", "name": "MAN_MAKERS", "probability": 100.0}],
                        },
                    ]
                },
                "weather": None,
            }
        ),
        encoding="utf-8",
    )

    # Sleep end on 2026-12-22 at 05:11:51Z (07:11:51+02:00)
    (raw_dir / "daily" / "2026-12-22.json").write_text(
        json.dumps(
            {
                "date": "2026-12-22",
                "daily_health": {"summary": {"totalSteps": 500, "durationInMilliseconds": 30000000}},
                "sleep_and_hrv": {
                    "sleep": {
                        "dailySleepDTO": {
                            "sleepTimeSeconds": 23000,
                            "sleepStartTimestampGMT": 1797887991000,
                            "sleepStartTimestampLocal": 1797895191000,
                            "sleepEndTimestampGMT": 1797916311000,
                            "sleepEndTimestampLocal": 1797923511000,
                        }
                    }
                },
                "training_metrics": {},
            }
        ),
        encoding="utf-8",
    )

    # Weigh-ins: 15-min cluster on Dec 15, USER_SETTING on Dec 20, INTRA_WORKOUT on Dec 22, FASTED_MORNING on Dec 22
    (raw_dir / "body_composition.json").write_text(
        json.dumps(
            {
                "weigh_ins": {
                    "w1": {"samplePk": 1, "calendarDate": "2026-12-15", "timestampGMT": 1797312060000, "weight": 83230.0, "sourceType": "INDEX_SCALE"},
                    "w2": {"samplePk": 2, "calendarDate": "2026-12-15", "timestampGMT": 1797312161000, "weight": 82710.0, "sourceType": "INDEX_SCALE"},
                    "w3": {"samplePk": 3, "calendarDate": "2026-12-20", "timestampGMT": 1797750300000, "weight": 84000.0, "sourceType": "USER_SETTING"},
                    "w4": {"samplePk": 4, "calendarDate": "2026-12-22", "timestampGMT": 1797917000000, "weight": 82330.0, "sourceType": "INDEX_SCALE"},
                    "w5": {"samplePk": 5, "calendarDate": "2026-12-22", "timestampGMT": 1797918856000, "weight": 82900.0, "sourceType": "INDEX_SCALE"},
                }
            }
        ),
        encoding="utf-8",
    )

    (raw_dir / "records_and_gear.json").write_text(
        json.dumps(
            {
                "gear": [
                    {"uuid": "bike-uuid", "gearType": "BIKE", "brand": "scott", "status": "ACTIVE", "distanceUsedMeters": 3000000.0, "maxUsageDistanceMeters": 644000.0}
                ]
            }
        ),
        encoding="utf-8",
    )
    (raw_dir / "athlete_profile.json").write_text(
        json.dumps(
            {
                "heart_rate_zones": [
                    {
                        "sport": "DEFAULT",
                        "trainingMethod": "LACTATE_THRESHOLD",
                        "maxHeartRateUsed": 195,
                        "lactateThresholdHeartRateUsed": 173,
                        "zone4Floor": 156,
                        "zone5Floor": 176,
                    }
                ],
                "fastest_splits_running": [
                    {"distance": 10000, "activityId": 200, "activityDate": "2026-11-22", "time": 3600.0}
                ],
            }
        ),
        encoding="utf-8",
    )

    sync.generate_exports(tmp_path, skip_charts=True, today=datetime.date(2026, 12, 22))

    # Ghost set stripped & strength metrics populated
    with (tmp_path / "latest" / "strength_sets.csv").open(encoding="utf-8") as fh:
        sets = list(csv.DictReader(fh))
    assert len(sets) == 3
    assert sets[0]["start_time_utc"].endswith("Z")
    assert sets[0]["start_time_local"].endswith("+02:00")

    with (tmp_path / "latest" / "activities.csv").open(encoding="utf-8") as fh:
        acts = {r["activity_id"]: r for r in csv.DictReader(fh)}
    assert acts["100"]["working_sets"] == "2"
    assert acts["100"]["total_reps"] == "10"
    assert acts["100"]["tonnage_kg"] == "280.0"
    assert acts["100"]["work_to_rest_ratio"] == "2.0"
    assert "MAN_MAKERS:2x5@28kg" in acts["100"]["strength_summary"]

    # Weigh-in deduplication & context classification
    with (tmp_path / "latest" / "body_composition.csv").open(encoding="utf-8") as fh:
        bc = list(csv.DictReader(fh))
    assert len(bc) == 4  # Dec 15 15-min cluster collapsed to 82.71 kg
    assert bc[0]["weight_kg"] == "82.71"
    user_row = next(r for r in bc if r["source"] == "USER_SETTING")
    assert user_row["included_in_trend"] == "0"
    dec22_rows = {r["weigh_in_context"]: r for r in bc if r["date"] == "2026-12-22"}
    assert dec22_rows["FASTED_MORNING"]["included_in_trend"] == "1"
    assert dec22_rows["INTRA_WORKOUT"]["included_in_trend"] == "0"

    # Surface-specific benchmarks
    with (tmp_path / "latest" / "fitness_benchmarks.csv").open(encoding="utf-8") as fh:
        benches = list(csv.DictReader(fh))
    split_10k = next(r for r in benches if r["category"] == "fastest_splits_running" and r["metric"] == "10K")
    assert split_10k["activity_type"] == "running"
    assert split_10k["elevation_gain_m"] == "45"
    assert any(r["category"] == "road_activity_best" and r["metric"] == "10K" for r in benches)

    # Alert hygiene: muted scott BIKE, active hr_zone_lthr_mismatch
    brief = (tmp_path / "latest" / "health_brief.md").read_text(encoding="utf-8")
    assert "scott (BIKE)" not in brief
    assert "hr_zone_lthr_mismatch" in brief
    assert "### Fastest Road Running Splits & Efforts" in brief

    # Manifest written
    manifest = json.loads((tmp_path / "latest" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["row_counts"]["strength_sets"] == 3

    # promote._format_garmin_start strips timezone offsets
    assert promote._format_garmin_start("2026-12-22T09:00:00+02:00") == "2026-12-22T09:00:00.000"

    # rclone helper calls 'rclone sync'
    cmds: list[list[str]] = []
    monkeypatch.setattr(gdrive.shutil, "which", lambda _n: "/usr/bin/rclone")

    class FakeProc:
        returncode = 0
        stderr = ""
        stdout = ""

    def fake_run(cmd: list[str], **_: Any) -> FakeProc:
        cmds.append(cmd)
        return FakeProc()

    monkeypatch.setattr(gdrive.subprocess, "run", fake_run)
    gdrive.sync_dir_with_rclone(tmp_path / "latest", "gdrive:GarminHealth")
    assert cmds[0][:2] == ["rclone", "sync"]




def test_transient_section_failure_is_retried_and_keeps_cached_data(tmp_path: Path) -> None:
    today = datetime.date(2026, 12, 5)
    day = datetime.date(2026, 11, 30)
    day_path = tmp_path / "daily" / f"{day}.json"
    outage = {"unavailable": "API Error 503 - service down"}

    class FlakyClient(FakeMcpClient):
        failing = True

        async def call_tool(
            self, name: str, arguments: dict[str, Any] | None = None
        ) -> dict[str, Any]:
            result = await super().call_tool(name, arguments)
            if self.failing and name == "get_sleep_and_hrv":
                return {**result, "sleep": outage}
            return result

    client = FlakyClient(today=today)

    def _sync(force: bool = False) -> dict[str, Any]:
        stats = asyncio.run(
            sync.sync_daily_records(
                client, tmp_path, today=today, dates=[day], refresh_days=3, delay=0.0, force=force
            )
        )
        assert stats["fetched"] == 1
        return json.loads(day_path.read_text(encoding="utf-8"))

    first = _sync()
    assert first["finalized"] is False
    assert first["sleep_and_hrv"]["sleep"] == outage

    # A day an older version finalized with a gap is fetched again.
    day_path.write_text(json.dumps({**first, "finalized": True}), encoding="utf-8")
    client.failing = False
    healed = _sync()
    # The permanent "not supported" hill_score marker must not block finalizing.
    assert healed["finalized"] is True

    client.failing = True
    kept = _sync(force=True)
    assert kept["finalized"] is False
    assert kept["sleep_and_hrv"]["sleep"] == healed["sleep_and_hrv"]["sleep"]


def test_run_sync_refuses_to_overlap(tmp_path: Path) -> None:
    args = sync.build_parser().parse_args(["--data-dir", str(tmp_path), "--export-only"])
    with (tmp_path / ".sync.lock").open("w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(RuntimeError, match="already running"):
            asyncio.run(sync.run_sync(args))


def _weigh_in(pk: int, local: str, kg: float) -> dict[str, Any]:
    ts = datetime.datetime.fromisoformat(f"{local}+02:00")
    return {
        "samplePk": pk,
        "calendarDate": local[:10],
        "timestampGMT": int(ts.timestamp() * 1000),
        "weight": kg * 1000,
        "sourceType": "INDEX_SCALE",
    }


@pytest.mark.parametrize(
    ("wake", "weigh", "workout", "context", "included"),
    [
        ("05:20:00", "07:35:00", None, "FASTED_MORNING", 1),
        ("04:30:00", "07:10:00", None, "FASTED_MORNING", 1),
        ("05:20:00", "07:35:00", "06:00:00", "FED_DAYTIME", 1),  # trained first
        ("07:00:00", "09:31:00", None, "FED_DAYTIME", 1),  # past 09:30
        ("05:00:00", "08:31:00", None, "FED_DAYTIME", 1),  # past 3.5 h
        ("06:00:00", "19:00:00", None, "FED_DAYTIME", 0),
        ("06:00:00", "19:00:00", "18:50:00", "INTRA_WORKOUT", 0),
    ],
)
def test_weigh_in_context_and_trend_eligibility(
    wake: str, weigh: str, workout: str | None, context: str, included: int
) -> None:
    def _utc(clock: str) -> datetime.datetime:
        return datetime.datetime.fromisoformat(f"2026-03-10T{clock}+02:00").astimezone(datetime.UTC)

    intervals = [(_utc(workout), _utc(workout) + datetime.timedelta(minutes=30))] if workout else []
    rows = sync._process_weigh_ins(
        [_weigh_in(1, f"2026-03-10T{weigh}", 80.0)],
        ZoneInfo("Europe/Sofia"),
        {"2026-03-10": _utc(wake)},
        intervals,
    )
    assert (rows[0]["weigh_in_context"], rows[0]["included_in_trend"]) == (context, included)


@pytest.mark.parametrize(
    ("local", "expected"),
    [
        ("2018-06-10T23:31:00", "2018-06-10T23:30:00+03:00"),
        ("2018-06-10T21:30:00", "2018-06-10T21:30:00+01:00"),
        ("2018-06-11T02:15:00", "2018-06-11T02:15:00+05:45"),
    ],
)
def test_local_offset_snaps_to_quarter_hour(local: str, expected: str) -> None:
    utc, loc = sync._pair_utc_and_local("2018-06-10T20:30:00", local, ZoneInfo("Europe/Sofia"))
    assert (utc, loc) == ("2018-06-10T20:30:00Z", expected)


def test_unworn_days_do_not_count_toward_weekly_resting_hr() -> None:
    def _hist(day: str, steps: int | None) -> dict[str, Any]:
        row = {col: None for col in sync.DAILY_HEALTH_COLUMNS}
        return {**row, "date": day, "steps": steps, "resting_hr": 70}

    hist = {
        "2019-03-01": _hist("2019-03-01", 0),
        "2019-03-02": _hist("2019-03-02", 0),  # has a recorded workout
        "2019-03-03": _hist("2019-03-03", None),  # steps unknown, not zero
    }
    rows = sync._merge_daily_rows(hist, [], recorded_dates={"2019-03-02"})
    assert [json.loads(r["data_quality_flags"]) for r in rows] == [["PROVISIONAL_RHR"], [], []]
    weekly = sync._build_weekly_summary(rows[:1], [], [], ref_today=datetime.date(2026, 12, 22))
    assert weekly[0]["avg_resting_hr"] is None


def test_steep_road_profile_run_and_sidecar_exports(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()

    def _run(aid: int, secs: float, climb: float) -> dict[str, Any]:
        return {
            "activityId": aid,
            "startTimeLocal": "2026-03-07 09:00:00",
            "startTimeGMT": "2026-03-07 07:00:00",
            "activityType": {"typeKey": "running"},
            "distance": 10000.0,
            "duration": secs,
            "elevationGain": climb,
        }

    # The mountain run is faster here, so without the guard it would take the road best.
    acts = {"1": _run(1, 3000.0, 800.0), "2": _run(2, 3300.0, 60.0)}
    (raw_dir / "activities.json").write_text(json.dumps({"activities": acts}), encoding="utf-8")
    splits = [
        {"distance": 5000, "activityId": aid, "activityDate": "2026-03-07", "time": secs}
        for aid, secs in ((1, 1400.0), (2, 1600.0))
    ]
    (raw_dir / "athlete_profile.json").write_text(
        json.dumps({"fastest_splits_running": splits}), encoding="utf-8"
    )
    annotations.record_anthropometrics(tmp_path, date="2026-03-10", waist_navel_cm=90.0)
    for i in range(20):
        annotations.record_daily_intervention(
            tmp_path, date="2026-03-10", category="supplement", item=f"item{i}"
        )

    manifest = sync.generate_exports(tmp_path, skip_charts=True, today=datetime.date(2026, 12, 22))["manifest"]
    latest = tmp_path / "latest"
    with (latest / "fitness_benchmarks.csv").open(encoding="utf-8") as fh:
        best = {r["category"]: r["details"] for r in csv.DictReader(fh)}
    assert "activity=2" in best["road_activity_best"]
    assert "activity=1" in best["trail_activity_best"]
    brief = (latest / "health_brief.md").read_text(encoding="utf-8")
    road_table = brief.split("### Fastest Road Running")[1].split("### ")[0]
    assert "activity=2" in road_table and "activity=1" not in road_table

    with (latest / "daily_tags.csv").open(encoding="utf-8") as fh:
        assert len(list(csv.DictReader(fh))) == 20
    assert manifest["row_counts"]["manual_metrics"] == 1
    assert manifest["row_counts"]["daily_tags"] == 20
    assert not (latest / "lab_results.csv").exists()
    assert "lab_results" not in manifest["row_counts"]


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Remote endpoint not supported", False),
        ("404 Not Found", False),
        ("GeoEOF missing field", False),
        ("API Error 503 - service down", True),
        ("unexpected EOF", True),
        ("connection reset by peer", True),
        ("network error", True),
    ],
)
def test_has_transient_gap_excludes_permanent_unavailable_errors(
    message: str, expected: bool
) -> None:
    assert sync._has_transient_gap({"section": {"unavailable": message}}) is expected


def test_transient_gap_healing_marks_incomplete_across_caches(tmp_path: Path) -> None:
    today = datetime.date(2026, 12, 22)
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    outage = {"unavailable": "API Error 503 - temporary outage"}

    # 1. Historical wellness current half-year chunk stays retryable even with cached fallback.
    hist_dir = raw_dir / "historical_wellness"
    hist_dir.mkdir()
    chunk_path = hist_dir / "2026_H2.json"
    good_chunk = {
        "steps": [{"calendarDate": "2026-12-01", "totalSteps": 5000}],
        "fetched_at": "2026-12-22T08:00:00Z",
        "finalized": False,
    }
    chunk_path.write_text(json.dumps(good_chunk), encoding="utf-8")

    class FlakyHistClient(FakeMcpClient):
        fail = True

        async def call_tool(
            self, name: str, arguments: dict[str, Any] | None = None
        ) -> dict[str, Any]:
            if name == "get_historical_wellness_range":
                if self.fail:
                    return {"steps": outage}
                return {"steps": [{"calendarDate": "2026-12-01", "totalSteps": 5500}]}
            if name == "get_activity_details":
                if self.fail:
                    return {"weather": outage, "splits": outage}
                return {
                    "activity_id": arguments["activity_id"],
                    "weather": {"temp": 60},
                    "splits": {"lapDTOs": []},
                }
            if name == "get_records_and_gear":
                return {"records": outage if self.fail else [{"typeId": 1}]}
            if name == "get_user_and_devices":
                return {"devices": outage if self.fail else [{"name": "Fenix"}]}
            if name == "list_workouts":
                return {"workouts": outage if self.fail else [{"workoutId": 1}]}
            return await super().call_tool(name, arguments)

    client = FlakyHistClient(today=today)

    # First sync fails (forced) on current chunk; preserves cached steps + recent fetched_at and marks incomplete=True.
    stats1 = asyncio.run(
        sync.sync_historical_wellness(client, raw_dir, False, 3, 0.0, today, force=True)
    )
    assert stats1["fetched"] >= 1
    saved_chunk = json.loads(chunk_path.read_text(encoding="utf-8"))
    assert saved_chunk["incomplete"] is True
    assert saved_chunk["finalized"] is False
    assert saved_chunk["fetched_at"] == "2026-12-22T08:00:00Z"
    assert saved_chunk["steps"] == good_chunk["steps"]

    # Second sync (force=False) must NOT skip for 7 days because incomplete=True; heals cleanly.
    client.fail = False
    stats2 = asyncio.run(
        sync.sync_historical_wellness(client, raw_dir, False, 3, 0.0, today)
    )
    assert stats2["fetched"] >= 1
    healed_chunk = json.loads(chunk_path.read_text(encoding="utf-8"))
    assert "incomplete" not in healed_chunk
    assert healed_chunk["steps"][0]["totalSteps"] == 5500

    # 2. Activity older than 14 days retries when forced re-fetch hits a 503 with cached fallback.
    old_date = (today - datetime.timedelta(days=30)).isoformat()
    (raw_dir / "activities.json").write_text(
        json.dumps(
            {
                "activities": {
                    "42": {
                        "activityId": 42,
                        "startTimeLocal": f"{old_date} 08:00:00",
                        "duration": 1800,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    details_dir = raw_dir / "activity_details"
    details_dir.mkdir()
    detail_path = details_dir / "42.json"
    detail_path.write_text(
        json.dumps({"activity_id": 42, "weather": {"temp": 55}, "splits": {"lapDTOs": []}}),
        encoding="utf-8",
    )
    client.fail = True
    assert asyncio.run(sync.sync_activity_details(client, raw_dir, 90, 0.0, True, today)) == 1
    failed_detail = json.loads(detail_path.read_text(encoding="utf-8"))
    assert failed_detail["incomplete"] is True
    assert failed_detail["_activity_fingerprint"] is None
    assert failed_detail["weather"] == {"temp": 55}

    client.fail = False
    assert asyncio.run(sync.sync_activity_details(client, raw_dir, 90, 0.0, False, today)) == 1
    healed_detail = json.loads(detail_path.read_text(encoding="utf-8"))
    assert "incomplete" not in healed_detail
    assert healed_detail["weather"] == {"temp": 60}
    assert healed_detail["_activity_fingerprint"] is not None

    # 3. _build_date_list queues older daily files marked incomplete=True.
    daily_dir = raw_dir / "daily"
    daily_dir.mkdir()
    old_day = datetime.date(2026, 11, 1)
    (daily_dir / f"{old_day}.json").write_text(
        json.dumps({"date": str(old_day), "finalized": False, "incomplete": True}),
        encoding="utf-8",
    )
    queued = sync._build_date_list(today, daily_dir, days=3, refresh_days=3, start_date=None, end_date=None)
    assert old_day in queued

    # 4. Singleton caches preserve good data when a refresh hits a transient 503.
    (raw_dir / "records_and_gear.json").write_text(json.dumps({"records": [{"typeId": 9}]}), encoding="utf-8")
    (raw_dir / "user_and_devices.json").write_text(json.dumps({"devices": [{"name": "Cached"}]}), encoding="utf-8")
    (raw_dir / "workouts.json").write_text(json.dumps({"workouts": [{"workoutId": 99}]}), encoding="utf-8")
    client.fail = True
    asyncio.run(sync.sync_records_and_gear(client, raw_dir))
    asyncio.run(sync.sync_user_and_workouts(client, raw_dir, 0.0))
    assert json.loads((raw_dir / "records_and_gear.json").read_text(encoding="utf-8"))["records"] == [{"typeId": 9}]
    assert json.loads((raw_dir / "user_and_devices.json").read_text(encoding="utf-8"))["devices"] == [{"name": "Cached"}]
    assert json.loads((raw_dir / "workouts.json").read_text(encoding="utf-8"))["workouts"] == [{"workoutId": 99}]


def test_activity_details_snaps_offset_drift_and_unworn_rhr_gating(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    details_dir = raw_dir / "activity_details"
    details_dir.mkdir(parents=True)
    # Summary GMT/local pair drifts by 1 minute (+03:01 -> must snap to +03:00).
    detail = {
        "activity_id": 77,
        "summary": {
            "activityName": "Strength Drift",
            "startTimeGMT": "2026-06-10 05:00:00",
            "startTimeLocal": "2026-06-10 08:01:00",
        },
        "exercise_sets": {
            "exerciseSets": [
                {
                    "setType": "ACTIVE",
                    "repetitionCount": 5,
                    "weight": 20000,
                    "duration": 20.0,
                    "startTime": "2026-06-10T05:00:00.0",
                    "exercises": [{"category": "SQUAT", "name": "SQUAT", "probability": 99.0}],
                }
            ]
        },
    }
    (details_dir / "77.json").write_text(json.dumps(detail), encoding="utf-8")
    _, strength_rows, _, _, _ = sync._flatten_activity_details(
        raw_dir, [], default_tz=ZoneInfo("Europe/Sofia")
    )
    assert len(strength_rows) == 1
    assert strength_rows[0]["start_time_local"] == "2026-06-10T08:00:00+03:00"

    # Unworn day with resting_hr=None does NOT get spurious PROVISIONAL_RHR.
    def _hist(day: str, rhr: int | None) -> dict[str, Any]:
        row = {col: None for col in sync.DAILY_HEALTH_COLUMNS}
        return {**row, "date": day, "steps": 0, "resting_hr": rhr}

    merged = sync._merge_daily_rows(
        {"2019-03-01": _hist("2019-03-01", None), "2019-03-02": _hist("2019-03-02", 70)},
        [],
        recorded_dates=set(),
    )
    assert [json.loads(r["data_quality_flags"]) for r in merged] == [[], ["PROVISIONAL_RHR"]]

    # GMT-only recorded activity still populates recorded_dates in generate_exports.
    (raw_dir / "activities.json").write_text(
        json.dumps(
            {
                "activities": {
                    "9": {
                        "activityId": 9,
                        "startTimeGMT": "2026-03-05 08:00:00",
                        "activityType": {"typeKey": "running"},
                        "distance": 5000.0,
                        "duration": 1500.0,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    hist_dir = raw_dir / "historical_wellness"
    hist_dir.mkdir()
    (hist_dir / "2026_H1.json").write_text(
        json.dumps(
            {
                "daily_steps": [{"calendarDate": "2026-03-05", "totalSteps": 0}],
                "rhr_daily": [{"calendarDate": "2026-03-05", "value": 68}],
            }
        ),
        encoding="utf-8",
    )
    sync.generate_exports(tmp_path, skip_charts=True, today=datetime.date(2026, 12, 22))
    with (tmp_path / "latest" / "daily_health.csv").open(encoding="utf-8") as fh:
        by_date = {r["date"]: r for r in csv.DictReader(fh)}
    assert json.loads(by_date["2026-03-05"]["data_quality_flags"]) == []


def test_export_annotations_csv_toggle_and_unlimited_limit(tmp_path: Path) -> None:
    (tmp_path / "raw").mkdir()
    annotations.record_anthropometrics(tmp_path, date="2026-03-10", waist_navel_cm=88.0)
    for i in range(18):
        annotations.record_daily_intervention(
            tmp_path, date="2026-03-10", category="supplement", item=f"s{i}"
        )
    assert len(annotations.load_recent_annotations(tmp_path, limit=None)["daily_tags"]) == 18
    assert annotations.load_recent_annotations(tmp_path, limit=0)["daily_tags"] == []

    (tmp_path / "config.toml").write_text(
        "[exports]\nexport_annotations_csv = false\n", encoding="utf-8"
    )
    manifest = sync.generate_exports(
        tmp_path, skip_charts=True, today=datetime.date(2026, 12, 22)
    )["manifest"]
    latest = tmp_path / "latest"
    assert not (latest / "manual_metrics.csv").exists()
    assert not (latest / "daily_tags.csv").exists()
    assert "manual_metrics" not in manifest["row_counts"]
    assert "daily_tags" not in manifest["row_counts"]
