from __future__ import annotations

import asyncio
import datetime
import io
import json
import os
import stat
import sys
import threading
import time
import zipfile
from pathlib import Path
from typing import Any

import pytest
from garminconnect import GarminConnectAuthenticationError
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.server.mcpserver.exceptions import ResourceNotFoundError, ToolError

from garmin_mcp import auth, db, server

EXPECTED_TOOLS = {
    "get_user_and_devices",
    "get_daily_health",
    "get_steps_range",
    "get_sleep_and_hrv",
    "list_activities",
    "get_activity_details",
    "list_workouts",
    "get_training_metrics",
    "get_body_and_hydration",
    "download_activity_file",
    "get_auto_detected_activities",
    "get_records_and_gear",
    "get_athlete_profile",
    "get_historical_wellness_range",
    "query_local_health_db",
    "log_anthropometrics",
    "log_daily_intervention",
    "log_lab_results",
    "push_structured_workout",
    "sync_health_data",
}


class FakeInnerClient:
    def __init__(self, should_dump: bool = True) -> None:
        self.dumped_paths: list[str] = []
        self._should_dump = should_dump

    def dump(self, path: str) -> None:
        self.dumped_paths.append(path)
        if not self._should_dump:
            return
        token_file = Path(path) / "garmin_tokens.json"
        token_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        token_file.write_text(json.dumps({"di_token": "abc"}), encoding="utf-8")


class FakeAuthGarmin:
    def __init__(
        self,
        email: str | None = None,
        password: str | None = None,
        return_on_mfa: bool = False,
        **_: Any,
    ) -> None:
        self.email = email
        self.password = password
        self.return_on_mfa = return_on_mfa
        self.client = FakeInnerClient()
        self.resumed_with: tuple[Any, str] | None = None
        self.loaded_from: str | None = None

    def login(self, tokenstore: str | None = None) -> tuple[str | None, Any]:
        if tokenstore:
            self.loaded_from = tokenstore
            token_file = Path(tokenstore) / "garmin_tokens.json"
            if not token_file.is_file():
                raise GarminConnectAuthenticationError("missing token")
            return None, None
        if self.return_on_mfa and self.email == "mfa@example.com":
            return "needs_mfa", {"ticket": "state-123"}
        return None, None

    def resume_login(self, client_state: Any, mfa_code: str) -> tuple[None, None]:
        self.resumed_with = (client_state, mfa_code)
        return None, None

    def get_full_name(self) -> str:
        return "Jane Runner"


class FakeDataGarmin:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.fail_auth_once = False
        self.fail_hill = False
        self.download_payloads: dict[Any, bytes] = {}

    def _check_auth(self) -> None:
        if self.fail_auth_once:
            self.fail_auth_once = False
            raise GarminConnectAuthenticationError("token expired")

    def get_full_name(self) -> str:
        self._check_auth()
        return "Jane Runner"

    def get_unit_system(self) -> str:
        return "metric"

    def get_devices(self) -> list[dict[str, Any]]:
        return [{"deviceId": 1, "productDisplayName": "Forerunner 965"}]

    def get_user_summary(self, cdate: str) -> dict[str, Any]:
        self._check_auth()
        return {"calendarDate": cdate, "totalSteps": 10250}

    def get_heart_rates(self, cdate: str) -> dict[str, Any]:
        t0 = int(datetime.datetime.fromisoformat(f"{cdate}T06:15:00+00:00").timestamp() * 1000)
        return {
            "restingHeartRate": 48,
            "heartRateValues": [[t0 + 60_000, 102], [t0 + 180_000, 118]],
        }

    def get_stress_data(self, cdate: str) -> dict[str, Any]:
        t0 = int(datetime.datetime.fromisoformat(f"{cdate}T06:15:00+00:00").timestamp() * 1000)
        return {
            "avgStressLevel": 24,
            "stressValuesArray": [[t0, 20]],
            "bodyBatteryValuesArray": [
                [t0, "MEASURED", 72, 3.0],
                [t0 + 600_000, "MEASURED", 69, 3.0],
            ],
        }

    def get_body_battery(self, startdate: str, enddate: str) -> list[dict[str, Any]]:
        return [{"charged": 60, "bodyBatteryValuesArray": [[1, 80]]}]

    def get_spo2_data(self, cdate: str) -> dict[str, Any]:
        return {"averageSpO2": 97, "spo2ValuesArray": [[1, 97]]}

    def get_respiration_data(self, cdate: str) -> dict[str, Any]:
        return {"avgWakingRespirationValue": 14, "respirationValuesArray": [[1, 14]]}

    def get_daily_steps(self, start: str, end: str) -> list[dict[str, Any]]:
        return [{"calendarDate": start, "totalSteps": 9000}]

    def get_sleep_data(self, cdate: str) -> dict[str, Any]:
        return {
            "dailySleepDTO": {"sleepScores": {"overall": {"value": 84}}},
            "sleepLevels": [{"activityLevel": 1.0}],
            "sleepMovement": [[1, 2], [3, 4]],
        }

    def get_hrv_data(self, cdate: str) -> dict[str, Any]:
        return {"hrvSummary": {"lastNightAvg": 65}, "hrvReadings": [{"hrvValue": 65}]}

    def get_activities(
        self, start: int = 0, limit: int = 20, activitytype: str | None = None
    ) -> list[dict[str, Any]]:
        return [{"activityId": 12345, "activityType": {"typeKey": activitytype or "running"}}]

    def get_activities_by_date(
        self,
        startdate: str,
        enddate: str | None = None,
        activitytype: str | None = None,
    ) -> list[dict[str, Any]]:
        return [{"activityId": 67890, "startDate": startdate, "endDate": enddate}]

    def get_activity(self, activity_id: str) -> dict[str, Any]:
        return {"activityId": int(activity_id), "geoPolylineDTO": [1, 2, 3]}

    def get_activity_splits(self, activity_id: str) -> dict[str, Any]:
        return {"lapDTOs": [{"lapIndex": 1}]}

    def get_activity_split_summaries(self, activity_id: str) -> dict[str, Any]:
        return {"splitSummaries": [{"splitType": "INTERVAL_ACTIVE"}]}

    def get_activity_hr_in_timezones(self, activity_id: str) -> list[dict[str, Any]]:
        return [{"zoneNumber": 2, "secsInZone": 600}]

    def get_activity_exercise_sets(self, activity_id: str) -> dict[str, Any]:
        return {"exerciseSets": []}

    def get_activity_details(self, activity_id: str) -> dict[str, Any]:
        return {"activityDetailMetrics": [{"metrics": [1, 2]}]}

    def get_workouts(self, start: int = 0, limit: int = 20) -> list[dict[str, Any]]:
        return [{"workoutId": 99, "workoutName": "Threshold 5x1k"}]

    def get_training_readiness(self, cdate: str) -> list[dict[str, Any]]:
        return [{"score": 78}]

    def get_training_status(self, cdate: str) -> dict[str, Any]:
        return {"mostRecentTrainingStatus": {"latestTrainingStatusData": {"trainingStatusFeedbackPhrase": "PRODUCTIVE"}}}

    def get_max_metrics(self, cdate: str) -> dict[str, Any]:
        return {"generic": {"vo2MaxValue": 55.0}}

    def get_race_predictions(self) -> dict[str, Any]:
        return {"time5K": 1200}

    def get_endurance_score(self, cdate: str) -> dict[str, Any]:
        return {"overallScore": 7200}

    def get_hill_score(self, cdate: str) -> dict[str, Any]:
        if self.fail_hill:
            raise RuntimeError("Hill score not supported on device")
        return {"overallScore": 64}

    def get_body_composition(self, startdate: str, enddate: str) -> dict[str, Any]:
        return {"totalAverage": {"weight": 72000}}

    def get_weigh_ins(self, startdate: str, enddate: str) -> dict[str, Any]:
        return {"dailyWeightSummaries": []}

    def get_hydration_data(self, cdate: str) -> dict[str, Any]:
        return {"valueInML": 2200}

    def get_blood_pressure(self, startdate: str, enddate: str) -> dict[str, Any]:
        return {"measurementSummaries": []}

    def download_activity(self, activity_id: str, dl_fmt: Any) -> bytes:
        return self.download_payloads[dl_fmt]

    def get_all_day_events(self, cdate: str) -> list[dict[str, Any]]:
        return [
            {
                "calendarDate": cdate,
                "activityType": "walking",
                "duration": 18,
                "startTimestampGMT": f"{cdate}T06:15:00.0",
                "endTimestampGMT": f"{cdate}T06:33:00.0",
                "startTimestampLocal": f"{cdate}T08:15:00.0",
                "endTimestampLocal": f"{cdate}T08:33:00.0",
            }
        ]

    def get_personal_record(self) -> list[dict[str, Any]]:
        return [{"typeId": 3, "activityType": "running", "value": 1500.0, "activityName": "5K PR"}]

    def get_personal_record_types(self) -> list[dict[str, Any]]:
        return [{"id": 3, "key": "pr.label.5k.run"}]

    def get_gear_list(self) -> list[dict[str, Any]]:
        return [{"uuid": "gear-1", "gearType": "SHOES", "brand": "Asolo", "distanceUsedMeters": 100000.0}]

    def get_lactate_threshold(self) -> dict[str, Any]:
        return {"speed_and_heart_rate": {"speed": 0.333, "heartRate": 170}}

    def get_goals(self) -> list[dict[str, Any]]:
        return []

    def get_activity_weather(self, activity_id: str) -> dict[str, Any]:
        return {
            "temp": 50,
            "apparentTemp": 48,
            "relativeHumidity": 70,
            "weatherTypeDTO": {"desc": "Clear"},
        }

    def get_personal_information(self) -> dict[str, Any]:
        return {
            "userInfo": {
                "age": 39,
                "genderType": "MALE",
                "email": "private@example.com",
            },
            "biometricProfile": {"height": 178.0},
        }

    def get_userprofile_settings(self) -> dict[str, Any]:
        return {"measurementSystem": "metric"}

    def get_heart_rate_zones(self) -> list[dict[str, Any]]:
        return [{"sport": "DEFAULT", "trainingMethod": "HR_MAX", "maxHeartRateUsed": 195, "zone1Floor": 96}]

    def get_power_zones(self) -> list[dict[str, Any]]:
        return [{"sport": "CYCLING", "functionalThresholdPower": 211.0, "zone1Floor": 0.0}]

    def get_cycling_ftp(self) -> dict[str, Any]:
        return {"functionalThresholdPower": 211, "isStale": True}

    def get_fitnessage_data(self, cdate: str) -> dict[str, Any]:
        return {"chronologicalAge": 39, "fitnessAge": 36.5, "achievableFitnessAge": 33.5}

    def get_fitness_age_weekly(self, cdate: str, weeks: int = 52) -> list[dict[str, Any]]:
        return [{"calendarDate": cdate, "values": {"fitnessAge": 36.5, "rhr": 58.0}}]

    def get_lifetime_totals(self) -> dict[str, Any]:
        return {"totalDistance": 1000000, "totalSteps": 5000000, "totalActiveDays": 500, "totalGoalsMetInDays": 300}

    def get_user_statistics(self) -> dict[str, Any]:
        return {"userMetrics": []}

    def get_effective_goals(self, cdate: str) -> list[dict[str, Any]]:
        return [{"goalType": "INTENSITY_MINUTES", "goalValue": 150.0}]

    def get_fastest_splits(self, start: str, end: str, activity_type: str = "running") -> list[dict[str, Any]]:
        return [{"distance": 1000, "activityId": 12345, "activityDate": end, "time": 270.0}]

    def get_courses(self) -> list[dict[str, Any]]:
        return [{"courseId": 1, "courseName": "Loop", "activityType": {"typeKey": "running"}, "distanceMeters": 5000.0}]

    def get_earned_badges(self) -> list[dict[str, Any]]:
        return [{"badgeId": 10, "badgeKey": "b1", "badgeName": "Runner", "badgePoints": 2, "badgeStartDate": "2026-11-01T00:00:00.0"}]

    def get_rhr_daily(self, start: str, end: str) -> list[dict[str, Any]]:
        return [{"calendarDate": start, "value": 58.0}]

    def get_sleep_daily(self, start: str, end: str) -> list[dict[str, Any]]:
        return [{"calendarDate": start, "values": {"totalSleepTimeInSeconds": 25200, "sleepScore": 80}}]

    def get_hrv_data_range(self, start: str, end: str) -> dict[str, Any]:
        return {"hrvSummaries": [{"calendarDate": start, "lastNightAvg": 50, "status": "BALANCED"}]}

    def get_training_readiness_range(self, start: str, end: str) -> list[dict[str, Any]]:
        return [{"calendarDate": start, "score": 82, "level": "HIGH"}]

    def get_max_metrics_range(self, start: str, end: str, aggregation: str = "daily") -> list[dict[str, Any]]:
        return [{"generic": {"calendarDate": start, "vo2MaxPreciseValue": 48.2}}]


def test_input_validators() -> None:
    assert server._parse_date(None) == datetime.date.today().isoformat()
    assert server._parse_date("2026-12-04") == "2026-12-04"
    with pytest.raises(ValueError):
        server._parse_date("20261204")
    with pytest.raises(ValueError):
        server._parse_date("2026-13-01")

    assert server._parse_date_range("2026-12-01", "2026-12-04") == ("2026-12-01", "2026-12-04")
    with pytest.raises(ValueError):
        server._parse_date_range("2026-12-05", "2026-12-04")

    assert server._validate_activity_id(42) == "42"
    with pytest.raises(ValueError):
        server._validate_activity_id(0)
    with pytest.raises(ValueError):
        server._validate_activity_id(True)  # type: ignore[arg-type]

    assert server._validate_pagination(0, 20) == (0, 20)
    with pytest.raises(ValueError):
        server._validate_pagination(-1, 20)
    with pytest.raises(ValueError):
        server._validate_pagination(0, 101)


def test_harden_permissions_and_missing_tokens(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token_dir = tmp_path / "tokens"
    token_dir.mkdir(mode=0o755)
    token_file = token_dir / "garmin_tokens.json"
    token_file.write_text("{}", encoding="utf-8")
    token_file.chmod(0o644)

    auth._harden_permissions(token_dir)
    assert stat.S_IMODE(token_dir.stat().st_mode) == 0o700
    assert stat.S_IMODE(token_file.stat().st_mode) == 0o600

    empty_dir = tmp_path / "missing"
    monkeypatch.setenv("GARMIN_TOKEN_DIR", str(empty_dir))
    session = auth.GarminSession()
    with pytest.raises(RuntimeError, match="garmin-mcp-login"):
        session.get_client()


def test_session_reloads_on_auth_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token_dir = tmp_path / "tokens"
    token_dir.mkdir(mode=0o700)
    (token_dir / "garmin_tokens.json").write_text("{}", encoding="utf-8")
    monkeypatch.setenv("GARMIN_TOKEN_DIR", str(token_dir))

    clients: list[FakeDataGarmin] = []

    class ReloadGarmin(FakeDataGarmin):
        def __init__(self) -> None:
            super().__init__()
            if not clients:
                self.fail_auth_once = True
            clients.append(self)

        def login(self, tokenstore: str | None = None) -> tuple[None, None]:
            return None, None

    monkeypatch.setattr(auth, "Garmin", ReloadGarmin)
    session = auth.GarminSession()
    name = session.call(lambda client: client.get_full_name())
    assert name == "Jane Runner"
    assert len(clients) == 2

    class AlwaysFailGarmin(ReloadGarmin):
        def get_full_name(self) -> str:
            raise GarminConnectAuthenticationError("still invalid")

    monkeypatch.setattr(auth, "Garmin", AlwaysFailGarmin)
    session.reset()
    with pytest.raises(RuntimeError, match="expired or was rejected"):
        session.call(lambda client: client.get_full_name())


def test_cli_login_standard_mfa_and_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    token_dir = tmp_path / "tokens"
    monkeypatch.setattr(auth, "Garmin", FakeAuthGarmin)
    monkeypatch.setenv("GARMIN_PASSWORD", "secret-pass")

    rc = auth.main(["--email", "user@example.com", "--token-dir", str(token_dir)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "[OK] Saved Garmin tokens" in out
    token_file = token_dir / "garmin_tokens.json"
    assert token_file.is_file()
    assert stat.S_IMODE(token_dir.stat().st_mode) == 0o700
    assert stat.S_IMODE(token_file.stat().st_mode) == 0o600

    rc_status = auth.main(["--status", "--token-dir", str(token_dir)])
    assert rc_status == 0
    assert "[OK] Authenticated as Jane Runner" in capsys.readouterr().out

    mfa_dir = tmp_path / "mfa_tokens"
    monkeypatch.setattr("builtins.input", lambda _: "654321")
    rc_mfa = auth.main(["--email", "mfa@example.com", "--token-dir", str(mfa_dir)])
    assert rc_mfa == 0
    assert (mfa_dir / "garmin_tokens.json").is_file()


def test_compact_payload() -> None:
    raw = {
        "restingHeartRate": 48,
        "heartRateValues": [[1, 50], [2, 55]],
        "nested": {"hrvReadings": [1, 2, 3]},
    }
    compacted = server._compact_payload(raw, include_timeseries=False)
    assert compacted["restingHeartRate"] == 48
    assert "2 samples omitted" in compacted["heartRateValues"]
    assert "3 samples omitted" in compacted["nested"]["hrvReadings"]
    assert server._compact_payload(raw, include_timeseries=True) == raw


def test_all_mcp_tools_and_downloads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_client = FakeDataGarmin()
    monkeypatch.setattr(server.session, "call", lambda fn: fn(fake_client))

    tools = asyncio.run(server.mcp.list_tools())
    assert {tool.name for tool in tools} == EXPECTED_TOOLS

    res_user = asyncio.run(server.mcp.call_tool("get_user_and_devices", {}))
    assert res_user.is_error is False
    assert res_user.structured_content["full_name"] == "Jane Runner"

    res_health = asyncio.run(
        server.mcp.call_tool("get_daily_health", {"date": "2026-12-04"})
    )
    assert "2 samples omitted" in res_health.structured_content["heart_rate"]["heartRateValues"]

    res_steps = asyncio.run(
        server.mcp.call_tool(
            "get_steps_range",
            {"start_date": "2026-12-01", "end_date": "2026-12-04"},
        )
    )
    assert res_steps.structured_content["daily_steps"][0]["totalSteps"] == 9000

    res_sleep = asyncio.run(
        server.mcp.call_tool(
            "get_sleep_and_hrv", {"date": "2026-12-04", "include_timeseries": True}
        )
    )
    assert len(res_sleep.structured_content["sleep"]["sleepMovement"]) == 2

    res_list = asyncio.run(
        server.mcp.call_tool(
            "list_activities",
            {"start_date": "2026-12-01", "end_date": "2026-12-04"},
        )
    )
    assert res_list.structured_content["count"] == 1

    res_offset = asyncio.run(
        server.mcp.call_tool(
            "list_activities",
            {"limit": 5, "start": 0, "activity_type": "running"},
        )
    )
    assert res_offset.structured_content["activities"][0]["activityType"]["typeKey"] == "running"

    with pytest.raises(ToolError, match="start_date is required"):
        asyncio.run(
            server.mcp.call_tool("list_activities", {"end_date": "2026-12-04"})
        )

    def _raise_auth() -> None:
        raise GarminConnectAuthenticationError("expired")

    with pytest.raises(GarminConnectAuthenticationError):
        server._safe_section(_raise_auth)

    res_act = asyncio.run(
        server.mcp.call_tool(
            "get_activity_details", {"activity_id": 12345, "include_timeseries": True}
        )
    )
    assert "details" in res_act.structured_content

    res_work = asyncio.run(server.mcp.call_tool("list_workouts", {}))
    assert res_work.structured_content["workouts"][0]["workoutId"] == 99

    fake_client.fail_hill = True
    res_train = asyncio.run(
        server.mcp.call_tool("get_training_metrics", {"date": "2026-12-04"})
    )
    assert "unavailable" in res_train.structured_content["hill_score"]
    assert res_train.structured_content["race_predictions"]["time5K"] == 1200

    res_body = asyncio.run(
        server.mcp.call_tool(
            "get_body_and_hydration",
            {"start_date": "2026-12-01", "end_date": "2026-12-04"},
        )
    )
    assert res_body.structured_content["hydration"]["valueInML"] == 2200

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w") as zf:
        zf.writestr("12345_ACTIVITY.fit", b"FITDATA123")
    fake_client.download_payloads[server.Garmin.ActivityDownloadFormat.ORIGINAL] = zip_buf.getvalue()
    fake_client.download_payloads[server.Garmin.ActivityDownloadFormat.GPX] = b"<gpx/>"

    res_fit = asyncio.run(
        server.mcp.call_tool(
            "download_activity_file",
            {"activity_id": 12345, "fmt": "FIT", "output_dir": str(tmp_path)},
        )
    )
    fit_path = Path(res_fit.structured_content["file_path"])
    assert fit_path.name == "activity_12345.fit"
    assert fit_path.read_bytes() == b"FITDATA123"

    res_zip = asyncio.run(
        server.mcp.call_tool(
            "download_activity_file",
            {"activity_id": 12345, "fmt": "ORIGINAL", "output_dir": str(tmp_path)},
        )
    )
    assert Path(res_zip.structured_content["file_path"]).name == "activity_12345.zip"

    res_gpx = asyncio.run(
        server.mcp.call_tool(
            "download_activity_file",
            {"activity_id": 12345, "fmt": "GPX", "output_dir": str(tmp_path)},
        )
    )
    assert Path(res_gpx.structured_content["file_path"]).read_bytes() == b"<gpx/>"

    with pytest.raises(ToolError, match="Unsupported format"):
        asyncio.run(
            server.mcp.call_tool(
                "download_activity_file",
                {"activity_id": 12345, "fmt": "EXE", "output_dir": str(tmp_path)},
            )
        )

    res_auto = asyncio.run(
        server.mcp.call_tool(
            "get_auto_detected_activities", {"date": "2026-12-04", "enrich": True}
        )
    )
    assert res_auto.structured_content["events"][0]["activityType"] == "walking"
    assert res_auto.structured_content["events"][0]["hr_enriched"] is True
    assert res_auto.structured_content["events"][0]["avg_hr"] == 110
    assert res_auto.structured_content["events"][0]["max_hr"] == 118
    assert res_auto.structured_content["events"][0]["body_battery_diff"] == -3
    assert res_health.structured_content["auto_detected_events"][0]["duration"] == 18
    assert res_health.structured_content["auto_detected_events"][0]["avg_hr"] == 110

    res_rec = asyncio.run(server.mcp.call_tool("get_records_and_gear", {}))
    assert res_rec.structured_content["personal_records"][0]["typeId"] == 3
    assert res_rec.structured_content["gear"][0]["brand"] == "Asolo"
    assert res_act.structured_content["weather"]["temp"] == 50

    res_profile = asyncio.run(
        server.mcp.call_tool("get_athlete_profile", {"date": "2026-12-04"})
    )
    assert "email" not in res_profile.structured_content["personal_info"]["userInfo"]
    assert res_profile.structured_content["fitness_age"]["fitnessAge"] == 36.5
    assert res_profile.structured_content["earned_badges"][0]["badgeName"] == "Runner"

    res_hist = asyncio.run(
        server.mcp.call_tool(
            "get_historical_wellness_range",
            {"start_date": "2026-01-01", "end_date": "2026-06-30"},
        )
    )
    assert res_hist.structured_content["daily_steps"][0]["totalSteps"] == 9000
    assert res_hist.structured_content["vo2_max_range"][0]["generic"]["vo2MaxPreciseValue"] == 48.2

    with pytest.raises(ToolError, match="366 days"):
        asyncio.run(
            server.mcp.call_tool(
                "get_historical_wellness_range",
                {"start_date": "2024-01-01", "end_date": "2026-01-01"},
            )
        )

    db_dir = tmp_path / "db_test"
    db.build_health_db(
        db_dir,
        {
            "daily_health": (
                ["date", "steps"],
                [{"date": "2026-12-04", "steps": 9000}, {"date": "2026-12-05", "steps": 12000}],
            )
        },
    )
    res_sql = asyncio.run(
        server.mcp.call_tool(
            "query_local_health_db",
            {
                "sql": "SELECT date, steps FROM daily_health ORDER BY date DESC",
                "max_rows": 1,
                "data_dir": str(db_dir),
            },
        )
    )
    assert res_sql.structured_content["row_count"] == 1
    assert res_sql.structured_content["truncated"] is True
    assert res_sql.structured_content["rows"][0]["steps"] == 12000

    for bad_sql in (
        "DELETE FROM daily_health",
        "SELECT 1; DROP TABLE daily_health",
        "PRAGMA writable_schema = ON",
        "SELECT * FROM daily_health WHERE date = 'x'; SELECT 1",
    ):
        with pytest.raises(ToolError):
            asyncio.run(
                server.mcp.call_tool(
                    "query_local_health_db",
                    {"sql": bad_sql, "data_dir": str(db_dir)},
                )
            )


def test_stdio_subprocess_handshake(tmp_path: Path) -> None:
    async def _run_handshake() -> set[str]:
        params = StdioServerParameters(
            command=str(Path(sys.executable).with_name("garmin-mcp")),
            env={
                "PATH": os.environ.get("PATH", ""),
                "GARMIN_TOKEN_DIR": str(tmp_path / "tokens"),
            },
        )
        with open(os.devnull, "w", encoding="utf-8") as devnull:
            async with stdio_client(params, errlog=devnull) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as client_session:
                    await client_session.initialize()
                    listed = await client_session.list_tools()
                    return {tool.name for tool in listed.tools}

    assert asyncio.run(_run_handshake()) == EXPECTED_TOOLS


def test_annotations_sidecar_tools_and_attach(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True)
    (raw_dir / "athlete_profile.json").write_text(
        json.dumps({"personal_info": {"biometricProfile": {"height": 178.0}}}),
        encoding="utf-8",
    )
    db.build_health_db(
        data_dir,
        {
            "daily_health": (
                ["date", "steps", "sleep_hours"],
                [{"date": "2026-12-22", "steps": 9000, "sleep_hours": 6.6}],
            )
        },
    )

    res_anth = asyncio.run(
        server.mcp.call_tool(
            "log_anthropometrics",
            {
                "date": "2026-12-22",
                "waist_navel_cm": 85.0,
                "notes": "Morning fasted",
                "data_dir": str(data_dir),
            },
        )
    )
    assert res_anth.structured_content["whtr"] == round(85.0 / 178.0, 4)

    res_tag = asyncio.run(
        server.mcp.call_tool(
            "log_daily_intervention",
            {
                "date": "2026-12-22",
                "category": "supplement",
                "item": "L-theanine",
                "dose": 200.0,
                "unit": "mg",
                "time_local": "22:30",
                "notes": "Before sleep",
                "data_dir": str(data_dir),
            },
        )
    )
    assert res_tag.structured_content["item"] == "L-theanine"

    res_lab = asyncio.run(
        server.mcp.call_tool(
            "log_lab_results",
            {
                "draw_date": "2027-01-15",
                "fasted": True,
                "washout_days": 5,
                "markers_json": json.dumps(
                    {
                        "total_testosterone": {
                            "value": 19.2,
                            "unit": "nmol/L",
                            "ref_low": 8.6,
                            "ref_high": 29.0,
                        },
                        "shbg": 38.0,
                    }
                ),
                "data_dir": str(data_dir),
            },
        )
    )
    assert res_lab.structured_content["markers_logged"] == 2

    res_join = asyncio.run(
        server.mcp.call_tool(
            "query_local_health_db",
            {
                "sql": (
                    "SELECT d.date, m.waist_navel_cm, m.whtr, t.item, t.dose "
                    "FROM daily_health d "
                    "JOIN notes.manual_metrics m ON m.date = d.date "
                    "JOIN notes.daily_tags t ON t.date = d.date"
                ),
                "data_dir": str(data_dir),
            },
        )
    )
    assert res_join.structured_content["attached_databases"] == ["notes"]
    assert res_join.structured_content["rows"][0]["item"] == "L-theanine"
    assert res_join.structured_content["rows"][0]["waist_navel_cm"] == 85.0

    with pytest.raises(ToolError):
        asyncio.run(
            server.mcp.call_tool(
                "query_local_health_db",
                {
                    "sql": "INSERT INTO notes.daily_tags (date, category, item, created_at_utc) VALUES ('2026-12-22', 'x', 'y', 'z')",
                    "data_dir": str(data_dir),
                },
            )
        )


def test_push_structured_workout_dry_run_and_replace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exercises = json.dumps(
        [
            {
                "category": "SQUAT",
                "exercise_name": "GOBLET_SQUAT",
                "sets": 4,
                "reps": 5,
                "weight_kg": 24.0,
                "rest_seconds": 90,
            }
        ]
    )
    dry_res = asyncio.run(
        server.mcp.call_tool(
            "push_structured_workout",
            {
                "workout_name": "Strength A",
                "exercises_json": exercises,
                "dry_run": True,
            },
        )
    )
    assert dry_res.structured_content["dry_run"] is True
    step0 = dry_res.structured_content["payload"]["workoutSegments"][0]["workoutSteps"][0]
    assert step0["numberOfIterations"] == 4
    assert step0["workoutSteps"][0]["weightValue"] == 24000.0

    calls: list[tuple[str, Any]] = []

    class FakeWorkoutClient:
        def get_workouts(self, start: int = 0, limit: int = 100) -> list[dict[str, Any]]:
            return [
                {
                    "workoutId": 555,
                    "ownerId": 42,
                    "workoutName": "Strength A",
                    "sportType": {"sportTypeKey": "strength_training"},
                }
            ]

        def update_workout(self, workout_id: int, payload: dict[str, Any]) -> dict[str, Any]:
            calls.append(("update", (workout_id, payload["workoutName"])))
            return {"workoutId": workout_id}

        def upload_workout(self, payload: dict[str, Any]) -> dict[str, Any]:
            calls.append(("create", payload["workoutName"]))
            return {"workoutId": 777}

    monkeypatch.setattr(auth.session, "call", lambda fn: fn(FakeWorkoutClient()))
    upd_res = asyncio.run(
        server.mcp.call_tool(
            "push_structured_workout",
            {
                "workout_name": "Strength A",
                "exercises_json": exercises,
                "replace_existing": True,
            },
        )
    )
    assert upd_res.structured_content["action"] == "updated"
    assert upd_res.structured_content["workout_id"] == 555
    assert calls == [("update", (555, "Strength A"))]

    with pytest.raises(ToolError, match="Unknown"):
        asyncio.run(
            server.mcp.call_tool(
                "push_structured_workout",
                {
                    "workout_name": "Bad",
                    "exercises_json": json.dumps([{"category": "NOT_A_CAT", "exercise_name": "FAKE_EX"}]),
                    "dry_run": True,
                },
            )
        )


def test_mcp_resources_and_prompts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir = tmp_path / "res_data"
    latest_dir = data_dir / "latest"
    charts_dir = latest_dir / "charts"
    charts_dir.mkdir(parents=True)
    (data_dir / "AGENTS.md").write_text("# Guide\n", encoding="utf-8")
    (latest_dir / "health_brief.md").write_text("# Brief\n", encoding="utf-8")
    (latest_dir / "manifest.json").write_text('{"ok": true}\n', encoding="utf-8")
    (charts_dir / "recovery_trends_90d.png").write_bytes(b"\x89PNG\r\n\x1a\n")
    monkeypatch.setenv("GARMIN_DATA_DIR", str(data_dir))

    async def _check() -> None:
        res_list = await server.mcp.list_resources()
        uris = {str(r.uri) for r in res_list}
        assert {"garmin://brief/latest", "garmin://guide/agents", "garmin://manifest/latest"} <= uris

        brief_contents = await server.mcp.read_resource("garmin://brief/latest")
        assert brief_contents[0].content == "# Brief\n"

        guide_contents = await server.mcp.read_resource("garmin://guide/agents")
        assert guide_contents[0].content == "# Guide\n"

        manifest_contents = await server.mcp.read_resource("garmin://manifest/latest")
        assert json.loads(manifest_contents[0].content)["ok"] is True

        png_contents = await server.mcp.read_resource("garmin://charts/recovery_trends_90d")
        assert png_contents[0].content.startswith(b"\x89PNG")

        prompts = await server.mcp.list_prompts()
        assert {"daily_recovery_review", "training_and_body_trend_review"} <= {p.name for p in prompts}

    asyncio.run(_check())


def test_sync_health_data_tool_uses_in_process_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from garmin_mcp import sync as sync_mod

    captured: dict[str, Any] = {}

    async def fake_run_sync(args: Any, *, client: Any = None) -> int:
        captured["days"] = args.days
        captured["refresh_days"] = args.refresh_days
        captured["gdrive_remote"] = args.gdrive_remote
        captured["client_type"] = type(client).__name__
        latest = Path(args.data_dir) / "latest"
        latest.mkdir(parents=True, exist_ok=True)
        (latest / "manifest.json").write_text(
            json.dumps({"latest_complete_date": "2026-12-21"}),
            encoding="utf-8",
        )
        return 0

    monkeypatch.setattr(sync_mod, "run_sync", fake_run_sync)
    res = asyncio.run(
        server.mcp.call_tool(
            "sync_health_data",
            {"days_back": 3, "mirror_gdrive": True, "data_dir": str(tmp_path)},
        )
    )
    assert res.structured_content["exit_code"] == 0
    assert res.structured_content["manifest"]["latest_complete_date"] == "2026-12-21"
    assert captured == {
        "days": 3,
        "refresh_days": 3,
        "gdrive_remote": "gdrive:GarminHealth",
        "client_type": "InProcessGarminClient",
    }


def test_query_allows_replace_function_and_stops_runaway_sql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.build_health_db(tmp_path, {"t": (["name"], [{"name": "a-b"}])})
    res = server.query_local_health_db("SELECT replace(name, '-', '') AS n FROM t", data_dir=str(tmp_path))
    assert res["rows"] == [{"n": "ab"}]
    with pytest.raises(ToolError, match="not permitted"):
        server.query_local_health_db("WITH x AS (SELECT 1) REPLACE INTO t VALUES ('z')", data_dir=str(tmp_path))

    monkeypatch.setattr(server, "SQL_TIMEOUT_SECONDS", 0.05)
    with pytest.raises(ToolError, match="time limit"):
        server.query_local_health_db(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n",
            data_dir=str(tmp_path),
        )


def test_tool_annotations_and_readable_resource_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools = asyncio.run(server.mcp.list_tools())
    assert all(t.annotations is not None for t in tools)
    writers = {t.name for t in tools if not (t.annotations and t.annotations.read_only_hint)}
    assert writers == {
        "download_activity_file",
        "log_anthropometrics",
        "log_daily_intervention",
        "log_lab_results",
        "push_structured_workout",
        "sync_health_data",
    }

    monkeypatch.setenv("GARMIN_DATA_DIR", str(tmp_path))
    with pytest.raises(ResourceNotFoundError, match="Run sync_health_data first"):
        asyncio.run(server.mcp.read_resource("garmin://brief/latest"))
    with pytest.raises(ResourceNotFoundError, match="not found under"):
        asyncio.run(server.mcp.read_resource("garmin://charts/missing"))


def test_parallel_calls_log_in_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "garmin_tokens.json").write_text("{}", encoding="utf-8")
    logins: list[int] = []

    class SlowGarmin:
        def login(self, tokenstore: str) -> None:
            logins.append(1)
            time.sleep(0.05)

    monkeypatch.setattr(auth, "Garmin", SlowGarmin)
    session = auth.GarminSession(str(tmp_path))
    threads = [threading.Thread(target=session.get_client) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(logins) == 1


def test_parallel_auth_errors_reload_tokens_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "garmin_tokens.json").write_text("{}", encoding="utf-8")
    lock = threading.Lock()
    login_count = 0

    class FakeGarmin:
        def __init__(self) -> None:
            self.version = 0

        def login(self, tokenstore: str) -> None:
            nonlocal login_count
            time.sleep(0.03)
            with lock:
                login_count += 1
                self.version = login_count

    monkeypatch.setattr(auth, "Garmin", FakeGarmin)
    session = auth.GarminSession(str(tmp_path))
    # Prime initial client (version 1) that will fail auth.
    assert session.get_client().version == 1

    barrier = threading.Barrier(4)
    results: list[int] = []
    errors: list[BaseException] = []

    def _worker() -> None:
        try:
            def _fn(client: Any) -> int:
                if client.version == 1:
                    barrier.wait(timeout=5.0)
                    raise GarminConnectAuthenticationError("expired")
                return client.version

            results.append(session.call(_fn))
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert results == [2, 2, 2, 2]
    assert login_count == 2
