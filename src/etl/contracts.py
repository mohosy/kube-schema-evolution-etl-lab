from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

SCHEMA_VERSIONS = {"v1", "v2"}
SEVERITY = {"INFO", "WARN", "CRITICAL"}


@dataclass(frozen=True)
class EnvelopeRecord:
    event_id: str
    schema_version: str
    event_ts_utc: str
    session_id: str
    robot_id: str
    subsystem: str
    payload: dict[str, Any]

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> EnvelopeRecord:
        required = {
            "event_id",
            "schema_version",
            "event_ts_utc",
            "session_id",
            "robot_id",
            "subsystem",
            "payload",
        }
        missing = required - raw.keys()
        if missing:
            raise ValueError(f"Missing envelope fields: {sorted(missing)}")

        UUID(str(raw["event_id"]))
        datetime.fromisoformat(str(raw["event_ts_utc"]).replace("Z", "+00:00"))

        schema_version = str(raw["schema_version"])
        if schema_version not in SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported schema_version: {schema_version}")

        payload = raw["payload"]
        if not isinstance(payload, dict):
            raise ValueError("payload must be an object")

        return cls(
            event_id=str(raw["event_id"]),
            schema_version=schema_version,
            event_ts_utc=str(raw["event_ts_utc"]),
            session_id=str(raw["session_id"]),
            robot_id=str(raw["robot_id"]),
            subsystem=str(raw["subsystem"]),
            payload=payload,
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "schema_version": self.schema_version,
            "event_ts_utc": self.event_ts_utc,
            "session_id": self.session_id,
            "robot_id": self.robot_id,
            "subsystem": self.subsystem,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class CompatibilityCheck:
    run_id: str
    check_id: str
    status: str
    observed_value: float
    threshold: float
    checked_at_utc: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "check_id": self.check_id,
            "status": self.status,
            "observed_value": self.observed_value,
            "threshold": self.threshold,
            "checked_at_utc": self.checked_at_utc,
        }
