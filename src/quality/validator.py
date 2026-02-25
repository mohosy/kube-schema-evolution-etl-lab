from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import yaml


@dataclass(frozen=True)
class ValidationOutcome:
    normalized: pd.DataFrame
    total_records: int
    invalid_records: int
    required_field_violations: int


def _load_contracts(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        payload = yaml.safe_load(handle) or {}
    if not isinstance(payload, dict):
        raise ValueError("contracts must be a mapping")
    return payload


def validate_and_normalize(frame: pd.DataFrame, contracts_path: Path) -> ValidationOutcome:
    payload = _load_contracts(contracts_path)
    versions = payload.get("versions", {})
    if not isinstance(versions, dict):
        raise ValueError("contracts.versions must be an object")

    normalized_rows: list[dict[str, Any]] = []
    invalid_records = 0
    required_field_violations = 0

    for _, row in frame.iterrows():
        schema_version = str(row["schema_version"])
        contract = versions.get(schema_version)
        if not isinstance(contract, dict):
            invalid_records += 1
            continue

        required_fields = contract.get("required_fields", [])
        if not isinstance(required_fields, list):
            raise ValueError("required_fields must be list")

        payload_obj = row["payload"]
        if not isinstance(payload_obj, dict):
            invalid_records += 1
            continue

        missing = [field for field in required_fields if field not in payload_obj]
        if missing:
            required_field_violations += 1
            invalid_records += 1
            continue

        normalized_rows.append(
            {
                "event_id": row["event_id"],
                "schema_version": schema_version,
                "event_ts_utc": row["event_ts_utc"],
                "session_id": row["session_id"],
                "robot_id": row["robot_id"],
                "subsystem": row["subsystem"],
                "signal_mv": float(payload_obj.get("signal_mv", 0.0)),
                "packet_loss_pct": float(payload_obj.get("packet_loss_pct", 0.0)),
                "severity": str(payload_obj.get("severity", "WARN")),
                "firmware_revision": str(payload_obj.get("firmware_revision", "")),
                "temperature_c": float(payload_obj.get("temperature_c", 0.0)),
            }
        )

    normalized = pd.DataFrame(normalized_rows)
    return ValidationOutcome(
        normalized=normalized,
        total_records=len(frame),
        invalid_records=invalid_records,
        required_field_violations=required_field_violations,
    )
