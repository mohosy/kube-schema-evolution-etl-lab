from pathlib import Path

import pandas as pd

from quality.validator import validate_and_normalize

CONTRACTS = Path(__file__).resolve().parents[2] / "src" / "quality" / "contracts.yaml"


def test_validator_counts_required_field_violations() -> None:
    frame = pd.DataFrame(
        [
            {
                "event_id": "11111111-1111-4111-8111-111111111111",
                "schema_version": "v2",
                "event_ts_utc": "2026-01-01T00:00:00Z",
                "session_id": "s1",
                "robot_id": "dv5-001",
                "subsystem": "motion",
                "payload": {"packet_loss_pct": 0.3, "severity": "WARN"},
            },
            {
                "event_id": "22222222-2222-4222-8222-222222222222",
                "schema_version": "v1",
                "event_ts_utc": "2026-01-01T00:00:01Z",
                "session_id": "s2",
                "robot_id": "dv5-002",
                "subsystem": "vision",
                "payload": {"signal_mv": 220.0, "packet_loss_pct": 0.2, "severity": "INFO"},
            },
        ]
    )

    outcome = validate_and_normalize(frame, CONTRACTS)
    assert outcome.total_records == 2
    assert outcome.invalid_records == 1
    assert outcome.required_field_violations == 1
    assert len(outcome.normalized) == 1
