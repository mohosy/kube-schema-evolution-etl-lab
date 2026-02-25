from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from etl.contracts import SEVERITY, EnvelopeRecord

SUBSYSTEMS = ["vision", "motion", "safety", "network"]


def _payload_v1(rng: random.Random) -> dict[str, object]:
    return {
        "signal_mv": round(rng.uniform(150.0, 480.0), 3),
        "packet_loss_pct": round(rng.uniform(0.0, 4.5), 3),
        "severity": sorted(SEVERITY)[rng.randint(0, 2)],
    }


def _payload_v2(rng: random.Random) -> dict[str, object]:
    payload = _payload_v1(rng)
    payload["firmware_revision"] = f"5.{rng.randint(0, 9)}.{rng.randint(0, 15)}"
    payload["temperature_c"] = round(rng.uniform(31.0, 76.0), 3)
    return payload


def generate_stream(
    run_id: str,
    count: int,
    seed: int,
    inject_breaking_change: bool = False,
) -> list[EnvelopeRecord]:
    rng = random.Random(seed)
    start = datetime.now(timezone.utc)

    rows: list[EnvelopeRecord] = []
    for idx in range(count):
        ts = start + timedelta(seconds=idx)
        version = "v2" if rng.random() < 0.55 else "v1"
        payload = _payload_v2(rng) if version == "v2" else _payload_v1(rng)

        if inject_breaking_change and idx % 9 == 0:
            # Intentionally remove required field to simulate incompatible producer rollout.
            payload.pop("signal_mv", None)

        rows.append(
            EnvelopeRecord(
                event_id=str(uuid4()),
                schema_version=version,
                event_ts_utc=ts.isoformat().replace("+00:00", "Z"),
                session_id=f"session-{run_id}-{idx // 25:03d}",
                robot_id=f"dv5-{rng.randint(1, 12):03d}",
                subsystem=SUBSYSTEMS[rng.randint(0, len(SUBSYSTEMS) - 1)],
                payload=payload,
            )
        )

    return rows
