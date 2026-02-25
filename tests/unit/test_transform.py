import pandas as pd

from etl.transform import build_subsystem_summary


def test_transform_outputs_expected_schema() -> None:
    frame = pd.DataFrame(
        [
            {
                "session_id": "s1",
                "subsystem": "motion",
                "signal_mv": 200.0,
                "packet_loss_pct": 0.5,
                "severity": "CRITICAL",
            },
            {
                "session_id": "s2",
                "subsystem": "motion",
                "signal_mv": 260.0,
                "packet_loss_pct": 1.2,
                "severity": "INFO",
            },
        ]
    )

    summary = build_subsystem_summary(frame, batch_id="b1", quality_status="PASS")
    assert list(summary.columns) == [
        "batch_id",
        "subsystem",
        "session_count",
        "avg_signal_mv",
        "max_packet_loss_pct",
        "critical_events",
        "quality_status",
        "loaded_at_utc",
    ]
    assert int(summary["critical_events"].iloc[0]) == 1
