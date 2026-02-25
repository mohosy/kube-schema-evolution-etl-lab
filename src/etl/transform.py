from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd


def build_subsystem_summary(
    frame: pd.DataFrame, batch_id: str, quality_status: str
) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(
            columns=[
                "batch_id",
                "subsystem",
                "session_count",
                "avg_signal_mv",
                "max_packet_loss_pct",
                "critical_events",
                "quality_status",
                "loaded_at_utc",
            ]
        )

    grouped = (
        frame.groupby("subsystem", as_index=False)
        .agg(
            session_count=("session_id", "nunique"),
            avg_signal_mv=("signal_mv", "mean"),
            max_packet_loss_pct=("packet_loss_pct", "max"),
            critical_events=("severity", lambda col: int((col == "CRITICAL").sum())),
        )
        .sort_values("subsystem")
    )

    grouped["batch_id"] = batch_id
    grouped["quality_status"] = quality_status
    grouped["loaded_at_utc"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    grouped["avg_signal_mv"] = grouped["avg_signal_mv"].round(6)
    grouped["max_packet_loss_pct"] = grouped["max_packet_loss_pct"].round(6)

    return grouped[
        [
            "batch_id",
            "subsystem",
            "session_count",
            "avg_signal_mv",
            "max_packet_loss_pct",
            "critical_events",
            "quality_status",
            "loaded_at_utc",
        ]
    ]
