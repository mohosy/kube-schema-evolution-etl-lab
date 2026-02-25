from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark canonical normalize job")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = SparkSession.builder.appName("schema-evolution-canonical-normalize").getOrCreate()

    raw = spark.read.json(args.input)

    canonical = raw.select(
        "event_id",
        "schema_version",
        "event_ts_utc",
        "session_id",
        "robot_id",
        "subsystem",
        F.col("payload.signal_mv").cast("double").alias("signal_mv"),
        F.col("payload.packet_loss_pct").cast("double").alias("packet_loss_pct"),
        F.col("payload.severity").cast("string").alias("severity"),
        F.col("payload.firmware_revision").cast("string").alias("firmware_revision"),
        F.col("payload.temperature_c").cast("double").alias("temperature_c"),
    ).where(
        F.col("signal_mv").isNotNull()
        & F.col("packet_loss_pct").isNotNull()
        & F.col("severity").isNotNull()
    )

    canonical.write.mode("overwrite").parquet(args.output)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
