#!/usr/bin/env bash
set -euo pipefail

RUN_ID="breaking-$(date -u +%Y%m%dT%H%M%SZ)"
CONF='{"inject_breaking_change": true}'

kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger schema_evolution_etl --run-id "$RUN_ID" --conf "$CONF"

echo "Triggered failcase: $RUN_ID"
