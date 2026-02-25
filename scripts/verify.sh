#!/usr/bin/env bash
set -euo pipefail

echo "=== Namespaces ==="
kubectl get ns airflow minio spark postgres

echo "=== Airflow runs ==="
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags list-runs -d schema_evolution_etl | tail -n 10

echo "=== Postgres sample ==="
kubectl -n postgres exec deploy/etl-postgres -- \
  psql -U etl_user -d etl -c "SELECT batch_id, subsystem, quality_status, loaded_at_utc FROM subsystem_schema_summary ORDER BY loaded_at_utc DESC LIMIT 10;"
