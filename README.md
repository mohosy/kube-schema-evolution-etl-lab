# kube-schema-evolution-etl-lab

Kubernetes ETL project centered on **schema evolution safety**.

## Core idea
This repo simulates rolling data-producer schema changes and prevents bad schema rollouts from contaminating curated data.

Pipeline behavior:
- Ingest mixed `v1`/`v2` envelopes.
- Validate payloads against contract registry.
- Normalize to canonical silver schema.
- Compute compatibility metrics.
- Gate publication on compatibility thresholds.

## Why this stands out
Most ETL demos focus only on orchestration. This one demonstrates production concerns:
- Contract-first compatibility policy.
- Backward-compatible schema evolution handling.
- Deterministic failcase for broken producer deployments.

## Stack
- Kubernetes + Airflow DAG orchestration
- MinIO bronze/silver/gold/audit zones
- Postgres serving table
- Optional Spark normalization manifest

## DAG (`schema_evolution_etl`)
1. `t01_generate`
2. `t02_ingest`
3. `t03_validate_and_transform`
4. `t04_gate`
5. `t05_publish`
6. `t06_audit`

## Compatibility metrics
- `invalid_record_ratio`
- `required_field_violation_ratio`

## Quick demo
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`
6. `make failcase` (injects breaking producer changes)

## Commands
- `make bootstrap`
- `make deploy`
- `make seed`
- `make trigger`
- `make verify`
- `make failcase`
- `make teardown`
