# Runbook: kube-schema-evolution-etl-lab

## Normal run
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`

## Failcase
1. `make failcase`
2. Confirm run stops at compatibility gate.
3. Inspect compatibility checks in audit artifacts.

## Local dry run
1. Keep `config/settings.yaml` with `storage_backend: local`.
2. `python3 -m pip install -r requirements-dev.txt`
3. `PYTHONPATH=src python3 -m etl.pipeline run-all --run-id local-demo-001 --inject-breaking-change`

## Teardown
- `make teardown`
