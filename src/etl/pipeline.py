from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from etl.contracts import EnvelopeRecord
from etl.publish import upsert
from etl.settings import Settings, load_settings
from etl.storage import build_store
from etl.transform import build_subsystem_summary
from generator.stream import generate_stream
from quality.gate import CompatibilityGateFailure, evaluate_gate
from quality.validator import ValidationOutcome, validate_and_normalize


def today_utc() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _contracts_path() -> Path:
    return Path(__file__).resolve().parents[1] / "quality" / "contracts.yaml"


def _rules_path() -> Path:
    return Path(__file__).resolve().parents[1] / "quality" / "compatibility_rules.yaml"


def _staging_key(run_id: str, ds: str) -> str:
    return f"staging/date={ds}/run_id={run_id}/raw.jsonl"


def _bronze_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/raw.jsonl"


def _silver_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/canonical.parquet"


def _gate_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/compatibility_checks.json"


def _metrics_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/compatibility_metrics.json"


def _gold_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/subsystem_schema_summary.parquet"


def _audit_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/audit_bundle.json"


def stage_generate(
    run_id: str,
    count: int,
    seed: int,
    inject_breaking_change: bool,
    settings: Settings,
    ds: str,
) -> dict[str, object]:
    store = build_store(settings)
    stream = generate_stream(
        run_id=run_id,
        count=count,
        seed=seed,
        inject_breaking_change=inject_breaking_change,
    )
    payload = [record.as_dict() for record in stream]
    store.put_jsonl(settings.bronze_bucket, _staging_key(run_id, ds), payload)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(payload),
        "staging_key": _staging_key(run_id, ds),
    }


def stage_ingest(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    staged = store.get_jsonl(settings.bronze_bucket, _staging_key(run_id, ds))
    canonical = [EnvelopeRecord.from_dict(row).as_dict() for row in staged]
    store.put_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds), canonical)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(canonical),
        "bronze_key": _bronze_key(run_id, ds),
    }


def _bronze_df(run_id: str, settings: Settings, ds: str) -> pd.DataFrame:
    store = build_store(settings)
    rows = store.get_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds))
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise RuntimeError("No bronze records available")
    return frame


def _compute_metrics(outcome: ValidationOutcome) -> dict[str, float]:
    total = max(float(outcome.total_records), 1.0)
    return {
        "invalid_record_ratio": float(outcome.invalid_records) / total,
        "required_field_violation_ratio": float(outcome.required_field_violations) / total,
    }


def stage_validate_and_transform(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    outcome = validate_and_normalize(_bronze_df(run_id, settings, ds), _contracts_path())

    metrics = _compute_metrics(outcome)
    store.put_json(settings.audit_bucket, _metrics_key(run_id, ds), metrics)

    store.put_parquet_df(settings.silver_bucket, _silver_key(run_id, ds), outcome.normalized)
    return {
        "run_id": run_id,
        "date": ds,
        "total_records": outcome.total_records,
        "invalid_records": outcome.invalid_records,
        "required_field_violations": outcome.required_field_violations,
        "silver_key": _silver_key(run_id, ds),
    }


def stage_gate_compatibility(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    metrics_obj = store.get_json(settings.audit_bucket, _metrics_key(run_id, ds))
    metrics = {key: float(value) for key, value in metrics_obj.items()}

    checks, passed = evaluate_gate(run_id=run_id, metrics=metrics, rules_path=_rules_path())
    payload = [asdict(check) for check in checks]
    store.put_json(
        settings.audit_bucket, _gate_key(run_id, ds), {"checks": payload, "passed": passed}
    )

    if not passed:
        raise CompatibilityGateFailure(f"Compatibility gate blocked run_id={run_id}")

    return {"run_id": run_id, "date": ds, "checks": len(payload), "passed": passed}


def stage_publish(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    canonical = store.get_parquet_df(settings.silver_bucket, _silver_key(run_id, ds))
    gate = store.get_json(settings.audit_bucket, _gate_key(run_id, ds))
    quality_status = "PASS" if bool(gate.get("passed")) else "FAIL"

    summary = build_subsystem_summary(canonical, batch_id=run_id, quality_status=quality_status)
    store.put_parquet_df(settings.gold_bucket, _gold_key(run_id, ds), summary)
    upserted = upsert(summary, settings.postgres_dsn)

    return {
        "run_id": run_id,
        "date": ds,
        "gold_key": _gold_key(run_id, ds),
        "summary_rows": len(summary),
        "upserted_rows": upserted,
    }


def stage_audit(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    bundle: dict[str, object] = {
        "run_id": run_id,
        "date": ds,
        "generated_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "artifacts": {
            "bronze": _bronze_key(run_id, ds),
            "silver": _silver_key(run_id, ds),
            "metrics": _metrics_key(run_id, ds),
            "gate": _gate_key(run_id, ds),
            "gold": _gold_key(run_id, ds),
        },
    }
    store.put_json(settings.audit_bucket, _audit_key(run_id, ds), bundle)
    return bundle


def run_all(
    run_id: str,
    settings: Settings,
    ds: str,
    count: int,
    seed: int,
    inject_breaking_change: bool,
) -> None:
    stage_generate(
        run_id=run_id,
        count=count,
        seed=seed,
        inject_breaking_change=inject_breaking_change,
        settings=settings,
        ds=ds,
    )
    stage_ingest(run_id=run_id, settings=settings, ds=ds)
    stage_validate_and_transform(run_id=run_id, settings=settings, ds=ds)
    stage_gate_compatibility(run_id=run_id, settings=settings, ds=ds)
    stage_publish(run_id=run_id, settings=settings, ds=ds)
    stage_audit(run_id=run_id, settings=settings, ds=ds)


def main() -> int:
    parser = argparse.ArgumentParser(description="Schema evolution ETL runner")
    parser.add_argument(
        "command",
        choices=["run-all", "generate", "ingest", "validate", "gate", "publish", "audit"],
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--date", default=today_utc())
    parser.add_argument("--count", type=int, default=400)
    parser.add_argument("--seed", type=int, default=21)
    parser.add_argument("--inject-breaking-change", action="store_true")
    args = parser.parse_args()

    settings = load_settings()

    try:
        if args.command == "run-all":
            run_all(
                run_id=args.run_id,
                settings=settings,
                ds=args.date,
                count=args.count,
                seed=args.seed,
                inject_breaking_change=args.inject_breaking_change,
            )
            print(json.dumps({"status": "ok", "run_id": args.run_id}))
        elif args.command == "generate":
            print(
                json.dumps(
                    stage_generate(
                        run_id=args.run_id,
                        count=args.count,
                        seed=args.seed,
                        inject_breaking_change=args.inject_breaking_change,
                        settings=settings,
                        ds=args.date,
                    )
                )
            )
        elif args.command == "ingest":
            print(json.dumps(stage_ingest(args.run_id, settings, args.date)))
        elif args.command == "validate":
            print(json.dumps(stage_validate_and_transform(args.run_id, settings, args.date)))
        elif args.command == "gate":
            print(json.dumps(stage_gate_compatibility(args.run_id, settings, args.date)))
        elif args.command == "publish":
            print(json.dumps(stage_publish(args.run_id, settings, args.date)))
        elif args.command == "audit":
            print(json.dumps(stage_audit(args.run_id, settings, args.date)))
    except CompatibilityGateFailure as exc:
        print(json.dumps({"status": "blocked", "run_id": args.run_id, "reason": str(exc)}))
        return 2

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
