from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

try:
    from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
except Exception:  # pragma: no cover
    SparkKubernetesOperator = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from etl.pipeline import (  # noqa: E402
    stage_audit,
    stage_gate_compatibility,
    stage_generate,
    stage_ingest,
    stage_publish,
    stage_validate_and_transform,
    today_utc,
)
from etl.settings import load_settings  # noqa: E402


def _run_id(context: dict[str, Any]) -> str:
    dag_run = context.get("dag_run")
    if dag_run is None:
        return datetime.now(timezone.utc).strftime("manual-%Y%m%dT%H%M%SZ")
    return dag_run.run_id.replace(":", "_")


def _ds(context: dict[str, Any]) -> str:
    return str(context.get("ds") or today_utc())


def _inject_breaking_change(context: dict[str, Any]) -> bool:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        return bool(dag_run.conf.get("inject_breaking_change", False))
    return False


def t01_generate(**context: dict[str, Any]) -> None:
    stage_generate(
        run_id=_run_id(context),
        count=500,
        seed=21,
        inject_breaking_change=_inject_breaking_change(context),
        settings=load_settings(),
        ds=_ds(context),
    )


def t02_ingest(**context: dict[str, Any]) -> None:
    stage_ingest(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t03_validate_and_transform(**context: dict[str, Any]) -> None:
    stage_validate_and_transform(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t04_gate(**context: dict[str, Any]) -> None:
    stage_gate_compatibility(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t05_publish(**context: dict[str, Any]) -> None:
    stage_publish(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


def t06_audit(**context: dict[str, Any]) -> None:
    stage_audit(run_id=_run_id(context), settings=load_settings(), ds=_ds(context))


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

use_spark_k8s = str(os.getenv("USE_SPARK_K8S", "false")).lower() in {"1", "true", "yes"}

with DAG(
    dag_id="schema_evolution_etl",
    description="Schema evolution ETL with compatibility gate",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["kubernetes", "etl", "schema", "compatibility"],
) as dag:
    generate = PythonOperator(task_id="t01_generate", python_callable=t01_generate)
    ingest = PythonOperator(task_id="t02_ingest", python_callable=t02_ingest)

    if SparkKubernetesOperator is not None and use_spark_k8s:
        validate_transform = SparkKubernetesOperator(
            task_id="t03_validate_and_transform",
            namespace=os.getenv("SPARK_NAMESPACE", "spark"),
            application_file="/opt/airflow/dags/repo/k8s/spark/normalize_transform.yaml",
            do_xcom_push=False,
        )
    else:
        validate_transform = PythonOperator(
            task_id="t03_validate_and_transform",
            python_callable=t03_validate_and_transform,
        )

    gate = PythonOperator(task_id="t04_gate", python_callable=t04_gate)
    publish = PythonOperator(task_id="t05_publish", python_callable=t05_publish)
    audit = PythonOperator(task_id="t06_audit", python_callable=t06_audit)

    generate >> ingest >> validate_transform >> gate >> publish >> audit
