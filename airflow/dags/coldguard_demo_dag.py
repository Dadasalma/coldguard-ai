"""ColdGuard AI — DEMO DAG (isolated, safe tasks only).

Demonstrates Airflow orchestration of read-only / report-only Spark jobs via
the submission bridge. Every task maps to a broker allowlist entry whose
side effects are limited to JSON reports or dry-runs:

  validate_inputs -> silver_quality (report-only scan)
                  -> gold_kpis      (reads Gold, writes kpi_report JSON)

The production DAG `coldguard_lambda_pipeline` is NOT touched and remains
paused. This DAG is created paused; trigger it manually for the demo:

    docker exec cg-airflow-scheduler airflow dags unpause coldguard_demo_pipeline
    docker exec cg-airflow-scheduler airflow dags trigger coldguard_demo_pipeline
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.operators.python import PythonOperator


def _bridge_request(method: str, path: str, payload: dict | None = None, timeout_s: int = 30) -> dict:
    base_url = os.environ["SPARK_BRIDGE_URL"].rstrip("/")
    token = os.environ["SPARK_BRIDGE_TOKEN"]
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        f"{base_url}{path}",
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:300]
        raise RuntimeError(f"Bridge HTTP {exc.code} on {path}: {detail}") from exc


def submit_and_poll_job(job_id: str, poll_interval_s: int = 5, max_wait_s: int = 900, **context) -> dict:
    dag_run = context["dag_run"]
    run_scope = f"{dag_run.dag_id}__{dag_run.run_id}__{job_id}"
    submitted = _bridge_request(
        "POST",
        "/submit",
        payload={"job_id": job_id, "dag_run_id": dag_run.run_id, "run_scope": run_scope},
    )
    sub_id = submitted["submission_id"]
    deadline = time.monotonic() + max_wait_s
    while time.monotonic() < deadline:
        rec = _bridge_request("GET", f"/jobs/{sub_id}")
        status = rec.get("status")
        if status == "succeeded":
            return rec
        if status in {"failed", "timed_out", "rejected"}:
            raise RuntimeError(f"Job {job_id} ({sub_id}) ended in state={status}: {rec.get('error')}")
        time.sleep(poll_interval_s)
    raise TimeoutError(f"Timed out polling bridge job {job_id} ({sub_id})")


with DAG(
    dag_id="coldguard_demo_pipeline",
    start_date=datetime(2026, 12, 1, tzinfo=ZoneInfo("Africa/Casablanca")),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["coldguard", "demo", "read-only"],
) as dag:
    validate_inputs = PythonOperator(
        task_id="validate_inputs",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "validate_inputs", "max_wait_s": 120},
    )
    silver_quality = PythonOperator(
        task_id="silver_quality",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "silver_quality", "max_wait_s": 600},
    )
    gold_kpis = PythonOperator(
        task_id="gold_kpis",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "gold_kpis", "max_wait_s": 600},
    )

    validate_inputs >> silver_quality >> gold_kpis
