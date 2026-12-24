"""ColdGuard repair_v1 demo DAG — isolated, versioned outputs only.

Orchestrates the REPAIRED chain end-to-end against ``lakehouse/repair_v1/``
and test Kafka resources. Every job goes through the allowlisted Spark
submission bridge; all writes stay inside repair_v1 paths, the
``colduard.test.iot.repair`` topic and ``checkpoints/repair_v1``.

Canonical Silver/Gold tables, production topics, preserved MLflow runs
and the production DAG (``coldguard_lambda_pipeline``) are never touched.

Created PAUSED. Trigger manually for the defense demo only.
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


def submit_and_poll_job(job_id: str, poll_interval_s: int = 5, max_wait_s: int = 1800, **context) -> dict:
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


def _mlflow_api(method: str, path: str, payload: dict | None = None, timeout_s: int = 30) -> dict:
    """Minimal MLflow tracking REST client — the Airflow image has no
    `mlflow` package, so we call the tracking server HTTP API directly."""
    base = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/")
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        f"{base}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def log_mlflow_run(**context) -> str:
    dag_run = context["dag_run"]

    # Reuse existing run for this dag_run (idempotent across retries).
    try:
        exps = _mlflow_api("POST", "/api/2.0/mlflow/experiments/search", {"max_results": 200})
        exp_id = next(
            (e["experiment_id"] for e in exps.get("experiments", [])
             if e.get("name") == "coldguard_repair_orchestration"),
            None,
        )
        if exp_id is None:
            exp_id = _mlflow_api(
                "POST", "/api/2.0/mlflow/experiments/create",
                {"name": "coldguard_repair_orchestration"},
            )["experiment_id"]
        runs = _mlflow_api("POST", "/api/2.0/mlflow/runs/search", {
            "experiment_ids": [exp_id],
            "filter": f"tags.airflow_dag_run_id = '{dag_run.run_id}'",
            "max_results": 1,
        })
        if runs.get("runs"):
            return runs["runs"][0]["info"]["run_id"]

        run = _mlflow_api("POST", "/api/2.0/mlflow/runs/create", {
            "experiment_id": exp_id,
            "start_time": int(time.time() * 1000),
            "tags": [
                {"key": "mlflow.runName", "value": f"repair_{dag_run.run_id}"},
                {"key": "orchestrator", "value": "airflow_2.10.4_local"},
                {"key": "airflow_dag_run_id", "value": dag_run.run_id},
                {"key": "pipeline_stage", "value": "repair_v1"},
                {"key": "dataset_note", "value": "synthetic_repair_v1_demo_scale"},
                {"key": "production_ready", "value": "false"},
            ],
        })
        run_id = run["run"]["info"]["run_id"]
        _mlflow_api("POST", "/api/2.0/mlflow/runs/log-param",
                    {"run_id": run_id, "key": "dag_id", "value": dag_run.dag_id})
        _mlflow_api("POST", "/api/2.0/mlflow/runs/update",
                    {"run_id": run_id, "status": "FINISHED",
                     "end_time": int(time.time() * 1000)})
        return run_id
    except Exception as exc:  # MLflow tracking must not fail the pipeline
        import logging
        logging.getLogger(__name__).warning("MLflow log skipped: %s", exc)
        return f"mlflow_unavailable:{exc}"


with DAG(
    dag_id="coldguard_repair_pipeline",
    start_date=datetime(2026, 12, 24, tzinfo=ZoneInfo("Africa/Casablanca")),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=35),
    },
    tags=["coldguard", "repair_v1", "demo"],
) as dag:
    validate_inputs = PythonOperator(
        task_id="validate_inputs",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "validate_inputs", "max_wait_s": 120},
    )
    cdc_bronze = PythonOperator(
        task_id="cdc_bronze",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_cdc_bronze", "max_wait_s": 660},
    )
    cdc_dims = PythonOperator(
        task_id="cdc_dims",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_cdc_dims", "max_wait_s": 660},
    )
    iot_stream = PythonOperator(
        task_id="iot_stream",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_iot_stream", "max_wait_s": 660},
    )
    silver_batch = PythonOperator(
        task_id="silver_batch",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_silver_batch", "max_wait_s": 660},
    )
    gx_gate = PythonOperator(
        task_id="gx_gate",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_gx_gate", "max_wait_s": 660},
    )
    reconcile = PythonOperator(
        task_id="reconcile",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_reconcile", "max_wait_s": 960},
    )
    gold_build = PythonOperator(
        task_id="gold_build",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_gold_build", "max_wait_s": 660},
    )
    gold_kpis = PythonOperator(
        task_id="gold_kpis",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_kpis", "max_wait_s": 660},
    )
    ml_train = PythonOperator(
        task_id="ml_train",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_ml_train", "max_wait_s": 960},
    )
    metrics_snapshot = PythonOperator(
        task_id="metrics_snapshot",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "repair_metrics_snapshot", "max_wait_s": 600},
    )
    mlflow_log = PythonOperator(
        task_id="mlflow_log",
        python_callable=log_mlflow_run,
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )

    (
        validate_inputs >> cdc_bronze >> cdc_dims
        >> iot_stream >> silver_batch >> gx_gate
        >> reconcile >> gold_build >> gold_kpis
        >> ml_train >> metrics_snapshot >> mlflow_log
    )
