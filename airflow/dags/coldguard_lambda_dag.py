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

PRESERVED_RF_RUN_ID = "5feb37b7ce0047929f745b7d1f8babcb"
PRESERVED_GBT_RUN_ID = "2364c27ed31845fda665a8bca9c053f2"
EXPERIMENT_NAME = "coldguard_airflow_orchestration"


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


def log_mlflow_run(**context) -> str:
    import mlflow
    from mlflow.tracking import MlflowClient

    dag_run = context["dag_run"]
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient(tracking_uri=tracking_uri)

    exp = client.get_experiment_by_name(EXPERIMENT_NAME)
    exp_id = exp.experiment_id if exp else client.create_experiment(EXPERIMENT_NAME)

    existing = client.search_runs(
        experiment_ids=[exp_id],
        filter_string=f"tags.airflow_dag_run_id = '{dag_run.run_id}'",
        max_results=1,
    )
    if existing:
        return existing[0].info.run_id

    run = client.create_run(
        experiment_id=exp_id,
        run_name=f"airflow_{dag_run.run_id}",
        tags={
            "orchestrator": "airflow_2.10.4_local",
            "airflow_dag_run_id": dag_run.run_id,
            "production_ready": "false",
            "dataset_note": "synthetic_limitations_apply",
            "preserved_rf_run_id": PRESERVED_RF_RUN_ID,
            "preserved_gbt_run_id": PRESERVED_GBT_RUN_ID,
        },
    )
    client.log_param(run.info.run_id, "dag_id", dag_run.dag_id)
    client.set_terminated(run.info.run_id, status="FINISHED")
    return run.info.run_id


with DAG(
    dag_id="coldguard_lambda_pipeline",
    start_date=datetime(2026, 12, 1, tzinfo=ZoneInfo("Africa/Casablanca")),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=35),
    },
    tags=["coldguard", "phase4", "batch-only"],
) as dag:
    validate_inputs = PythonOperator(
        task_id="validate_inputs",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "validate_inputs", "max_wait_s": 180},
    )
    silver_quality = PythonOperator(
        task_id="silver_quality",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "silver_quality", "max_wait_s": 660},
    )
    gold_build = PythonOperator(
        task_id="gold_build",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "gold_build", "max_wait_s": 1260},
    )
    gold_kpis = PythonOperator(
        task_id="gold_kpis",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "gold_kpis", "max_wait_s": 360},
    )
    ml_train_evaluate = PythonOperator(
        task_id="ml_train_evaluate",
        python_callable=submit_and_poll_job,
        op_kwargs={"job_id": "ml_train_evaluate", "max_wait_s": 1860},
    )
    mlflow_log = PythonOperator(
        task_id="mlflow_log",
        python_callable=log_mlflow_run,
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )

    validate_inputs >> silver_quality >> gold_build >> gold_kpis >> ml_train_evaluate >> mlflow_log