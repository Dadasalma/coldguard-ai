from __future__ import annotations

import hmac
import json
import os
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

MAX_BODY_BYTES = 4096
SPARK_SUBMIT = "/home/jovyan/work/coldguard_stage/spark-jobs/bin/spark-submit-coldguard.sh"
STAGE_ROOT = "/home/jovyan/work/coldguard_stage"

ALLOWED_JOBS: dict[str, dict[str, Any]] = {
    "validate_inputs": {
        "cmd": [
            "docker", "exec", "spark-jupyter", "python3", "-c",
            "import os; p='/home/jovyan/work/coldguard_stage'; assert os.path.isdir(p); print('INPUTS_OK')",
        ],
        "timeout_s": 120,
    },
    "silver_quality": {
        "cmd": [
            "docker", "exec", "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/ops/silver_quality_gate.py",
            "--input-path", f"{STAGE_ROOT}/lakehouse/silver/telemetry",
            "--format", "delta",
            "--report-path", f"{STAGE_ROOT}/audits/silver_quality_report.json",
        ],
        "timeout_s": 600,
    },
    "gold_build": {
        "cmd": [
            "docker", "exec", "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/batch/build_gold_batch.py",
            "--gold-root", f"{STAGE_ROOT}/lakehouse/gold",
            "--dry-run",
        ],
        "timeout_s": 1200,
    },
    "gold_kpis": {
        "cmd": [
            "docker", "exec", "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/analytics/run_gold_kpis.py",
            "--gold-root", f"{STAGE_ROOT}/lakehouse/gold",
            "--silver-path", f"{STAGE_ROOT}/lakehouse/silver/telemetry",
            "--report-path", f"{STAGE_ROOT}/audits/kpi_report_latest.json",
        ],
        "timeout_s": 600,
    },
    "ml_train_evaluate": {
        "cmd": [
            "docker", "exec", "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/ml/evaluate_preserved_models.py",
            "--verify-only",
        ],
        "timeout_s": 900,
    },
    "mlflow_log": {
        "cmd": [
            "docker", "exec", "spark-jupyter", "python3", "-c",
            "import urllib.request; r=urllib.request.urlopen('http://cg-mlflow:5000/health', timeout=5); print('MLFLOW_OK', r.status)",
        ],
        "timeout_s": 120,
    },
    # ---- repair_v1 chain (isolated outputs, safe for demo DAG) ----
    "repair_cdc_bronze": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/ingestion/cdc_bronze_pipeline.py",
            "--available-now",
        ],
        "timeout_s": 600,
    },
    "repair_cdc_dims": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/ingestion/cdc_batch_dims.py",
        ],
        "timeout_s": 600,
    },
    "repair_iot_stream": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/streaming/bronze_silver_pipeline.py",
            "--bootstrap-server", "kafka:29092",
            "--topic", "colduard.test.iot.repair",
            "--bronze-path", f"{STAGE_ROOT}/lakehouse/repair_v1/bronze/iot_telemetry",
            "--silver-path", f"{STAGE_ROOT}/lakehouse/repair_v1/silver_candidate/telemetry_iot",
            "--quarantine-path", f"{STAGE_ROOT}/lakehouse/repair_v1/quarantine/telemetry_iot",
            "--checkpoint-dir", f"{STAGE_ROOT}/checkpoints/repair_v1/iot_stream",
            "--available-now", "--partitions", "2",
        ],
        "timeout_s": 600,
    },
    "repair_silver_batch": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/batch/repair_silver_batch.py",
        ],
        "timeout_s": 600,
    },
    "repair_gx_gate": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/quality/gx_promote_gate.py",
            "--candidate-path", f"{STAGE_ROOT}/lakehouse/repair_v1/silver_candidate/telemetry_iot",
            "--silver-path", f"{STAGE_ROOT}/lakehouse/repair_v1/silver/telemetry_iot",
            "--report-path", f"{STAGE_ROOT}/audits/gx_promote_repair_v1.json",
        ],
        "timeout_s": 600,
    },
    "repair_reconcile": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/reconciliation/reconcile_lambda.py",
            "--batch-path", f"{STAGE_ROOT}/lakehouse/silver/telemetry",
            "--speed-path", f"{STAGE_ROOT}/lakehouse/repair_v1/silver/telemetry_iot",
            "--out-events-path", f"{STAGE_ROOT}/lakehouse/repair_v1/reconciled/events",
            "--out-shipments-path", f"{STAGE_ROOT}/lakehouse/repair_v1/reconciled/shipments",
            "--out-quarantine-path", f"{STAGE_ROOT}/lakehouse/repair_v1/reconciled/quarantine",
            "--partitions", "2",
        ],
        "timeout_s": 900,
    },
    "repair_gold_build": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/batch/repair_gold_build.py",
        ],
        "timeout_s": 600,
    },
    "repair_kpis": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/analytics/run_gold_kpis.py",
            "--gold-root", f"{STAGE_ROOT}/lakehouse/repair_v1/gold",
            "--silver-path", f"{STAGE_ROOT}/lakehouse/repair_v1/silver/telemetry_iot",
            "--report-path", f"{STAGE_ROOT}/audits/kpi_report_repair_v1.json",
            "--partitions", "2",
        ],
        "timeout_s": 600,
    },
    "repair_ml_train": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/ml/train_repair_models.py",
        ],
        "timeout_s": 900,
    },
    "repair_metrics_snapshot": {
        "cmd": [
            "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python",
            "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
            "spark-jupyter", "bash", SPARK_SUBMIT,
            "--master", "local[2]",
            f"{STAGE_ROOT}/spark-jobs/ops/pipeline_metrics_snapshot.py",
            "--lakehouse-root", f"{STAGE_ROOT}/lakehouse",
            "--out-dir", f"{STAGE_ROOT}/audits",
        ],
        "timeout_s": 600,
    },
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sanitize_error(msg: str) -> str:
    return " ".join(msg.replace("\r", " ").replace("\n", " ").split())[:300]


class BrokerStore:
    def __init__(self, state_path: Path, audit_path: Path) -> None:
        self.state_path = state_path
        self.audit_path = audit_path
        self.lock = threading.Lock()
        self.procs: dict[str, subprocess.Popen[str]] = {}
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        self.jobs: dict[str, dict[str, Any]] = self._load_and_recover()

    def _load_and_recover(self) -> dict[str, dict[str, Any]]:
        if not self.state_path.exists():
            return {}
        data = json.loads(self.state_path.read_text(encoding="utf-8"))
        for rec in data.values():
            if rec.get("status") in {"queued", "running"}:
                rec["status"] = "failed"
                rec["error"] = "broker_restarted_orphaned_job"
                rec["completed_at"] = rec.get("completed_at") or _now_iso()
        self._write_atomic(data)
        return data

    def _write_atomic(self, data: dict[str, dict[str, Any]]) -> None:
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        tmp.replace(self.state_path)

    def _persist(self) -> None:
        self._write_atomic(self.jobs)

    def _audit(self, rec: dict[str, Any]) -> None:
        entry = {
            "submission_id": rec["submission_id"],
            "job_id": rec["job_id"],
            "dag_run_id": rec.get("dag_run_id"),
            "requested_at": rec["requested_at"],
            "started_at": rec.get("started_at"),
            "completed_at": rec.get("completed_at"),
            "status": rec["status"],
            "duration_s": rec.get("duration_s"),
            "error": rec.get("error"),
        }
        with self.audit_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")

    def create_job(self, job_id: str, dag_run_id: str | None, run_scope: str | None) -> tuple[bool, dict[str, Any]]:
        with self.lock:
            if any(r["status"] in {"queued", "running"} for r in self.jobs.values()):
                return False, {"error": "duplicate_or_concurrent_job_active", "status": "rejected"}
            sub_id = f"sub_{uuid.uuid4().hex[:12]}"
            rec = {
                "submission_id": sub_id,
                "job_id": job_id,
                "dag_run_id": dag_run_id,
                "run_scope": run_scope,
                "requested_at": _now_iso(),
                "started_at": None,
                "completed_at": None,
                "status": "queued",
                "exit_code": None,
                "duration_s": None,
                "error": None,
            }
            self.jobs[sub_id] = rec
            self._persist()
            self._audit(rec)
            return True, dict(rec)

    def get_job(self, submission_id: str) -> dict[str, Any] | None:
        with self.lock:
            rec = self.jobs.get(submission_id)
            return dict(rec) if rec else None

    def cancel_job(self, submission_id: str) -> dict[str, Any] | None:
        with self.lock:
            proc = self.procs.get(submission_id)
            rec = self.jobs.get(submission_id)
            if not rec:
                return None
            if proc and proc.poll() is None:
                proc.terminate()
                rec["status"] = "failed"
                rec["error"] = "cancelled_by_operator"
                rec["completed_at"] = _now_iso()
                self._persist()
                self._audit(rec)
            return dict(rec)

    def run_job_async(self, submission_id: str) -> None:
        def _worker() -> None:
            with self.lock:
                rec = self.jobs[submission_id]
                job_id = rec["job_id"]
                spec = ALLOWED_JOBS[job_id]
                rec["status"] = "running"
                rec["started_at"] = _now_iso()
                self._persist()
                self._audit(rec)
            t0 = time.monotonic()
            cmd = spec["cmd"]
            timeout_s = float(spec["timeout_s"])
            try:
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                with self.lock:
                    self.procs[submission_id] = proc
                try:
                    _, stderr = proc.communicate(timeout=timeout_s)
                    rc = proc.returncode
                    status = "succeeded" if rc == 0 else "failed"
                    err = None if rc == 0 else _sanitize_error(stderr or f"exit_{rc}")
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.communicate()
                    rc = -9
                    status = "timed_out"
                    err = f"exceeded_{int(timeout_s)}s"
            except Exception as exc:
                rc = -1
                status = "failed"
                err = _sanitize_error(str(exc))
            finally:
                with self.lock:
                    self.procs.pop(submission_id, None)
                    rec = self.jobs[submission_id]
                    rec["status"] = status
                    rec["exit_code"] = rc
                    rec["error"] = err
                    rec["completed_at"] = _now_iso()
                    rec["duration_s"] = round(time.monotonic() - t0, 3)
                    self._persist()
                    self._audit(rec)

        threading.Thread(target=_worker, daemon=True).start()


def make_handler(token: str, store: BrokerStore):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _authorized(self) -> bool:
            header = self.headers.get("Authorization", "")
            if not header.startswith("Bearer "):
                return False
            provided = header[7:].encode("utf-8")
            return hmac.compare_digest(provided, token.encode("utf-8"))

        def do_POST(self) -> None:
            if not self._authorized():
                return self._json(401, {"error": "unauthorized", "status": "rejected"})

            if self.path.startswith("/jobs/") and self.path.endswith("/cancel"):
                sub_id = self.path[len("/jobs/") : -len("/cancel")].strip("/")
                rec = store.cancel_job(sub_id)
                if not rec:
                    return self._json(404, {"error": "not_found"})
                return self._json(200, rec)

            if self.path != "/submit":
                return self._json(404, {"error": "not_found"})

            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > MAX_BODY_BYTES:
                return self._json(400, {"error": "invalid_content_length", "status": "rejected"})

            try:
                body = json.loads(self.rfile.read(length).decode("utf-8"))
            except Exception:
                return self._json(400, {"error": "invalid_json", "status": "rejected"})

            allowed_keys = {"job_id", "dag_run_id", "run_scope"}
            if not isinstance(body, dict) or not set(body.keys()).issubset(allowed_keys):
                return self._json(400, {"error": "unknown_or_invalid_schema", "status": "rejected"})

            job_id = body.get("job_id")
            if not isinstance(job_id, str) or job_id not in ALLOWED_JOBS:
                return self._json(403, {"error": "job_not_allowlisted", "status": "rejected"})
            if ALLOWED_JOBS[job_id].get("disabled"):
                return self._json(403, {"error": "job_disabled", "job_id": job_id, "status": "rejected"})

            dag_run_id = body.get("dag_run_id")
            run_scope = body.get("run_scope")
            if dag_run_id is not None and not isinstance(dag_run_id, str):
                return self._json(400, {"error": "invalid_dag_run_id", "status": "rejected"})
            if run_scope is not None and not isinstance(run_scope, str):
                return self._json(400, {"error": "invalid_run_scope", "status": "rejected"})

            accepted, rec = store.create_job(job_id, dag_run_id, run_scope)
            if not accepted:
                return self._json(409, rec)

            store.run_job_async(rec["submission_id"])
            return self._json(202, rec)

        def do_GET(self) -> None:
            if not self._authorized():
                return self._json(401, {"error": "unauthorized", "status": "rejected"})
            if self.path.startswith("/jobs/"):
                sub_id = self.path[len("/jobs/") :].strip("/")
                rec = store.get_job(sub_id)
                if not rec:
                    return self._json(404, {"error": "not_found"})
                return self._json(200, rec)
            return self._json(404, {"error": "not_found"})

    return Handler


def main() -> None:
    token = os.environ.get("SPARK_BRIDGE_TOKEN", "").strip()
    if not token:
        raise RuntimeError("SPARK_BRIDGE_TOKEN is required (fail-closed)")
    host = os.environ.get("SPARK_BRIDGE_BIND", "127.0.0.1")
    port = int(os.environ.get("SPARK_BRIDGE_PORT", "8765"))
    state_path = Path(os.environ.get("SPARK_BRIDGE_STATE_PATH", "airflow/logs/spark_bridge_jobs.json"))
    audit_path = Path(os.environ.get("SPARK_BRIDGE_AUDIT_LOG", "airflow/logs/spark_bridge_audit.jsonl"))

    store = BrokerStore(state_path=state_path, audit_path=audit_path)
    server = ThreadingHTTPServer((host, port), make_handler(token, store))
    print(f"Spark submission bridge listening on http://{host}:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()