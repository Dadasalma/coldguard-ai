#!/usr/bin/env python3
"""Merge lakehouse table metrics (stage audits/pipeline_metrics_tables.json)
with Spark-bridge job stats (repo airflow/logs/spark_bridge_jobs.json) into
audits/pipeline_metrics_latest.json — the file Grafana reads via :8090.

Run on the host after pipeline_metrics_snapshot.py (or the repair DAG).
Read-only with respect to all data stores.
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
STAGE = Path(r"C:\Users\HP\Downloads\work\coldguard_stage")
TABLES_JSON = STAGE / "audits" / "pipeline_metrics_tables.json"
JOBS_JSON = REPO / "airflow" / "logs" / "spark_bridge_jobs.json"
OUT = STAGE / "audits" / "pipeline_metrics_latest.json"


def load(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def bridge_stats(jobs):
    if not jobs:
        return {"available": False}
    if isinstance(jobs, dict):
        items = list(jobs.values())
    else:
        items = jobs if isinstance(jobs, list) else jobs.get("jobs", [])
    items = sorted(items, key=lambda j: j.get("requested_at") or "")
    by_status = {}
    for j in items:
        s = j.get("status") or j.get("state") or "unknown"
        by_status[s] = by_status.get(s, 0) + 1
    return {
        "available": True,
        "job_count": len(items),
        "by_status": by_status,
        "recent_jobs": [
            {
                "job_id": j.get("job_id"),
                "status": j.get("status"),
                "requested_at": j.get("requested_at"),
                "duration_s": j.get("duration_s"),
                "dag_run_id": j.get("dag_run_id"),
            }
            for j in items[-15:]
        ],
    }


def main() -> None:
    tables = load(TABLES_JSON) or {"tables": [], "generated_at_utc": None}
    jobs = load(JOBS_JSON)
    merged = {
        "report": "pipeline_metrics_latest",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "tables_snapshot_at": tables.get("generated_at_utc"),
        "table_count": tables.get("table_count", len(tables.get("tables", []))),
        "tables": tables.get("tables", []),
        "spark_bridge": bridge_stats(jobs),
        "note": "Row counts from Delta snapshot job; bridge stats from host job store. Static snapshot — refresh via repair DAG / snapshot job.",
    }
    OUT.write_text(json.dumps(merged, indent=2), encoding="utf-8")
    print(f"PIPELINE_METRICS -> {OUT} tables={merged['table_count']}")


if __name__ == "__main__":
    sys.exit(main())
