"""Log repair_v1 ML training results into MLflow (host-side).

Reads ``repair_v1_ml_summary.json`` produced by
``spark-jobs/ml/train_repair_models.py`` (which runs inside spark-jupyter
where the mlflow client may be unavailable) and creates real MLflow runs
in the NEW experiment ``ColdGuard-Repair-v1`` with params, metrics, the
evaluation JSON and the persisted Spark PipelineModel as artifacts.

Preserved runs/experiments are never touched. Idempotent-ish: each
invocation creates a new run (standard MLflow semantics).

Usage (repo root, project .venv):
    .venv/Scripts/python.exe scripts/ml/log_repair_run_to_mlflow.py \
        --summary C:/Users/HP/Downloads/work/coldguard_stage/lakehouse/_tmp/ml_eval/repair_v1_ml_summary.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import mlflow

EXPERIMENT_NAME = "ColdGuard-Repair-v1"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--summary", required=True, help="Path to repair_v1_ml_summary.json")
    ap.add_argument("--tracking-uri", default="http://localhost:5000")
    args = ap.parse_args()

    summary = json.loads(Path(args.summary).read_text(encoding="utf-8"))
    mlflow.set_tracking_uri(args.tracking_uri)
    experiment = mlflow.set_experiment(EXPERIMENT_NAME)

    for name, m in summary["models"].items():
        metrics = {k: v for k, v in m.items()
                   if isinstance(v, (int, float)) and k not in {"run_id"}}
        params = m.get("params", {})
        with mlflow.start_run(run_name=f"{name}_repair_v1_logged") as run:
            mlflow.log_params(params)
            mlflow.log_metrics(metrics)
            eval_path = m.get("eval_json")
            if eval_path and Path(eval_path).exists():
                mlflow.log_artifact(eval_path)
            model_dir = m.get("model_dir")
            if model_dir and Path(model_dir).exists():
                mlflow.log_artifacts(model_dir, artifact_path="spark_model")
            mlflow.set_tags({
                "pipeline_stage": "repair_v1",
                "dataset": "repair_v1_gold",
                "dataset_note": "synthetic_repair_v1_demo_scale",
                "source_summary": str(Path(args.summary).name),
            })
            print(f"LOGGED {name} -> run_id={run.info.run_id} experiment_id={experiment.experiment_id}")


if __name__ == "__main__":
    main()
