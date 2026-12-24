"""Evaluate the preserved ColdGuard spoilage-risk PipelineModels.

Read-only evaluation job: loads the two preserved v2 models (RandomForest and
GBT trained on ``synthetic_v2``), reproduces the deterministic
``shipment_id`` hash 80/20 split, scores the held-out test partition, and
writes an isolated JSON report (plus optional prediction parquet dumps).

This script never retrains, never registers models, never writes to MLflow,
and never touches production Silver/Gold/lakehouse tables. All outputs go to
a timestamped directory under ``--output-dir``.
"""

from __future__ import annotations

import argparse
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

DEFAULT_DATA_PATH = "/home/jovyan/work/coldguard_v2/data/fact_spoilage_risk_synthetic_v2.parquet"
DEFAULT_OUTPUT_DIR = "/home/jovyan/work/coldguard_stage/lakehouse/_tmp/ml_eval"
DEFAULT_MODELS = {
    "rf": "/home/jovyan/work/coldguard_v2/artifacts/RandomForestClassifier_v2_20261221_232621/spark_model",
    "gbt": "/home/jovyan/work/coldguard_v2/artifacts/GBTClassifier_v2_20261221_232621/spark_model",
}
MODEL_META = {
    "rf": {"mlflow_run_id": "5feb37b7ce0047929f745b7d1f8babcb", "algorithm": "RandomForestClassifier_v2"},
    "gbt": {"mlflow_run_id": "2364c27ed31845fda665a8bca9c053f2", "algorithm": "GBTClassifier_v2"},
}
LABEL_COL = "high_spoilage_risk_label"
CLASSES = [0, 1]


def _average_ranks(values: list[float]) -> list[float]:
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg
        i = j + 1
    return ranks


def roc_auc(labels: list[int], scores: list[float]) -> float | None:
    pos = [s for l, s in zip(labels, scores) if l == 1]
    neg = [s for l, s in zip(labels, scores) if l == 0]
    if not pos or not neg:
        return None
    all_scores = pos + neg
    all_labels = [1] * len(pos) + [0] * len(neg)
    ranks = _average_ranks(all_scores)
    rank_sum_pos = sum(r for r, l in zip(ranks, all_labels) if l == 1)
    n_pos, n_neg = len(pos), len(neg)
    return (rank_sum_pos - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)


def average_precision(labels: list[int], scores: list[float]) -> float | None:
    pairs = sorted(zip(scores, labels), key=lambda x: -x[0])
    n_pos = sum(labels)
    if n_pos == 0:
        return None
    tp = fp = 0
    ap = 0.0
    prev_recall = 0.0
    for score, label in pairs:
        if label == 1:
            tp += 1
        else:
            fp += 1
        recall = tp / n_pos
        precision = tp / (tp + fp)
        ap += (recall - prev_recall) * precision
        prev_recall = recall
    return ap


def classification_metrics(labels: list[int], preds: list[int], scores: list[float]) -> dict[str, Any]:
    n = len(labels)
    labels_sorted = sorted(set(labels) | set(preds))
    per_class: dict[str, Any] = {}
    for c in labels_sorted:
        tp = sum(1 for l, p in zip(labels, preds) if l == c and p == c)
        fp = sum(1 for l, p in zip(labels, preds) if l != c and p == c)
        fn = sum(1 for l, p in zip(labels, preds) if l == c and p != c)
        support = sum(1 for l in labels if l == c)
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        per_class[str(c)] = {
            "precision": precision, "recall": recall, "f1": f1,
            "support": support, "tp": tp, "fp": fp, "fn": fn,
        }

    def avg(key: str, weights: list[float] | None = None) -> float:
        vals = [per_class[str(c)][key] for c in labels_sorted]
        if weights is None:
            return sum(vals) / len(vals)
        return sum(v * w for v, w in zip(vals, weights)) / sum(weights)

    supports = [per_class[str(c)]["support"] for c in labels_sorted]
    confusion = {
        f"label_{c}_pred_{p}": sum(1 for l, pr in zip(labels, preds) if l == c and pr == p)
        for c in labels_sorted for p in labels_sorted
    }
    return {
        "n": n,
        "accuracy": sum(1 for l, p in zip(labels, preds) if l == p) / n,
        "macro_precision": avg("precision"),
        "macro_recall": avg("recall"),
        "macro_f1": avg("f1"),
        "weighted_precision": avg("precision", supports),
        "weighted_recall": avg("recall", supports),
        "weighted_f1": avg("f1", supports),
        "per_class": per_class,
        "confusion": confusion,
        "roc_auc": roc_auc(labels, scores),
        "pr_auc": average_precision(labels, scores),
    }


def _model_audit(model: PipelineModel) -> dict[str, Any]:
    stages = []
    for st in model.stages:
        info: dict[str, Any] = {"class": st.__class__.__name__}
        params = st.extractParamMap()
        info["params"] = {
            k.name: (v.value if hasattr(v, "value") else str(v))
            for k, v in params.items()
        }
        stages.append(info)
    return {"num_stages": len(stages), "stages": stages}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--verify-only", action="store_true",
                    help="Metrics-only report; skip prediction parquet dumps (broker mode).")
    ap.add_argument("--data-path", default=DEFAULT_DATA_PATH)
    ap.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR)
    ap.add_argument("--rf-model", default=DEFAULT_MODELS["rf"])
    ap.add_argument("--gbt-model", default=DEFAULT_MODELS["gbt"])
    ap.add_argument("--reference-metrics", default=None,
                    help="Optional JSON {model_key: {metric: value}} to diff against MLflow-logged metrics.")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("ColdGuard-Eval-Preserved-Models")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .getOrCreate()
    )

    df = spark.read.parquet(args.data_path)
    df_split = df.withColumn(
        "split_bucket", F.pmod(F.abs(F.hash("shipment_id")), F.lit(100))
    )
    train_count = df_split.filter(F.col("split_bucket") < 80).count()
    test_df = df_split.filter(F.col("split_bucket") >= 80).cache()
    test_count = test_df.count()
    overlap = (
        df_split.filter(F.col("split_bucket") < 80).select("shipment_id")
        .intersect(df_split.filter(F.col("split_bucket") >= 80).select("shipment_id"))
        .count()
    )
    assert overlap == 0, f"Shipment leakage detected: {overlap}"
    assert (train_count, test_count) == (494, 106), f"Unexpected split: {train_count}/{test_count}"

    reference = {}
    if args.reference_metrics and os.path.exists(args.reference_metrics):
        with open(args.reference_metrics, encoding="utf-8") as fh:
            reference = json.load(fh)

    model_paths = {"rf": args.rf_model, "gbt": args.gbt_model}
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    run_dir = Path(args.output_dir) / f"eval_{ts}"
    run_dir.mkdir(parents=True, exist_ok=False)

    results: dict[str, Any] = {}
    for key, path in model_paths.items():
        assert os.path.isdir(path), f"Model artifact missing: {path}"
        model = PipelineModel.load(path)
        preds = model.transform(test_df)

        rows = preds.select(LABEL_COL, "prediction", "probability").collect()
        labels = [int(r[LABEL_COL]) for r in rows]
        pred_labels = [int(r["prediction"]) for r in rows]
        scores = [float(r["probability"][1]) for r in rows]
        metrics = classification_metrics(labels, pred_labels, scores)

        entry: dict[str, Any] = {
            "model_key": key,
            "model_path": path,
            **MODEL_META.get(key, {}),
            "pipeline_audit": _model_audit(model),
            "metrics": metrics,
        }
        ref = reference.get(key) or reference.get(MODEL_META.get(key, {}).get("mlflow_run_id", ""), {})
        if ref:
            deltas = {
                m: metrics.get(m, 0.0) - float(ref[m])
                for m in ("accuracy", "roc_auc", "pr_auc", "weighted_f1")
                if m in metrics and m in ref
            }
            for cls in ("0", "1"):
                for k in ("precision", "recall", "f1"):
                    mk = f"{k}_class_{cls}"
                    if mk in ref and k in metrics["per_class"].get(cls, {}):
                        deltas[mk] = metrics["per_class"][cls][k] - float(ref[mk])
            entry["delta_vs_reference"] = deltas

        if not args.verify_only:
            pred_df = preds.select(
                "shipment_id", LABEL_COL, "prediction", "probability", "rawPrediction"
            )
            pred_dir = run_dir / f"predictions_{key}"
            pred_df.write.mode("overwrite").parquet(str(pred_dir))
            entry["predictions_path"] = str(pred_dir)

        results[key] = entry

    report = {
        "generated_at_utc": ts,
        "data_path": args.data_path,
        "dataset_version": "synthetic_v2",
        "split_strategy": "pmod(abs(hash(shipment_id)),100) >= 80",
        "train_rows": train_count,
        "test_rows": test_count,
        "shipment_overlap": overlap,
        "verify_only": bool(args.verify_only),
        "models": results,
    }
    report_path = run_dir / "eval_report.json"
    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)

    print(json.dumps({
        "report_path": str(report_path),
        "test_rows": test_count,
        "models": {
            k: {
                "accuracy": v["metrics"]["accuracy"],
                "roc_auc": v["metrics"]["roc_auc"],
                "pr_auc": v["metrics"]["pr_auc"],
                "per_class": v["metrics"]["per_class"],
                "confusion": v["metrics"]["confusion"],
            }
            for k, v in results.items()
        },
    }, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
