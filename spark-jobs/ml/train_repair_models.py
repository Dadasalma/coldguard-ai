"""Train + evaluate Spark MLlib spoilage-risk models on repair_v1 Gold.

- Input: ``repair_v1/gold/fact_spoilage_risk`` (built from reconciled
  batch x speed data — NOT the seed tables).
- Deterministic leakage-safe split: ``pmod(abs(hash(shipment_id)),100)``
  — same shipment never appears in both train and test (one row per
  shipment, but the split is entity-stable for future multi-row facts).
- Models: RandomForestClassifier + GBTClassifier (Spark MLlib).
- Metrics: accuracy, ROC-AUC, per-class precision/recall/F1, confusion
  matrix — computed on the held-out partition.
- MLflow: NEW experiment ``ColdGuard-Repair-v1``; logs params, metrics,
  evaluation JSON artifact and the trained PipelineModel. Never touches
  preserved runs (``5feb37b7…`` / ``2364c27e…``) or experiment 1/2.
- Honest labeling: dataset is synthetic/repaired-demo scale; metrics are
  pipeline-validation evidence, not production performance.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import repair_v1_paths as P  # noqa: E402

try:
    import mlflow
    import mlflow.spark  # noqa: F401
    MLFLOW_AVAILABLE = True
except ImportError:
    mlflow = None
    MLFLOW_AVAILABLE = False

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import (  # noqa: E402
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

EXPERIMENT_NAME = "ColdGuard-Repair-v1"
FEATURE_COLS = ["avg_temp_c", "max_temp_c", "excursion_rate", "anomaly_count", "duration_minutes"]
LABEL_COL = "high_spoilage_risk_label"
TEST_MODULO = 100
TEST_THRESHOLD = 80  # hash % 100 >= 80 -> test (~20%)


class _NullRun:
    info = type("I", (), {"run_id": None})()


class _NullRunCtx:
    def __enter__(self):
        return _NullRun()

    def __exit__(self, *a):
        return False


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ColdGuard-Repair-ML")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def hash_split(df):
    """Deterministic entity-stable split: hash(shipment_id) % 100 >= 80 -> test."""
    keyed = df.withColumn(
        "_h", F.pmod(F.abs(F.hash("shipment_id")), F.lit(TEST_MODULO)))
    train = keyed.filter(F.col("_h") < TEST_THRESHOLD).drop("_h")
    test = keyed.filter(F.col("_h") >= TEST_THRESHOLD).drop("_h")
    return train, test


def evaluate(preds) -> dict:
    label = LABEL_COL
    acc = MulticlassClassificationEvaluator(labelCol=label, predictionCol="prediction",
                                           metricName="accuracy").evaluate(preds)
    f1 = MulticlassClassificationEvaluator(labelCol=label, predictionCol="prediction",
                                          metricName="f1").evaluate(preds)
    auc = BinaryClassificationEvaluator(labelCol=label, metricName="areaUnderROC").evaluate(preds)
    prec = MulticlassClassificationEvaluator(labelCol=label, predictionCol="prediction",
                                            metricName="precisionByLabel", metricLabel=1.0).evaluate(preds)
    rec = MulticlassClassificationEvaluator(labelCol=label, predictionCol="prediction",
                                           metricName="recallByLabel", metricLabel=1.0).evaluate(preds)
    # confusion matrix
    cm = (
        preds.groupBy(label, "prediction").count().collect()
    )
    matrix = {(int(r[LABEL_COL]), int(r["prediction"])): int(r["count"]) for r in cm}
    tn = matrix.get((0, 0), 0); fp = matrix.get((0, 1), 0)
    fn = matrix.get((1, 0), 0); tp = matrix.get((1, 1), 0)
    per_class = {}
    for cls in (0, 1):
        tp_c = matrix.get((cls, cls), 0)
        fp_c = sum(v for (l, p), v in matrix.items() if p == cls and l != cls)
        fn_c = sum(v for (l, p), v in matrix.items() if l == cls and p != cls)
        p_c = tp_c / (tp_c + fp_c) if (tp_c + fp_c) else 0.0
        r_c = tp_c / (tp_c + fn_c) if (tp_c + fn_c) else 0.0
        f1_c = 2 * p_c * r_c / (p_c + r_c) if (p_c + r_c) else 0.0
        per_class[str(cls)] = {"precision": round(p_c, 4), "recall": round(r_c, 4),
                               "f1": round(f1_c, 4), "support": tp_c + fn_c}
    return {
        "accuracy": round(float(acc), 4),
        "roc_auc": round(float(auc), 4),
        "f1_macro": round(float(f1), 4),
        "precision_high_risk": round(float(prec), 4),
        "recall_high_risk": round(float(rec), 4),
        "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
        "per_class": per_class,
        "n_test": int(preds.count()),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--gold-path", default=P.GOLD_FACT_SPOILAGE_RISK)
    ap.add_argument("--output-dir", default=f"{P.REPAIR_ROOT}/ml_eval")
    ap.add_argument("--tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    args = ap.parse_args()

    if MLFLOW_AVAILABLE:
        mlflow.set_tracking_uri(args.tracking_uri)
        mlflow.set_experiment(EXPERIMENT_NAME)
    else:
        print("MLFLOW_UNAVAILABLE: training/eval proceeds; metrics will be "
              "written to disk for later MLflow ingestion via "
              "scripts/ml/log_repair_run_to_mlflow.py")

    spark = build_spark()
    df = spark.read.format("delta").load(args.gold_path).na.fill(0)
    n = df.count()
    print(f"REPAIR_ML_INPUT rows={n} path={args.gold_path}")
    if n < 10:
        raise SystemExit("Insufficient rows for meaningful train/test split — refusing to train.")

    train_df, test_df = hash_split(df)
    n_train, n_test = train_df.count(), test_df.count()
    print(f"REPAIR_ML_SPLIT hash80/20 train={n_train} test={n_test}")
    if n_train == 0 or n_test == 0:
        raise SystemExit("Degenerate split (empty train or test) — check label distribution.")

    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip")
    models = {
        "RandomForestClassifier": RandomForestClassifier(
            labelCol=LABEL_COL, featuresCol="features", numTrees=50, maxDepth=5, seed=42),
        "GBTClassifier": GBTClassifier(
            labelCol=LABEL_COL, featuresCol="features", maxIter=30, maxDepth=4, seed=42),
    }

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = {"experiment": EXPERIMENT_NAME, "input_path": args.gold_path,
               "rows": n, "train": n_train, "test": n_test,
               "split": "hash(shipment_id)%100>=80", "features": FEATURE_COLS,
               "dataset_note": "synthetic_repair_v1_demo_scale", "models": {}}

    for name, clf in models.items():
        run_ctx = mlflow.start_run(run_name=f"{name}_repair_v1_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}") \
            if MLFLOW_AVAILABLE else _NullRunCtx()
        with run_ctx as run:
            params = {
                "algorithm": name, "features": ",".join(FEATURE_COLS),
                "label_col": LABEL_COL, "split": "hash80_20_shipment",
                "seed": 42, "dataset": "repair_v1_gold", "label_origin": "synthetic_rule_v1",
                "pipeline_stage": "repair_v1",
            }
            pipe = Pipeline(stages=[assembler, clf])
            model = pipe.fit(train_df)
            preds = model.transform(test_df)
            metrics = evaluate(preds)

            eval_json = json.dumps(metrics, indent=2)
            eval_path = out_dir / f"{name}_repair_v1_eval.json"
            eval_path.write_text(eval_json)
            model_dir = out_dir / f"{name}_repair_v1_model"
            model.write().overwrite().save(str(model_dir))

            if MLFLOW_AVAILABLE:
                mlflow.log_params(params)
                mlflow.log_metrics({k: v for k, v in metrics.items()
                                    if isinstance(v, (int, float))})
                mlflow.log_artifact(str(eval_path))
                mlflow.log_artifacts(str(model_dir), artifact_path="spark_model")
                run_id = run.info.run_id
            else:
                run_id = None

            summary["models"][name] = {"run_id": run_id, "params": params, **metrics,
                                       "eval_json": str(eval_path), "model_dir": str(model_dir)}
            print(f"REPAIR_ML_MODEL {name} run_id={run_id} metrics={metrics}")

    summary_path = out_dir / "repair_v1_ml_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2))
    print("REPAIR_ML_DONE " + json.dumps({"summary": str(summary_path),
                                          "models": {k: v["run_id"] for k, v in summary["models"].items()}}))
    spark.stop()


if __name__ == "__main__":
    main()
