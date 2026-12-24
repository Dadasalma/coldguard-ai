import os
from datetime import datetime, timezone
import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession


def run_training(gold_path: str = "lakehouse/gold/fact_spoilage_risk") -> None:
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    artifact_root = os.getenv("MLFLOW_ARTIFACT_URI", "/workspace/mlruns-artifacts")
    os.makedirs(artifact_root, exist_ok=True)

    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("ColdGuard-Spoilage-Risk")

    spark = (
        SparkSession.builder.appName("ColdGuard-MLlib-Training")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    df = spark.read.format("delta").load(gold_path).na.fill(0)
    print("Gold rows:", df.count())
    feature_cols = ["avg_temp_c", "max_temp_c", "excursion_rate", "anomaly_count", "duration_minutes"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")

    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
    print("Train/Test counts:", train_df.count(), test_df.count())

    auc_eval = BinaryClassificationEvaluator(labelCol="high_spoilage_risk_label", metricName="areaUnderROC")
    f1_eval = MulticlassClassificationEvaluator(labelCol="high_spoilage_risk_label", predictionCol="prediction", metricName="f1")
    acc_eval = MulticlassClassificationEvaluator(labelCol="high_spoilage_risk_label", predictionCol="prediction", metricName="accuracy")
    rec_eval = MulticlassClassificationEvaluator(labelCol="high_spoilage_risk_label", predictionCol="prediction", metricName="recallByLabel", metricLabel=1.0)
    prec_eval = MulticlassClassificationEvaluator(labelCol="high_spoilage_risk_label", predictionCol="prediction", metricName="precisionByLabel", metricLabel=1.0)

    models = {
        "RandomForestClassifier": RandomForestClassifier(
            labelCol="high_spoilage_risk_label", featuresCol="features", numTrees=50, maxDepth=5, seed=42
        ),
        "GBTClassifier": GBTClassifier(
            labelCol="high_spoilage_risk_label", featuresCol="features", maxIter=30, maxDepth=4, seed=42
        ),
    }

    for name, clf in models.items():
        run_name = f"{name}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
        with mlflow.start_run(run_name=run_name) as run:
            pipe = Pipeline(stages=[assembler, clf])
            model = pipe.fit(train_df)
            preds = model.transform(test_df)

            metrics = {
                "accuracy": float(acc_eval.evaluate(preds)),
                "f1": float(f1_eval.evaluate(preds)),
                "precision_high_risk": float(prec_eval.evaluate(preds)),
                "recall_high_risk": float(rec_eval.evaluate(preds)),
                "roc_auc": float(auc_eval.evaluate(preds)),
            }

            mlflow.log_params({
                "algorithm": name,
                "label_origin": "synthetic_rule_v1",
                "features": ",".join(feature_cols),
                "split_seed": 42,
            })
            mlflow.log_metrics(metrics)

            model_local_dir = os.path.join(artifact_root, run.info.run_id, "spark_model")
            try:
                model.write().overwrite().save(model_local_dir)
                mlflow.log_artifacts(model_local_dir, artifact_path="model")
                print(f"[{name}] run_id={run.info.run_id} model saved & logged metrics={metrics}")
            except Exception as err:
                mlflow.set_tag("spark_model_log_error", str(err)[:500])
                print(f"[{name}] run_id={run.info.run_id} WARN artifact upload failed: {err} metrics={metrics}")


if __name__ == "__main__":
    run_training()