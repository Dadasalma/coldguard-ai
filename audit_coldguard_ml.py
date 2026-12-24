import json
from pathlib import Path
import mlflow
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

delta_path = Path("lakehouse/gold/fact_spoilage_risk")
if not delta_path.exists():
    delta_path = Path("/workspace/lakehouse/gold/fact_spoilage_risk")

spark = (
    SparkSession.builder.appName("ColdGuard-ML-Audit")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

df = spark.read.format("delta").load(str(delta_path))
total = df.count()

null_counts = (
    df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns])
    .toPandas()
    .to_dict(orient="records")[0]
)

id_cols = [c for c in ["shipment_id", "event_id"] if c in df.columns]
dup_ids = (
    df.groupBy(*id_cols).count().filter(F.col("count") > 1).count()
    if id_cols
    else None
)

label_col = "spoilage_label" if "spoilage_label" in df.columns else "label"
class_dist = (
    df.groupBy(label_col).count().toPandas().to_dict(orient="records")
    if label_col in df.columns
    else []
)

client = mlflow.tracking.MlflowClient()
experiments = [
    {
        "id": e.experiment_id,
        "name": e.name,
        "artifact_location": e.artifact_location,
    }
    for e in client.search_experiments()
]
runs = []
for e in experiments:
    for r in client.search_runs([e["id"]], max_results=50):
        runs.append({
            "exp": e["name"],
            "run_id": r.info.run_id,
            "status": r.info.status,
            "artifact_uri": r.info.artifact_uri,
            "metrics": r.data.metrics,
        })

print(json.dumps({
    "delta_path": str(delta_path),
    "total_records": total,
    "columns": df.dtypes,
    "null_counts": null_counts,
    "duplicate_id_groups": dup_ids,
    "class_distribution": class_dist,
    "experiments": experiments,
    "runs_count": len(runs),
    "runs": runs,
}, indent=2, default=str))
