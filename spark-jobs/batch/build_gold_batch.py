import argparse
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType, StructField, StructType


def build_spark(app_name: str = "ColdGuard-Gold-Batch", partitions: int = 4) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.default.parallelism", str(partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def _is_delta_table(path: Path) -> bool:
    return (path / "_delta_log").exists()


def _write_idempotent_table(df, target_path: Path, key_cols: list[str]) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    deduped = df.dropDuplicates(key_cols)
    if _is_delta_table(target_path):
        existing = deduped.sparkSession.read.format("delta").load(str(target_path))
        merged = existing.alias("old").join(deduped.alias("new"), on=key_cols, how="full_outer")
        # Preserve existing rows when no new key matches; update matching keys deterministically.
        projected = deduped.unionByName(
            existing.join(deduped.select(*key_cols).distinct(), on=key_cols, how="left_anti"),
            allowMissingColumns=True,
        )
        projected.write.format("delta").mode("overwrite").option("overwriteSchema", "false").save(str(target_path))
    else:
        deduped.write.format("delta").mode("overwrite").save(str(target_path))


def build_dimensions(spark: SparkSession, gold_root: Path, effective_date: str, dry_run: bool = False) -> dict[str, int]:
    now_ts = datetime.now(timezone.utc).isoformat()
    fact_shipments_path = gold_root / "fact_shipments"
    fact_spoilage_path = gold_root / "fact_spoilage_risk"

    carrier_schema = StructType([
        StructField("carrier_key", IntegerType(), False),
        StructField("carrier_id", StringType(), False),
        StructField("carrier_name", StringType(), False),
        StructField("carrier_type", StringType(), False),
        StructField("operational_status", StringType(), False),
        StructField("effective_from", StringType(), False),
        StructField("effective_to", StringType(), True),
        StructField("is_current", BooleanType(), False),
        StructField("updated_at_utc", StringType(), False),
    ])

    product_schema = StructType([
        StructField("product_key", IntegerType(), False),
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), False),
        StructField("product_category", StringType(), False),
        StructField("min_temp_c", DoubleType(), True),
        StructField("max_temp_c", DoubleType(), True),
        StructField("storage_requirements", StringType(), False),
        StructField("effective_from", StringType(), False),
        StructField("effective_to", StringType(), True),
        StructField("is_current", BooleanType(), False),
        StructField("updated_at_utc", StringType(), False),
    ])

    # Unknown members (-1) to prevent orphaned foreign keys
    carrier_rows = [(-1, "UNKNOWN", "Unknown Carrier", "unknown", "unknown", effective_date, None, True, now_ts)]
    product_rows = [(-1, "UNKNOWN", "Unknown Product", "unknown", None, None, "unspecified", effective_date, None, True, now_ts)]

    if _is_delta_table(fact_shipments_path):
        ship_df = spark.read.format("delta").load(str(fact_shipments_path))
        if "carrier_id" in ship_df.columns:
            ids = [r["carrier_id"] for r in ship_df.select("carrier_id").dropna().distinct().collect() if r["carrier_id"]]
            for idx, cid in enumerate(sorted(ids), start=1):
                carrier_rows.append((idx, cid, cid, "cold_chain", "active", effective_date, None, True, now_ts))
        if "product_id" in ship_df.columns:
            pids = [r["product_id"] for r in ship_df.select("product_id").dropna().distinct().collect() if r["product_id"]]
            for idx, pid in enumerate(sorted(pids), start=1):
                product_rows.append((idx, pid, pid, "perishable", None, None, "controlled_cold_chain", effective_date, None, True, now_ts))

    dim_carrier_df = spark.createDataFrame(carrier_rows, schema=carrier_schema)
    dim_product_df = spark.createDataFrame(product_rows, schema=product_schema)

    if dry_run:
        return {
            "dim_carrier_planned_rows": dim_carrier_df.count(),
            "dim_product_planned_rows": dim_product_df.count(),
            "fact_shipments_source_rows": spark.read.format("delta").load(str(fact_shipments_path)).count() if _is_delta_table(fact_shipments_path) else 0,
            "fact_spoilage_risk_source_rows": spark.read.format("delta").load(str(fact_spoilage_path)).count() if _is_delta_table(fact_spoilage_path) else 0,
            "writes_performed": 0,
        }

    _write_idempotent_table(dim_carrier_df, gold_root / "dim_carrier", ["carrier_id"])
    _write_idempotent_table(dim_product_df, gold_root / "dim_product", ["product_id"])

    counts = {
        "dim_carrier": spark.read.format("delta").load(str(gold_root / "dim_carrier")).count(),
        "dim_product": spark.read.format("delta").load(str(gold_root / "dim_product")).count(),
    }
    if _is_delta_table(fact_spoilage_path):
        counts["fact_spoilage_risk_readonly_check"] = spark.read.format("delta").load(str(fact_spoilage_path)).count()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gold-root", default="/home/jovyan/work/coldguard_stage/lakehouse/gold")
    parser.add_argument("--effective-date", default="2026-12-21")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--dry-run", action="store_true", help="Compute planned Gold dimension rows without writing Delta tables.")
    parser.add_argument("--allow-production-write", action="store_true", help="Required for any non-dry-run write to an existing Gold root.")
    args = parser.parse_args()

    if not args.dry_run and not args.allow_production_write:
        raise SystemExit("Refusing Gold write: pass --dry-run or --allow-production-write after explicit approval.")

    spark = build_spark(partitions=args.partitions)
    counts = build_dimensions(spark, Path(args.gold_root), args.effective_date, dry_run=args.dry_run)
    print("GOLD_BATCH_COUNTS:", counts)
    spark.stop()


if __name__ == "__main__":
    main()
