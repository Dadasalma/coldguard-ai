"""CDC Bronze -> Silver batch dimensions (repair_v1).

Reads the versioned CDC Bronze table produced by
``cdc_bronze_pipeline.py`` and materializes the latest-state business
dimensions (carriers, products, trucks, shipments) into
``repair_v1/silver_batch/``.

Rules:
- Debezium envelope ops: ``c``/``r``/``u`` contribute ``after`` payloads;
  ``d`` contributes ``before`` and marks the key deleted.
- Latest event per primary key wins (ordered by debezium_ts_ms, then
  kafka offset). Rows whose latest op is ``d`` are excluded (tombstoned).
- ``shipments.driver_id`` is deliberately NOT propagated: the drivers
  table is excluded from CDC for privacy, and an opaque FK alone adds no
  analytic value. Documented in governance notes.
- Idempotent: outputs are overwritten on the versioned repair_v1 paths
  only; canonical tables are never touched.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import repair_v1_paths as P  # noqa: E402

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (  # noqa: E402
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

TABLE_SCHEMAS: dict[str, tuple[StructType, list[str]]] = {
    "carriers": (
        StructType([
            StructField("carrier_id", StringType()),
            StructField("carrier_name", StringType()),
            StructField("sla_tier", StringType()),
            StructField("base_city", StringType()),
        ]),
        ["carrier_id", "carrier_name", "sla_tier", "base_city"],
    ),
    "products": (
        StructType([
            StructField("product_id", StringType()),
            StructField("product_name", StringType()),
            StructField("category", StringType()),
            StructField("min_temp_c", DoubleType()),
            StructField("max_temp_c", DoubleType()),
            StructField("unit_value_mad", DoubleType()),
            StructField("thermal_sensitivity", DoubleType()),
        ]),
        ["product_id", "product_name", "category", "min_temp_c", "max_temp_c",
         "unit_value_mad", "thermal_sensitivity"],
    ),
    "trucks": (
        StructType([
            StructField("truck_id", StringType()),
            StructField("plate_number", StringType()),
            StructField("carrier_id", StringType()),
            StructField("reefer_model", StringType()),
            StructField("reefer_age_years", IntegerType()),
        ]),
        ["truck_id", "plate_number", "carrier_id", "reefer_model", "reefer_age_years"],
    ),
    "shipments": (
        StructType([
            StructField("shipment_id", StringType()),
            StructField("truck_id", StringType()),
            StructField("product_id", StringType()),
            StructField("origin_city", StringType()),
            StructField("destination_port", StringType()),
            StructField("cargo_weight_kg", DoubleType()),
            StructField("cargo_value_mad", DoubleType()),
            StructField("status", StringType()),
            StructField("departure_ts", TimestampType()),
        ]),
        ["shipment_id", "truck_id", "product_id", "origin_city",
         "destination_port", "cargo_weight_kg", "cargo_value_mad", "status",
         "departure_ts"],
    ),
}

# Primary key column per table (first column of each schema above).
PK_COL = {name: cols[0] for name, (_schema, cols) in TABLE_SCHEMAS.items()}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ColdGuard-CDC-Batch-Dims")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def materialize_table(spark: SparkSession, bronze_path: str, table: str, out_dir: str) -> dict:
    schema, cols = TABLE_SCHEMAS[table]
    pk = PK_COL[table]

    raw = spark.read.format("delta").load(bronze_path)
    table_events = raw.filter(F.col("debezium_source_table") == table)
    total_events = table_events.count()
    if total_events == 0:
        return {"table": table, "events": 0, "rows": 0, "tombstoned": 0}

    # Latest envelope per primary key. For 'd' ops the PK lives in `before`.
    key_expr = F.get_json_object(
        F.when(F.col("debezium_op") == "d", F.col("before_payload")).otherwise(F.col("after_payload")),
        f"$.{pk}")
    keyed = table_events.withColumn("_pk", key_expr)
    win = Window.partitionBy("_pk").orderBy(
        F.col("debezium_ts_ms").desc_nulls_last(),
        F.col("kafka_offset").desc())
    latest = keyed.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1)

    tombstoned = latest.filter(F.col("debezium_op") == "d").count()
    live = latest.filter(F.col("debezium_op") != "d")

    # Parse payload only for live rows (after_payload is populated for c/u/r).
    live_typed = live.withColumn("_payload_src", F.col("after_payload"))
    parsed = live_typed.withColumn("_payload", F.from_json(F.col("_payload_src"), schema))
    out = parsed.select(*[F.col(f"_payload.{c}").alias(c) for c in cols])
    out = out.filter(F.col(pk).isNotNull()).dropDuplicates([pk])

    out_path = f"{out_dir}/{table}"
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(out_path)
    rows = spark.read.format("delta").load(out_path).count()
    return {"table": table, "events": total_events, "rows": rows, "tombstoned": tombstoned}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bronze-path", default=P.CDC_BRONZE)
    ap.add_argument("--out-dir", default=P.SILVER_BATCH_DIR)
    ap.add_argument("--tables", default=",".join(TABLE_SCHEMAS.keys()))
    args = ap.parse_args()

    spark = build_spark()
    results = []
    for table in [t.strip() for t in args.tables.split(",") if t.strip()]:
        if table not in TABLE_SCHEMAS:
            print(json.dumps({"error": f"unknown table {table}"}))
            continue
        results.append(materialize_table(spark, args.bronze_path, table, args.out_dir))
        print("CDC_DIM_OK " + json.dumps(results[-1]))
    print("CDC_BATCH_DIMS_DONE " + json.dumps({"tables": results, "out_dir": args.out_dir}))
    spark.stop()


if __name__ == "__main__":
    main()
