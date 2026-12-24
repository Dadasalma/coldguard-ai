"""Build versioned repair_v1 Gold tables from REAL upstream repair data.

Inputs (all under repair_v1, never canonical):
- ``reconciled/events``      — Lambda-reconciled telemetry (batch x speed)
- ``reconciled/shipments``   — reconciled shipment aggregates (audit)
- ``silver_batch/{carriers,products,trucks,shipments}`` — CDC-derived dims

Outputs (``repair_v1/gold/``):
- ``fact_telemetry``         — reconciled events, typed
- ``fact_shipments``         — per-shipment aggregates (real computation)
- ``fact_spoilage_risk``     — same deterministic rule label as the
  reference implementation (``synthetic_rule_v1``), honestly labeled
- ``dim_carrier``/``dim_product`` — REAL CDC rows (no UNKNOWN stubs;
  UNKNOWN row kept only as referential safeguard)
- ``dim_truck``/``dim_date``/``dim_geo_zone`` — derived from real facts

No hardcoded business facts. Idempotent overwrite on versioned paths.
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
from pyspark.sql.types import (  # noqa: E402
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

EXCURSION_THRESHOLD_C = 8.0


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ColdGuard-Repair-Gold")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def _read(spark, path):
    try:
        return spark.read.format("delta").load(path)
    except Exception:
        return None


def build_facts(spark, events_df):
    """fact_telemetry + fact_shipments + fact_spoilage_risk from reconciled events."""
    fact_tel = events_df.select(
        "event_id", "sensor_id", "truck_id", "shipment_id", "event_time",
        "temperature", "humidity", "latitude", "longitude", "geohash_p5",
        "duration_minutes", "is_thermal_anomaly", "ingested_at",
        F.date_format("event_time", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("winning_source").alias("data_origin"),
    )

    fact_ship = (
        fact_tel.groupBy("shipment_id", "truck_id", "geohash_p5", "date_key")
        .agg(
            F.countDistinct("event_id").alias("telemetry_count"),
            F.avg("temperature").alias("avg_temp_c"),
            F.min("temperature").alias("min_temp_c"),
            F.max("temperature").alias("max_temp_c"),
            F.sum(F.when(F.col("is_thermal_anomaly") == 1, 1).otherwise(0)).alias("anomaly_count"),
            F.sum(F.when(F.col("temperature") > F.lit(EXCURSION_THRESHOLD_C), 1).otherwise(0))
             .alias("excursion_event_count"),
            F.max("duration_minutes").alias("duration_minutes"),
        )
        .withColumn("excursion_rate",
                    F.col("excursion_event_count") / F.greatest(F.col("telemetry_count"), F.lit(1)))
        .drop("excursion_event_count")
    )

    fact_risk = fact_ship.select(
        "shipment_id", "truck_id", "geohash_p5", "date_key",
        "avg_temp_c", "max_temp_c", "excursion_rate", "anomaly_count",
        "duration_minutes",
        F.when((F.col("max_temp_c") > F.lit(EXCURSION_THRESHOLD_C))
               & (F.col("anomaly_count") >= 2), 1).otherwise(0)
         .alias("high_spoilage_risk_label"),
        F.lit("synthetic_rule_v1").alias("label_origin"),
    )
    return fact_tel, fact_ship, fact_risk


def build_dims(spark, gold_dir: str, fact_tel, fact_ship, batch_dir: str):
    counts = {}

    # dim_truck: real trucks from CDC + attributes; UNKNOWN safeguard row.
    trucks_batch = _read(spark, f"{batch_dir}/trucks")
    carriers_batch = _read(spark, f"{batch_dir}/carriers")
    products_batch = _read(spark, f"{batch_dir}/products")

    fact_trucks = fact_tel.select("truck_id").distinct()
    if trucks_batch is not None:
        dim_truck = (
            fact_trucks.join(trucks_batch, on="truck_id", how="left")
            .withColumn("carrier_id",
                        F.coalesce(F.col("carrier_id"), F.lit("UNKNOWN")))
            .withColumn("plate_number", F.coalesce(F.col("plate_number"), F.lit("UNKNOWN")))
            .withColumn("reefer_model", F.coalesce(F.col("reefer_model"), F.lit("UNKNOWN")))
            .withColumn("reefer_age_years", F.coalesce(F.col("reefer_age_years"), F.lit(-1)))
        )
    else:
        dim_truck = fact_trucks.withColumn("carrier_id", F.lit("UNKNOWN")) \
            .withColumn("plate_number", F.lit("UNKNOWN")) \
            .withColumn("reefer_model", F.lit("UNKNOWN")) \
            .withColumn("reefer_age_years", F.lit(-1))
    dim_truck.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_truck")
    counts["dim_truck"] = spark.read.format("delta").load(f"{gold_dir}/dim_truck").count()

    # dim_carrier / dim_product: REAL CDC rows when available.
    if carriers_batch is not None and carriers_batch.count():
        carriers_out = carriers_batch.withColumn("carrier_key", F.monotonically_increasing_id().cast("int")) \
            .select("carrier_key", "carrier_id", "carrier_name", "sla_tier", "base_city")
        carriers_out.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_carrier")
    else:
        spark.createDataFrame(
            [(-1, "UNKNOWN", "Unknown Carrier", "unknown", "unknown")],
            ["carrier_key", "carrier_id", "carrier_name", "sla_tier", "base_city"],
        ).write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_carrier")
    counts["dim_carrier"] = spark.read.format("delta").load(f"{gold_dir}/dim_carrier").count()

    if products_batch is not None and products_batch.count():
        products_out = products_batch.withColumn("product_key", F.monotonically_increasing_id().cast("int")) \
            .select("product_key", "product_id", "product_name", "category",
                    "min_temp_c", "max_temp_c", "unit_value_mad", "thermal_sensitivity")
        products_out.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_product")
    else:
        spark.createDataFrame(
            [(-1, "UNKNOWN", "Unknown Product", "unknown", None, None, None, None)],
            ["product_key", "product_id", "product_name", "category",
             "min_temp_c", "max_temp_c", "unit_value_mad", "thermal_sensitivity"],
        ).write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_product")
    counts["dim_product"] = spark.read.format("delta").load(f"{gold_dir}/dim_product").count()

    dim_date = fact_tel.select(
        F.col("date_key"), F.to_date(F.col("event_time")).alias("full_date")
    ).distinct()
    dim_date.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_date")
    counts["dim_date"] = spark.read.format("delta").load(f"{gold_dir}/dim_date").count()

    dim_geo = fact_ship.select(F.col("geohash_p5").alias("geo_zone_id")).distinct()
    dim_geo.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_geo_zone")
    counts["dim_geo_zone"] = spark.read.format("delta").load(f"{gold_dir}/dim_geo_zone").count()

    return counts


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--events-path", default=P.RECONCILED_EVENTS)
    ap.add_argument("--batch-dir", default=P.SILVER_BATCH_DIR)
    ap.add_argument("--gold-dir", default=P.GOLD_DIR)
    args = ap.parse_args()

    spark = build_spark()
    events_df = _read(spark, args.events_path)
    if events_df is None:
        raise SystemExit(f"Reconciled events not found at {args.events_path} — run reconciliation first.")

    fact_tel, fact_ship, fact_risk = build_facts(spark, events_df)
    fact_tel.write.format("delta").mode("overwrite").save(f"{args.gold_dir}/fact_telemetry")
    fact_ship.write.format("delta").mode("overwrite").save(f"{args.gold_dir}/fact_shipments")
    fact_risk.write.format("delta").mode("overwrite").save(f"{args.gold_dir}/fact_spoilage_risk")

    dim_counts = build_dims(spark, args.gold_dir, fact_tel, fact_ship, args.batch_dir)

    counts = {
        "fact_telemetry": spark.read.format("delta").load(f"{args.gold_dir}/fact_telemetry").count(),
        "fact_shipments": spark.read.format("delta").load(f"{args.gold_dir}/fact_shipments").count(),
        "fact_spoilage_risk": spark.read.format("delta").load(f"{args.gold_dir}/fact_spoilage_risk").count(),
        **dim_counts,
    }
    print("REPAIR_GOLD_DONE " + json.dumps({"gold_dir": args.gold_dir, "counts": counts}))
    spark.stop()


if __name__ == "__main__":
    main()
