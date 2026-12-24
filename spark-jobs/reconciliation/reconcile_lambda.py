import argparse
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import LongType


def _normalize_layer_df(df, source_layer: str, precedence_order: int):
    normalized = df.withColumn("source_layer", F.lit(source_layer)).withColumn(
        "precedence_order", F.lit(precedence_order)
    )
    if "ingested_at" not in normalized.columns:
        normalized = normalized.withColumn("ingested_at", F.lit(None).cast("timestamp"))
    if "event_time" not in normalized.columns:
        normalized = normalized.withColumn("event_time", F.lit(None).cast("timestamp"))
    if "kafka_offset" not in normalized.columns:
        normalized = normalized.withColumn("kafka_offset", F.lit(None).cast(LongType()))
    return normalized


def reconcile_lambda_frames(batch_df, speed_df, excursion_threshold_c: float = 8.0):
    batch_norm = _normalize_layer_df(batch_df, "batch", 1)
    speed_norm = _normalize_layer_df(speed_df, "speed", 2)

    all_cols = list(dict.fromkeys([*batch_norm.columns, *speed_norm.columns]))
    batch_aligned = batch_norm.select(
        *[F.col(c) if c in batch_norm.columns else F.lit(None).alias(c) for c in all_cols]
    )
    speed_aligned = speed_norm.select(
        *[F.col(c) if c in speed_norm.columns else F.lit(None).alias(c) for c in all_cols]
    )

    raw_audit = batch_aligned.unionByName(speed_aligned, allowMissingColumns=True).withColumn(
        "reconciled_at_utc", F.current_timestamp()
    )

    has_valid_event_id = F.col("event_id").isNotNull() & (F.trim(F.col("event_id")) != "")
    has_required_fields = (
        has_valid_event_id & F.col("shipment_id").isNotNull() & F.col("temperature").isNotNull()
    )
    valid_temp = (F.col("temperature") >= -50.0) & (F.col("temperature") <= 60.0)
    valid_cond = has_required_fields & valid_temp

    quarantine_df = raw_audit.filter(~valid_cond).withColumn(
        "quarantine_reason",
        F.when(~has_valid_event_id, F.lit("missing_or_null_event_id"))
        .when(F.col("shipment_id").isNull(), F.lit("missing_shipment_id"))
        .when(F.col("temperature").isNull(), F.lit("missing_temperature"))
        .otherwise(F.lit("temperature_out_of_bounds")),
    )

    order_cols = [
        F.col("precedence_order").asc(),
        F.col("event_time").desc_nulls_last(),
        F.col("ingested_at").desc_nulls_last(),
    ]
    if "kafka_offset" in raw_audit.columns:
        order_cols.append(F.col("kafka_offset").desc_nulls_last())
    order_cols.extend([
        F.col("source_layer").asc(),
        F.col("temperature").asc_nulls_last(),
        F.col("shipment_id").asc_nulls_last(),
    ])

    win = Window.partitionBy("event_id").orderBy(*order_cols)

    reconciled_events = (
        raw_audit.filter(valid_cond)
        .withColumn("rn", F.row_number().over(win))
        .filter(F.col("rn") == 1)
        .drop("rn", "precedence_order")
        .withColumn("winning_source", F.col("source_layer"))
    )

    shipment_aggregates = reconciled_events.groupBy("shipment_id").agg(
        F.countDistinct("event_id").alias("unique_event_count"),
        F.avg("temperature").alias("avg_temp_c"),
        F.min("temperature").alias("min_temp_c"),
        F.max("temperature").alias("max_temp_c"),
        F.sum(
            F.when(F.col("temperature") > F.lit(excursion_threshold_c), 1).otherwise(0)
        ).alias("excursion_event_count"),
        F.max("winning_source").alias("primary_source_layer"),
    )
    return reconciled_events, shipment_aggregates, quarantine_df


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-format", default="delta", choices=["delta", "parquet"])
    parser.add_argument("--speed-format", default="delta", choices=["delta", "parquet"])
    parser.add_argument("--batch-path", required=True)
    parser.add_argument("--speed-path", required=True)
    parser.add_argument("--out-events-path", required=False, default=None)
    parser.add_argument("--out-shipments-path", required=False, default=None)
    parser.add_argument("--out-quarantine-path", required=False, default=None)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--dry-run", action="store_true", help="Compute reconciliation metrics without writing Delta outputs.")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("ColdGuard-Lambda-Reconciliation")
        .config("spark.sql.shuffle.partitions", str(args.partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    batch_df = spark.read.format(args.batch_format).load(args.batch_path)
    speed_df = spark.read.format(args.speed_format).load(args.speed_path)

    events_df, ship_df, quar_df = reconcile_lambda_frames(batch_df, speed_df)

    if not args.dry_run:
        for label, path in (
            ("--out-events-path", args.out_events_path),
            ("--out-shipments-path", args.out_shipments_path),
            ("--out-quarantine-path", args.out_quarantine_path),
        ):
            if not path:
                raise SystemExit(f"{label} is required unless --dry-run is set")
        events_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(args.out_events_path)
        ship_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(args.out_shipments_path)
        quar_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(args.out_quarantine_path)

    print(
        "LAMBDA_RECONCILED_EVENTS:",
        events_df.count(),
        "SHIPMENT_AGGS:",
        ship_df.count(),
        "QUARANTINED:",
        quar_df.count(),
    )
    spark.stop()


if __name__ == "__main__":
    main()