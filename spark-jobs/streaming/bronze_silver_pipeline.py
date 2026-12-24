from __future__ import annotations

import argparse
import os
import time
from pathlib import Path
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

STAGE_ROOT = os.getenv("COLDGUARD_STAGE_ROOT", "/home/jovyan/work/coldguard_stage")
DEFAULT_BRONZE_PATH = os.getenv("LAKEHOUSE_BRONZE_IOT_PATH", f"{STAGE_ROOT}/lakehouse/bronze/iot_telemetry")
DEFAULT_SILVER_PATH = os.getenv("LAKEHOUSE_SILVER_IOT_PATH", f"{STAGE_ROOT}/lakehouse/silver/telemetry_iot")
DEFAULT_QUARANTINE_PATH = os.getenv("LAKEHOUSE_QUARANTINE_IOT_PATH", f"{STAGE_ROOT}/lakehouse/quarantine/telemetry_iot")
DEFAULT_CHECKPOINT_DIR = os.getenv("COLDGUARD_STREAM_CHECKPOINT_DIR", "/home/jovyan/work/checkpoints/coldguard_iot")
DEFAULT_TOPIC = os.getenv("KAFKA_TELEMETRY_TOPIC", "coldguard.iot.telemetry")
DEFAULT_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

# Canonical simulator payload. Legacy aliases are accepted only for controlled
# migration/replay; new simulator output uses the *_c/_pct/_kmh names below.
RAW_TELEMETRY_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("truck_id", StringType(), True),
    StructField("shipment_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("internal_temp_c", DoubleType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("ambient_temp_c", DoubleType(), True),
    StructField("humidity_pct", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("speed", DoubleType(), True),
    StructField("door_open", IntegerType(), True),
    StructField("compressor_status", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("geohash_p5", StringType(), True),
    StructField("duration_minutes", IntegerType(), True),
    StructField("is_thermal_anomaly", IntegerType(), True),
])

_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"

BRONZE_SCHEMA = StructType([
    StructField("kafka_key", StringType(), True),
    StructField("raw_payload", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingested_at", TimestampType(), True),
    StructField("source", StringType(), True),
])


def _encode_geohash(lat: float | None, lon: float | None, precision: int = 5) -> str | None:
    if lat is None or lon is None:
        return None
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return None
    lat_interval = [-90.0, 90.0]
    lon_interval = [-180.0, 180.0]
    geohash: list[str] = []
    bits = [16, 8, 4, 2, 1]
    bit = 0
    ch = 0
    even = True
    while len(geohash) < precision:
        if even:
            mid = (lon_interval[0] + lon_interval[1]) / 2
            if lon >= mid:
                ch |= bits[bit]
                lon_interval[0] = mid
            else:
                lon_interval[1] = mid
        else:
            mid = (lat_interval[0] + lat_interval[1]) / 2
            if lat >= mid:
                ch |= bits[bit]
                lat_interval[0] = mid
            else:
                lat_interval[1] = mid
        even = not even
        if bit < 4:
            bit += 1
        else:
            geohash.append(_BASE32[ch])
            bit = 0
            ch = 0
    return "".join(geohash)


_geohash_p5_udf = F.udf(_encode_geohash, StringType())


def build_spark(app_name: str, partitions: int) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def _non_empty(col_name: str):
    return F.col(col_name).isNotNull() & (F.trim(F.col(col_name)) != "")


def _first_reason(df: DataFrame) -> DataFrame:
    reason = (
        F.when(F.col("payload_parsed") == F.lit(False), F.lit("malformed_json"))
        .when(~_non_empty("event_id"), F.lit("missing_event_id"))
        .when(~_non_empty("truck_id"), F.lit("missing_truck_id"))
        .when(~_non_empty("shipment_id"), F.lit("missing_shipment_id"))
        .when(F.col("event_time_raw").isNull() & F.col("legacy_timestamp_raw").isNull(), F.lit("missing_event_time"))
        .when((F.col("event_time_raw").isNotNull() | F.col("legacy_timestamp_raw").isNotNull()) & F.col("event_time").isNull(), F.lit("invalid_event_time"))
        .when(F.col("temperature").isNull(), F.lit("missing_temperature"))
        .when(F.col("humidity").isNull(), F.lit("missing_humidity"))
        .when(F.col("latitude").isNull() | F.col("longitude").isNull(), F.lit("missing_coordinates"))
        .when((F.col("temperature") < F.lit(-40.0)) | (F.col("temperature") > F.lit(60.0)), F.lit("temperature_out_of_bounds"))
        .when((F.col("humidity") < F.lit(0.0)) | (F.col("humidity") > F.lit(100.0)), F.lit("humidity_out_of_range"))
        .when((F.col("latitude") < F.lit(-90.0)) | (F.col("latitude") > F.lit(90.0)), F.lit("latitude_out_of_range"))
        .when((F.col("longitude") < F.lit(-180.0)) | (F.col("longitude") > F.lit(180.0)), F.lit("longitude_out_of_range"))
        .when(F.col("speed_kmh").isNotNull() & ((F.col("speed_kmh") < F.lit(0.0)) | (F.col("speed_kmh") > F.lit(200.0))), F.lit("speed_out_of_bounds"))
        .when(F.col("door_open").isNotNull() & ~F.col("door_open").isin(0, 1), F.lit("door_open_invalid"))
        .when(F.col("is_thermal_anomaly").isNotNull() & ~F.col("is_thermal_anomaly").isin(0, 1), F.lit("thermal_anomaly_flag_invalid"))
        .when(F.col("duration_minutes").isNotNull() & ((F.col("duration_minutes") < F.lit(0)) | (F.col("duration_minutes") > F.lit(10080))), F.lit("duration_minutes_out_of_bounds"))
        .when(F.col("payload_geohash_p5").isNotNull() & ~F.col("payload_geohash_p5").rlike("^[0-9bcdefghjkmnpqrstuvwxyz]{1,12}$"), F.lit("geohash_invalid"))
        .when(F.col("event_time").isNotNull() & (F.col("event_time") < F.lit("2020-01-01 00:00:00").cast("timestamp")), F.lit("event_time_implausible_past"))
        .when(
            F.col("event_time").isNotNull()
            & F.col("kafka_timestamp").isNotNull()
            & (F.col("event_time") > F.expr("timestampadd(DAY, 1, kafka_timestamp)")),
            F.lit("event_time_in_future"),
        )
        .otherwise(F.lit(None).cast("string"))
    )
    return df.withColumn("quarantine_reason", reason)


def parse_bronze_df(df: DataFrame, excursion_threshold_c: float = 8.0) -> DataFrame:
    return (
        df.withColumn("payload", F.from_json(F.col("raw_payload"), RAW_TELEMETRY_SCHEMA))
        .select(
            F.col("kafka_key"),
            F.col("topic").alias("source_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("kafka_timestamp"),
            F.col("ingested_at"),
            F.col("raw_payload"),
            (
                F.col("payload").isNotNull()
                & F.trim(F.col("raw_payload")).startswith("{")
                & F.trim(F.col("raw_payload")).endswith("}")
            ).alias("payload_parsed"),
            F.col("payload.event_id").alias("event_id"),
            F.col("payload.truck_id").alias("truck_id"),
            F.col("payload.shipment_id").alias("shipment_id"),
            F.col("payload.event_time").alias("event_time_raw"),
            F.col("payload.timestamp").alias("legacy_timestamp_raw"),
            F.col("payload.internal_temp_c").alias("internal_temp_c"),
            F.col("payload.temperature").alias("legacy_temperature"),
            F.col("payload.ambient_temp_c").alias("ambient_temperature_c"),
            F.col("payload.humidity_pct").alias("humidity_pct"),
            F.col("payload.humidity").alias("legacy_humidity"),
            F.col("payload.latitude").alias("latitude"),
            F.col("payload.longitude").alias("longitude"),
            F.col("payload.speed_kmh").alias("payload_speed_kmh"),
            F.col("payload.speed").alias("legacy_speed"),
            F.col("payload.door_open").alias("door_open"),
            F.col("payload.compressor_status").alias("compressor_status"),
            F.col("payload.sensor_id").alias("sensor_id"),
            F.col("payload.geohash_p5").alias("payload_geohash_p5"),
            F.col("payload.duration_minutes").alias("duration_minutes"),
            F.col("payload.is_thermal_anomaly").alias("is_thermal_anomaly"),
        )
        .withColumn("event_time", F.to_timestamp(F.coalesce(F.col("event_time_raw"), F.col("legacy_timestamp_raw"))))
        .withColumn("temperature", F.coalesce(F.col("internal_temp_c"), F.col("legacy_temperature")))
        .withColumn("humidity", F.coalesce(F.col("humidity_pct"), F.col("legacy_humidity")))
        .withColumn("speed_kmh", F.coalesce(F.col("payload_speed_kmh"), F.col("legacy_speed")))
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("data_origin", F.lit("kafka_iot"))
        .withColumn(
            "excursion_flag",
            F.when(F.col("temperature") > F.lit(excursion_threshold_c), 1).otherwise(0),
        )
    )


def classify_bronze_df(df: DataFrame, excursion_threshold_c: float = 8.0) -> Tuple[DataFrame, DataFrame]:
    classified = _first_reason(parse_bronze_df(df, excursion_threshold_c))
    quarantine_df = classified.filter(F.col("quarantine_reason").isNotNull()).withColumn(
        "quarantined_at", F.current_timestamp()
    )

    valid_df = (
        classified.filter(F.col("quarantine_reason").isNull())
        .withColumn(
            "geohash_p5",
            F.coalesce(
                F.col("payload_geohash_p5"),
                _geohash_p5_udf(F.col("latitude"), F.col("longitude")),
            ),
        )
        .drop(
            "payload_parsed",
            "event_time_raw",
            "legacy_timestamp_raw",
            "internal_temp_c",
            "legacy_temperature",
            "humidity_pct",
            "legacy_humidity",
            "payload_speed_kmh",
            "legacy_speed",
            "payload_geohash_p5",
            "quarantine_reason",
        )
    )
    return valid_df, quarantine_df


def _is_delta_table(path: str) -> bool:
    return (Path(path) / "_delta_log").exists()


def ensure_delta_table(spark: SparkSession, path: str, schema: StructType) -> None:
    if _is_delta_table(path):
        return
    Path(path).mkdir(parents=True, exist_ok=True)
    try:
        from delta.tables import DeltaTable

        builder = DeltaTable.createIfNotExists(spark, path)
        for field in schema.fields:
            builder = builder.addColumn(field.name, field.dataType.simpleString())
        builder.execute()
    except Exception:
        empty = spark.createDataFrame([], schema)
        empty.write.format("delta").mode("append").save(path)
    if not _is_delta_table(path):
        raise RuntimeError(f"Failed to initialize empty Delta table at {path}")


def _wait_for_delta_table(path: str, timeout_s: int = 120) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _is_delta_table(path):
            return
        time.sleep(2)
    raise TimeoutError(f"Timed out waiting for Delta table at {path}")


def _append_new_rows(spark: SparkSession, table_path: str, batch_df: DataFrame, key_cols: list[str]) -> int:
    """Idempotent append: insert only rows whose key is not already present.

    Equivalent to ``MERGE ... WHEN NOT MATCHED INSERT`` for insert-only
    semantics, but implemented with plain Spark SQL + Delta append so no
    ``delta-spark`` Python client is required. Replaying a batch re-runs the
    anti-join; already-written keys are excluded, so replay can neither
    duplicate nor lose rows. First write wins (no updates).
    """
    existing_keys = spark.read.format("delta").load(table_path).select(*key_cols)
    new_rows = batch_df.join(existing_keys, key_cols, "left_anti")
    written = new_rows.count()
    if written == 0:
        return 0
    new_rows.write.format("delta").mode("append").save(table_path)
    return written


def _write_silver(spark: SparkSession, silver_path: str, valid_df: DataFrame) -> int:
    """Silver upsert keyed on event_id (unique, non-null for valid rows)."""
    return _append_new_rows(spark, silver_path, valid_df, ["event_id"])


def _write_quarantine(spark: SparkSession, quarantine_path: str, quarantine_df: DataFrame) -> int:
    """Quarantine upsert keyed on the Kafka message identity
    (partition + offset). Replaying the same micro-batch cannot duplicate
    quarantine rows; distinct messages always have distinct offsets."""
    return _append_new_rows(spark, quarantine_path, quarantine_df, ["kafka_partition", "kafka_offset"])


def make_medallion_batch_writer(
    spark: SparkSession,
    silver_path: str,
    quarantine_path: str,
    excursion_threshold_c: float,
    fail_quarantine_once: bool = False,
):
    """Build the foreachBatch function for Bronze -> Silver/Quarantine.

    Each micro-batch is classified with the same rules as before, then written
    with idempotent key-based appends (anti-join on business keys). There is
    no separate dedup state store: replaying a batch re-executes the same
    writes, which are idempotent, so a kill between batch processing and
    checkpoint commit can only cause re-processing — never silent loss or
    duplication.
    """
    state = {"quarantine_failed": False}

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        classified = _first_reason(parse_bronze_df(batch_df, excursion_threshold_c))
        quarantine_df = classified.filter(F.col("quarantine_reason").isNotNull()).withColumn(
            "quarantined_at", F.current_timestamp()
        )
        valid_df = (
            classified.filter(F.col("quarantine_reason").isNull())
            .withColumn(
                "geohash_p5",
                F.coalesce(
                    F.col("payload_geohash_p5"),
                    _geohash_p5_udf(F.col("latitude"), F.col("longitude")),
                ),
            )
            .drop(
                "payload_parsed",
                "event_time_raw",
                "legacy_timestamp_raw",
                "internal_temp_c",
                "legacy_temperature",
                "humidity_pct",
                "legacy_humidity",
                "payload_speed_kmh",
                "legacy_speed",
                "payload_geohash_p5",
                "quarantine_reason",
            )
            .dropDuplicates(["event_id"])
        )
        silver_written = _write_silver(spark, silver_path, valid_df)
        if fail_quarantine_once and not state["quarantine_failed"]:
            state["quarantine_failed"] = True
            raise RuntimeError(
                "CG_TEST_FAULT_INJECTION: simulated quarantine write failure "
                "after Silver write (test hook --test-fail-quarantine-merge)"
            )
        quarantine_written = _write_quarantine(spark, quarantine_path, quarantine_df)
        print(
            f"MEDALLION_BATCH_OK batch_id={batch_id} "
            f"silver_written={silver_written} quarantine_written={quarantine_written}"
        )

    return _write


def main() -> None:
    parser = argparse.ArgumentParser(description="ColdGuard canonical Kafka -> Bronze -> Silver IoT pipeline")
    parser.add_argument("--bootstrap-servers", "--bootstrap-server", dest="bootstrap_servers", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--bronze-path", default=DEFAULT_BRONZE_PATH)
    parser.add_argument("--silver-path", default=DEFAULT_SILVER_PATH)
    parser.add_argument("--quarantine-path", default=DEFAULT_QUARANTINE_PATH)
    parser.add_argument("--checkpoint-dir", default=DEFAULT_CHECKPOINT_DIR)
    parser.add_argument("--starting-offsets", default=os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
    parser.add_argument("--silver-starting-version", default=os.getenv("DELTA_SILVER_STARTING_VERSION", "0"))
    parser.add_argument("--watermark", default=os.getenv("CG_WATERMARK_DELAY", "15 minutes"))
    parser.add_argument("--excursion-threshold-c", type=float, default=float(os.getenv("CG_EXCURSION_THRESHOLD_C", "8.0")))
    parser.add_argument("--partitions", type=int, default=int(os.getenv("CG_SHUFFLE_PARTITIONS", "4")))
    parser.add_argument("--app-name", default="ColdGuard-IoT-Bronze-Silver")
    parser.add_argument(
        "--test-fail-quarantine-merge",
        action="store_true",
        help="TEST HOOK ONLY: raise after the first Silver write and before the "
        "first Quarantine write to simulate a mid-batch sink failure.",
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Bounded mode: process currently available data then exit "
        "(used by repair/demo orchestration; default remains continuous).",
    )
    args = parser.parse_args()

    spark = build_spark(args.app_name, args.partitions)
    ensure_delta_table(spark, args.bronze_path, BRONZE_SCHEMA)

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    bronze_df = (
        kafka_df.selectExpr(
            "CAST(key AS STRING) AS kafka_key",
            "CAST(value AS STRING) AS raw_payload",
            "topic",
            "partition",
            "offset",
            "timestamp AS kafka_timestamp",
        )
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source", F.lit("kafka_iot"))
    )
    if args.available_now:
        bronze_query = (
            bronze_df.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{args.checkpoint_dir}/bronze")
            .trigger(availableNow=True)
            .start(args.bronze_path)
        )

    # Pre-create Silver/Quarantine Delta tables with the exact schemas the
    # foreachBatch writer produces, so MERGE targets always exist.
    empty_bronze = spark.createDataFrame([], BRONZE_SCHEMA)
    empty_valid, empty_quarantine = classify_bronze_df(empty_bronze, args.excursion_threshold_c)
    ensure_delta_table(spark, args.silver_path, empty_valid.schema)
    ensure_delta_table(spark, args.quarantine_path, empty_quarantine.schema)

    def bronze_stream() -> DataFrame:
        return (
            spark.readStream.format("delta")
            .option("startingVersion", args.silver_starting_version)
            .load(args.bronze_path)
        )

    # Single idempotent writer: classify -> append-new Silver on event_id ->
    # append-new Quarantine on (kafka_partition, kafka_offset). No watermark
    # state store, so there is no dedup state that can advance ahead of
    # the durable sink write (the Phase-3 kill-mid-commit data-loss bug).
    medallion_writer = make_medallion_batch_writer(
        spark,
        args.silver_path,
        args.quarantine_path,
        args.excursion_threshold_c,
        fail_quarantine_once=args.test_fail_quarantine_merge,
    )
    medallion_query = (
        bronze_stream()
        .writeStream.foreachBatch(medallion_writer)
        .option("checkpointLocation", f"{args.checkpoint_dir}/silver_quarantine")
    )
    if args.available_now:
        medallion_query = medallion_query.trigger(availableNow=True)
    medallion_query = medallion_query.start()

    print(
        "COLDGUARD_STREAM_STARTED",
        f"topic={args.topic}",
        f"bronze={args.bronze_path}",
        f"silver={args.silver_path}",
        f"quarantine={args.quarantine_path}",
        f"checkpoint={args.checkpoint_dir}",
        f"starting_offsets={args.starting_offsets}",
        f"silver_starting_version={args.silver_starting_version}",
        f"medallion_mode=foreachBatch+merge",
    )
    spark.streams.awaitAnyTermination()
    bronze_query.stop()
    medallion_query.stop()


if __name__ == "__main__":
    main()
