"""CDC -> Bronze ingestion for ColdGuard repair_v1.

Reads Debezium PostgreSQL CDC topics (``coldguard_cdc.public.*``) from Kafka
and appends the raw envelope plus extracted payload fields into a versioned
Delta Bronze table. Idempotent on the Kafka message identity
(topic, partition, offset): replaying the same offsets cannot duplicate
rows. Never writes to canonical lakehouse paths.

Debezium envelope handled: ``before``, ``after``, ``source`` (table,
lsn, ts_ms, snapshot), ``op`` (c/u/d/r), ``ts_ms``, ``transaction``.
Deletes are preserved with ``op='d'`` and the ``before`` payload.

Usage (inside spark-jupyter, bounded batch mode):
    spark-submit-coldguard.sh --master local[2] \
        spark-jobs/ingestion/cdc_bronze_pipeline.py \
        [--topic-pattern colduard_cdc.public.*] \
        [--available-now]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import repair_v1_paths as P  # noqa: E402

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (  # noqa: E402
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BRONZE_SCHEMA = StructType(
    [
        StructField("kafka_topic", StringType(), True),
        StructField("kafka_partition", LongType(), True),
        StructField("kafka_offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("source", StringType(), True),
        StructField("debezium_op", StringType(), True),
        StructField("debezium_source_table", StringType(), True),
        StructField("debezium_ts_ms", LongType(), True),
        StructField("debezium_lsn", StringType(), True),
        StructField("debezium_snapshot", StringType(), True),
        StructField("event_key", StringType(), True),
        StructField("before_payload", StringType(), True),
        StructField("after_payload", StringType(), True),
        StructField("raw_envelope", StringType(), True),
    ]
)


def build_spark(app_name: str = "ColdGuard-CDC-Bronze", partitions: int = 2) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def parse_envelope(kafka_df: DataFrame) -> DataFrame:
    """Parse the Debezium JSON envelope; keep raw payload for replay/audit."""
    envelope = kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast(LongType()).alias("kafka_partition"),
        F.col("offset").cast(LongType()).alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast(StringType()).alias("event_key"),
        F.col("value").cast(StringType()).alias("raw_envelope"),
    )
    # Debezium may emit either a plain envelope or a schema-wrapped
    # {"schema": ..., "payload": {...}} envelope; support both.
    p = "$.payload."
    s = "$."
    return envelope.select(
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.lit("debezium_postgres_cdc").alias("source"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "op"),
                   F.get_json_object(F.col("raw_envelope"), s + "op")).alias("debezium_op"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "source.table"),
                   F.get_json_object(F.col("raw_envelope"), s + "source.table")).alias("debezium_source_table"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "source.ts_ms"),
                   F.get_json_object(F.col("raw_envelope"), s + "source.ts_ms")).cast(LongType()).alias("debezium_ts_ms"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "source.lsn"),
                   F.get_json_object(F.col("raw_envelope"), s + "source.lsn")).alias("debezium_lsn"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "source.snapshot"),
                   F.get_json_object(F.col("raw_envelope"), s + "source.snapshot")).alias("debezium_snapshot"),
        F.col("event_key"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "before"),
                   F.get_json_object(F.col("raw_envelope"), s + "before")).alias("before_payload"),
        F.coalesce(F.get_json_object(F.col("raw_envelope"), p + "after"),
                   F.get_json_object(F.col("raw_envelope"), s + "after")).alias("after_payload"),
        F.col("raw_envelope"),
    )


def append_idempotent(spark: SparkSession, table_path: str, df: DataFrame) -> int:
    """Append rows whose (topic, partition, offset) is not already stored."""
    if df.isEmpty():
        return 0
    try:
        existing = spark.read.format("delta").load(table_path)
        new_rows = df.join(
            existing.select("kafka_topic", "kafka_partition", "kafka_offset"),
            on=["kafka_topic", "kafka_partition", "kafka_offset"],
            how="left_anti",
        )
    except Exception:
        new_rows = df
    written = new_rows.count()
    if written:
        new_rows.write.format("delta").mode("append").save(table_path)
    return written


def ensure_table(spark: SparkSession, path: str) -> None:
    empty = spark.createDataFrame([], BRONZE_SCHEMA)
    empty.write.format("delta").mode("ignore").save(path)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bootstrap-servers", default="kafka:29092")
    ap.add_argument("--topic-pattern", default=P.CDC_TOPIC_PATTERN)
    ap.add_argument("--bronze-path", default=P.CDC_BRONZE)
    ap.add_argument("--checkpoint-dir", default=P.CDC_CHECKPOINT)
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--available-now", action="store_true",
                    help="Process currently available messages then exit (bounded mode).")
    ap.add_argument("--max-batches", type=int, default=None)
    ap.add_argument("--app-name", default="ColdGuard-CDC-Bronze")
    ap.add_argument("--partitions", type=int, default=2)
    args = ap.parse_args()

    spark = build_spark(args.app_name, args.partitions)
    ensure_table(spark, args.bronze_path)

    df_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribePattern", args.topic_pattern)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", f"coldguard-cdc-bronze-{args.app_name.lower().replace(' ', '-')}")
        .load()
    )

    state = {"batches": 0, "written": 0}

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        parsed = parse_envelope(batch_df)
        # Defensive PII guard: never persist events from excluded tables
        # (e.g. drivers) even if the topic pattern is widened later.
        parsed = parsed.filter(
            ~F.col("debezium_source_table").isin(list(P.CDC_EXCLUDED_TABLES)))
        written = append_idempotent(spark, args.bronze_path, parsed)
        state["batches"] += 1
        state["written"] += written
        ops = (
            parsed.groupBy("debezium_op", "debezium_source_table")
            .count().orderBy("debezium_source_table", "debezium_op").collect()
        )
        print(f"CDC_BATCH_OK batch_id={batch_id} written={written} ops={[(r['debezium_op'], r['debezium_source_table'], r['count']) for r in ops]}")
        if args.max_batches and state["batches"] >= args.max_batches:
            for q in spark.streams.active:
                q.stop()

    writer = (
        df_stream.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", args.checkpoint_dir)
    )
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    query = writer.start()
    query.awaitTermination()

    total = spark.read.format("delta").load(args.bronze_path).count()
    print(f"CDC_BRONZE_DONE total_rows={total} batches={state['batches']} written_this_run={state['written']}")
    spark.stop()


if __name__ == "__main__":
    main()
