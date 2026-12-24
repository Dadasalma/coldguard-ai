"""ColdGuard Silver quality gate (batch).

Validates a Silver Delta/Parquet table against the canonical telemetry
contract and writes a JSON quality report. Optionally routes failing rows to
a quarantine table (explicit ``--quarantine-path`` only).

Read-only by default: no writes to the input table, no Kafka interaction, no
MLflow interaction. All outputs go to ``--report-path`` / ``--quarantine-path``
which should point at isolated ``_tmp`` or ``audits`` locations for testing.

Rule set (first matching reason wins, mirroring the streaming classifier):
  missing_event_id / missing_truck_id / missing_shipment_id
  missing_event_time
  missing_temperature / missing_humidity / missing_coordinates
  temperature_out_of_bounds [-40, 60] C
  humidity_out_of_range [0, 100] %
  latitude_out_of_range / longitude_out_of_range
  event_time_implausible_past (< 2020-01-01)
  event_time_in_future (> ingestion reference + 1 day)
  geohash_invalid (when present)
  duration_minutes_out_of_bounds ([0, 10080] when present)
  thermal_anomaly_flag_invalid ({0,1} when present)
  duplicate_event_id (event_id occurring more than once in the table)
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

GEOHASH_RE = r"^[0-9bcdefghjkmnpqrstuvwxyz]{1,12}$"
PAST_FLOOR = "2020-01-01 00:00:00"
FUTURE_GRACE_DAYS = 1
MAX_DURATION_MINUTES = 10080

REQUIRED_COLUMNS = ["event_id", "truck_id", "shipment_id", "event_time"]

FIXTURE_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("truck_id", StringType(), True),
    StructField("shipment_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("geohash_p5", StringType(), True),
    StructField("duration_minutes", IntegerType(), True),
    StructField("is_thermal_anomaly", IntegerType(), True),
    StructField("ingested_at", TimestampType(), True),
    StructField("date_key", IntegerType(), True),
])


def _non_empty(col: str):
    return F.col(col).isNotNull() & (F.trim(F.col(col)) != "")


def classify_silver_df(df: DataFrame) -> DataFrame:
    """Attach ``quarantine_reason`` (null = valid) to a canonical Silver frame."""
    if "ingested_at" in df.columns:
        ingested_ref = F.coalesce(F.col("ingested_at"), F.current_timestamp())
    else:
        ingested_ref = F.current_timestamp()
    reason = (
        F.when(~_non_empty("event_id"), F.lit("missing_event_id"))
        .when(~_non_empty("truck_id"), F.lit("missing_truck_id"))
        .when(~_non_empty("shipment_id"), F.lit("missing_shipment_id"))
        .when(F.col("event_time").isNull(), F.lit("missing_event_time"))
        .when(F.col("temperature").isNull(), F.lit("missing_temperature"))
        .when(F.col("humidity").isNull(), F.lit("missing_humidity"))
        .when(F.col("latitude").isNull() | F.col("longitude").isNull(), F.lit("missing_coordinates"))
        .when((F.col("temperature") < F.lit(-40.0)) | (F.col("temperature") > F.lit(60.0)), F.lit("temperature_out_of_bounds"))
        .when((F.col("humidity") < F.lit(0.0)) | (F.col("humidity") > F.lit(100.0)), F.lit("humidity_out_of_range"))
        .when((F.col("latitude") < F.lit(-90.0)) | (F.col("latitude") > F.lit(90.0)), F.lit("latitude_out_of_range"))
        .when((F.col("longitude") < F.lit(-180.0)) | (F.col("longitude") > F.lit(180.0)), F.lit("longitude_out_of_range"))
        .when(F.col("event_time") < F.lit(PAST_FLOOR).cast("timestamp"), F.lit("event_time_implausible_past"))
        .when(
            F.unix_timestamp(F.col("event_time"))
            > F.unix_timestamp(ingested_ref) + 86400 * FUTURE_GRACE_DAYS,
            F.lit("event_time_in_future"),
        )
        .when(F.col("geohash_p5").isNotNull() & ~F.col("geohash_p5").rlike(GEOHASH_RE), F.lit("geohash_invalid"))
        .when(
            F.col("duration_minutes").isNotNull()
            & ((F.col("duration_minutes") < F.lit(0)) | (F.col("duration_minutes") > F.lit(MAX_DURATION_MINUTES))),
            F.lit("duration_minutes_out_of_bounds"),
        )
        .when(F.col("is_thermal_anomaly").isNotNull() & ~F.col("is_thermal_anomaly").isin(0, 1), F.lit("thermal_anomaly_flag_invalid"))
        .otherwise(F.lit(None).cast("string"))
    )
    classified = df.withColumn("quarantine_reason", reason)

    dup_ids = (
        classified.filter(F.col("quarantine_reason").isNull() & _non_empty("event_id"))
        .groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
        .select(F.col("event_id"), F.col("count").alias("_dup_n"))
    )
    return (
        classified.join(F.broadcast(dup_ids), on="event_id", how="left")
        .withColumn(
            "quarantine_reason",
            F.when(F.col("quarantine_reason").isNull() & F.col("_dup_n").isNotNull(), F.lit("duplicate_event_id"))
            .otherwise(F.col("quarantine_reason")),
        )
        .drop("_dup_n")
    )


def build_report(classified: DataFrame, input_path: str, fmt: str, sample_size: int) -> dict[str, Any]:
    total = classified.count()
    reason_counts = {
        r["quarantine_reason"]: r["count"]
        for r in classified.filter(F.col("quarantine_reason").isNotNull())
        .groupBy("quarantine_reason").count().collect()
    }
    samples_rows = (
        classified.filter(F.col("quarantine_reason").isNotNull())
        .select("event_id", "quarantine_reason")
        .limit(500)
        .collect()
    )
    samples: dict[str, list[str]] = {}
    for r in samples_rows:
        bucket = samples.setdefault(r["quarantine_reason"], [])
        if len(bucket) < sample_size:
            bucket.append(r["event_id"])
    valid = total - sum(reason_counts.values())
    return {
        "gate": "silver_quality_gate",
        "rules_version": "2026-12-23.v1",
        "input_path": input_path,
        "format": fmt,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_rows": total,
        "valid_rows": valid,
        "quarantined_rows": sum(reason_counts.values()),
        "success_rate": (valid / total) if total else 1.0,
        "failure_reasons": dict(sorted(reason_counts.items())),
        "sample_event_ids_by_reason": samples,
    }


def emit_fixtures(spark: SparkSession, path: str) -> None:
    from datetime import datetime as _dt

    base = _dt(2026, 12, 22, 12, 0, 0)
    ingested = _dt(2026, 12, 22, 12, 5, 0)

    def row(eid, **kw):
        r = {
            "event_id": eid, "sensor_id": "sens-1", "truck_id": "TRUCK-MA-001",
            "shipment_id": "SHP-FX-1", "event_time": base, "temperature": 4.2,
            "humidity": 71.0, "latitude": 33.5731, "longitude": -7.5898,
            "geohash_p5": "evfwg", "duration_minutes": 30,
            "is_thermal_anomaly": 0, "ingested_at": ingested, "date_key": 20261222,
        }
        r.update(kw)
        return r

    from datetime import timedelta

    rows = [
        row("FX-VALID-1"),
        row("FX-VALID-2", temperature=-40.0, humidity=0.0),
        row("FX-VALID-3", temperature=60.0, humidity=100.0),
        row("FX-VALID-4", geohash_p5=None, duration_minutes=None, is_thermal_anomaly=None),
        row("FX-DUP-A"),
        row("FX-DUP-A"),
        row("FX-NO-EID", event_id=""),
        row("FX-NO-TRK", truck_id=None),
        row("FX-NO-SHP", shipment_id="  "),
        row("FX-NO-TIME", event_time=None),
        row("FX-NO-TEMP", temperature=None),
        row("FX-NO-HUM", humidity=None),
        row("FX-NO-COORD", latitude=None),
        row("FX-HOT", temperature=61.0),
        row("FX-COLD", temperature=-41.0),
        row("FX-HUM-HI", humidity=100.1),
        row("FX-LAT-BAD", latitude=91.0),
        row("FX-LON-BAD", longitude=-181.0),
        row("FX-PAST", event_time=_dt(2019, 6, 1, 0, 0, 0)),
        row("FX-FUTURE", event_time=ingested + timedelta(days=3)),
        row("FX-GEO", geohash_p5="INVALID!"),
        row("FX-DUR-NEG", duration_minutes=-5),
        row("FX-DUR-BIG", duration_minutes=99999),
        row("FX-ANOM", is_thermal_anomaly=2),
    ]
    df = spark.createDataFrame(rows, schema=FIXTURE_SCHEMA)
    df.write.mode("overwrite").parquet(path)
    print(f"FIXTURES_WRITTEN rows={len(rows)} path={path}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-path", default=None)
    ap.add_argument("--format", choices=["delta", "parquet"], default="delta")
    ap.add_argument("--report-path", default=None)
    ap.add_argument("--quarantine-path", default=None,
                    help="Optional Delta path for failing rows; omitted = report only.")
    ap.add_argument("--emit-fixtures", default=None,
                    help="Write a deterministic fixture parquet dataset to this path and exit.")
    ap.add_argument("--sample-size", type=int, default=5)
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("ColdGuard-Silver-Quality-Gate")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    if args.emit_fixtures:
        emit_fixtures(spark, args.emit_fixtures)
        spark.stop()
        return

    if not args.input_path or not args.report_path:
        ap.error("--input-path and --report-path are required unless --emit-fixtures is used")

    if args.format == "delta":
        df = spark.read.format("delta").load(args.input_path)
    else:
        df = spark.read.parquet(args.input_path)

    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        report = {
            "gate": "silver_quality_gate", "status": "schema_mismatch",
            "input_path": args.input_path, "missing_columns": missing_cols,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        Path(args.report_path).parent.mkdir(parents=True, exist_ok=True)
        Path(args.report_path).write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("QUALITY_GATE_SCHEMA_MISMATCH " + json.dumps(report))
        spark.stop()
        raise SystemExit(2)

    classified = classify_silver_df(df)
    report = build_report(classified, args.input_path, args.format, args.sample_size)

    Path(args.report_path).parent.mkdir(parents=True, exist_ok=True)
    Path(args.report_path).write_text(json.dumps(report, indent=2), encoding="utf-8")

    if args.quarantine_path:
        quarantined = classified.filter(F.col("quarantine_reason").isNotNull()).withColumn(
            "quarantined_at", F.current_timestamp()
        )
        quarantined.write.format("delta").mode("append").save(args.quarantine_path)
        report["quarantine_written_to"] = args.quarantine_path
        Path(args.report_path).write_text(json.dumps(report, indent=2), encoding="utf-8")

    print("QUALITY_GATE_REPORT " + json.dumps(report, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    main()
