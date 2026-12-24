from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

STAGE_ROOT = Path("/home/jovyan/work/coldguard_stage")
sys.path.insert(0, str(STAGE_ROOT / "spark-jobs" / "streaming"))

from bronze_silver_pipeline import (  # noqa: E402
    RAW_TELEMETRY_SCHEMA,
    _first_reason,
    build_spark,
    classify_bronze_df,
    parse_bronze_df,
)
from pyspark.sql.types import (  # noqa: E402
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BRONZE_SCHEMA = StructType([
    StructField("kafka_key", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingested_at", TimestampType(), True),
    StructField("raw_payload", StringType(), True),
])

NOW = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)

VALID_CANONICAL = {
    "event_id": "evt-canon-1",
    "truck_id": "TRUCK-MA-042",
    "shipment_id": "SHP-0001",
    "event_time": "2026-12-22T11:59:00+00:00",
    "internal_temp_c": 4.2,
    "ambient_temp_c": 22.5,
    "humidity_pct": 71.0,
    "latitude": 33.5731,
    "longitude": -7.5898,
    "speed_kmh": 61.0,
    "door_open": 0,
    "compressor_status": "ON",
}
VALID_LEGACY = {
    "event_id": "evt-legacy-1",
    "sensor_id": "sensor-legacy",
    "truck_id": "TRUCK-AG-017",
    "shipment_id": "SHP-0002",
    "timestamp": "2026-12-22T11:58:00Z",
    "temperature": 5.0,
    "humidity": 68.0,
    "latitude": 33.6,
    "longitude": -7.6,
    "speed": 55.0,
    "geohash_p5": "evf1p",
    "duration_minutes": 12,
    "is_thermal_anomaly": 0,
}
TOO_HOT = dict(VALID_CANONICAL, event_id="evt-hot-1", internal_temp_c=65.0)
MISSING_SHIPMENT = dict(VALID_CANONICAL, event_id="evt-missing-shp", shipment_id=None)
MALFORMED = "{not-json"


def bronze_row(offset: int, payload) -> dict:
    return {
        "kafka_key": "truck-key",
        "topic": "coldguard.iot.telemetry",
        "partition": 0,
        "offset": offset,
        "kafka_timestamp": NOW,
        "ingested_at": NOW,
        "raw_payload": payload if isinstance(payload, str) else json.dumps(payload),
    }


def main() -> None:
    spark = build_spark("ColdGuard-BronzeSilver-Transform-Test", 2)
    rows = [
        bronze_row(0, VALID_CANONICAL),
        bronze_row(1, VALID_CANONICAL),  # duplicate event_id; stream dedup is tested separately
        bronze_row(2, VALID_LEGACY),
        bronze_row(3, TOO_HOT),
        bronze_row(4, MISSING_SHIPMENT),
        bronze_row(5, MALFORMED),
    ]
    bronze = spark.createDataFrame(rows, schema=BRONZE_SCHEMA)
    classified_debug = _first_reason(parse_bronze_df(bronze)).select(
        "event_id", "temperature", "humidity", "event_time", "quarantine_reason", "raw_payload"
    ).collect()
    valid, quarantine = classify_bronze_df(bronze)
    valid_rows = valid.collect()
    quarantine_rows = quarantine.collect()

    result = {
        "valid_count": len(valid_rows),
        "quarantine_count": len(quarantine_rows),
        "valid_event_ids": sorted(r["event_id"] for r in valid_rows),
        "quarantine": [
            {"event_id": r["event_id"], "reason": r["quarantine_reason"], "raw_payload": r["raw_payload"]}
            for r in quarantine_rows
        ],
        "valid_schema": [(f.name, f.dataType.simpleString()) for f in valid.schema.fields],
        "legacy_geohash_preserved": any(r["event_id"] == "evt-legacy-1" and r["geohash_p5"] == "evf1p" for r in valid_rows),
        "canonical_geohash_derived": any(r["event_id"] == "evt-canon-1" and r["geohash_p5"] for r in valid_rows),
        "excursion_flags": {r["event_id"]: r["excursion_flag"] for r in valid_rows},
        "raw_schema": [f.name for f in RAW_TELEMETRY_SCHEMA.fields],
        "classified_debug": [
            {
                "event_id": r["event_id"],
                "temperature": r["temperature"],
                "humidity": r["humidity"],
                "event_time": str(r["event_time"]),
                "reason": r["quarantine_reason"],
            }
            for r in classified_debug
        ],
    }
    print("TRANSFORM_TEST_RESULT " + json.dumps(result, sort_keys=True, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
