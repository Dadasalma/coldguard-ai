"""Batch Bronze -> Silver-candidate + Quarantine for repair_v1.

Bounded, deterministic counterpart of the streaming medallion writer:
reads the repair_v1 IoT Bronze Delta table, applies the SAME classifier
(``bronze_silver_pipeline.classify_bronze_df`` — identical rules, dedup
and typing), and appends new rows idempotently:

- valid rows   -> ``repair_v1/silver_candidate/telemetry_iot``
                  (key: ``event_id``; candidates are NOT final Silver —
                  they must pass the GX promotion gate first)
- rejects      -> ``repair_v1/quarantine/telemetry_iot``
                  (key: ``kafka_partition`` + ``kafka_offset``)

Re-running is safe: already-written keys are excluded by anti-join.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))
from config import repair_v1_paths as P  # noqa: E402

from bronze_silver_pipeline import (  # noqa: E402
    _append_new_rows,
    build_spark,
    classify_bronze_df,
    ensure_delta_table,
)
from pyspark.sql import functions as F  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bronze-path", default=P.IOT_BRONZE)
    ap.add_argument("--candidate-path", default=P.SILVER_CANDIDATE_IOT)
    ap.add_argument("--quarantine-path", default=P.QUARANTINE_IOT)
    ap.add_argument("--excursion-threshold-c", type=float, default=8.0)
    ap.add_argument("--starting-version", type=int, default=0)
    ap.add_argument("--partitions", type=int, default=2)
    args = ap.parse_args()

    spark = build_spark("ColdGuard-Repair-SilverBatch", args.partitions)

    bronze = spark.read.format("delta").load(args.bronze_path)
    if args.starting_version:
        bronze = bronze.where(F.col("_commit_version") >= args.starting_version) \
            if "_commit_version" in bronze.columns else bronze

    empty = bronze.limit(0)
    empty_valid, empty_quar = classify_bronze_df(empty, args.excursion_threshold_c)
    ensure_delta_table(spark, args.candidate_path, empty_valid.schema)
    ensure_delta_table(spark, args.quarantine_path, empty_quar.schema)

    valid_df, quarantine_df = classify_bronze_df(bronze, args.excursion_threshold_c)
    # Same dedup semantics as the streaming medallion writer.
    valid_df = valid_df.dropDuplicates(["event_id"])

    silver_written = _append_new_rows(spark, args.candidate_path, valid_df, ["event_id"])
    quar_written = _append_new_rows(
        spark, args.quarantine_path, quarantine_df, ["kafka_partition", "kafka_offset"])

    reasons = (
        quarantine_df.groupBy("quarantine_reason").count()
        .orderBy("quarantine_reason").collect()
        if not quarantine_df.isEmpty() else []
    )
    print("REPAIR_SILVER_BATCH_OK " + json.dumps({
        "bronze_rows": bronze.count(),
        "candidate_written": silver_written,
        "quarantine_written": quar_written,
        "quarantine_reasons": {r["quarantine_reason"]: r["count"] for r in reasons},
        "candidate_path": args.candidate_path,
        "quarantine_path": args.quarantine_path,
    }))
    spark.stop()


if __name__ == "__main__":
    main()
