"""Great Expectations BLOCKING gate: promote Silver candidates to Silver.

Pipeline position: streaming writes validated-shape records into
``silver_candidate/`` (pre-gate staging). This job runs the real
``great_expectations`` suite (same 13 expectations as
``gx_silver_gate.py``) against the candidate Delta table's parquet files.

- If validation SUCCEEDS: rows whose ``event_id`` is not already present in
  the promoted Silver table are appended (idempotent promotion).
- If validation FAILS: NOTHING is promoted; exit code 1 (blocking); the
  candidate data remains in staging/quarantine for review. Bronze is
  untouched — raw events are always preserved upstream.

Usage (inside spark-jupyter):
    python spark-jobs/quality/gx_promote_gate.py \
        --candidate-path .../repair_v1/silver_candidate/telemetry_iot \
        --silver-path    .../repair_v1/silver/telemetry_iot \
        --report-path    .../audits/gx_promote_repair_v1.json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gx_silver_gate import build_suite  # noqa: E402  (real GX suite, 13 expectations)

import great_expectations as gx  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ColdGuard-GX-Promote-Gate")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def ensure_delta(spark: SparkSession, path: str, schema=None) -> None:
    if schema is not None:
        spark.createDataFrame([], schema).write.format("delta").mode("ignore").save(path)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--candidate-path", required=True)
    ap.add_argument("--silver-path", required=True)
    ap.add_argument("--report-path", required=True)
    ap.add_argument("--suite-name", default="silver_candidate_telemetry_iot")
    args = ap.parse_args()

    candidate = Path(args.candidate_path)
    parquet_files = sorted(candidate.rglob("*.parquet"))
    if not parquet_files:
        print(json.dumps({"status": "error", "reason": "no candidate parquet files",
                          "candidate": str(candidate)}))
        return 2

    # ---- Step 1: real GX validation (blocking) ----
    context = gx.get_context(mode="ephemeral")
    batch_definition, suite = build_suite(context, candidate, args.suite_name)
    vd = gx.ValidationDefinition(name=f"{args.suite_name}_vd", data=batch_definition, suite=suite)
    result = vd.run()
    results = list(result.results)
    gx_success = bool(result.success)

    # ---- Step 2: promote only on success, idempotent on event_id ----
    promoted = 0
    candidate_rows = 0
    spark = build_spark()
    try:
        cand_df = spark.read.format("delta").load(str(candidate))
        candidate_rows = cand_df.count()
        if gx_success and candidate_rows:
            try:
                existing = spark.read.format("delta").load(args.silver_path)
                new_rows = cand_df.join(existing.select("event_id"), on="event_id", how="left_anti")
            except Exception:
                new_rows = cand_df
            promoted = new_rows.count()
            if promoted:
                ensure_delta(spark, args.silver_path)
                new_rows.write.format("delta").mode("append").save(args.silver_path)
    finally:
        spark.stop()

    report = {
        "gate": "gx_promote",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "candidate_path": str(candidate),
        "silver_path": args.silver_path,
        "engine": f"great_expectations=={gx.__version__}",
        "gx_success": gx_success,
        "candidate_rows": candidate_rows,
        "promoted_rows": promoted,
        "blocking": True,
        "evaluated_expectations": len(results),
        "successful_expectations": sum(1 for r in results if r.success),
        "unsuccessful_expectations": sum(1 for r in results if not r.success),
        "success_percent": round(100.0 * sum(1 for r in results if r.success) / max(len(results), 1), 2),
        "results": [
            {
                "expectation": r.expectation_config.type,
                "success": bool(r.success),
                "observed": getattr(r.result, "observed_value", None),
            }
            for r in results
        ],
    }
    out = Path(args.report_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"status": "ok", "gx_success": gx_success,
                      "candidate_rows": candidate_rows, "promoted_rows": promoted,
                      "report": str(out)}))
    return 0 if gx_success else 1


if __name__ == "__main__":
    sys.exit(main())
