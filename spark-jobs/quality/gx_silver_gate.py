"""Great Expectations (real library) validation gate for Silver Delta tables.

Runs the official ``great_expectations`` package (v1.x fluent API, ephemeral
context) against the parquet data files of a Silver Delta table. Complements —
does not replace — the custom ``silver_quality_gate.py`` and the streaming
``_first_reason`` classifier.

Read-only: never modifies table data. Writes a JSON validation report.

Usage (inside spark-jupyter):
    /opt/conda/bin/python spark-jobs/quality/gx_silver_gate.py \
        --table-path /home/jovyan/work/coldguard_stage/lakehouse/silver/telemetry \
        --report-path /home/jovyan/work/coldguard_stage/audits/gx_silver_report.json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe


def build_suite(context, table_path: Path, name: str):
    ds = context.data_sources.add_pandas_filesystem(
        name=f"{name}_ds", base_directory=str(table_path)
    )
    asset = ds.add_parquet_asset(name=f"{name}_asset")
    batch_definition = asset.add_batch_definition(name=f"{name}_bd")

    suite = context.suites.add(gx.ExpectationSuite(name=f"{name}_suite"))
    # Silver schema: event_id, sensor_id, truck_id, shipment_id, event_time,
    # temperature, humidity, latitude, longitude, geohash_p5, duration_minutes,
    # is_thermal_anomaly, ingested_at, date_key
    E = [
        # identity / required fields
        gxe.ExpectColumnValuesToNotBeNull(column="event_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="shipment_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="event_time"),
        gxe.ExpectColumnValuesToBeUnique(column="event_id"),
        # physical ranges
        gxe.ExpectColumnValuesToBeBetween(column="temperature", min_value=-40, max_value=60),
        gxe.ExpectColumnValuesToBeBetween(column="humidity", min_value=0, max_value=100),
        gxe.ExpectColumnValuesToBeBetween(column="latitude", min_value=-90, max_value=90),
        gxe.ExpectColumnValuesToBeBetween(column="longitude", min_value=-180, max_value=180),
        gxe.ExpectColumnValuesToBeBetween(column="duration_minutes", min_value=0, max_value=10080),
        gxe.ExpectColumnValuesToBeInSet(column="is_thermal_anomaly", value_set=[0, 1]),
        gxe.ExpectColumnValueLengthsToBeBetween(column="geohash_p5", min_value=5, max_value=5),
        # timestamps plausible
        gxe.ExpectColumnValuesToBeBetween(
            column="event_time",
            min_value=datetime(2020, 1, 1),
            max_value=datetime(2100, 1, 1),
        ),
        # table-level volume sanity
        gxe.ExpectTableRowCountToBeBetween(min_value=0, max_value=100_000_000),
    ]
    for exp in E:
        suite.add_expectation(exp)
    return batch_definition, suite


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--table-path", required=True)
    ap.add_argument("--report-path", required=True)
    ap.add_argument("--suite-name", default="silver_telemetry")
    args = ap.parse_args()

    table_path = Path(args.table_path)
    parquet_files = sorted(table_path.rglob("*.parquet"))
    if not parquet_files:
        print(json.dumps({"status": "error", "reason": "no parquet files", "table": str(table_path)}))
        return 2

    context = gx.get_context(mode="ephemeral")
    batch_definition, suite = build_suite(context, table_path, args.suite_name)
    vd = gx.ValidationDefinition(name=f"{args.suite_name}_vd", data=batch_definition, suite=suite)
    result = vd.run()

    results = list(result.results)
    stats = {
        "evaluated_expectations": len(results),
        "successful_expectations": sum(1 for r in results if r.success),
        "unsuccessful_expectations": sum(1 for r in results if not r.success),
        "success_percent": round(100.0 * sum(1 for r in results if r.success) / max(len(results), 1), 2),
    }
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "engine": f"great_expectations=={gx.__version__}",
        "table_path": str(table_path),
        "parquet_files": len(parquet_files),
        "suite": args.suite_name,
        "success": bool(result.success),
        "statistics": stats,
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
    print(json.dumps({"status": "ok", "success": report["success"],
                      "evaluated": stats["evaluated_expectations"],
                      "successful": stats["successful_expectations"],
                      "report": str(out)}))
    return 0 if result.success else 1


if __name__ == "__main__":
    sys.exit(main())
