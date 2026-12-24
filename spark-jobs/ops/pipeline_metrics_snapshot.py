#!/usr/bin/env python3
"""Pipeline metrics snapshot for Grafana / ops dashboards.

Spark job: counts rows + Delta version for every Delta table under the
lakehouse root (canonical layers AND repair_v1). Writes JSON to
<audits-out>/pipeline_metrics_tables.json. A host-side merge step
(scripts/ops/merge_pipeline_metrics.py) combines this with bridge job
stats into audits/pipeline_metrics_latest.json served on :8090.

Read-only: never modifies tables.
"""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession


def delta_version(table_path: str) -> int | None:
    log = Path(table_path) / "_delta_log"
    if not log.is_dir():
        return None
    versions = []
    for p in log.glob("*.json"):
        try:
            versions.append(int(p.stem))
        except ValueError:
            continue
    return max(versions) if versions else None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakehouse-root", default="/home/jovyan/work/coldguard_stage/lakehouse")
    ap.add_argument("--out-dir", default="/home/jovyan/work/coldguard_stage/audits")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("coldguard_pipeline_metrics")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    root = Path(args.lakehouse_root)
    tables = []
    for dp, _, files in os.walk(root):
        if "_delta_log" in files or "_delta_log" in dp:
            continue
        table_dir = Path(dp)
        if not (table_dir / "_delta_log").is_dir():
            continue
        rel = table_dir.relative_to(root).as_posix()
        if "/_tmp/" in "/" + rel + "/":
            continue
        try:
            df = spark.read.format("delta").load(str(table_dir))
            rows = df.count()
            cols = len(df.columns)
        except Exception as e:  # keep snapshot going on a single bad table
            rows, cols = None, None
            spark.sparkContext.setJobGroup("", f"ERR {rel}: {e}", interruptOnCancel=False)
        tables.append({
            "name": rel,
            "layer": rel.split("/")[0],
            "delta_version": delta_version(str(table_dir)),
            "row_count": rows,
            "column_count": cols,
        })
    tables.sort(key=lambda t: t["name"])

    out = {
        "report": "pipeline_metrics_tables",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "lakehouse_root": str(root),
        "table_count": len(tables),
        "tables": tables,
    }
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    dest = out_dir / "pipeline_metrics_tables.json"
    dest.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"METRICS_TABLES {len(tables)} -> {dest}")
    spark.stop()


if __name__ == "__main__":
    main()
