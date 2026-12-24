"""ColdGuard Gold KPI reporter.

Runs the documented business KPIs as read-only Spark SQL queries against the
Gold (and Silver, for humidity) Delta tables and writes a JSON report.

Never writes to any Delta table. Output goes only to ``--report-path``.

KPI definitions
---------------
KPI_1  Daily shipment volume and average duration            (fact_shipments)
KPI_2  Fleet temperature-excursion performance by truck      (fact_shipments)
KPI_3  High-risk shipments by geographic zone                (fact_spoilage_risk)
KPI_4  Spoilage-risk label distribution                       (fact_spoilage_risk)
KPI_5  Per-shipment humidity excursion rate                   (silver telemetry join)
KPI_6  Fleet-level spoilage risk rate and mean excursion      (fact_spoilage_risk)
KPI_7  Worst trucks by excursion/anomaly/high-risk composite  (fact_shipments + risk)
KPI_8  Temperature excursion exposure per shipment           (fact_shipments)
KPI_9  Daily spoilage-risk trend                              (fact_spoilage_risk)
KPI_10 Telemetry volume, anomaly rate and freshness           (fact_telemetry)

KPI_6..KPI_10 are project-defined extensions: the official cahier des charges
does not enumerate KPI identifiers, so they are documented here and in
docs/GOLD_KPIS.md.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

GOLD_TABLES = [
    "fact_shipments",
    "fact_spoilage_risk",
    "fact_telemetry",
    "dim_carrier",
    "dim_product",
    "dim_date",
    "dim_truck",
    "dim_geo_zone",
]


def _kpi_queries() -> list[dict[str, str]]:
    return [
        {
            "kpi": "KPI_1",
            "name": "daily_shipment_volume_and_duration",
            "description": "Shipments per date_key with average duration (minutes).",
            "sql": (
                "SELECT date_key, COUNT(DISTINCT shipment_id) AS shipment_count, "
                "AVG(duration_minutes) AS avg_duration_minutes "
                "FROM fact_shipments GROUP BY date_key ORDER BY date_key"
            ),
        },
        {
            "kpi": "KPI_2",
            "name": "fleet_excursion_performance_by_truck",
            "description": "Per-truck mean excursion rate, shipment count and mean temperature.",
            "sql": (
                "SELECT truck_id, COUNT(DISTINCT shipment_id) AS shipment_count, "
                "AVG(excursion_rate) AS avg_excursion_rate, AVG(avg_temp_c) AS avg_temp_c "
                "FROM fact_shipments GROUP BY truck_id ORDER BY avg_excursion_rate DESC"
            ),
        },
        {
            "kpi": "KPI_3",
            "name": "high_risk_shipments_by_geo_zone",
            "description": "High-spoilage-risk shipment counts per geohash_p5 zone.",
            "sql": (
                "SELECT geohash_p5, COUNT(*) AS high_risk_shipment_count "
                "FROM fact_spoilage_risk WHERE high_spoilage_risk_label = 1 "
                "GROUP BY geohash_p5 ORDER BY high_risk_shipment_count DESC"
            ),
        },
        {
            "kpi": "KPI_4",
            "name": "spoilage_risk_label_distribution",
            "description": "Shipment counts by high_spoilage_risk_label.",
            "sql": (
                "SELECT high_spoilage_risk_label, COUNT(*) AS shipment_count "
                "FROM fact_spoilage_risk GROUP BY high_spoilage_risk_label "
                "ORDER BY high_spoilage_risk_label"
            ),
        },
        {
            "kpi": "KPI_5",
            "name": "per_shipment_humidity_excursion",
            "description": "Per-shipment average humidity and humidity excursion rate "
                           "(humidity > 85% or < 20%), joined from Silver telemetry.",
            "sql": (
                "WITH silver_ship_humidity AS ("
                "  SELECT shipment_id, "
                "    AVG(humidity) AS avg_humidity, "
                "    SUM(CASE WHEN humidity > 85.0 OR humidity < 20.0 THEN 1 ELSE 0 END) "
                "      * 1.0 / COUNT(*) AS humidity_excursion_rate "
                "  FROM silver_telemetry GROUP BY shipment_id"
                ") "
                "SELECT fs.shipment_id, fs.truck_id, ssh.avg_humidity, ssh.humidity_excursion_rate "
                "FROM fact_shipments fs "
                "LEFT JOIN silver_ship_humidity ssh ON fs.shipment_id = ssh.shipment_id"
            ),
        },
        {
            "kpi": "KPI_6",
            "name": "fleet_spoilage_risk_rate",
            "description": "Share of high-risk shipments and mean excursion rate fleet-wide.",
            "sql": (
                "SELECT COUNT(*) AS total_shipments, "
                "SUM(CASE WHEN high_spoilage_risk_label = 1 THEN 1 ELSE 0 END) AS high_risk_shipments, "
                "SUM(CASE WHEN high_spoilage_risk_label = 1 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS high_risk_rate, "
                "AVG(excursion_rate) AS avg_excursion_rate "
                "FROM fact_spoilage_risk"
            ),
        },
        {
            "kpi": "KPI_7",
            "name": "worst_trucks_composite",
            "description": "Worst trucks by composite of excursion rate, anomaly rate and high-risk count.",
            "sql": (
                "SELECT fs.truck_id, "
                "COUNT(DISTINCT fs.shipment_id) AS shipment_count, "
                "AVG(fs.excursion_rate) AS avg_excursion_rate, "
                "AVG(fs.anomaly_count * 1.0 / NULLIF(fs.telemetry_count, 0)) AS avg_anomaly_rate, "
                "SUM(CASE WHEN sr.high_spoilage_risk_label = 1 THEN 1 ELSE 0 END) AS high_risk_count "
                "FROM fact_shipments fs "
                "LEFT JOIN fact_spoilage_risk sr ON fs.shipment_id = sr.shipment_id "
                "GROUP BY fs.truck_id "
                "ORDER BY avg_excursion_rate DESC"
            ),
        },
        {
            "kpi": "KPI_8",
            "name": "temperature_excursion_exposure",
            "description": "Shipments with non-zero excursion rate and temperature extremes.",
            "sql": (
                "SELECT COUNT(*) AS total_shipments, "
                "SUM(CASE WHEN excursion_rate > 0 THEN 1 ELSE 0 END) AS shipments_with_excursion, "
                "SUM(CASE WHEN excursion_rate > 0 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS excursion_exposure_rate, "
                "AVG(max_temp_c) AS avg_max_temp_c, MAX(max_temp_c) AS worst_max_temp_c "
                "FROM fact_shipments"
            ),
        },
        {
            "kpi": "KPI_9",
            "name": "daily_spoilage_risk_trend",
            "description": "Daily shipment count vs high-risk count (time trend).",
            "sql": (
                "SELECT date_key, COUNT(*) AS shipment_count, "
                "SUM(CASE WHEN high_spoilage_risk_label = 1 THEN 1 ELSE 0 END) AS high_risk_count, "
                "SUM(CASE WHEN high_spoilage_risk_label = 1 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS risk_rate "
                "FROM fact_spoilage_risk GROUP BY date_key ORDER BY date_key"
            ),
        },
        {
            "kpi": "KPI_10",
            "name": "telemetry_volume_anomaly_freshness",
            "description": "Telemetry events per day, thermal-anomaly rate and latest event timestamp.",
            "sql": (
                "SELECT date_key, COUNT(*) AS telemetry_events, "
                "AVG(is_thermal_anomaly * 1.0) AS anomaly_rate, "
                "AVG(temperature) AS avg_temperature, MAX(event_time) AS latest_event_time "
                "FROM fact_telemetry GROUP BY date_key ORDER BY date_key"
            ),
        },
    ]


def build_spark(app_name: str = "ColdGuard-Gold-KPIs", partitions: int = 4) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.default.parallelism", str(partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def _rows(df, max_rows: int) -> list[dict[str, Any]]:
    collected = df.limit(max_rows + 1).collect()
    truncated = len(collected) > max_rows
    out = [r.asDict(recursive=True) for r in collected[:max_rows]]
    for r in out:
        for k, v in list(r.items()):
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()
    return out, truncated


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--gold-root", default="/home/jovyan/work/coldguard_stage/lakehouse/gold")
    ap.add_argument("--silver-path", default="/home/jovyan/work/coldguard_stage/lakehouse/silver/telemetry")
    ap.add_argument("--report-path", default="/home/jovyan/work/coldguard_stage/audits/kpi_report_latest.json")
    ap.add_argument("--max-rows-per-kpi", type=int, default=500)
    ap.add_argument("--partitions", type=int, default=4)
    args = ap.parse_args()

    gold_root = Path(args.gold_root)
    spark = build_spark(partitions=args.partitions)

    available_tables = {}
    for t in GOLD_TABLES:
        p = gold_root / t
        if (p / "_delta_log").exists():
            spark.read.format("delta").load(str(p)).createOrReplaceTempView(t)
            available_tables[t] = spark.read.format("delta").load(str(p)).count()

    silver_ok = False
    if Path(args.silver_path, "_delta_log").exists():
        spark.read.format("delta").load(args.silver_path).createOrReplaceTempView("silver_telemetry")
        silver_ok = True

    results: dict[str, Any] = {}
    errors: dict[str, str] = {}
    for spec in _kpi_queries():
        kpi = spec["kpi"]
        try:
            df = spark.sql(spec["sql"])
            rows, truncated = _rows(df, args.max_rows_per_kpi)
            total = df.count()
            results[kpi] = {
                "name": spec["name"],
                "description": spec["description"],
                "row_count": total,
                "rows_returned": len(rows),
                "truncated": truncated,
                "data": rows,
            }
        except Exception as exc:  # noqa: BLE001 - report per-KPI failure, keep others
            errors[kpi] = str(exc)[:300]
            results[kpi] = {
                "name": spec["name"],
                "description": spec["description"],
                "error": str(exc)[:300],
            }

    report = {
        "report": "gold_kpis",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "gold_root": str(gold_root),
        "silver_path": args.silver_path,
        "silver_telemetry_available": silver_ok,
        "gold_tables": available_tables,
        "data_origin": "synthetic_demo",
        "kpis": results,
        "kpi_errors": errors,
    }

    out = Path(args.report_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print("KPIS_REPORT " + json.dumps({
        "report_path": str(out),
        "kpis_ok": len(results) - len(errors),
        "kpis_failed": sorted(errors),
        "gold_tables": available_tables,
    }, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    main()
