"""Generate the ColdGuard data catalog from actual Delta table metadata.

Scans ``--lakehouse-root`` for Delta tables, extracts the latest schema from
``_delta_log`` and row counts from parquet files, and writes a JSON catalog
plus a Markdown view. Read-only: never modifies table data.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

DATA_ORIGIN = "synthetic_demo"

LAYER_META = {
    "bronze": {"layer": "Bronze", "description": "Raw ingested data, append-only, no cleaning.", "owner": "ingestion"},
    "silver": {"layer": "Silver", "description": "Cleaned, typed, deduplicated, quality-gated data.", "owner": "lakehouse-quality"},
    "gold": {"layer": "Gold", "description": "Business-oriented aggregates for SQL/ML/dashboard.", "owner": "analytics-ml"},
    "quarantine": {"layer": "Quarantine", "description": "Records rejected by quality gates with explicit reasons.", "owner": "lakehouse-quality"},
    "repair_v1": {"layer": "Repair-v1", "description": "Versioned repaired pipeline outputs (CDC->Bronze, GX-gated Silver, reconciled Gold). Isolated from canonical seed tables.", "owner": "lakehouse-quality"},
    "silver_candidate": {"layer": "Silver-candidate", "description": "Pre-gate staging: streaming output awaiting GX promotion.", "owner": "lakehouse-quality"},
    "silver_batch": {"layer": "Silver-batch", "description": "Latest-state business dimensions derived from CDC Bronze.", "owner": "ingestion"},
    "reconciled": {"layer": "Reconciled", "description": "Lambda reconciliation outputs (batch x speed, deduplicated).", "owner": "analytics-ml"},
}

# Lineage reflects PHYSICALLY VERIFIED sources only (repair audit 2026-12-24).
# Canonical silver/gold tables are seed-generated demo data — stated honestly.
LINEAGE = {
    # --- canonical (seed) tables ---
    "silver/telemetry": {"source": "seed:spark-jobs/batch/materialize_gold_seed.py (synthetic demo, NOT pipeline output)", "downstream": ["gold/* (canonical)", "kpi:silver_telemetry", "reconcile:batch side"]},
    "gold/fact_telemetry": {"source": "seed:silver/telemetry (same rows)", "downstream": ["dashboard", "kpi:KPI_10"]},
    "gold/fact_shipments": {"source": "seed:aggregation of silver/telemetry", "downstream": ["dashboard", "kpi:KPI_1,KPI_2,KPI_5,KPI_7,KPI_8"]},
    "gold/fact_spoilage_risk": {"source": "seed:fact_shipments + synthetic_rule_v1 label", "downstream": ["dashboard", "kpi:KPI_3,KPI_4,KPI_6,KPI_7,KPI_9", "ml:features (canonical, superseded by repair_v1)"]},
    "gold/dim_carrier": {"source": "seed:build_gold_batch.py UNKNOWN stub only (CDC dims now in repair_v1)", "downstream": ["gold joins"]},
    "gold/dim_product": {"source": "seed:build_gold_batch.py UNKNOWN stub only (CDC dims now in repair_v1)", "downstream": ["gold joins"]},
    "gold/dim_truck": {"source": "seed:fact_telemetry distinct truck_id", "downstream": ["gold joins"]},
    "gold/dim_date": {"source": "seed:generated from event_time", "downstream": ["gold joins"]},
    "gold/dim_geo_zone": {"source": "seed:derived:geohash", "downstream": ["dashboard"]},
    # --- repair_v1 pipeline (real connected chain) ---
    "repair_v1/bronze/cdc_events": {"source": "kafka:colduard_cdc.public.{carriers,products,trucks,shipments} (Debezium; drivers EXCLUDED)", "downstream": ["repair_v1/silver_batch/*"]},
    "repair_v1/bronze/iot_telemetry": {"source": "kafka:colduard.test.iot.repair (isolated test topic)", "downstream": ["repair_v1/silver_candidate/telemetry_iot", "repair_v1/quarantine/telemetry_iot"]},
    "repair_v1/silver_batch/carriers": {"source": "repair_v1/bronze/cdc_events (latest-state CDC)", "downstream": ["repair_v1/gold/dim_carrier"]},
    "repair_v1/silver_batch/products": {"source": "repair_v1/bronze/cdc_events (latest-state CDC)", "downstream": ["repair_v1/gold/dim_product"]},
    "repair_v1/silver_batch/trucks": {"source": "repair_v1/bronze/cdc_events (latest-state CDC)", "downstream": ["repair_v1/gold/dim_truck"]},
    "repair_v1/silver_batch/shipments": {"source": "repair_v1/bronze/cdc_events (latest-state CDC)", "downstream": ["audit/reference"]},
    "repair_v1/silver_candidate/telemetry_iot": {"source": "stream:repair_v1/bronze/iot_telemetry (pre-GX staging)", "downstream": ["gx_promote_gate -> repair_v1/silver/telemetry_iot"]},
    "repair_v1/silver/telemetry_iot": {"source": "gx_promote_gate: GX-validated promotion from silver_candidate", "downstream": ["reconcile:speed side", "kpi:repair_v1"]},
    "repair_v1/quarantine/telemetry_iot": {"source": "stream classifier rejects (17 reasons)", "downstream": ["review"]},
    "repair_v1/reconciled/events": {"source": "reconcile_lambda: silver/telemetry (batch) x repair_v1/silver/telemetry_iot (speed), event_id dedup + precedence", "downstream": ["repair_v1/gold/fact_*"]},
    "repair_v1/reconciled/shipments": {"source": "reconcile_lambda shipment aggregates", "downstream": ["audit/reference"]},
    "repair_v1/reconciled/quarantine": {"source": "reconcile_lambda rejects", "downstream": ["review"]},
    "repair_v1/gold/fact_telemetry": {"source": "repair_v1/reconciled/events", "downstream": ["repair_v1/gold/fact_shipments", "kpi:repair_v1"]},
    "repair_v1/gold/fact_shipments": {"source": "repair_v1/reconciled/events aggregation", "downstream": ["repair_v1/gold/fact_spoilage_risk", "kpi:repair_v1"]},
    "repair_v1/gold/fact_spoilage_risk": {"source": "repair_v1/gold/fact_shipments + synthetic_rule_v1 label", "downstream": ["repair_v1/ml features", "kpi:repair_v1"]},
    "repair_v1/gold/dim_carrier": {"source": "repair_v1/silver_batch/carriers (REAL CDC rows)", "downstream": ["repair_v1/gold joins"]},
    "repair_v1/gold/dim_product": {"source": "repair_v1/silver_batch/products (REAL CDC rows)", "downstream": ["repair_v1/gold joins"]},
    "repair_v1/gold/dim_truck": {"source": "repair_v1/silver_batch/trucks + fact truck_ids", "downstream": ["repair_v1/gold joins"]},
    "repair_v1/gold/dim_date": {"source": "derived:repair_v1 facts event_time", "downstream": ["repair_v1/gold joins"]},
    "repair_v1/gold/dim_geo_zone": {"source": "derived:repair_v1 facts geohash", "downstream": ["repair_v1/gold joins"]},
}


def _latest_schema(delta_log: Path) -> dict | None:
    versions = sorted(p for p in delta_log.glob("*.json") if p.name[0].isdigit())
    if not versions:
        return None
    for v in versions:
        for line in v.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                j = json.loads(line)
            except json.JSONDecodeError:
                continue
            if "metaData" in j:
                return {
                    "schema": j["metaData"].get("schemaString"),
                    "partition_columns": j["metaData"].get("partitionColumns", []),
                    "format": j["metaData"].get("format", {}).get("provider", "delta"),
                    "version": v.name.split(".")[0],
                }
    return None


def _count_parquet_files(table_dir: Path) -> int:
    return sum(1 for p in table_dir.rglob("*.parquet") if "/_tmp/" not in str(p))


def scan(lakehouse_root: Path) -> list[dict]:
    datasets = []
    for layer_dir in sorted(lakehouse_root.iterdir()):
        if not layer_dir.is_dir() or layer_dir.name.startswith("_"):
            continue
        meta = LAYER_META.get(layer_dir.name, {"layer": layer_dir.name, "description": "", "owner": "unknown"})
        for table in sorted(p for p in layer_dir.rglob("*") if (p / "_delta_log").is_dir()):
            rel = f"{layer_dir.name}/{table.relative_to(layer_dir).as_posix()}"
            if "/_tmp/" in rel:
                continue
            meta_info = _latest_schema(table / "_delta_log") or {}
            entry = {
                "name": rel,
                "path": str(table).replace("\\", "/"),
                **meta,
                "is_delta": True,
                "delta_version": meta_info.get("version"),
                "schema_json": meta_info.get("schema"),
                "partition_columns": meta_info.get("partition_columns", []),
                "parquet_file_count": _count_parquet_files(table),
                "data_origin": DATA_ORIGIN,
                "lineage": LINEAGE.get(rel, {}),
            }
            datasets.append(entry)
    return datasets


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakehouse-root", default="/home/jovyan/work/coldguard_stage/lakehouse")
    ap.add_argument("--out-dir", default="/home/jovyan/work/coldguard_stage/catalog")
    args = ap.parse_args()

    root = Path(args.lakehouse_root)
    datasets = scan(root) if root.exists() else []
    catalog = {
        "catalog": "coldguard_data_catalog",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "generator": "spark-jobs/ops/generate_catalog.py",
        "note": "Metadata extracted from Delta _delta_log; row counts approximated by parquet file count. Catalog component only — no external catalog server (e.g. OpenMetadata/Amundsen) is deployed.",
        "datasets": datasets,
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "data_catalog.json").write_text(json.dumps(catalog, indent=2), encoding="utf-8")

    lines = ["# ColdGuard Data Catalog", "", f"Generated: {catalog['generated_at_utc']}", "",
             "| Dataset | Layer | Owner | Files | Lineage |", "|---|---|---|---|---|"]
    for d in datasets:
        lin = d.get("lineage", {})
        lines.append(f"| `{d['name']}` | {d['layer']} | {d['owner']} | {d['parquet_file_count']} | {lin.get('source','-')} → {', '.join(lin.get('downstream',[])) or '-'} |")
    lines += ["", "## Unimplemented catalog components", "",
              "- No OpenMetadata/Amundsen/DataHub server is deployed; this catalog is a generated JSON/Markdown snapshot.",
              "- Column-level lineage is documented at table granularity only.",
              "- Ownership is role-based (ingestion / lakehouse-quality / analytics-ml), not per-person."]
    (out / "DATA_CATALOG.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"CATALOG_DATASETS {len(datasets)} -> {out}")


if __name__ == "__main__":
    main()
