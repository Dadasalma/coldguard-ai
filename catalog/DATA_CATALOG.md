# ColdGuard Data Catalog

Generated: 2026-12-24T19:19:49.986844+00:00

| Dataset | Layer | Owner | Files | Lineage |
|---|---|---|---|---|
| `gold/dim_carrier` | Gold | analytics-ml | 3 | seed:build_gold_batch.py UNKNOWN stub only (CDC dims now in repair_v1) → gold joins |
| `gold/dim_date` | Gold | analytics-ml | 1 | seed:generated from event_time → gold joins |
| `gold/dim_geo_zone` | Gold | analytics-ml | 1 | seed:derived:geohash → dashboard |
| `gold/dim_product` | Gold | analytics-ml | 3 | seed:build_gold_batch.py UNKNOWN stub only (CDC dims now in repair_v1) → gold joins |
| `gold/dim_truck` | Gold | analytics-ml | 1 | seed:fact_telemetry distinct truck_id → gold joins |
| `gold/fact_shipments` | Gold | analytics-ml | 1 | seed:aggregation of silver/telemetry → dashboard, kpi:KPI_1,KPI_2,KPI_5,KPI_7,KPI_8 |
| `gold/fact_spoilage_risk` | Gold | analytics-ml | 1 | seed:fact_shipments + synthetic_rule_v1 label → dashboard, kpi:KPI_3,KPI_4,KPI_6,KPI_7,KPI_9, ml:features (canonical, superseded by repair_v1) |
| `gold/fact_telemetry` | Gold | analytics-ml | 8 | seed:silver/telemetry (same rows) → dashboard, kpi:KPI_10 |
| `gold/reconciled_events_idem_test` | Gold | analytics-ml | 2 | - → - |
| `gold/reconciled_shipments_idem_test` | Gold | analytics-ml | 2 | - → - |
| `quarantine/reconciled_idem_test` | Quarantine | lakehouse-quality | 2 | - → - |
| `repair_v1/bronze/cdc_events` | Repair-v1 | lakehouse-quality | 2 | kafka:colduard_cdc.public.{carriers,products,trucks,shipments} (Debezium; drivers EXCLUDED) → repair_v1/silver_batch/* |
| `repair_v1/bronze/iot_telemetry` | Repair-v1 | lakehouse-quality | 2 | kafka:colduard.test.iot.repair (isolated test topic) → repair_v1/silver_candidate/telemetry_iot, repair_v1/quarantine/telemetry_iot |
| `repair_v1/gold/dim_carrier` | Repair-v1 | lakehouse-quality | 1 | repair_v1/silver_batch/carriers (REAL CDC rows) → repair_v1/gold joins |
| `repair_v1/gold/dim_date` | Repair-v1 | lakehouse-quality | 1 | derived:repair_v1 facts event_time → repair_v1/gold joins |
| `repair_v1/gold/dim_geo_zone` | Repair-v1 | lakehouse-quality | 1 | derived:repair_v1 facts geohash → repair_v1/gold joins |
| `repair_v1/gold/dim_product` | Repair-v1 | lakehouse-quality | 1 | repair_v1/silver_batch/products (REAL CDC rows) → repair_v1/gold joins |
| `repair_v1/gold/dim_truck` | Repair-v1 | lakehouse-quality | 1 | repair_v1/silver_batch/trucks + fact truck_ids → repair_v1/gold joins |
| `repair_v1/gold/fact_shipments` | Repair-v1 | lakehouse-quality | 1 | repair_v1/reconciled/events aggregation → repair_v1/gold/fact_spoilage_risk, kpi:repair_v1 |
| `repair_v1/gold/fact_spoilage_risk` | Repair-v1 | lakehouse-quality | 1 | repair_v1/gold/fact_shipments + synthetic_rule_v1 label → repair_v1/ml features, kpi:repair_v1 |
| `repair_v1/gold/fact_telemetry` | Repair-v1 | lakehouse-quality | 1 | repair_v1/reconciled/events → repair_v1/gold/fact_shipments, kpi:repair_v1 |
| `repair_v1/quarantine/telemetry_iot` | Repair-v1 | lakehouse-quality | 2 | stream classifier rejects (17 reasons) → review |
| `repair_v1/reconciled/events` | Repair-v1 | lakehouse-quality | 1 | reconcile_lambda: silver/telemetry (batch) x repair_v1/silver/telemetry_iot (speed), event_id dedup + precedence → repair_v1/gold/fact_* |
| `repair_v1/reconciled/quarantine` | Repair-v1 | lakehouse-quality | 1 | reconcile_lambda rejects → review |
| `repair_v1/reconciled/shipments` | Repair-v1 | lakehouse-quality | 1 | reconcile_lambda shipment aggregates → audit/reference |
| `repair_v1/silver/telemetry_iot` | Repair-v1 | lakehouse-quality | 1 | gx_promote_gate: GX-validated promotion from silver_candidate → reconcile:speed side, kpi:repair_v1 |
| `repair_v1/silver_batch/carriers` | Repair-v1 | lakehouse-quality | 1 | repair_v1/bronze/cdc_events (latest-state CDC) → repair_v1/gold/dim_carrier |
| `repair_v1/silver_batch/products` | Repair-v1 | lakehouse-quality | 1 | repair_v1/bronze/cdc_events (latest-state CDC) → repair_v1/gold/dim_product |
| `repair_v1/silver_batch/shipments` | Repair-v1 | lakehouse-quality | 1 | repair_v1/bronze/cdc_events (latest-state CDC) → audit/reference |
| `repair_v1/silver_batch/trucks` | Repair-v1 | lakehouse-quality | 1 | repair_v1/bronze/cdc_events (latest-state CDC) → repair_v1/gold/dim_truck |
| `repair_v1/silver_candidate/telemetry_iot` | Repair-v1 | lakehouse-quality | 2 | stream:repair_v1/bronze/iot_telemetry (pre-GX staging) → gx_promote_gate -> repair_v1/silver/telemetry_iot |
| `silver/telemetry` | Silver | lakehouse-quality | 8 | seed:spark-jobs/batch/materialize_gold_seed.py (synthetic demo, NOT pipeline output) → gold/* (canonical), kpi:silver_telemetry, reconcile:batch side |

## Unimplemented catalog components

- No OpenMetadata/Amundsen/DataHub server is deployed; this catalog is a generated JSON/Markdown snapshot.
- Column-level lineage is documented at table granularity only.
- Ownership is role-based (ingestion / lakehouse-quality / analytics-ml), not per-person.