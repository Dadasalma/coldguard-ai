# Phase 3 Report — ColdGuard AI

- **Overall Status:** `PARTIAL`
- **Completed:** Audited 12-row `synthetic_rule_v1` Delta baseline; generated `synthetic_v2` (600 shipments, 494/106 split); trained RF and GBT via `spark-submit` in `spark-jupyter`; logged both runs to `cg-mlflow`; verified `PipelineModel.load` and sample predictions (`pred_count=5`).
- **Open Blockers:** High-risk recall calibration, missing Gold dimensions, Lambda reconciliation, streaming integration tests, and Windows `.venv` PySpark launcher parity.

## Verified Phase 3 Sign-Off Block (PARTIAL)
- Phase 3 Overall: PARTIAL | ML Production Readiness: PARTIAL (unchanged).
- Non-Kafka pytest suite: 10 passed, 1 deselected, 0 warnings, exit 0.
- Lambda isolated reconciliation: 72 events, 72 distinct event_id values, 12 shipments, Delta _delta_log v0 -> v1.
- Kafka live integration & checkpoint restart: 1 passed, 1 deselected, 60.85s, exit 0.
- Gold KPI SQL (spark-jobs/sql/gold_analytics.sql): 5 defined SQL statements (KPI_1: OK 1 row, KPI_2: OK 5 rows, KPI_3: OK 2 rows, KPI_4: OK 2 rows, KPI_5: OK 12 rows). KPI_6-KPI_10 are not defined in gold_analytics.sql.
- KPI_5 humidity: fact_shipments LEFT JOIN silver_ship_humidity (pre-aggregated by shipment_id); observed avg_humidity = 81.67, excursion_rate = 0.0, 0 NULL values in this run (not universally representative; humidity absent in fact_shipments and fact_spoilage_risk).
- MLflow runs: RF 5feb37b7ce0047929f745b7d1f8babcb, GBT 2364c27ed31845fda665a8bca9c053f2 (synthetic data; high-risk recall limitation; not production-ready).
- Eight-table Gold model preserved; dim_carrier and dim_product remain UNKNOWN/sentinel rows.
