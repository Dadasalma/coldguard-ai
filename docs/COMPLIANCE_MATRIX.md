# Compliance Matrix — ColdGuard AI

| Gate / Control | Status | Evidence |
| --- | --- | --- |
| Metric recomputation & evaluator check | `PARTIAL` | Weighted vs class-1 F1 reconciled; PR-AUC from raw test predictions still pending |
| Shipment-aware split & leakage notes | `PARTIAL` | `shipment_id_hash_80_20` (494/106); temporal generalization unverified |
| MLflow artifact reload & prediction | `PASS` | `spark-submit` reload + 5-row transform verified for RF & GBT |
| ML production readiness | `PARTIAL` | RF high-risk recall `0.4595` (`FN=20`), GBT `0.4054` (`FN=22`), synthetic only |
| Gold dimensions / Lambda / Streaming | `PARTIAL` | Independent verification pending |
| Phase 3 Overall | `PARTIAL` | Blocked by open gates above |

## Phase 3 Verification Audit (2026-12-22)
- Non-Kafka suite: PASS (10 passed, 1 deselected, 0 warnings, exit 0).
- Lambda isolated reconciliation: PASS (72/72/12, Delta v0 -> v1).
- Kafka live + checkpoint restart: PASS (1 passed, 1 deselected, 60.85s, exit 0).
- Gold KPI SQL: PASS for 5 defined queries (KPI_1..KPI_5); KPI_6-KPI_10 absent from SQL file.
- ML production readiness: PARTIAL (RF 5feb37b7ce0047929f745b7d1f8babcb, GBT 2364c27ed31845fda665a8bca9c053f2).
- Phase 3 Overall: PARTIAL.

## Phase 4 — Airflow Integration & Bridge Evidence

| Gate / Item | Status | Evidence Summary |
|---|---|---|
| PostgreSQL metadata isolation | PASS | Dedicated Airflow metadata database and role; access to `coldguard_db` denied to Airflow role |
| Airflow 2.10.4 scheduler and DAG parsing | PASS | LocalExecutor scheduler healthy; `coldguard_lambda_pipeline` imports with zero errors |
| DAG structure | PASS | Six sequential tasks: `validate_inputs`, `silver_quality`, `gold_build`, `gold_kpis`, `ml_train_evaluate`, `mlflow_log` |
| Spark submission bridge | PASS | Bearer authentication, strict allowlist, single-flight lock, asynchronous polling, orphan recovery, audit logging |
| Level D bridge smoke test | PASS | `validate_inputs` returned HTTP 202, succeeded inside `spark-jupyter`, exit code 0; audit secret scan returned zero hits |
| Full six-task DAG execution | PARTIAL / BLOCKED | Complete end-to-end DAG execution has not been verified |
| MLflow training readiness | PARTIAL / BLOCKED | Previous observation: 495.7 MiB / 512 MiB (96.81%); no training-readiness claim |

### Remaining Phase 4 Work

- Verify a complete six-task DAG run and capture task-level evidence.
- Validate `ml_train_evaluate` and `mlflow_log` under measured resource headroom.
- Do not increase MLflow memory limits without measured evidence.
- Preserve existing Delta data, checkpoints, and historical MLflow runs.
## Phase 6 — Orchestration, KPIs, Dashboard, Monitoring, Catalog, RGPD, GX (2026-12-23)

| Gate / Item | Status | Evidence |
|---|---|---|
| `gold_kpis` implementation (KPI_1..KPI_10) | PASS | `run_gold_kpis.py`; `kpis_ok:10`; `audits/kpi_report_latest.json`; gold tables verified |
| `ml_train_evaluate` read-only | PASS | `--verify-only`; experiment-1 runs untouched; eval experiment id=2 |
| `gold_build` write guard | PASS | `--dry-run` default; `--allow-production-write` required |
| DAG | PAUSED | `schedule=None`; chain intact; not executed end-to-end |
| Business dashboard | PASS (demo) | `dashboards/business_dashboard.html` + KPI report snapshot; synthetic-data banner |
| Grafana monitoring | PASS (partial) | `cg-grafana` up, 4 Infinity datasources, `coldguard-platform` dashboard provisioned; Spark UI empty when no app runs; KPI panel needs static file server |
| Metadata catalog & lineage | PARTIAL | `catalog/data_catalog.json` + `DATA_CATALOG.md` generated from Delta logs (12 datasets); no catalog server; table-level lineage only |
| Security/RGPD | PARTIAL | drivers CDC excluded (fixed); Gold/ML PII-free verified; residual: historical drivers topic messages, no retention/erasure, Grafana default creds — `docs/SECURITY_RGPD.md` |
| Real Great Expectations | PASS | GX 1.25.0 installed; `gx_silver_gate.py` 13/13 expectations on `silver/telemetry` (`audits/gx_silver_report.json`) |
| Streaming kill-mid-commit | OPEN (pre-demo blocker) | unchanged, documented |
