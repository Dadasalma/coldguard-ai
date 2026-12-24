# Known Blockers

Last updated: 2026-12-23

## Disabled broker jobs

One entry in `airflow/bridge/spark_submit_broker.py` `ALLOWED_JOBS` is marked
`"disabled": True` (`gold_kpis`). Submitting them returns HTTP 403 `job_disabled`.

| job_id | Intended script | Blocker |
|---|---|---|
| `gold_kpis` | `spark-jobs/analytics/run_gold_kpis.py` | Script does not exist in either project tree. KPI logic must be implemented (Phase 6) before enabling. |
| ~~`ml_train_evaluate`~~ | `spark-jobs/ml/evaluate_preserved_models.py --verify-only` | **RESOLVED 2026-12-23** — script implemented, broker entry re-enabled, evaluation validated (see `docs/ML_MODEL_REPORT.md`). |

## DAG impact

`airflow/dags/coldguard_lambda_dag.py` still contains `gold_kpis` and
`ml_train_evaluate` tasks in the chain
`validate_inputs >> silver_quality >> gold_build >> gold_kpis >> ml_train_evaluate >> mlflow_log`.
If the DAG is unpaused before the scripts exist, those tasks will fail fast with
`Bridge HTTP 403 ... job_disabled`. The DAG remains paused
(`schedule=None`, `max_active_runs=1`).

## Other open items

- Production `lakehouse/bronze` has no `_delta_log` (empty); the canonical
  Bronze→Silver streaming pipeline (now `foreachBatch` + idempotent
  key-based appends, P0 fix 2026-12-23) has only been validated on isolated
  `_tmp` paths and `coldguard.test.*` topics. Production-path activation
  requires explicit approval and a controlled run.
- `spark-jupyter` was attached to `coldguard-ai_default` at runtime
  (`docker network connect`) so it can resolve `kafka:29092`. This is not
  persisted in `docker-compose.yml`; re-create or reconnect after container
  recreation.
- Accidental empty Kafka topics `colduard.test.iot.phase3a` (typo) exist and
  are intentionally left in place pending approval to delete.

## Quality gates (Phase 5 note)

- Quality enforcement uses the explicit rule engine in
  `spark-jobs/streaming/bronze_silver_pipeline.py` (inline quarantine) and
  `spark-jobs/ops/silver_quality_gate.py` (batch gate), now complemented by a
  real Great Expectations 1.25.0 gate `spark-jobs/quality/gx_silver_gate.py`
  (verified 13/13 on `silver/telemetry`). See `docs/QUALITY_GATES.md`.
- Broker job `silver_quality` was repointed from a reconciliation dry-run to
  `silver_quality_gate.py` (read-only scan + JSON report). `gold_kpis` remains
  disabled; `ml_train_evaluate` unchanged.

## P0 streaming kill-mid-commit fix (2026-12-23)

- **Fixed:** the watermark `dropDuplicates` state store could commit ahead
  of the Delta sink write, silently dropping replayed events. Replaced by a
  single `foreachBatch` writer with idempotent key-based appends
  (Silver on `event_id`, Quarantine on `(kafka_partition, kafka_offset)`).
- **Verified on isolated topics only** (`coldguard.test.iot.p0fix`,
  `coldguard.test.iot.p0fail`): normal ingestion, in-batch + cross-batch +
  cross-restart duplicates, deterministic mid-batch sink failure
  (`--test-fail-quarantine-merge`), checkpoint resume, replay — every valid
  unique event exactly once in Silver, every invalid event in Quarantine.
- **Not verified:** production topic/path activation; high-volume
  performance (anti-join reads the target table per batch); formal
  exactly-once semantics (idempotent replay, not EOS). Lambda reconciliation
  remains the correctness backstop.

## Phase 6 additions (2026-12-23)

- `gold_kpis` implemented (`spark-jobs/analytics/run_gold_kpis.py`, KPI_1..KPI_10,
  report `audits/kpi_report_latest.json`) and broker job re-enabled with real args.
- Business dashboard: `dashboards/business_dashboard.html` reads the KPI report
  JSON (fetch or file picker); synthetic/demo banner included.
- Grafana: `cg-grafana` service added under compose profile `monitoring`
  (Infinity datasource plugin; datasources for Spark UI, MLflow, Airflow,
  KPI report JSON; dashboard `coldguard-platform` provisioned). Requires
  `docker compose --profile monitoring up -d grafana` and a static file
  server for the KPI report (`python -m http.server 8090 --directory audits`)
  for the last panel. Airflow panel needs the `airflow-ui` profile.
- Metadata catalog: `spark-jobs/ops/generate_catalog.py` -> `catalog/`
  (JSON + Markdown, 12 datasets, table-level lineage). No external catalog
  server deployed.
- RGPD: Debezium `drivers` table excluded from CDC (PII egress stopped);
  historical `coldguard_cdc.public.drivers` messages remain (deletion not
  permitted). See `docs/SECURITY_RGPD.md`.
