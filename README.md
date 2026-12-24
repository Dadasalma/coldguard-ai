# ColdGuard AI

Big Data cold-chain telemetry platform — academic project (EMSI Big Data,
Filière Informatique et Réseaux — IA & Data Science, 2026–2027).

Team: Salma AIT DADA, Hamza MOUSSAID, Ayoub KHERRAF — Supervisor: Mme Lamia KARIM.

> **Status: academic prototype.** All data is synthetic/demo. Nothing in
> this repository claims production readiness; see
> [Limitations](#limitations--known-issues) for the honest list.

## Business problem

Pharmaceutical and food shipments travel in refrigerated trucks. A silent
cold-chain failure (compressor stop, door left open, routing through a hot
zone) can spoil an entire shipment — and the damage is usually discovered
only at delivery. ColdGuard AI ingests IoT telemetry from trucks, detects
excursions, scores spoilage risk per shipment with machine learning, and
exposes operational KPIs to logistics teams.

## Architecture (Lambda + medallion lakehouse)

```
PostgreSQL ──Debezium CDC──► Kafka ◄── simulator/IoT producers
   (4 business tables,        │
    drivers PII excluded)     │
              ┌───────────────┼───────────────────┐
              │ streaming    │ batch             │ reconciliation
              ▼              ▼                   ▼
        Bronze Delta    Bronze→Silver batch   speed events
        (append-only)        │                   │
                             ▼                   ▼
                     Silver Delta ◄── quality gates ──► Quarantine
                             │      (custom rules + Great Expectations)
                             ▼
                     Gold Delta (dims + facts)
                             │
              ┌──────────────┼───────────────┐
              ▼              ▼               ▼
        Spark SQL KPIs   Spark MLlib      MLflow
        (KPI_1..KPI_10)  (RF / GBT)       (experiments)
                             │
              ┌──────────────┴───────────────┐
              ▼                              ▼
     business_dashboard.html          Grafana + data catalog
```

**Why Lambda:** telemetry is both a *stream* (per-second sensor events)
and a *batch* (shipment manifests, periodic aggregates). The batch layer
provides authoritative shipment state; the speed layer captures
high-frequency events; `spark-jobs/reconciliation/reconcile_lambda.py`
merges them with explicit precedence and quarantines conflicts. This is a
defensible academic architecture mirroring real Kappa/Lambda debates —
not a claim of production optimality.

**Medallion layers:** Bronze (raw, append-only, Kafka provenance),
Silver (typed, validated, deduplicated), Gold (analytics-oriented dims +
facts), plus a Quarantine channel carrying every rejected record with an
explicit reason.

## Technology stack (verified versions)

| Layer | Technology |
|---|---|
| Metadata DB | PostgreSQL 16 (`data-generator/init_postgres.sql`) |
| Ingestion | Apache Kafka 3.7, Debezium Connect 2.6 (`connect-config/`) |
| Compute | Apache Spark 4.0.0 (PySpark), Delta Lake 4.0.0 |
| Orchestration | Apache Airflow 2.10.4 (LocalExecutor) |
| Quality | custom rule engine + **real Great Expectations 1.25.0** |
| Analytics | Spark SQL (`spark-jobs/sql/gold_analytics.sql`), `run_gold_kpis.py` |
| ML | Spark MLlib `RandomForestClassifier` / `GBTClassifier`, MLflow 2.14.1 |
| Serving | static `dashboards/business_dashboard.html`, Grafana 11.3.0 + Infinity plugin |
| Catalog | generated JSON/Markdown (`catalog/`, `spark-jobs/ops/generate_catalog.py`) |
| Spark runtime | `quay.io/jupyter/pyspark-notebook:spark-4.0.0` (`spark-jupyter` container) |

Data is **synthetic/demo** throughout (simulator + `synthetic_v2` ML
dataset). No real customer data is used.

## Prerequisites (Windows)

- **Docker Desktop** with WSL2 backend (running)
- **Git Bash** (for `scripts/demo/run_demo.sh` and `pytest`)
- **Python 3.11+** with `pytest` (project venv: `.venv/`)
- No LaTeX toolchain required for the application itself

## Quick start

```bash
# 1. Core services (Postgres, Kafka, Debezium, Kafka-UI, MLflow, Airflow scheduler)
cd C:/Users/HP/Projects/coldguard-ai
docker compose --profile airflow up -d

# 2. Spark + Jupyter container (separate, manually started)
docker start spark-jupyter
# first run only: docker run -d --name spark-jupyter \
#   -p 8889:8888 -p 4040:4040 \
#   -e JUPYTER_TOKEN=bigdata -e JUPYTER_ENABLE_LAB=yes \
#   -v "C:/Users/HP/Downloads/work:/home/jovyan/work" \
#   --network coldguard-ai_default \
#   quay.io/jupyter/pyspark-notebook:spark-4.0.0

# 3. Grafana monitoring (optional)
docker compose --profile monitoring up -d grafana

# 4. KPI report JSON for the Grafana KPI panel (optional)
python -m http.server 8090 --directory audits
```

## Services, URLs and health checks

| Service | URL / port | Health check |
|---|---|---|
| JupyterLab | http://localhost:8889 (token `bigdata`) | `docker ps` → `spark-jupyter` Up |
| Spark UI | http://localhost:4040 (while a job runs) | `curl localhost:4040/api/v1/applications` |
| Kafka-UI | http://localhost:8085 | container `cg-kafka-ui` Up |
| MLflow | http://localhost:5000 | `curl -s -X POST localhost:5000/api/2.0/mlflow/experiments/search -H "Content-Type: application/json" -d '{"max_results":10}'` |
| Kafka broker | `kafka:29092` (internal), `localhost:9092` (host) | `docker exec cg-kafka kafka-topics --bootstrap-server localhost:9092 --list` |
| Debezium Connect | http://localhost:8083 | `curl localhost:8083/connectors` |
| PostgreSQL | localhost:5432 | `docker exec cg-postgres pg_isready -U coldguard -d coldguard_db` |
| Airflow scheduler | logs via `docker logs cg-airflow-scheduler` | `airflow jobs check` healthcheck in compose |
| Airflow UI | http://localhost:8088 (needs `--profile airflow-ui`) | `curl localhost:8088/health` |
| Grafana | http://localhost:3000 (admin/admin) | `curl localhost:3000/api/health` |
| Business dashboard | open `dashboards/business_dashboard.html` | loads `kpi_report_latest.json` beside it |

> **Kafka bootstrap note:** `cg-kafka:9092` advertises `localhost:9092`,
> unreachable from other containers. Inside the compose network use
> `kafka:29092`. The streaming pipeline defaults handle this; check
> `docs/STREAMING_PIPELINE.md` if you see connection timeouts.

## Ingestion

- **PostgreSQL → Kafka (CDC):** Debezium connector
  `coldguard-postgres-connector` (`connect-config/postgres-cdc.json`)
  captures `carriers`, `products`, `trucks`, `shipments` into
  `coldguard_cdc.public.*`. **`public.drivers` is excluded** (PII:
  `full_name`, `phone`, `cin_number`). Historical messages in
  `coldguard_cdc.public.drivers` remain — documented RGPD residual.
- **IoT telemetry:** producer/simulator publishes to
  `coldguard.iot.telemetry`; test/demo traffic uses dedicated
  `coldguard.test.*` topics only.

## Spark pipelines

All jobs run inside `spark-jupyter` via the wrapper (resolves Delta/Kafka
JARs through Ivy):

```bash
docker exec -e PYSPARK_PYTHON=/opt/conda/bin/python \
  -e PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python spark-jupyter \
  bash /home/jovyan/work/coldguard_stage/spark-jobs/bin/spark-submit-coldguard.sh \
  --master local[2] <script.py> [args]
```

Key jobs (canonical tree ↔ stage tree `C:/Users/HP/Downloads/work/coldguard_stage`
are kept byte-identical):

| Job | Role |
|---|---|
| `streaming/bronze_silver_pipeline.py` | Kafka → Bronze (append) + foreachBatch → Silver/Quarantine (idempotent) |
| `batch/build_gold_batch.py` | Gold dims/facts — **writes gated** behind `--allow-production-write`; broker uses `--dry-run` |
| `analytics/run_gold_kpis.py` | KPI_1–KPI_10 → `audits/kpi_report_latest.json` (read-only) |
| `quality/gx_silver_gate.py` | real Great Expectations suite on Silver → `audits/gx_silver_report.json` |
| `ops/silver_quality_gate.py` | custom batch quality gate → `audits/silver_quality_report.json` |
| `ops/generate_catalog.py` | dataset catalog → `catalog/` |
| `ml/train_spoilage_models.py`, `ml/evaluate_preserved_models.py` | training (historical) / read-only evaluation |
| `reconciliation/reconcile_lambda.py` | Lambda batch/speed merge + quarantine |

## Data quality

Two complementary layers:

1. **Custom rule engine** — `_first_reason` classifier in the streaming
   path + `silver_quality_gate.py` batch gate; ~17 rejection reasons,
   quarantine with provenance. Fixture run: 4 valid / 20 rejected.
2. **Great Expectations 1.25.0** (real library, installed in the
   `spark-jupyter` conda env) — `gx_silver_gate.py`, fluent API, 13
   expectations on `silver/telemetry`: **13/13 PASS**
   (`audits/gx_silver_report.json`). Report-only; quarantine remains the
   custom classifier's job.

Example (from `docs/DEMO_RUNBOOK.md`):

```bash
docker exec -e PYSPARK_PYTHON=/opt/conda/bin/python \
  -e PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python spark-jupyter \
  bash /home/jovyan/work/coldguard_stage/spark-jobs/bin/spark-submit-coldguard.sh \
  --master local[2] \
  /home/jovyan/work/coldguard_stage/spark-jobs/quality/gx_silver_gate.py \
  --table-path /home/jovyan/work/coldguard_stage/lakehouse/silver/telemetry \
  --report-path /home/jovyan/work/coldguard_stage/audits/gx_silver_report.json
# expect: {"status":"ok","success":true,"evaluated":13,"successful":13}
```

## KPIs

`run_gold_kpis.py` computes **KPI_1–KPI_10** read-only over Gold + Silver
and writes `audits/kpi_report_latest.json` (last verified run: 10/10 OK,
12 shipments / 72 telemetry events). KPI_6–KPI_10 are project-defined
extensions. Full definitions, formulas and verified values:
`docs/latex/chapters/ch09_kpi.tex` (report) and the JSON report itself.

Note: excursion rates are *measured* from sensors; `high_spoilage_risk_label`
is an ML *prediction* — the dashboard and report keep them distinct.

## Machine learning

- Dataset `synthetic_v2`: 600 synthetic shipments (seed 20261221),
  hash-based shipment-aware split 494 train / 106 test.
- Models (preserved MLflow runs, experiment `ColdGuard-Spoilage-Risk`,
  id=1): `RandomForestClassifier` run `5feb37b7…` — accuracy 0.726,
  ROC-AUC 0.702; `GBTClassifier` run `2364c27e…` — accuracy 0.670,
  ROC-AUC 0.679.
- Extended metrics live in the evaluation experiment
  `ColdGuard-Spoilage-Risk-Evaluation` (id=2) and
  `audits/ml_eval_report_20261223.json` (106 test shipments,
  hash-split, zero shipment overlap): high-risk class — RF precision
  0.654 / recall 0.459 / F1 0.540 (confusion 60/9/20/17); GBT
  0.536 / 0.405 / 0.462 (56/13/22/15).
- **Limitations:** synthetic data only; high-risk recall 0.41–0.46 is
  weak — models are ranking signals, not alert-ready; `spark-jupyter`
  has no `mlflow` package (logging goes through the `cg-mlflow`
  container/API); no retraining is performed or permitted on preserved
  runs.

Access: http://localhost:5000 or
`curl -s -X POST localhost:5000/api/2.0/mlflow/experiments/search -H "Content-Type: application/json" -d '{"max_results":10}'`.

## Orchestration — Airflow

Two DAGs exist; **keep the production one paused**:

| DAG | State | Tasks |
|---|---|---|
| `coldguard_lambda_pipeline` | **paused, never run end-to-end** | validate_inputs → silver_quality → gold_build (dry-run) → gold_kpis → ml_train_evaluate (verify-only) → mlflow_log |
| `coldguard_demo_pipeline` | paused, manual trigger only | validate_inputs → silver_quality → gold_kpis (all read/report-only) |

All Spark submissions go through the broker
`airflow/bridge/spark_submit_broker.py` (allowlist, single-flight lock,
audit log, per-job timeouts). Airflow UI: `docker compose --profile
airflow-ui up -d` → http://localhost:8088.

## Dashboard, Grafana, catalog

- **Business dashboard:** `dashboards/business_dashboard.html` — reads
  `kpi_report_latest.json` (snapshot beside it, or file picker). Shows
  KPI cards, per-KPI tables, KPI_9 trend; labeled synthetic/demo data.
- **Grafana:** http://localhost:3000 → *ColdGuard AI — Platform
  Monitoring*; datasources for Spark UI, MLflow, Airflow API
  (container port 8080; host UI is 8088), KPI JSON (:8090).
- **Catalog:** `catalog/DATA_CATALOG.md` + `data_catalog.json` — 12
  datasets, schemas, table-level lineage (generated snapshot, not a
  live catalog server).

## Repaired pipeline (`lakehouse/repair_v1/`)

A second, fully connected pipeline was built alongside the canonical
seed tables (which remain untouched as immutable reference snapshots).
All repair outputs live under versioned `repair_v1/` paths:

```
Kafka colduard_cdc.public.* ──► repair_v1/bronze/cdc_events      (Debezium envelope, op-aware)
Kafka colduard.test.iot.repair ─► repair_v1/bronze/iot_telemetry (isolated test topic)
        │                                    │
        ▼                                    ▼
repair_v1/silver_batch/{carriers,products,trucks,shipments}   (CDC latest-state dims)
repair_v1/silver_candidate/telemetry_iot ──► GX gate ──► repair_v1/silver/telemetry_iot
                                             (blocking; rejects stay in bronze+candidate)
repair_v1/quarantine/telemetry_iot          (stream classifier, 17 reasons)
        │
        ▼  reconcile_lambda (batch silver/telemetry × speed repair_v1/silver)
repair_v1/reconciled/{events,shipments,quarantine}
        ▼
repair_v1/gold/{fact_telemetry,fact_shipments,fact_spoilage_risk,
                dim_carrier,dim_product,dim_truck,dim_date,dim_geo_zone}
        ▼                                   ▼
audits/kpi_report_repair_v1.json      repair_v1/ml + MLflow exp "ColdGuard-Repair-v1"
```

Orchestration: `coldguard_repair_pipeline` DAG (paused by default,
manual trigger) → host Spark bridge `airflow/bridge/spark_submit_broker.py`
(`repair_*` job ids) → `spark-jobs/bin/spark-submit-coldguard.sh`.
Metrics snapshot: `repair_metrics_snapshot` job →
`audits/pipeline_metrics_latest.json` (merged host-side by
`scripts/ops/merge_pipeline_metrics.py`) → Grafana panels 7–10.

Key new jobs: `spark-jobs/streaming/consume_cdc_bronze.py`,
`spark-jobs/streaming/repair_paths.py`,
`spark-jobs/batch/repair_silver_batch.py`,
`spark-jobs/quality/gx_promote_gate.py`,
`spark-jobs/batch/repair_gold_build.py`,
`spark-jobs/ml/train_repair_models.py`,
`spark-jobs/ops/pipeline_metrics_snapshot.py`,
`spark-jobs/reconciliation/reconcile_lambda.py` (now wired).

## Safe demo procedure

Full runbook: `docs/DEMO_RUNBOOK.md`. Isolated resources only:
topic `coldguard.test.iot.demo`, paths `lakehouse/_tmp/demo_stream/`,
checkpoint `checkpoints/demo_stream`.

```bash
bash scripts/demo/run_demo.sh
# expected: bronze=6, silver=1 (DEMO-V1 once), quarantine=4
#   (temperature_out_of_bounds, humidity_out_of_range,
#    missing_event_id, malformed_json)
```

Then: GX gate (above) → `cat audits/kpi_report_latest.json` → open
`dashboards/business_dashboard.html` → MLflow :5000 → Grafana :3000 →
Airflow UI :8088 (demo DAG → unpause + trigger manually if desired).

## Testing

```bash
pytest tests/ -q        # 22 passed, 1 skipped (kafka_live guarded)
```

`kafka_live` targets the production topic — opt-in only, do not run by
default. One broker timing test is occasionally flaky under load;
it passes on re-run.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| All containers `Exited (255)` | Docker/WSL restart — `docker compose --profile airflow up -d` then `docker start spark-jupyter` |
| `cg-kafka:9092` connection timeout from Spark | Wrong bootstrap — use `kafka:29092` (see note above) |
| Grafana datasources error | Grafana must be on `coldguard-ai_default`: `docker network connect coldguard-ai_default cg-grafana` |
| `spark-jupyter` can't reach Kafka/UI | Manual network attach needed: `docker network connect coldguard-ai_default spark-jupyter` |
| Grafana KPI panel empty | Start `python -m http.server 8090 --directory audits` |
| Airflow panel empty | Start webserver: `docker compose --profile airflow-ui up -d` |
| `ModuleNotFoundError: delta` in foreachBatch | Do not import `delta.tables` inside the batch function — use driver-level DeltaTable or SQL MERGE |
| Demo DAG not listed | Wait ~30 s for scheduler parsing; check `docker logs cg-airflow-scheduler` |

## Repository layout

```
airflow/            DAGs + Spark submission broker
catalog/            generated data catalog + lineage
dashboards/         business dashboard + KPI snapshot
data-generator/     PostgreSQL init SQL
connect-config/     Debezium connector config
docs/               technical docs, LaTeX report, runbooks
lakehouse/          Delta tables (bronze/silver/gold/quarantine) + _tmp test paths
monitoring/grafana/ provisioned datasources + dashboard
scripts/demo/       isolated demo events + runner
spark-config/       Spark defaults (Delta/Kafka JARs via Ivy)
spark-jobs/         all Spark jobs (streaming/batch/analytics/quality/ml/ops/reconciliation)
tests/              pytest suite
audit*/audits/      audit reports and JSON artifacts
backups/            timestamped backups + SHA-256 manifests
governance/         RGPD artifacts
```

Canonical tree ↔ Spark stage tree (`C:/Users/HP/Downloads/work/coldguard_stage`,
mounted at `/home/jovyan/work`) are synchronized; protected assets are	racked by SHA-256 manifests (124/124 verified unchanged).

## Limitations & known issues

- **Synthetic data only** — no real spoilage labels; model metrics are
  not production-representative.
- **Model recall on high-risk class is weak** (RF 0.459, GBT 0.405) —
  ranking signals, not alert-ready.
- **No formal exactly-once** — streaming uses idempotent `foreachBatch`
  replay-safe appends (P0 fix, validated on isolated failure scenarios
  only); Lambda reconciliation is the correctness backstop.
- **No complete end-to-end production validation** — the production DAG
  has never run; `gold_build` writes are gated.
- Anti-join append re-reads the target table per batch — fine at demo
  scale.
- **RGPD residuals:** historical `coldguard_cdc.public.drivers` topic
  messages remain; no retention/erasure jobs; pseudonymizer not wired.
  See `docs/SECURITY_RGPD.md`.
- `spark-jupyter`↔`coldguard-ai_default` network attachment is manual.
- Catalog is a generated snapshot; Grafana KPI panel needs the :8090
  static server; UI services have no authentication (demo only).

See `docs/BLOCKERS.md` for the authoritative blocker list and
`docs/latex/VALIDATION_RAPPORT.md` + `ColdGuard_AI_Rapport.pdf` for the
academic report.
