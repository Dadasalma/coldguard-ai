# ColdGuard AI — Live Demo Runbook (isolated, safe)

Prepared for the academic defense. Everything below uses **dedicated
test resources only** unless explicitly marked *read-only* or
*production-guarded*. Nothing in this runbook touches production
PostgreSQL data, production Kafka topics/offsets, production Delta
tables, checkpoints, MLflow runs/artifacts, Docker volumes, or the
paused production DAG.

---

## 1. Safety classification

| Class | Resources | Rule |
|---|---|---|
| **Safe demo (writes allowed)** | topic `coldguard.test.iot.demo`; Delta paths `lakehouse/_tmp/demo_stream/{bronze,silver,quarantine}` (stage tree); checkpoint `checkpoints/demo_stream`; report JSONs under `audits/` | Only place where writes are permitted |
| **Read-only checks** | `cat audits/*.json`, `curl` health endpoints, `docker ps`, MLflow/Grafana/Kafka-UI/Airflow UIs, `airflow dags list` | No side effects |
| **Production-guarded** | DAG `coldguard_lambda_pipeline` (**paused — never unpause/trigger**), `gold_build` (dry-run only), `ml_train_evaluate` (verify-only), topic `coldguard.iot.telemetry`, tables `lakehouse/{bronze,silver,gold}` | Inspection only |
| **Never** | `docker compose down -v`, deleting Kafka topics/offsets, retraining models, modifying MLflow artifacts, touching `colduard_*` topics | — |

## 2. Isolated demo resources (verified)

| Resource | Exact value |
|---|---|
| Kafka topic | `coldguard.test.iot.demo` (1 partition) |
| Events file | `scripts/demo/demo_events.jsonl` — 6 lines: DEMO-V1 ×2 (in-batch dup), DEMO-Q1 temp=999, DEMO-Q2 humidity=180, missing `event_id`, malformed JSON |
| Bronze | `/home/jovyan/work/coldguard_stage/lakehouse/_tmp/demo_stream/bronze` |
| Silver | `.../_tmp/demo_stream/silver` |
| Quarantine | `.../_tmp/demo_stream/quarantine` |
| Checkpoint | `/home/jovyan/work/checkpoints/demo_stream` |
| Runner | `scripts/demo/run_demo.sh` (idempotent; `--counts` prints table stats only) |
| Demo DAG | `coldguard_demo_pipeline` — `is_paused_upon_creation=True`, `schedule=None`, tasks `validate_inputs → silver_quality → gold_kpis` (all read/report-only via broker) |

## 3. Service readiness matrix

Checked `docker ps -a` on 2026-12-23 ~17:15:

| Container | State | Needed for demo step | Recovery command |
|---|---|---|---|
| `cg-postgres` | Exited (255) | Step 2 (CDC showcase) | `docker compose --profile airflow up -d` |
| `cg-kafka` | Exited (255) | Steps 1–3 (streaming demo) | same |
| `cg-connect` | Exited (255) | Step 2 (Debezium) | same |
| `cg-kafka-ui` | Exited (255) | Step 2 (optional UI) | same |
| `cg-mlflow` | Exited (255) | Steps 7–8 | same |
| `cg-airflow-scheduler` | Up (health: starting) | Step 9 | — |
| `cg-airflow-webserver` | Up | Step 9 (UI :8088) | — |
| `cg-grafana` | Up | Step 10 | — |
| `spark-jupyter` | Exited (255) | Steps 1–6, 9 (all Spark jobs) | `docker start spark-jupyter` |
| `cg-airflow-init` | Exited (0) | one-shot init — normal | — |

**Recovery plan (execute only when ready to demo — NOT run now):**

```bash
cd C:/Users/HP/Projects/coldguard-ai
docker compose --profile airflow up -d        # postgres, kafka, connect, kafka-ui, mlflow, scheduler, webserver deps
docker start spark-jupyter                    # Spark runtime + Jupyter
docker compose --profile monitoring up -d grafana   # if grafana stopped
docker compose --profile airflow-ui up -d     # optional: Airflow UI on :8088
# if spark-jupyter cannot reach Kafka/UI after a network reset:
docker network connect coldguard-ai_default spark-jupyter
docker network connect coldguard-ai_default cg-grafana
```

The demo **can run without** Postgres/Debezium/Kafka-UI (steps 3–10
still work); step 2 (ingestion showcase) is the only part needing them.
No step triggers the production DAG or writes to production resources.

## 4. Defense sequence

### Step 1 — Business problem & Lambda architecture (slides)

- **Show:** `docs/PRESENTATION.md`, `docs/ARCHITECTURE_DIAGRAM.md`,
  report chapters 1–3 (`docs/latex/ColdGuard_AI_Rapport.pdf`).
- **Explain:** cold-chain excursions spoil shipments; Lambda separates
  authoritative batch state from low-latency speed views;
  `reconcile_lambda.py` merges with explicit precedence.
- **Fallback:** none needed — static docs.

### Step 2 — Kafka / Debezium ingestion

- **Commands (read-only):**
  ```bash
  docker exec cg-connect curl -s localhost:8083/connectors   # expect: coldguard-postgres-connector RUNNING
  MSYS_NO_PATHCONV=1 docker exec cg-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep colduard
  # open http://localhost:8085 (Kafka-UI) — optional
  ```
- **Explain:** Debezium captures `carriers, products, trucks,
  shipments`; **`drivers` (PII) is excluded** — residual historical
  topic `coldguard_cdc.public.drivers` documented in
  `docs/SECURITY_RGPD.md`.
- **Fallback:** if connect/kafka down → skip live check, show
  `connect-config/postgres-cdc.json` + diagram; do NOT restart mid-demo
  unless needed (recovery commands above).

### Step 3 — Bronze / Silver / Quarantine (streaming demo)

- **Command:** `bash scripts/demo/run_demo.sh` (~3 min; writes ONLY to
  isolated `coldguard.test.*` topic + `_tmp` paths).
- **Expected output:**
  ```
  bronze     = 6
  silver     = 1   (DEMO-V1 exactly once — duplicate collapsed)
  quarantine = 4   (temperature_out_of_bounds, humidity_out_of_range,
                    missing_event_id, malformed_json)
  ```
  Job log `/tmp/cg_demo_stream.log` shows `MEDALLION_BATCH_OK
  silver_written=1 quarantine_written=4`; the script's resume phase
  proves P0 replay safety (`silver_written=0 quarantine_written=4`).
- **Explain:** Bronze append-only; foreachBatch + key-based idempotent
  appends replace the old stateful dedup that caused kill-mid-commit
  data loss; every rejection carries a reason.
- **Fallback:** `bash scripts/demo/run_demo.sh --counts` (read-only
  counts of existing tables); or show `docs/STREAMING_PIPELINE.md`
  evidence tables.

### Step 4 — Data-quality validation

- **Command (GX, real Great Expectations 1.25):**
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
  Custom gate report (already on disk): `audits/silver_quality_report.json`.
- **Explain:** dual layer — custom classifier (17 reasons, quarantine)
  + GX suite (13 expectations) on production Silver; GX is report-only.
- **Fallback:** `cat audits/gx_silver_report.json` (no Spark needed).

### Step 5 — KPI generation

- **Command (read-only):**
  ```bash
  cat audits/kpi_report_latest.json | python -m json.tool | head -40
  # regenerate via broker job gold_kpis or demo DAG task (writes only the report JSON)
  ```
- **Expected:** `kpis_ok: 10`; KPI_6 high_risk_rate ≈ 0.4167,
  KPI_8 worst_max_temp = 14.6.
- **Explain:** KPI_1–KPI_10 over Gold+Silver; excursion rates are
  *measured*, `high_spoilage_risk_label` is an ML *prediction* — kept
  distinct; definitions in report ch. 9.
- **Fallback:** open `dashboards/kpi_report_latest.json` snapshot.

### Step 6 — Preserved ML models & evaluation

- **Show:** `docs/ML_MODEL_REPORT.md`, `docs/MLFLOW_EXPERIMENTS.md`,
  `audits/ml_eval_report_20261223.json`.
- **Metrics (106 test shipments, hash split, 0 overlap):**
  RF — acc 0.726, ROC-AUC 0.702, high-risk P/R/F1 0.654/0.459/0.540,
  confusion 60/9/20/17. GBT — 0.670, 0.679, 0.536/0.405/0.462,
  56/13/22/15.
- **Explain honestly:** synthetic data; recall ~0.41–0.46 → ranking
  signal, not alert-ready; no retraining performed.
- **Fallback:** static docs/JSON if MLflow down.

### Step 7 — MLflow tracking

- **URL:** http://localhost:5000 → experiments
  `ColdGuard-Spoilage-Risk` (id=1, preserved training runs) and
  `ColdGuard-Spoilage-Risk-Evaluation` (id=2, eval runs with 17 metrics
  + artifacts).
- **Read-only check:**
  ```bash
  curl -s -X POST localhost:5000/api/2.0/mlflow/experiments/search \
    -H "Content-Type: application/json" -d '{"max_results":10}'
  ```
- **Fallback:** `cat audits/ml_eval_report_20261223.json` + docs.

### Step 8 — Airflow orchestration

- **Show:** `airflow/dags/coldguard_lambda_dag.py` (**paused — never
  trigger**), `airflow/dags/coldguard_demo_dag.py`,
  `airflow/bridge/spark_submit_broker.py` (allowlist, single-flight,
  audit log, timeouts).
- **Commands (read-only):**
  ```bash
  docker exec cg-airflow-scheduler airflow dags list
  docker exec cg-airflow-scheduler airflow dags list-import-errors   # expect: none
  ```
- **Explain:** broker is the only Spark submission path; prod DAG
  stays paused by design; demo DAG chains only report-only jobs.
- **Optional live trigger (demo DAG only):**
  ```bash
  docker exec cg-airflow-scheduler airflow dags unpause coldguard_demo_pipeline
  docker exec cg-airflow-scheduler airflow dags trigger coldguard_demo_pipeline
  docker exec cg-airflow-scheduler airflow dags list-runs -d coldguard_demo_pipeline
  ```
- **Fallback:** Airflow UI http://localhost:8088 (profile `airflow-ui`)
  or scheduler logs `docker logs cg-airflow-scheduler`.

### Step 9 — Dashboard, Grafana, Data Catalog

- **Dashboard:** open `dashboards/business_dashboard.html` (loads
  `kpi_report_latest.json` beside it; file-picker fallback). Banner
  marks data as synthetic/demo.
- **Grafana:** http://localhost:3000 (admin/admin) → *ColdGuard AI —
  Platform Monitoring*. KPI panel needs
  `python -m http.server 8090 --directory audits` from repo root.
- **Catalog:** `catalog/DATA_CATALOG.md` — 12 datasets, schemas,
  table-level lineage (generated snapshot).
- **Fallbacks:** dashboard works fully offline (static file + JSON);
  Grafana panels degrade gracefully — Spark UI empty when no job runs,
  Airflow panel needs `airflow-ui` profile, KPI panel needs :8090.

## 5. What is NOT part of the demo (by design)

- Production DAG `coldguard_lambda_pipeline` — paused, never triggered.
- `gold_build` production writes — dry-run only.
- Model retraining — never; only `--verify-only` evaluation.
- Production topic `coldguard.iot.telemetry` — never written.
- No claim of full end-to-end production validation — all streaming
  evidence is from isolated `coldguard.test.*` scenarios.

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| Containers `Exited (255)` | Docker/WSL restart — recovery plan §3 |
| Spark Kafka timeout | bootstrap must be `kafka:29092`, not `cg-kafka:9092`/`localhost` |
| `spark-jupyter` network errors | `docker network connect coldguard-ai_default spark-jupyter` |
| Grafana datasources error | same for `cg-grafana` |
| Empty demo tables | check `/tmp/cg_demo_stream.log` for `COLDGUARD_STREAM_STARTED`/`MEDALLION_BATCH_OK`; Spark needs ~60 s to boot |
| Demo DAG missing | wait ~30–60 s for scheduler parse; `airflow dags list-import-errors` |
| Broker rejects job | check `docker logs` of broker container; single-flight lock = one job at a time |
| `ModuleNotFoundError: delta` inside foreachBatch | known env quirk — do not import `delta.tables` in batch fn (see `docs/STREAMING_PIPELINE.md`) |

## 7. Remaining blockers (honest)

- Production DAG never executed end-to-end; `gold_build` writes gated.
- ML high-risk recall 0.41–0.46 — ranking signal only.
- Streaming idempotence proven on isolated scenarios, not production.
- RGPD residuals: historical drivers CDC topic, no retention/erasure.
- Catalog is a snapshot; Grafana KPI panel needs :8090 server;
  no auth on UIs (demo only); `spark-jupyter` network attach is manual.
- Authoritative list: `docs/BLOCKERS.md`.

## 8. Repair v1 demo path (recommended for defense)

The repaired pipeline runs entirely inside `lakehouse/repair_v1/` and
never touches canonical seed tables, production topics, or preserved
MLflow runs.

Prereqs: all services up (see §3), Spark bridge running on host:

```bash
# host, repo root — token from .env (careful: file may contain BOM)
export SPARK_BRIDGE_TOKEN=<value of SPARK_BRIDGE_TOKEN in .env>
export SPARK_BRIDGE_URL=http://127.0.0.1:8765
python airflow/bridge/spark_submit_broker.py
```

Trigger the repair DAG (Airflow UI :8088 or CLI):

```bash
docker exec cg-airflow-scheduler airflow dags unpause coldguard_repair_pipeline
docker exec cg-airflow-scheduler airflow dags trigger coldguard_repair_pipeline
```

Task chain (all via bridge → spark-submit, ~15–25 min total):
`validate_inputs → cdc_bronze → cdc_dims → iot_stream → silver_batch →
gx_gate → reconcile → gold_build → gold_kpis → ml_train →
metrics_snapshot → mlflow_log`

Evidence produced:
- `lakehouse/repair_v1/bronze/{cdc_events,iot_telemetry}` — real CDC +
  IoT events with metadata.
- `audits/gx_promote_repair_v1.json` — GX gate report (blocking).
- `lakehouse/repair_v1/{silver,quarantine,reconciled,gold}/…` — medallion.
- `audits/kpi_report_repair_v1.json` — 10 KPIs on repair Gold.
- `audits/pipeline_metrics_tables.json` + host-merged
  `audits/pipeline_metrics_latest.json` (run
  `python scripts/ops/merge_pipeline_metrics.py` after the DAG).
- MLflow experiment `ColdGuard-Repair-v1` — RF/GBT runs with metrics.

Dashboard: `dashboards/business_dashboard.html` → dataset selector →
"Repair v1 (real pipeline)"; freshness banner shows report age.
Grafana: panels 7–10 show lakehouse row counts/versions and bridge jobs
(refresh `pipeline_metrics_latest.json` via the merge script; serve
`audits/` on :8090).

Safety: `coldguard_lambda_pipeline` (production DAG) stays paused and
is never triggered by this procedure.
