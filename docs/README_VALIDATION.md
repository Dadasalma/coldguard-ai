# README validation report — 2026-12-23

Scope: audit + professional rewrite of root `README.md`. Documentation
only — no application code, infrastructure, data, Kafka, MLflow or
Airflow state was modified (except a docstring/comment DAG-name typo
fix in `airflow/dags/coldguard_demo_dag.py` and `docs/DEMO_RUNBOOK.md`,
synced to stage).

## Verified against actual configuration

| Claim | Evidence |
|---|---|
| Compose services & ports | `docker-compose.yml` lines 27–172 + `docker inspect` |
| spark-jupyter image/mount/env | `docker inspect spark-jupyter`: `quay.io/jupyter/pyspark-notebook:spark-4.0.0`, `work→/home/jovyan/work`, `JUPYTER_TOKEN=bigdata`, `JUPYTER_PORT=8888` → host 8889, Spark UI 4040 |
| Kafka bootstrap `kafka:29092` vs `localhost:9092` | documented in `docs/STREAMING_PIPELINE.md`, compose listeners |
| Debezium tables (drivers excluded) | `connect-config/postgres-cdc.json` `table.include.list` = carriers, products, trucks, shipments |
| DAGs: `coldguard_lambda_pipeline` paused / `coldguard_demo_pipeline` manual | `airflow/dags/*.py` `is_paused_upon_creation`, `dag_id`s |
| MLflow experiments/runs/metrics | `docs/MLFLOW_EXPERIMENTS.md`, `audits/ml_eval_report_20261223.json` (RF/GBT per-class P/R/F1 + confusion) |
| GX 13/13, KPI 10/10 | `audits/gx_silver_report.json`, `audits/kpi_report_latest.json` |
| Tests 22 pass / 1 skip | `pytest tests/ -q` |
| Demo expected outputs | `docs/DEMO_RUNBOOK.md` verified run (bronze=6, silver=1, quarantine=4) |

## Corrections made during audit

- Fixed wrong DAG id `colduard_demo_pipeline` → `coldguard_demo_pipeline`
  in `docs/DEMO_RUNBOOK.md` (5 occurrences) and the demo DAG docstring.
- MLflow API examples corrected to POST `experiments/search`.
- ML section enriched with real eval metrics (precision/F1/confusion
  matrices) from `audits/ml_eval_report_20261223.json`; LaTeX ch10
  table updated identically and report recompiled (42 pages).

## Commands & URLs actually exercised (this session)

- `docker ps -a`, `docker inspect spark-jupyter` (env/image/mounts)
- `curl` health endpoints: not re-run this session (Docker daemon was
  partially down; several containers `Exited (255)` after a Docker
  restart — README troubleshooting covers recovery via
  `docker compose --profile airflow up -d` + `docker start spark-jupyter`)
- Static verification of every path, port, script name and job argument
  against repo files.

## Remaining manual steps

- Start stopped containers before demo (`docker compose --profile
  airflow up -d`; `docker start spark-jupyter`; optional
  `--profile monitoring`, `--profile airflow-ui`, `:8090` JSON server).
- Re-attach `spark-jupyter` to `coldguard-ai_default` if the Docker
  network was recreated.
- Airflow demo DAG requires manual unpause + trigger (by design).
