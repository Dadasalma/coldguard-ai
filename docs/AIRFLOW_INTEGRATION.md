# Airflow Integration — coldguard_lambda_pipeline

## Runtime & Isolation

- Airflow: Apache Airflow 2.10.4.
- Executor: LocalExecutor.
- Scheduler: `cg-airflow-scheduler`, reported healthy.
- Metadata: dedicated `airflow` database and role in `cg-postgres`.
- Isolation: Airflow role is denied access to `coldguard_db`.
- Docker socket: not mounted into Airflow.
- DAG import: zero reported import errors.

## DAG Structure & Dependencies

```mermaid
flowchart TD
    A[validate_inputs] --> B[silver_quality]
    B --> C[gold_build]
    C --> D[gold_kpis]
    D --> E[ml_train_evaluate]
    E --> F[mlflow_log]
```

DAG ID: `coldguard_lambda_pipeline`

The six tasks are configured sequentially. The DAG parses successfully, but full six-task execution remains **PARTIAL / BLOCKED** until a complete live run is verified.

## Operational Notes

Inspect `airflow/dags/coldguard_lambda_dag.py` for the exact retry, timeout, and polling constants before live orchestration.

The MLflow container previously approached its 512 MiB memory limit. Do not infer training readiness from DAG parsing or the bridge smoke test.