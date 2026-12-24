# Spark Submission Bridge

## Architecture & Connectivity

The host-side broker receives authenticated Airflow requests through:

`http://host.docker.internal:8765/submit`

It submits allowlisted jobs inside `spark-jupyter`, targeting the synchronized workspace:

`/home/jovyan/work/coldguard_stage`

## Reported Controls

- Bearer-token authentication.
- Strict job allowlist.
- Single-flight execution lock.
- Asynchronous submission and status polling.
- Orphan recovery.
- Audit logging.
- Secret and sensitive-data redaction.
- No Docker socket mounted into Airflow.

## Verified Level D Smoke Test

Job: `validate_inputs`

- Submission response: HTTP 202.
- Execution location: `spark-jupyter`.
- Final status: succeeded.
- Exit code: 0.
- Audit secret scan: zero hits.

This validates the bridge smoke-test path only. It does not establish that all six Airflow DAG tasks work end to end.

## Current Limitation

Full DAG execution remains **PARTIAL / BLOCKED** pending controlled live validation of all six tasks, including ML training and MLflow logging.