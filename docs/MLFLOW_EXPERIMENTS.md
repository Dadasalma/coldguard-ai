# MLflow Experiments — `ColdGuard-Spoilage-Risk`

- **Experiment ID:** `1` (`http://localhost:5000`, `cg-mlflow`)
- **Verified `synthetic_v2` runs:**
  - `RandomForestClassifier_v2_20261221_232621` (`5feb37b7ce0047929f745b7d1f8babcb`) — `FINISHED`, `shuffle_partitions=4`, `spark_model` reload verified (`pred_count=5`).
  - `GBTClassifier_v2_20261221_232621` (`2364c27ed31845fda665a8bca9c053f2`) — `FINISHED`, `shuffle_partitions=4`, `spark_model` reload verified (`pred_count=5`).
- **Explicit metrics to track:** `weighted_f1`, `high_risk_f1`, `high_risk_precision`, `high_risk_recall`, `accuracy`, `roc_auc`, `tn`, `fp`, `fn`, `tp`.
- **Quarantined historical `synthetic_rule_v1` runs (preserved, not selected):** `374666522a7b4a41ae9d044dcbe5a26b`, `a2424e7a033143989860f35e0cfe23a0`, `740ec6e27fbc4c0283331612f9f08a82`, `cf9b27fd2b3c40c3a86bdf8587bdc57f`, `59382913ee51485797c8f3d3731da831`, `31500525770c4fdcaf271e3d9b168a32` (12-row table, all `1.0`).

## Experiment 2 — `ColdGuard-Spoilage-Risk-Evaluation` (created 2026-12-23)

Evaluation-only experiment; original experiment `ColdGuard-Spoilage-Risk` (id=1) is untouched.

| Run | Run ID | Source model run | Status | Contents |
| --- | --- | --- | --- | --- |
| `eval_rf_20261223_023946` | `8834c9e48e814cd492bc2572909bf3c7` | `5feb37b7ce0047929f745b7d1f8babcb` (RF) | FINISHED | 17 metrics (accuracy, roc_auc, pr_auc, macro/weighted F1, per-class P/R/F1/support, confusion counts) + params (dataset_version=synthetic_v2, split_strategy, eval_script) + `eval_report/` artifact |
| `eval_gbt_20261223_023946` | `0ddd2b9505c04506b3912f357de410a6` | `2364c27ed31845fda665a8bca9c053f2` (GBT) | FINISHED | same schema |

Evaluation reports on disk: `coldguard_stage/lakehouse/_tmp/ml_eval/eval_20261223_023946/eval_report.json` (full) and `eval_20261223_023533` (verify-only).

**Note:** `spark-jupyter` has no `mlflow` package; eval metrics were logged by running the MLflow client inside the `cg-mlflow` container (`docker exec -i cg-mlflow python`) against `http://localhost:5000`. Reproduce via `spark-jobs/ml/evaluate_preserved_models.py` for metrics, then log with an mlflow-enabled client.
