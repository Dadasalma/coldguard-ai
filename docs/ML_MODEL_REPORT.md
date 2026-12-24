# ColdGuard AI — ML Model Evaluation Report

- **Status:** `PARTIAL` (stronger synthetic baseline only; not production-ready)
- **Champion candidate (staging review):** `RandomForestClassifier_v2` (`5feb37b7ce0047929f745b7d1f8babcb`)
- **Dataset:** `synthetic_v2` (`data_origin = synthetic`, 600 shipments, `shipment_id_hash_80_20` → 494 train / 106 test: 69 negative, 37 positive)

| Model | Run ID | Accuracy | Weighted F1 | High-Risk Precision | High-Risk Recall | High-Risk F1 | ROC-AUC | TN / FP / FN / TP |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| RandomForestClassifier_v2 | `5feb37b7ce0047929f745b7d1f8babcb` | 0.7264 | 0.7126 | 0.6538 | 0.4595 | 0.5397 | 0.7015 | 60 / 9 / 20 / 17 |
| GBTClassifier_v2 | `2364c27ed31845fda665a8bca9c053f2` | 0.6698 | 0.6571 | 0.5357 | 0.4054 | 0.4615 | 0.6792 | 56 / 13 / 22 / 15 |

## Limitations & Risks
- Spark `MulticlassClassificationEvaluator(metricName="f1")` reports **weighted F1**, distinct from positive-class (`high_risk_f1`) performance.
- **20 high-risk false negatives** (RF) and **22** (GBT) remain unacceptable for uncalibrated cold-chain spoilage alerting.
- Hash-based shipment splitting prevents ID overlap but does not establish temporal generalization or replace real labeled spoilage data.
- Reload and 5-row inference (`SHP-SYN-0151`..`0155`) verified via `spark-submit` inside `spark-jupyter`.

## Phase 4 — Independent Evaluation of Preserved Models (2026-12-23)

**Evaluator:** `spark-jobs/ml/evaluate_preserved_models.py` (Spark 4.0.0 / PySpark MLlib, `local[2]`, shuffle=4). Read-only: loads preserved `PipelineModel` artifacts, never retrains, never writes to MLflow or production tables. Broker job `ml_train_evaluate` now runs it with `--verify-only`.

**Artifact integrity:** SHA-256 tree comparison of the MLflow artifact store (`mlflow-data/artifacts/1/<run_id>/artifacts/spark_model`) vs local preserved copies (`coldguard_v2/artifacts/*/spark_model`) — 36 files each, **0 missing, 0 content diffs** for both models.

**Dataset/split:** `synthetic_v2` parquet (600 shipments); deterministic `pmod(abs(hash(shipment_id)),100) >= 80` reproduces 494 train / 106 test (69 neg / 37 pos), 0 shipment overlap — asserted at runtime.

**Pipeline audit (both models):** `StringIndexer(product_type→product_idx, handleInvalid=keep)` → `Imputer(median, 7 numeric cols)` → `VectorAssembler(8 features→features)` → classifier. RF: gini, bootstrap; GBT: variance impurity. Feature set: `distance_km, humidity_pct, avg_temp_c, max_temp_c, excursion_rate, anomaly_count, duration_minutes, product_idx`.

**Recomputed metrics on the 106-row test split** (manual computation; deltas vs MLflow-logged metrics all ≤ 1.1e-16 — exact reproduction):

| Model | Accuracy | ROC-AUC | PR-AUC | Macro F1 | Weighted F1 | Class-0 P/R/F1 | Class-1 (high-risk) P/R/F1 | Confusion (l0p0/l0p1/l1p0/l1p1) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| RF `5feb37b7` | 0.7264 | 0.7015 | 0.6345 | 0.6725 | 0.7126 | 0.750 / 0.870 / 0.805 | 0.654 / **0.459** / 0.540 | 60 / 9 / 20 / 17 |
| GBT `2364c27e` | 0.6698 | 0.6792 | 0.6317 | 0.6117 | 0.6571 | 0.718 / 0.812 / 0.762 | 0.536 / **0.405** / 0.462 | 56 / 13 / 22 / 15 |

**Reproducibility:** two independent `spark-submit` runs produced byte-identical metric values; prediction parquet dumps written to isolated `lakehouse/_tmp/ml_eval/eval_*/` only. Reports: `lakehouse/_tmp/ml_eval/eval_20261223_023533` (verify-only) and `eval_20261223_023946` (with predictions).

**Evaluation tracking:** results logged as NEW runs in NEW experiment `ColdGuard-Spoilage-Risk-Evaluation` (id=2): `eval_rf_20261223_023946` (`8834c9e48e814cd492bc2572909bf3c7`), `eval_gbt_20261223_023946` (`0ddd2b9505c04506b3912f357de410a6`). Original experiment `ColdGuard-Spoilage-Risk` (id=1) untouched.

**Limitations (confirmed):**
- **High-risk recall is the dominant weakness**: RF misses 20/37 high-risk shipments (recall 0.459), GBT misses 22/37 (0.405). For spoilage alerting this is the metric that matters most — models are ranking-signal only, not alert-ready.
- Entirely synthetic training/eval data (`synthetic_v2`, latent-logit labels); no real spoilage labels, no temporal split, hash split prevents ID leakage only.
- Test set n=106 (37 positives) → wide confidence intervals; ROC-AUC ~0.68–0.70 is modest.
- `train_spoilage_models.py` (v1, `randomSplit` on `gold/fact_spoilage_risk`) is a different pipeline from the preserved v2 hash-split models — do not confuse run provenance.
- MLflow client is not installed in `spark-jupyter`; evaluation-to-MLflow logging is done via `cg-mlflow` container (mlflow 2.14.1), documented in `docs/MLFLOW_EXPERIMENTS.md`.
