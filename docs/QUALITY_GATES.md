# ColdGuard AI — Quality Gates (Phase 5)

Status: implemented and validated on isolated fixtures + read-only production scan.

## Implementation note — "Great Expectations"

The real `great_expectations` library is **not installed** in any project
environment (`spark-jupyter`, `cg-airflow-scheduler`, host venv). The file
`quality/great_expectations_suite.py` is a hand-rolled expectation engine,
historically used only by unit tests. Phase 5 therefore strengthened the
explicit rule engine rather than introducing an unverifiable GX dependency:

- **Streaming path (inline gate):** `spark-jobs/streaming/bronze_silver_pipeline.py`
  `_first_reason()` classifies every Bronze record; failures go to the
  quarantine Delta stream with an explicit `quarantine_reason`. Valid records
  continue to Silver; `dropDuplicates(["event_id"])` under watermark handles
  cross-batch duplicates.
- **Batch path (gate):** `spark-jobs/ops/silver_quality_gate.py` validates any
  Silver Delta/parquet table, emits a JSON report (counts, per-reason
  histogram, sample event_ids), and optionally writes failing rows to a
  quarantine Delta table via `--quarantine-path` (opt-in only; default is
  report-only, no writes to the input).

## Rule set (first matching reason wins)

| Reason | Rule |
| --- | --- |
| `missing_event_id` / `missing_truck_id` / `missing_shipment_id` | required identifier null or blank |
| `missing_event_time` / `invalid_event_time` | timestamp absent or unparseable (streaming) |
| `missing_temperature` / `missing_humidity` / `missing_coordinates` | required measure absent |
| `temperature_out_of_bounds` / `temperature_out_of_physical_bounds` | outside [-40, 60] °C |
| `humidity_out_of_range` | outside [0, 100] % |
| `latitude_out_of_range` / `longitude_out_of_range` / `coordinates_out_of_range` | geo bounds |
| `speed_out_of_bounds` | speed outside [0, 200] km/h (streaming, when present) |
| `door_open_invalid` | door_open not in {0,1} (streaming, when present) |
| `thermal_anomaly_flag_invalid` | is_thermal_anomaly not in {0,1} (when present) |
| `duration_minutes_out_of_bounds` | outside [0, 10080] min = 7 days (when present) |
| `geohash_invalid` / `geohash_p5_invalid` | bad base32 charset or length (when present) |
| `event_time_implausible_past` / `timestamp_implausible_past` | before 2020-01-01 |
| `event_time_in_future` / `timestamp_in_future` | more than 1 day after ingestion reference (streaming uses `kafka_timestamp`; batch gate uses `ingested_at` or now) |
| `invalid_timestamp` | unparseable timestamp string (python suite) |
| `duplicate_event_id` | event_id occurring >1 time (batch gate flags all copies; stream dedups silently under watermark — see limitations) |
| `malformed_json` | unparseable payload (streaming only) |

Rules added in Phase 5 (previously absent): timestamp plausibility
(past/future), `thermal_anomaly_flag_invalid`, `duration_minutes_out_of_bounds`,
`geohash_invalid`, and batch-level `duplicate_event_id` detection.

## Integration

- Broker job `silver_quality` now runs `silver_quality_gate.py` against
  `lakehouse/silver/telemetry` (Delta, read-only) and writes
  `audits/silver_quality_report.json`. It previously ran a reconciliation
  dry-run under a misleading name — repointed in Phase 5.
- `ml_train_evaluate --verify-only`, `gold_build --dry-run`, DAG paused, and
  `gold_kpis` disabled are unchanged.

## Validation evidence (2026-12-23)

- Fixture run: 24 deterministic rows → 4 valid / 20 quarantined; all 17
  reason types exercised; samples traceable by event_id
  (`lakehouse/_tmp/quality_fixtures/gate_report_fixtures.json`).
- Quarantine write verified: `--quarantine-path` produced a Delta table with
  failing rows + `quarantine_reason` + `quarantined_at`.
- Production scan (read-only): `silver/telemetry` = 72 rows, 0 quarantined,
  success_rate 1.0 (`audits/silver_quality_report.json`).
- Streaming transform regression: `test_bronze_silver_transform.py` still
  yields 3 valid / 3 quarantined with identical reasons.
- Pytest: `22 passed, 1 skipped` (kafka_live guarded).

## Limitations

- Duplicate handling differs by path: streaming silently drops cross-batch
  duplicates via watermark `dropDuplicates` (not quarantined — traceability
  gap, documented); the batch gate flags all copies as `duplicate_event_id`.
- Event *ordering* is not enforced (no per-shipment sequence validation);
  only timestamp plausibility is checked.
- Referential integrity (shipment/truck existence in dimensions) is not
  checked in the streaming path — no dimension lookup in the hot path.
  Batch gold build performs its own joins.
- The python suite (`evaluate_telemetry_batch`) covers the legacy field
  names; the Spark rules cover the canonical pipeline schema. Both encode the
  same thresholds.
- Real Great Expectations validation is now implemented (Phase 6):
  `great_expectations==1.25.0` installed in the `spark-jupyter` conda env;
  `spark-jobs/quality/gx_silver_gate.py` runs a genuine GX 1.x fluent-API
  suite (13 expectations: null/unique IDs, physical ranges, geo hash length,
  anomaly flag domain, plausible timestamps, row-count bounds) against the
  parquet files of a Silver Delta table via an ephemeral context. Verified
  2026-12-23 on `silver/telemetry`: 13/13 expectations pass
  (`audits/gx_silver_report.json`). It is report-only and complements the
  custom gates; it does not quarantine rows itself.

## Repair v1 — Great Expectations as a blocking promotion gate (2026-12-24)

`gx_silver_gate.py` remains report-only on canonical tables. For the
repaired chain, `spark-jobs/quality/gx_promote_gate.py` implements a true
gate:

- Input: `repair_v1/silver_candidate/telemetry_iot` (streaming output,
  pre-commit staging).
- Runs the real GX 1.x fluent suite (same 13 expectations baseline).
- **Blocking semantics:** only validated rows are appended to
  `repair_v1/silver/telemetry_iot` (idempotent anti-join on event_id);
  rejected/failed batches are NOT promoted — raw events remain in
  `repair_v1/bronze/iot_telemetry` and the candidate table.
- Writes an auditable report `audits/gx_promote_repair_v1.json`
  (expectation results + promoted/rejected counts).
- Verified: 36 candidates → 36 promoted, GX success; negative test with
  4 invalid rows → 0 promoted (gate blocks).
