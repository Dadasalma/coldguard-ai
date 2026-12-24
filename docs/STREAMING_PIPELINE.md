# Canonical Streaming Pipeline — Validation Report

Date: 2026-12-23
Pipeline: `spark-jobs/streaming/bronze_silver_pipeline.py`
(compatibility wrapper: `spark-jobs/streaming/stream_telemetry.py`)

Architecture: `Kafka (coldguard.iot.telemetry) → Bronze Delta → Silver Delta → Quarantine Delta`

## Schema mapping (simulator → canonical)

| Simulator field | Canonical field | Notes |
|---|---|---|
| `event_time` | `event_time` (timestamp) | parsed with timezone; invalid → quarantine |
| `internal_temp_c` | `internal_temp_c` (double) | physical bounds checked |
| `ambient_temp_c` | `ambient_temperature_c` (double) | |
| `humidity_pct` | `humidity_pct` (double) | |
| `speed_kmh` | `speed_kmh` (double) | |
| `event_id`, `truck_id`, `shipment_id`, `latitude`, `longitude`, `door_open`, `compressor_status` | preserved | `door_open` stored as int flag |

Optional fields handled explicitly: `sensor_id`, `geohash_p5` (derived at
precision 5 when absent), `duration_minutes`, `is_thermal_anomaly`, and
legacy aliases (`timestamp`, `temperature`, `humidity`, `speed`) are accepted
only as documented fallbacks — never silently fabricated.

## Bronze layer

- Append-only Delta writes; raw Kafka payload preserved verbatim in
  `raw_payload` plus `topic`, `partition`, `offset`, `kafka_timestamp`,
  `ingested_at`, `source`, `kafka_key`.
- Durable checkpoint per query under
  `checkpoints/<run>/bronze` (commits + offsets + sources).
- `--starting-offsets earliest` used for first ingestion so no historical
  data is silently skipped.

## Silver layer (updated 2026-12-23, P0 fix)

- Bronze → Silver/Quarantine is now a **single `foreachBatch` writer**
  (`medallion_mode=foreachBatch+merge`): each micro-batch is classified with
  the same `_first_reason` rules, then written with **idempotent key-based
  appends** — Silver anti-joins on `event_id`, Quarantine anti-joins on
  `(kafka_partition, kafka_offset)` — followed by Delta `append`.
- **No watermark/`dropDuplicates` state store anymore**: the checkpoint now
  contains only `commits/` + `offsets/` (+ `sources/` for the Kafka source).
  There is no dedup state that can advance ahead of the durable table write.
- Validation → quarantine with explicit `quarantine_reason`
  (e.g. `malformed_json`, `missing_*`, `temperature_out_of_bounds`,
  `humidity_out_of_range`, `event_time_in_future`).
- `excursion_flag` derived when internal temp exceeds threshold (> 8 °C
  excursion marker).
- First write wins: replayed batches never update existing rows.
- Checkpoint compatibility: the medallion stream uses
  `<checkpoint>/silver_quarantine` (new). Legacy `<checkpoint>/silver` and
  `<checkpoint>/quarantine` dirs from the old two-sink design are abandoned,
  not deleted. `--silver-starting-version` still controls the Bronze Delta
  re-scan start; reprocessing is safe because writes are idempotent.
- Test hook: `--test-fail-quarantine-merge` raises once after the first
  Silver write and before the first Quarantine write (fault injection for
  recovery tests only; never enable in production).

## Isolated validation evidence (2026-12-23, topic `coldguard.test.iot.phase3c`)

Tables under `lakehouse/_tmp/stream_phase3c/{bronze,silver,quarantine}`,
checkpoint `checkpoints/stream_phase3c`.

| Table | Rows | Checkpoint commits |
|---|---|---|
| bronze | 8 | commits 0–2, offsets 0–2 |
| silver | 4 | commits 0–5, offsets 0–5, dedup state files present |
| quarantine | 3 | commits 0–3, offsets 0–3 |

- Spark UI showed all micro-batch jobs `SUCCEEDED` through batch 5.
- Graceful shutdown via SIGTERM: `SparkContext is stopping with exitCode 0`,
  shutdown hooks completed; post-shutdown counts identical
  (bronze 8 / silver 4 / quarantine 3) — no partial writes.
- Unit transform test (`ops/test_bronze_silver_transform.py`):
  `valid_count 3, quarantine_count 3`, expected rejection reasons.

## Restart / recovery test (2026-12-23, topic `coldguard.test.iot.phase3restart`)

Isolated paths `lakehouse/_tmp/stream_restart/{bronze,silver,quarantine}`,
checkpoint `checkpoints/stream_restart`. 9 Kafka messages total:

- Batch A (5): 2 valid canonical events, 1 in-batch duplicate, 1 missing
  `event_id`, 1 malformed JSON line.
- Batch B (4): 2 new valid events (one with temp 9.5 °C → `excursion_flag=1`),
  1 cross-restart duplicate of `RESTART-A1`, 1 out-of-bounds temp (999 °C).

| Run | Action | bronze | silver | quarantine |
|---|---|---|---|---|
| 1 | ingest A, SIGTERM | 5 | 2 | 2 |
| 2 | ingest B, SIGTERM | 9 | 2 | 3 |
| 3 | resume same checkpoint, SIGTERM | 9 | 2 | 3 |

Verified:

- Bronze Kafka offset checkpoint resumed exactly (`{"0":5}` → `{"0":9}`);
  no re-consumption — bronze stayed at 9 rows.
- Silver/quarantine Delta-source checkpoints resumed at the last committed
  Bronze version (`reservoirVersion` progression observed in logs; run 2
  polled `fromVersion=2`, run 3 committed `reservoirVersion=3`).
- In-batch duplicate (`RESTART-A1` twice) and cross-restart duplicate
  (`RESTART-A1` re-published in batch B) produced **no** duplicate Silver rows.
- Quarantine captured `missing_event_id`, `malformed_json`,
  `temperature_out_of_bounds` correctly.
- Graceful SIGTERM → `SparkContext ... exitCode 0` on every run.

### Known limitation — FIXED 2026-12-23 (P0 remediation)

Run 2 of the old two-sink design was killed while a Silver micro-batch was
mid-commit: the dedup **state store committed** (state version 4) but the
Delta **sink write was aborted**. On replay, `dropDuplicates(["event_id"])`
saw `RESTART-B1`/`RESTART-B2` already in state and dropped them → silent
data loss.

**Fix:** the stateful two-sink design was replaced by a single
`foreachBatch` writer using idempotent key-based appends (see "Silver layer"
above). Verified on isolated topics `coldguard.test.iot.p0fix` /
`coldguard.test.iot.p0fail` (see "P0 failure/recovery evidence" below).

#### P0 failure/recovery evidence (2026-12-23)

Topic `coldguard.test.iot.p0fix`, checkpoint `checkpoints/stream_p0fix`,
paths `lakehouse/_tmp/stream_p0fix/{bronze,silver,quarantine}`.
Bootstrap `kafka:29092` (the `cg-kafka:9092` PLAINTEXT listener advertises
`localhost:9092`, unreachable from other containers — use `kafka:29092`).

| Run | Action | bronze | silver | quarantine |
|---|---|---|---|---|
| 1 | batch A (5 msgs: V1×2 in-batch dup, Q1 temp=999, Q3 missing event_id, malformed), SIGTERM | 5→9* | 1 | 3 |
| 2 | batch B (4 msgs: V2, V1 cross-batch dup, Q2 humidity=150, V3 temp=9.5), SIGTERM | 9 | 3 | 4 |
| 3 | resume same checkpoint, no new msgs, SIGTERM | 9 | 3 | 4 |

*bronze reached 9 after batch B; an earlier run with the wrong bootstrap
(`cg-kafka:9092`, metadata timeout) ingested nothing.

Verified: V1/V2/V3 exactly once in Silver; V1 cross-batch duplicate
excluded by anti-join (`silver_written=2` for batch B); quarantine reasons
`temperature_out_of_bounds`, `missing_event_id`, `malformed_json`,
`humidity_out_of_range`; `excursion_flag=1` on V3; resume produced zero new
writes; checkpoint has no `state/` dir.

Deterministic mid-batch failure (topic `coldguard.test.iot.p0fail`,
`--test-fail-quarantine-merge`): Silver wrote F1/F2, then the injected
failure aborted before Quarantine → bronze=3, silver=2, quarantine=0.
Restart on the same checkpoint replayed the batch:
`silver_written=0 quarantine_written=1` → final silver={F1,F2},
quarantine={F3: temperature_out_of_bounds}. **No event lost, none
duplicated.**

Remaining caveat: the anti-join append reads the target table per batch —
fine at demo scale; for high-volume production a `DeltaTable.merge` (with
`delta-spark` Python client) or foreachBatch+MERGE would scale better.
Exactly-once is *effectively* achieved for this insert-only workload via
idempotent replay, but Spark does not provide a formal EOS guarantee here —
the Lambda reconciliation layer remains the correctness backstop.

## Lambda reconciliation validation (2026-12-23, isolated parquet inputs)

Inputs `lakehouse/_tmp/recon_inputs/{batch_input,speed_input}.parquet`
(3 batch + 5 speed rows, incl. cross-layer duplicate `RECON-E1`, missing
temperature, out-of-bounds 999 °C, empty `event_id`).

```
spark-submit-coldguard.sh --master local[2] \
  spark-jobs/reconciliation/reconcile_lambda.py \
  --batch-format parquet --speed-format parquet \
  --batch-path .../batch_input.parquet --speed-path .../speed_input.parquet \
  [--dry-run | --out-events-path .../events --out-shipments-path .../shipments \
   --out-quarantine-path .../quarantine]
```

Results (dry-run AND two identical write runs → idempotent):

- `LAMBDA_RECONCILED_EVENTS: 4 SHIPMENT_AGGS: 3 QUARANTINED: 3`
- `RECON-E1` resolved to `winning_source=batch`, temperature 4.0
  (batch precedence order=1 beats speed order=2).
- `RECON-E4` (speed-only) → `winning_source=speed`; `SHP-R3` agg shows
  `excursion_event_count=1`.
- Quarantine reasons verified: `missing_temperature`,
  `temperature_out_of_bounds`, `missing_or_null_event_id`.
- Shipment aggregates verified: `SHP-R1` 2 events avg 5.25 °C.
- Outputs written only under `lakehouse/_tmp/recon_out/` (Delta, overwrite
  mode scoped to isolated paths). Production Gold/Silver untouched.

## Gold batch dry-run (broker-equivalent command)

```
build_gold_batch.py --gold-root .../lakehouse/gold --dry-run
→ GOLD_BATCH_COUNTS: {dim_carrier_planned_rows:1,
  dim_product_planned_rows:1, fact_shipments_source_rows:12,
  fact_spoilage_risk_source_rows:12, writes_performed:0}
```

Zero writes performed; production tables untouched.

## Production status

NOT activated. Production `lakehouse/silver/telemetry` (v0) and Gold tables
are untouched; all validation used `_tmp` paths and test topics only.

## Repair v1 streaming path (2026-12-24)

Canonical `_tmp` demo paths are unchanged. The repaired chain uses
isolated resources defined in `spark-jobs/streaming/repair_paths.py`:

- Topic: `colduard.test.iot.repair` (isolated test topic; production
  `coldguard.iot.telemetry` untouched).
- Bronze: `lakehouse/repair_v1/bronze/iot_telemetry`
- Candidate: `lakehouse/repair_v1/silver_candidate/telemetry_iot`
- Quarantine: `lakehouse/repair_v1/quarantine/telemetry_iot`
- Checkpoint: `checkpoints/repair_v1/iot_stream`
- CDC side: `spark-jobs/streaming/consume_cdc_bronze.py` consumes
  `coldguard_cdc.public.*` Debezium topics (schema-wrapped envelopes,
  `$.payload.*` extraction, op types c/u/d/r handled, tombstone-safe)
  into `repair_v1/bronze/cdc_events` with topic/partition/offset,
  source_ts, ingested_at metadata. Dedicated consumer group
  `coldguard-cdc-bronze-repair` — production offsets untouched.
- GX blocking promotion: `gx_promote_gate.py` moves validated candidates
  to `repair_v1/silver/telemetry_iot` (see QUALITY_GATES.md).
- Lambda reconciliation: `reconcile_lambda.py` now wired via broker job
  `repair_reconcile` — batch (`silver/telemetry`) × speed
  (`repair_v1/silver/telemetry_iot`) → `repair_v1/reconciled/*`.
- Gold: `repair_gold_build.py` builds `repair_v1/gold/*` from reconciled
  events + CDC-derived dims (real carrier/product/truck rows, no
  UNKNOWN stubs). KPIs: `run_gold_kpis.py --gold-root .../repair_v1/gold`
  → `audits/kpi_report_repair_v1.json`.
- ML: `train_repair_models.py` trains RF+GBT on repair Gold features,
  logs to MLflow experiment `ColdGuard-Repair-v1` (preserved runs
  untouched). Metrics JSON fallback at
  `audits/ml_repair_train_summary.json`.
- Orchestration: `coldguard_repair_pipeline` DAG (paused, manual) via
  bridge job ids `repair_*`.
