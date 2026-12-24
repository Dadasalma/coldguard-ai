"""Canonical path configuration for the ColdGuard repair_v1 pipeline.

All repaired-pipeline outputs go under ``lakehouse/repair_v1/`` inside the
Spark stage tree. Existing canonical tables (``lakehouse/silver``,
``lakehouse/gold``, ``lakehouse/_tmp``) are NEVER written by repair jobs —
they remain immutable reference snapshots.

Single source of truth: import these constants instead of hardcoding paths.
"""

from __future__ import annotations

import os

STAGE_ROOT = os.getenv("COLDGUARD_STAGE_ROOT", "/home/jovyan/work/coldguard_stage")
REPAIR_ROOT = f"{STAGE_ROOT}/lakehouse/repair_v1"

# Ingestion -> Bronze (raw, append-only, immutable once committed)
CDC_BRONZE = f"{REPAIR_ROOT}/bronze/cdc_events"
IOT_BRONZE = f"{REPAIR_ROOT}/bronze/iot_telemetry"

# Silver candidate = streaming output BEFORE the GX promotion gate.
# Only rows that pass Great Expectations are promoted to SILVER_IOT.
SILVER_CANDIDATE_IOT = f"{REPAIR_ROOT}/silver_candidate/telemetry_iot"
SILVER_IOT = f"{REPAIR_ROOT}/silver/telemetry_iot"
QUARANTINE_IOT = f"{REPAIR_ROOT}/quarantine/telemetry_iot"

# Batch side derived from CDC business tables (latest-state dimensions
# plus shipment dimension) — produced by cdc_bronze -> batch_dims job.
SILVER_BATCH_DIR = f"{REPAIR_ROOT}/silver_batch"

# Lambda reconciliation outputs (batch history x speed stream)
RECONCILED_DIR = f"{REPAIR_ROOT}/reconciled"
RECONCILED_EVENTS = f"{RECONCILED_DIR}/events"
RECONCILED_SHIPMENTS = f"{RECONCILED_DIR}/shipments"
RECONCILED_QUARANTINE = f"{RECONCILED_DIR}/quarantine"

# Versioned Gold built exclusively from repair_v1 inputs
GOLD_DIR = f"{REPAIR_ROOT}/gold"
GOLD_FACT_TELEMETRY = f"{GOLD_DIR}/fact_telemetry"
GOLD_FACT_SHIPMENTS = f"{GOLD_DIR}/fact_shipments"
GOLD_FACT_SPOILAGE_RISK = f"{GOLD_DIR}/fact_spoilage_risk"
GOLD_DIM_CARRIER = f"{GOLD_DIR}/dim_carrier"
GOLD_DIM_PRODUCT = f"{GOLD_DIR}/dim_product"
GOLD_DIM_TRUCK = f"{GOLD_DIR}/dim_truck"
GOLD_DIM_DATE = f"{GOLD_DIR}/dim_date"
GOLD_DIM_GEO_ZONE = f"{GOLD_DIR}/dim_geo_zone"

# ML features + artifacts
ML_FEATURES_PARQUET = f"{REPAIR_ROOT}/ml/fact_spoilage_risk_features.parquet"

# Reports / checkpoints (stage-local, never production)
KPI_REPORT_REPAIR = f"{STAGE_ROOT}/audits/kpi_report_repair_v1.json"
CHECKPOINT_ROOT = f"{STAGE_ROOT}/checkpoints/repair_v1"

# Kafka
# Java-regex topic pattern: business tables ONLY. ``drivers`` (PII) is
# deliberately excluded — its residual CDC topic must never be re-ingested.
CDC_TOPIC_PATTERN = "coldguard_cdc.public.(carriers|products|trucks|shipments)"
CDC_EXCLUDED_TABLES = ("drivers",)
IOT_REPAIR_TOPIC = os.getenv("CG_REPAIR_IOT_TOPIC", "coldguard.test.iot.repair")
CDC_CHECKPOINT = f"{CHECKPOINT_ROOT}/cdc_bronze"
IOT_CHECKPOINT = f"{CHECKPOINT_ROOT}/iot_stream"
GOLD_CHECKPOINT_NOT_USED = None  # batch jobs are idempotent by overwrite on versioned paths
