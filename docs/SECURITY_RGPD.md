# Security & RGPD (GDPR) Audit — ColdGuard AI

Date: 2026-12-23 (Phase 6). Scope: PII propagation Postgres → Kafka/CDC → Bronze → Silver → Gold → ML → dashboards.

## PII inventory (source: `data-generator/init_postgres.sql`)

| Table | PII columns | Risk |
|---|---|---|
| `drivers` | `full_name`, `phone`, `cin_number` (national ID) | HIGH — direct identifiers |
| `carriers`, `products`, `trucks`, `shipments` | none identified (names are company/product labels, not personal data) | LOW |

## Findings & actions

1. **CDC egress (FIXED 2026-12-23)** — Debezium connector `coldguard-postgres-connector`
   previously captured `public.drivers`, streaming `full_name`/`phone`/`cin_number` to
   Kafka topic `coldguard_cdc.public.drivers`. Connector config updated to exclude
   `drivers` (`table.include.list` no longer lists it); connector restarted, status RUNNING.
   **Residual:** messages already published to that topic remain (topic deletion is not
   permitted); downstream consumers must not read it. Recommend a topic-retention review
   before any real-data deployment.
2. **Gold/Silver/Mart layers** — `dim_carrier`, `dim_product`, `dim_truck`, `dim_date`,
   `dim_geo_zone`, `fact_shipments`, `fact_spoilage_risk`, `fact_telemetry` contain **no
   driver PII columns** (verified against Delta `_delta_log` schemas). Telemetry events
   carry `event_id`, `shipment_id`, geo/temperature fields only.
3. **ML features** — spoilage models use 8 numeric/categorical features
   (distance, humidity, avg/max temp, excursion_rate, anomaly_count, duration,
   product_idx). No PII inputs; predictions contain `shipment_id` + score only.
4. **Pseudonymization** — `governance/gdpr/pseudonymize.py` provides HMAC-based
   pseudonymization keyed by `GDPR_HMAC_SECRET`. It is **not wired into the streaming
   pipeline**; `shipment_id`/`event_id` pass through unchanged. For the demo dataset
   (fully synthetic) this is acceptable; for real data, pseudonymize at Silver ingest.
5. **Secrets** — DB credentials via env vars (`AIRFLOW_DB_*`, `SPARK_BRIDGE_TOKEN`);
   `GDPR_HMAC_SECRET` unset (feature dormant). Grafana admin defaults to `admin/admin`
   via env override — **must be changed before any non-local deployment**.
6. **Access control** — no authentication on Spark UI (4040), Kafka-UI (8085),
   MLflow (5000); all bound for local demo. Not suitable for production exposure.
7. **Retention** — no automated retention/erasure jobs; Delta tables and Kafka topics
   retain data indefinitely. RGPD erasure would require table rewrites (not implemented).

## Residual risks (honest)

- `coldguard_cdc.public.drivers` topic still holds historical PII messages.
- `drivers` CDC exclusion means driver dimension is absent from Gold — if business
  KPIs need driver-level analysis, a pseudonymized driver_id bridge is required.
- Simulator/test messages (`k-*-b8fda655` etc.) remain in `coldguard.iot.telemetry`.
- No DPIA, no data-processing records, no breach-notification runbook — documentation gaps.

## Update 2026-12-24 — repair_v1 audit

- `repair_v1` chain inherits the same controls: `drivers` table remains
  excluded from `table.include.list`; no PII enters repair Bronze/Silver
  (CDC dims are carriers/products/trucks/shipments only).
- Secrets externalized for VCS (2026-12-24): `docker-compose.yml` uses
  `${POSTGRES_PASSWORD}` (value only in gitignored `.env`) and
  `connect-config/postgres-cdc.json` uses the Connect env config provider
  `${env:POSTGRES_PASSWORD}` (`CONNECT_CONFIG_PROVIDERS=env` on the
  worker). Applies on next `docker compose up`; the live connector keeps
  its stored config. Residual: `.env` itself must never be committed.
- `repair_metrics_snapshot` / catalog regeneration are read-only.
- MLflow experiment `ColdGuard-Repair-v1` contains no PII (numeric
  features + shipment_id only).

## Update 2026-12-24 (bis) — secret externalization for GitHub push

- `docker-compose.yml`: `POSTGRES_PASSWORD` now references `${POSTGRES_PASSWORD}`
  (value lives only in gitignored `.env`).
- `connect-config/postgres-cdc.json`: `database.password` uses the Kafka
  Connect env config provider `${env:POSTGRES_PASSWORD}`; the connect
  worker enables `CONNECT_CONFIG_PROVIDERS=env`. Requires the env var in
  the connect container (wired in compose).
- Running containers are unaffected until next `docker compose up`;
  the already-created connector keeps its stored config.
