# ColdGuard AI — Architecture Diagram

Render the Mermaid block below with any Mermaid-capable viewer
(GitHub, VS Code "Markdown Preview Mermaid Support", mermaid.live).

```mermaid
flowchart TB
    subgraph SOURCES["Sources de données"]
        PG[(PostgreSQL 16<br/>carriers, products, trucks,<br/>shipments, drivers*)]
        SIM[Simulateur IoT<br/>capteurs température/humidité/GPS]
        PROD[Producteurs IoT<br/>événements télémétrie]
    end

    subgraph KAFKA["Kafka 3.7 + Debezium Connect 2.6"]
        T1[coldguard.iot.telemetry]
        T2[coldguard_cdc.public.*<br/>carriers, products, trucks, shipments]
        T3[coldguard_cdc.public.drivers<br/>EXCLU — PII]
        DEZ[Debezium CDC connector<br/>pgoutput]
    end

    subgraph LAKE["Delta Lake — Medallion (Spark 4.0)"]
        B[Bronze<br/>raw_payload + offsets<br/>append-only]
        S[Silver<br/>typé, validé, dédupliqué<br/>event_id unique]
        Q[(Quarantine<br/>reasons explicites)]
        G[Gold<br/>dims + facts<br/>KPI-ready]
    end

    subgraph QUALITY["Qualité des données"]
        GX[Great Expectations 1.25<br/>13 expectations — silver gate]
        CQ[Custom rule engine<br/>_first_reason + batch gate]
    end

    subgraph COMPUTE["Traitement"]
        STREAM[Streaming<br/>foreachBatch +<br/>appends idempotents]
        BATCH[Batch<br/>build_gold_batch.py]
        LAMBDA[Réconciliation Lambda<br/>reconcile_lambda.py<br/>batch > speed precedence]
        SQL[Spark SQL<br/>gold_analytics.sql<br/>KPI_1..KPI_5]
        KPIS[run_gold_kpis.py<br/>KPI_1..KPI_10]
        MLLIB[Spark MLlib<br/>RandomForest / GBT<br/>8 features]
    end

    subgraph OPS["Orchestration & Serving"]
        AF[Airflow 2.10.4<br/>DAG colduard_lambda_pipeline<br/>PAUSED + broker allowlist]
        MLF[MLflow 2.14.1<br/>exp.1 preserved runs<br/>exp.2 evaluation]
        DASH[Business dashboard<br/>business_dashboard.html<br/>+ kpi_report_latest.json]
        GRAF[Grafana 11.3<br/>Infinity datasources<br/>Spark UI / MLflow / Airflow / KPI]
        CAT[Metadata catalog<br/>catalog/*.json + .md<br/>12 datasets, lineage]
    end

    PG --> DEZ --> T2
    PG -.PII exclu.-> T3
    SIM --> PROD --> T1
    T1 --> STREAM --> B
    T2 --> BATCH --> S
    T1 --> LAMBDA
    B --> STREAM
    STREAM --> CQ --> S
    STREAM --> Q
    CQ --> GX
    S --> BATCH
    S --> SQL
    S --> KPIS
    S --> MLLIB
    LAMBDA --> G
    BATCH --> G
    KPIS --> G
    KPIS --> DASH
    MLLIB --> MLF
    AF -->|spark_submit_broker| COMPUTE
    G --> DASH
    G --> GRAF
    LAKE --> CAT
```

## Lecture

- **Batch path** : PostgreSQL (CDC) + simulateur → Bronze/Silver batch →
  Gold dims/facts → Spark SQL + KPI_1..KPI_10.
- **Streaming path** : `coldguard.iot.telemetry` → Bronze append-only →
  `foreachBatch` classify → Silver/Quarantine via idempotent key-based
  appends (P0 fix — no dedup state store).
- **Speed path** : événements haute fréquence → couche speed →
  `reconcile_lambda.py` fusionne batch/speed avec précédence explicite
  (`winning_source`) et quarantaine les conflits.
- **ML path** : features Gold/Silver → RF + GBT → MLflow (runs préservés +
  évaluation en exp. 2).
- **Serving** : dashboard métier (JSON KPI), Grafana (JSON APIs), catalogue
  de métadonnées généré depuis les `_delta_log`.
- *drivers est exclu du CDC (PII) — voir `docs/SECURITY_RGPD.md`.
