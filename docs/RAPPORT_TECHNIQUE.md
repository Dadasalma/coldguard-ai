# ColdGuard AI — Rapport Technique

**Projet Big Data — EMSI**
*Chaîne du froid connectée : ingestion, qualité, analytique et ML sur télémétrie IoT*

---

## 1. Contexte et problématique

### 1.1 Contexte métier

Les produits pharmaceutiques et agroalimentaires transportés par route
refrigerated (2–8 °C) subissent des dégradations irréversibles dès que la
température sort de la plage autorisée. Un arrêt compresseur de quelques
heures, une porte mal fermée ou un transit estival dans le sud peuvent
rendrent une cargaison entière invendable — avec un coût typique de
50 000 à 500 000 DH par expédition et, pour le pharma, un risque
réglementaire (GDP — Good Distribution Practice).

Le problème n'est pas le manque de capteurs : les camions modernes en
embarquent (température, humidité, géolocalisation, ouverture de porte).
Le problème est que **ces données ne sont pas transformées en décision** :
les fleets supervisors consultent des tableaux de bord statiques, les
alertes arrivent trop tard, et personne ne peut répondre à la question
« quelle expédition a le plus de risque de dégradation à l'arrivée ? ».

### 1.2 Problématique

> Comment concevoir une plateforme Big Data capable d'absorber des flux
de télémétrie à haute fréquence, de garantir leur qualité, de les
reconcilier avec les données batch (manifestes, dimensions), et de
produire des indicateurs et des scores de risque exploitables en temps
quasi réel — le tout orchestré et tracé ?

### 1.3 Objectifs

1. Pipeline **Lambda** : couche batch (autoritaire) + couche streaming
   (temps quasi réel) + couche speed réconciliée.
2. **Lakehouse médallion** Bronze → Silver → Gold sur Delta Lake.
3. **Qualité des données** : gates explicites + Great Expectations réel.
4. **Analytique** : KPI_1..KPI_10 en Spark SQL.
5. **ML** : scoring de risque de dégradation par expédition (Spark MLlib
   + MLflow).
6. **MLOps** : orchestration Airflow, suivi MLflow, dashboards.
7. **Gouvernance** : catalogue de métadonnées, conformité RGPD.

---

## 2. Proposition et architecture

### 2.1 Vue d'ensemble

ColdGuard AI est une plateforme lambda autour d'un lakehouse Delta Lake :

- **Sources** : simulateur IoT (température, humidité, GPS, vitesse,
  porte, compresseur), producteur Kafka `coldguard.iot.telemetry`, et
  PostgreSQL (carriers, products, trucks, shipments — CDC via Debezium).
- **Ingestion** : Kafka 3.7, Debezium Connect 2.6 (pgoutput).
- **Stockage** : Delta Lake 4.0 sur Spark 4.0, trois couches médallion.
- **Traitement** : Spark Structured Streaming (foreachBatch idempotent),
  batch Spark SQL, réconciliation batch/speed.
- **Qualité** : moteur de règles explicite + suite Great Expectations 1.25.
- **Analytique** : `gold_analytics.sql` (KPI_1..KPI_5) + `run_gold_kpis.py`
  (KPI_1..KPI_10) → `audits/kpi_report_latest.json`.
- **ML** : RandomForest et GradientBoosting (Spark MLlib), 8 features,
  MLflow pour le suivi des runs.
- **Serving** : dashboard métier HTML, Grafana 11.3 (plugin Infinity),
  catalogue JSON/Markdown.
- **Orchestration** : Airflow 2.10.4, DAG en pause, broker de soumission
  Spark avec allowlist et journal d'audit.

Le diagramme complet est dans `docs/ARCHITECTURE_DIAGRAM.md`.

### 2.2 Choix structurants

| Choix | Justification |
|---|---|
| Delta Lake | ACID sur fichiers, time travel, schéma évolutif, lecture par Spark SQL/MLlib |
| Kafka | tampon durable entre ingestion et traitement, replay possible |
| Debezium | CDC sans modification du métier, capture les dimensions Postgres |
| Spark Structured Streaming | traitement unifié batch/streaming sur le même code |
| foreachBatch + appends idempotents | garantit l'absence de perte silencieuse après un kill (P0) |
| Great Expectations | attentes déclaratives versionnables sur les données Silver |
| MLflow | registre d'expériences, artefacts de modèles, reproductibilité |
| Airflow | orchestration DAG avec dépendances et reprises |

---

## 3. Architecture Lambda et ses limites

### 3.1 Principe

La Lambda maintient **deux vues** des données :

- **Batch layer** : pipeline batch complet (bronze → silver → gold) qui
  recalcule l'état de référence à partir des sources durables. Fiable,
  rejouable, mais avec une latence de l'ordre de l'horloge batch.
- **Speed layer** : flux temps réel qui produit des vues partielles
  (événements bruts, scores approximatifs) pour la réactivité.
- **Serving layer** : `reconcile_lambda.py` fusionne batch et speed avec
  une **précédence explicite** (`winning_source`, ordre batch > speed) et
  quarantaine les conflits.

### 3.2 Limites assumées

- La réconciliation est **post-hoc** : les vues speed peuvent diverger du
  batch entre deux runs de réconciliation.
- La précédence batch > speed est un choix métier simple ; elle ne gère
  pas les corrections tardives (un événement speed plus récent que le
  batch correspondant est ignoré).
- Pas de Kappa pur : le batch reste la source de vérité — assumé et
  documenté, pas caché.

---

## 4. Ingestion et couches médallion

### 4.1 Ingestion

- **IoT** : producteur console/ simulateur → topic
  `coldguard.iot.telemetry` (1 partition en test, extensible).
- **CDC** : connecteur Debezium `coldguard-postgres-connector` (pgoutput)
  capture `public.carriers|products|trucks|shipments` vers
  `coldguard_cdc.public.*`. **`public.drivers` est exclu** (PII — voir §10).
- Messages de test `k-*-b8fda655` subsistent dans le topic production
  (suppression non autorisée) — identifiables et traités par la
  quarantaine/dédoublonnage.

### 4.2 Bronze

Append-only : payload brut + `topic`, `partition`, `offset`,
`kafka_timestamp`, `ingested_at`, `source`. Jamais modifié — c'est la
source de vérité pour le replay.

### 4.3 Silver

- Parsing JSON → schéma canonique (champs `internal_temp_c`,
  `humidity_pct`, `speed_kmh`, alias legacy acceptés).
- Validation via `_first_reason` : champs requis, bornes physiques,
  timestamps plausibles, flags binaires, geohash.
- Écriture **idempotente** : `foreachBatch` + anti-jointure sur
  `event_id` (Silver) et `(kafka_partition, kafka_offset)` (Quarantine)
  puis append Delta — première écriture gagne.
- Quarantine : chaque rejet porte un `quarantine_reason` explicite et
  `quarantined_at`.

### 4.4 Gold

Dimensions (`dim_carrier`, `dim_product`, `dim_truck`, `dim_date`,
`dim_geo_zone`) + faits (`fact_shipments`, `fact_spoilage_risk`,
`fact_telemetry`). `build_gold_batch.py` est **write-guarded**
(`--allow-production-write` requis) — en démo il tourne en `--dry-run`.

### 4.5 Correctness : le bug P0 (kill-mid-commit)

Le design initial utilisait `withWatermark().dropDuplicates()` : le state
store de déduplication pouvait commiter avant l'écriture Delta, et un kill
dans la fenêtre de commit faisait perdre des événements au replay.
**Fix** : suppression du state store, `foreachBatch` + appends
idempotents. Vérifié sur topics isolés `coldguard.test.iot.p0fix` /
`p0fail` : échec injecté après l'écriture Silver → replay → aucune perte,
aucun doublon (preuves dans `docs/STREAMING_PIPELINE.md`).

---

## 5. Qualité des données et Great Expectations

### 5.1 Double couche

1. **Moteur de règles custom** (`_first_reason` streaming +
   `silver_quality_gate.py` batch) : ~17 raisons de rejet, quarantaine
   avec trace. Fixture : 4 valides / 20 rejetés, toutes raisons couvertes.
2. **Great Expectations 1.25 réel** (`spark-jobs/quality/gx_silver_gate.py`,
   contexte éphémère, datasource pandas filesystem sur les parquet Silver) :
   13 expectations (IDs non nuls/uniques, bornes physiques, domaine des
   flags, timestamps plausibles, cardinalité). **13/13 PASS** sur
   `silver/telemetry` (`audits/gx_silver_report.json`).

### 5.2 Limites

- GX tourne en **report-only** : il ne quarantaine pas lui-même (le gate
  custom le fait).
- Pas de validation d'ordre des événements ni d'intégrité référentielle
  dans le chemin chaud (pas de lookup dimension).
- Les doublons cross-batch sont silencieusement exclus par l'anti-jointure
  (comportement voulu, mais pas de compteur de doublons exposé).

---

## 6. Analytique Spark SQL

- `spark-jobs/sql/gold_analytics.sql` : KPI_1..KPI_5 (volume journalier,
  excursions par camion, risque par zone, distribution du risque,
  humidité par expédition).
- `spark-jobs/analytics/run_gold_kpis.py` : KPI_1..KPI_10 complet,
  rapport JSON `audits/kpi_report_latest.json` — **10/10 OK** à la
  dernière exécution (`kpis_ok:10`).
- Exemples : KPI_6 `high_risk_rate = 0.4167` (5/12 expéditions à haut
  risque), KPI_9 tendance journalière du risque, KPI_10 volume et
  anomalies télémétrie.

---

## 7. Machine Learning

### 7.1 Modèles préservés

| Modèle | Run MLflow | Accuracy | ROC-AUC | Rappel classe à haut risque |
|---|---|---|---|---|
| RandomForest | `5feb37b7ce0047929f745b7d1f8babcb` | 0.726 | 0.702 | **0.459** |
| GradientBoosting | `2364c27ed31845fda665a8bca9c053f2` | 0.670 | 0.679 | **0.405** |

Pipeline identique : `StringIndexer(product_type)` → `Imputer(médiane)` →
`VectorAssembler(8 features)` → classifieur. Features : distance,
humidité, températures moy/max, taux d'excursion, anomalies, durée,
type produit.

### 7.2 Méthodologie

- Dataset `synthetic_v2` (600 expéditions, seed 20261221, labels par
  logit latent) — **entièrement synthétique**.
- Split par hash `shipment_id` 80/20 (494/106), reproductible.
- Évaluation : `evaluate_preserved_models.py` (lecture seule,
  `--verify-only`) → expérience MLflow `ColdGuard-Spoilage-Risk-Evaluation`
  (id=2) avec runs `8834c9e4…`, `0ddd2b95…`. Runs de l'expérience 1
  **intacts** (vérifié par API MLflow).
- Reproductibilité : 4 exécutions → métriques identiques au bit près.

### 7.3 Limites (honnêtes)

- **Rappel haut-risque faible (0.41–0.46)** : RF rate 20/37, GBT 22/37
  expéditions à haut risque → ces modèles sont des **signaux de ranking**,
  pas des alertes opérationnelles.
- Données 100 % synthétiques : pas de labels réels, pas de validation
  temporelle, pas de drift monitoring.
- `spark-jupyter` n'a pas le package `mlflow` : la journalisation passe
  par le conteneur `cg-mlflow`.

---

## 8. Airflow et MLflow

### 8.1 DAG

`coldguard_lambda_pipeline` : `validate_inputs >> silver_quality >>
gold_build >> gold_kpis >> ml_train_evaluate >> mlflow_log`.
**`is_paused=True`, `schedule=None`** — jamais exécuté de bout en bout.
Le broker `spark_submit_broker.py` impose une allowlist, un verrou
single-flight, un polling asynchrone et un audit log ; les jobs non
implémentés retournent 403 `job_disabled`.

| Task | État | Garde-fou |
|---|---|---|
| validate_inputs | OK | lecture seule |
| silver_quality | OK | gate report-only + JSON |
| gold_build | dry-run | `--allow-production-write` requis |
| gold_kpis | OK | lit Gold, écrit JSON rapport |
| ml_train_evaluate | verify-only | aucune écriture MLflow depuis Spark |
| mlflow_log | OK | log via cg-mlflow |

### 8.2 MLflow

Deux expériences : `ColdGuard-Spoilage-Risk` (id=1, runs d'entraînement
préservés, artifacts vérifiés SHA-256) et `ColdGuard-Spoilage-Risk-Evaluation`
(id=2, runs d'évaluation). SQLite + artefacts sur volume `mlflow-data`.

---

## 9. Dashboard, Grafana et catalogue

### 9.1 Dashboard métier

`dashboards/business_dashboard.html` + `kpi_report_latest.json` :
cartes KPI (taux haut-risque, exposition excursion, pire température),
tables par KPI_1..KPI_10, tendance journalière. Bandeau **« SYNTHETIC /
DEMO DATA »** explicite ; valeurs issues du rapport KPI réel (fetch ou
sélecteur de fichier).

### 9.2 Grafana

Conteneur `cg-grafana` (profil compose `monitoring`, port 3000) :
plugin Infinity, 4 datasources JSON (Spark UI :4040, MLflow :5000,
Airflow :8080, rapport KPI via serveur statique :8090), dashboard
`coldguard-platform` provisionné. Limites : Spark UI vide sans job
actif ; pas d'exporter Prometheus → pas de métriques inventées ;
pas de règles d'alerte au-delà des APIs JSON exposées.

### 9.3 Catalogue de métadonnées

`spark-jobs/ops/generate_catalog.py` → `catalog/data_catalog.json` +
`DATA_CATALOG.md` : 12 datasets (couche, owner, schéma, partitions,
fichiers, lineage table-level). **Non implémenté** : serveur de
catalogue (OpenMetadata/Amundsen), lineage colonne.

---

## 10. Sécurité et RGPD

Audit complet dans `docs/SECURITY_RGPD.md` :

- **PII identifiée** : `drivers.full_name`, `phone`, `cin_number`.
- **Corrigé** : connecteur Debezium exclut désormais `public.drivers`
  (avant : PII → topic `coldguard_cdc.public.drivers`).
- **Vérifié** : aucun champ PII dans les schémas Silver/Gold ni dans les
  8 features ML ; prédictions = `shipment_id` + score.
- **Résiduel** : messages historiques du topic drivers persistent
  (suppression non autorisée) ; `pseudonymize.py` (HMAC) non câblé ;
  pas de jobs de rétention/effacement ; Grafana `admin/admin` par défaut ;
  aucune auth sur Spark UI/Kafka-UI/MLflow ; pas de DPIA.

---

## 11. Résultats, limites et conclusion

### 11.1 Résultats vérifiés

| Domaine | Résultat |
|---|---|
| Streaming P0 (kill-mid-commit) | **Corrigé et prouvé** sur topics isolés — aucune perte/doublon après échec injecté + replay |
| Qualité | 13/13 expectations GX sur Silver ; quarantaine traçable |
| KPI | 10/10 calculés, rapport JSON reproductible |
| ML | métriques reproduites à l'identique sur 4 runs ; eval runs MLflow tracés |
| Tests | `pytest` : 22 passed, 1 skipped (kafka_live gardé) |
| Assets protégés | manifeste SHA-256 lakehouse : 124/124 inchangés |

### 11.2 Limites majeures

1. Données 100 % synthétiques — aucune validation sur données réelles.
2. Rappel haut-risque ML insuffisant pour l'alerte opérationnelle.
3. DAG jamais exécuté de bout en bout ; activation production non faite.
4. Catalogue = snapshot généré, pas un service de catalogue.
5. RGPD : PII historique dans Kafka, pas de rétention/effacement.
6. Monitoring = APIs JSON exposées, pas de stack Prometheus/Grafana
   temps réel complète.

### 11.3 Conclusion

ColdGuard AI démontre une chaîne complète Bronze→Silver→Gold→ML→dashboard
sur architecture Lambda, avec une attention particulière portée à la
**correction** (bug P0 de perte silencieuse corrigé et prouvé), à la
**qualité** (vrai Great Expectations + gates custom) et à la
**traçabilité** (MLflow, catalogue, manifestes SHA-256). Les écarts
restants sont documentés honnêtement : le passage en production
exigerait données réelles, retraining, exécution DAG contrôlée et
durcissement RGPD.

---

*Rapport généré le 2026-12-23 — ColdGuard AI, projet académique EMSI Big Data.*
