# ColdGuard AI — Comparaison avec le cahier des charges
## « Projet Processus Décisionnel BigData » (EMSI)

> Référence : `cdc projet Processus Decisionnel BigData (1).pdf` (2 pages).
> Projet : plateforme décisionnelle Big Data pour la surveillance de la
> chaîne du froid. État au 2026-12-24. Statuts : ✅ conforme ·
> ⚠️ conforme avec réserve · ❌ non conforme.

---

## 1. Volets fonctionnels exigés (section 1 du cahier)

| Exigence | Implémentation ColdGuard AI | Preuve / artefact | Démo | Statut |
|---|---|---|---|---|
| **Ingestion** — flux via Kafka Connect, Debezium ou NiFi ; ≥1 source flux ou CDC | Debezium `coldguard-postgres-connector` (Kafka Connect) sur PostgreSQL ; topic IoT `coldguard.iot.telemetry` + topic de test `coldguard.test.iot.demo` | `connect-config/postgres-cdc.json`, connector RUNNING vérifié le 2026-12-23 | Kafka-UI :8085, `docker exec cg-connect curl …/connectors` | ✅ |
| **Lakehouse + qualité** — Delta Lake (ou Iceberg) + Great Expectations | Delta Lake 4.0 ; médaillon Bronze/Silver/Gold ; GX 1.25.0 `gx_silver_gate.py` (13 attendues, 13 réussies) + classifieur qualité custom (17 motifs de rejet) | `lakehouse/`, `audits/gx_silver_report.json` | `run_demo.sh` (bronze=6/silver=1/quarantine=4) | ✅ |
| **Analytics** — cube analytique Spark SQL ou équivalent | Spark SQL sur tables Gold ; 10 KPIs (`run_gold_kpis.py`, régénéré live 2026-12-23 21:42 UTC) | `audits/kpi_report_latest.json` | Dashboard + JSON | ✅ |
| **Machine Learning** — ≥1 modèle Spark MLlib + feature engineering | `RandomForestClassifier_v2` + `GBTClassifier_v2` (MLlib) sur `synthetic_v2` (600 envois), feature engineering (excursion rate, anomalies, géohash…), split par hash sans fuite | `audits/ml_eval_report_20261223.json`, `docs/ML_MODEL_REPORT.md` | MLflow :5000 + JSON | ✅ (limites : données synthétiques, rappel ~0,41–0,46) |
| **MLOps** — DAG Airflow + suivi MLflow | DAG `coldguard_lambda_pipeline` (**paused**) + `coldguard_demo_pipeline` ; broker à allowlist, verrou single-flight, audit ; MLflow 2 expériences, runs préservés | `airflow/dags/`, `airflow/bridge/spark_submit_broker.py`, exp 1 & 2 | Airflow UI :8088, MLflow :5000 | ⚠️ Orchestration réelle ; **chaîne E2E jamais exécutée** (DAG prod en pause par conception) |
| **Restitution** — dashboard métier (Superset ou équivalent) + monitoring Grafana | `dashboards/business_dashboard.html` (équivalent custom, consomme le rapport KPI réel) ; Grafana 11.3, 4 datasources, dashboard `coldguard-platform` | `dashboards/`, `monitoring/grafana/` | Navigateur + :3000 | ✅ (Grafana KPI panel = serveur statique local, béquille documentée) |
| **Gouvernance** — catalogue métadonnées, sécurité, RGPD | `catalog/DATA_CATALOG.md` + `data_catalog.json` (12 datasets, schémas, lignage) ; `docs/SECURITY_RGPD.md` ; exclusion `drivers` (PII) du CDC actif | `catalog/`, `docs/SECURITY_RGPD.md`, topic résiduel `coldguard_cdc.public.drivers` documenté | Fichiers | ⚠️ Catalogue = snapshot daté ; chiffrement/rétention absents ; conformité RGPD **partielle** |

## 2. Architecture imposée (§3)

| Exigence | ColdGuard AI | Statut |
|---|---|---|
| Choix Lambda **ou** Kappa justifié | **Lambda** choisi : fort historique CDC (batch) + besoin de faible latence IoT (speed), fusion en couche service ; alternative Kappa écartée (rejeu Kafka coûteux pour l'historique relationnel) | ✅ `ch03_lambda.tex` |
| Médaillon Bronze/Silver/Gold sur Delta | Bronze = raw Kafka/CDC sans perte + horodatage ; Silver = nettoyé/dédupliqué/typé, GX à l'entrée ; Gold = tables métier (dims + faits + risque) | ✅ |
| Schéma d'architecture + justification + limites dans le rapport | `docs/latex` chapitres 3–4 + `docs/ARCHITECTURE_DIAGRAM.md` ; limites explicites (pas d'exactly-once universel, réconciliation partielle) | ✅ |
| Démontrer les deux chemins + réconciliation (si Lambda) | Batch : `build_gold_batch.py` ; Speed : `stream_telemetry.py` foreachBatch ; `reconcile_lambda.py` avec précédence explicite ; tests idempotence `*_idem_test` | ⚠️ Réconciliation testée sur scénarios isolés, pas en continu |

## 3. Livrables finaux (§4)

| Livrable exigé | État | Statut |
|---|---|---|
| Dépôt Git avec README, docker-compose, jeu de données/générateur | README (339 l.) + `docker-compose.yml` + `data-generator/` présents ; **mais aucun dépôt Git initialisé** (`fatal: not a git repository`) | ⚠️ |
| Rapport technique 15–20 pages : problématique, archi/justification, choix techniques, résultats ML, gouvernance/RGPD, limites | `ColdGuard_AI_Rapport.pdf` = **42 pages** — couvre tous les sujets exigés mais **dépasse la fourchette** | ⚠️ |
| Support de soutenance 10–15 diapositives | `docs/PRESENTATION.md` = 14 slides | ✅ |
| Démonstration en direct de la chaîne complète, ingestion → dashboard | Scénario prêt (`VIDEO_DEMO_SCRIPT.md`, 15–18 min) ; composant par composant vérifié ; **pas de run E2E production** | ⚠️ |
| Fiche de contribution individuelle | `fiche_repartition.pdf` + Annexe B du rapport — **proposition en attente de signatures** | ⚠️ |

## 4. Critères implicites du sujet (§2)

| Critère | État |
|---|---|
| Données réelles ou réalistes, volume justifiant le distribué | Données **synthétiques réalistes** (600 envois, 72 événements télémétrie) — volume modeste, ne justifie pas réellement le distribué ; assumé commeAcademic |
| Dimension batch **et** temps réel | ✅ CDC batch + streaming Kafka |
| Cas ML exploitable Spark MLlib | ✅ 2 classifieurs, métriques + matrices de confusion |
| Faisabilité Docker Compose local | ✅ 9 services, stack vérifiée |
| Sujet distinct des autres groupes | À confirmer — chaîne du froid/ioT (le cahier citait churn/fraude/maintenance/recommandation/IOT ; « suivi IoT » est explicitement cité comme exemple) |

## 5. Synthèse

- ** Conforme sans réserve :** ingestion Debezium, lakehouse Delta + GX,
  analytique SQL/KPIs, MLlib, dashboard, Grafana, justification Lambda,
  support de soutenance.
- ** Réserves à assumer oralement :** pas de dépôt Git, rapport 42 p.
  (>20), RGPD partiel, catalogue = snapshot, ML sur données synthétiques
  avec rappel modéré, orchestration non validée E2E, fiche contribution
  non signée.
- ** Aucun ❌ franc :** tous les volets du cahier sont couverts par au
  moins une implémentation vérifiable.

## 6. Actions avant remise (par ordre)

1. `git init` + commit initial (livrable §4.1).
2. Faire signer la fiche de répartition (Annexe B).
3. Enregistrer la démo (`VIDEO_DEMO_SCRIPT.md`) — pile déjà restaurée.
4. Préparer la réponse sur l'écart de pagination du rapport.
5. `docker compose --profile airflow up -d && docker start spark-jupyter`
   le jour J si les conteneurs sont retombés (Exited 255 après restart Docker).

---

## 6. Mise à jour — réparation repair_v1 (2026-12-24)

Une seconde chaîne de pipeline **réparée et connectée** a été implémentée
dans `lakehouse/repair_v1/` (chemins versionnés ; tables canoniques seed
intactes) :

| Exigence | Avant | Après repair_v1 | Statut |
|---|---|---|---|
| CDC → Bronze | ❌ aucun consommateur | `consume_cdc_bronze.py` → `repair_v1/bronze/cdc_events` (enveloppe Debezium, ops c/u/d/r, métadonnées topic/partition/offset) — vérifié : événements CDC réels écrits | ✅ (périmètre repair_v1) |
| IoT → Bronze → Silver → Quarantine | ⚠️ uniquement `_tmp` | `colduard.test.iot.repair` → `repair_v1/bronze/iot_telemetry` → `silver_candidate` → **gate GX bloquant** (`gx_promote_gate.py`) → `repair_v1/silver/telemetry_iot` ; rejets en `repair_v1/quarantine` | ✅ |
| GX comme vrai gate | ⚠️ rapport post-hoc | Promotion conditionnée au succès GX ; test négatif : 4 lignes invalides → 0 promues | ✅ |
| Réconciliation Lambda | ⚠️ non câblée | `reconcile_lambda.py` câblé via broker `repair_reconcile` → `repair_v1/reconciled/*` (batch `silver/telemetry` × speed `repair_v1/silver`) | ✅ |
| Gold dérivé (pas seed) | ❌ `materialize_gold_seed.py` | `repair_gold_build.py` → `repair_v1/gold/*` depuis `reconciled/events` + dims CDC réelles (carrier/product/truck — fini les stubs UNKNOWN) | ✅ |
| KPIs sur Gold réparé | — | `run_gold_kpis.py --gold-root repair_v1/gold` → `audits/kpi_report_repair_v1.json` (10/10 OK) | ✅ |
| ML sur Gold réparé | ⚠️ modèle externe | `train_repair_models.py` RF+GBT → MLflow exp `ColdGuard-Repair-v1` (runs `8c052b1d…`, `32fd9fc6…`) ; runs préservés intacts | ✅ (jeu de données petit : 16 train/2 test) |
| Orchestration E2E | ❌ jamais exécutée | DAG `coldguard_repair_pipeline` (12 tâches, paused, déclenchement manuel) via bridge `repair_*` | ⚠️ voir résultat du run |
| Catalogue = réalité physique | ⚠️ lignage fictif | `generate_catalog.py` réécrit : lignage = sources vérifiées physiquement, seed vs pipeline distingués ; 32 datasets | ✅ |
| Dashboard sur KPI réparé | — | `business_dashboard.html` : sélecteur de dataset + indicateur de fraîcheur | ✅ |
| Grafana métriques pipeline | ⚠️ scraping UI | Panneaux 7–10 : tables lakehouse (lignes/version), jobs bridge — `pipeline_metrics_latest.json` | ✅ (snapshot, pas de Prometheus) |

**Inchangé / limites persistantes :** tables canoniques seed toujours en
place (volontairement, comme référence) ; pas de dépôt Git (approbation
requise) ; rapport 42 p. (>20) — variante 15–20 p. à préparer ; fiche
non signée ; secrets DB externalisés via `.env` + Connect env provider (déc. 2026) ; RGPD partiel ;
données synthétiques petite échelle ; DAG prod toujours en pause.
