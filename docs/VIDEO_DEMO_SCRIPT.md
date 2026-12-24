# ColdGuard AI — Script d'enregistrement vidéo (défense académique)

> Objectif : démonstration en direct de la chaîne complète, de l'ingestion
> au dashboard, conformément au cahier des charges « Processus Décisionnel
> BigData ». Ce script couvre **uniquement** la démonstration applicative —
> pas de diaporama.
>
> Règles strictes : ne jamais déclencher le DAG de production
> (`coldguard_lambda_pipeline`), ne jamais réentraîner de modèle, ne jamais
> écrire hors des ressources isolées `coldguard.test.*` / `_tmp`.

## Pré-vol (à faire AVANT l'enregistrement, ~10 min)

```bash
cd C:/Users/HP/Projects/coldguard-ai

# 1. Démarrer la pile (récupération documentée dans DEMO_RUNBOOK §3)
docker compose --profile airflow up -d
docker start spark-jupyter
docker compose --profile monitoring up -d grafana   # si besoin

# 2. Vérifier l'état — tout doit être Up/healthy
docker ps --format "table {{.Names}}\t{{.Status}}"
docker exec cg-airflow-scheduler airflow dags list-import-errors   # doit être vide
curl -s localhost:5000/api/2.0/mlflow/experiments/search -X POST -H "Content-Type: application/json" -d '{"max_results":10}' | head -c 300
curl -s -o /dev/null -w "%{http_code}" localhost:3000/api/health     # 200
curl -s -o /dev/null -w "%{http_code}" localhost:8088/health         # 200

# 3. Navigateur — onglets à préparer (dans cet ordre)
#    a) dashboards/business_dashboard.html        (double-clic fichier local)
#    b) http://localhost:8085                      (Kafka-UI)
#    c) http://localhost:5000                      (MLflow)
#    d) http://localhost:3000                      (Grafana, admin/admin)
#    e) http://localhost:8088                      (Airflow UI)
#    f) catalog/DATA_CATALOG.md                   (éditeur/aperçu)
#    g) audits/gx_silver_report.json + audits/kpi_report_latest.json + audits/ml_eval_report_20261223.json
#    h) docs/ARCHITECTURE_DIAGRAM.md (aperçu Mermaid) — optionnel

# 4. Terminal prêt : bash scripts/demo/run_demo.sh sous la main
```

Durée totale recommandée : **15–18 min** (scènes 1–12 ≈ 14 min + intro/outro).

---

## Scène 0 — Introduction (30 s)

- **Écran :** titre du projet (carte blanche ou 1ʳᵉ page du rapport PDF).
- **Narration FR :** « Bonjour. ColdGuard AI est une plateforme
  décisionnelle Big Data pour la surveillance de la chaîne du froid :
  capteurs IoT, événements métier, qualité des données, indicateurs,
  modèles ML et orchestration — de l'ingestion au dashboard. »
- **Fallback :** aucun.

## Scène 1 — Problème métier & architecture Lambda (1 min 30)

- **Écran :** `docs/ARCHITECTURE_DIAGRAM.md` (schéma Mermaid) ou la
  figure du rapport (Chapitre 4).
- **À montrer :** double chemin batch (CDC Postgres → Kafka) + speed
  (IoT → Kafka → streaming), fusion en couche service ; médaillon
  Bronze/Silver/Gold.
- **Narration FR :** « Le cas métier : suivre des expéditions
  thermosensibles. On a choisi une architecture Lambda justifiée par un
  fort historique CDC et un besoin de faible latence sur les capteurs —
  avec réconciliation explicite entre les deux chemins. »
- **Fallback :** figure TikZ du rapport PDF (page architecture).

## Scène 2 — Dashboard métier principal (1 min)

- **Écran :** `dashboards/business_dashboard.html` dans le navigateur.
- **Attendu :** KPIs chargés depuis `kpi_report_latest.json` (10 KPIs),
  bandeau « données synthétiques / démonstration » visible.
- **Narration FR :** « Voici le dashboard décisionnel : taux
  d'excursions de température, humidité, événements manquants, envois à
  risque. Ce sont des résultats réels produits par la couche Gold —
  pas des maquettes. »
- **Fallback :** si le JSON ne charge pas, utiliser le sélecteur de
  fichier du dashboard et choisir `audits/kpi_report_latest.json`.

## Scène 3 — Ingestion Kafka / Debezium CDC (1 min 30)

- **Commandes (terminal, lecture seule) :**
  ```bash
  docker exec cg-connect curl -s localhost:8083/connectors
  MSYS_NO_PATHCONV=1 docker exec cg-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list | grep colduard
  ```
- **Écran :** http://localhost:8085 (Kafka-UI) — topics `coldguard_cdc.*`.
- **Attendu :** connecteur `coldguard-postgres-connector` RUNNING ; topics
  `coldguard_cdc.public.{carriers,products,trucks,shipments}`.
- **Narration FR :** « Debezium capture le CDC PostgreSQL sur quatre
  tables métier. La table `drivers` — données personnelles — est
  explicitement exclue du CDC actif ; son topic historique subsiste
  comme donnée résiduelle documentée dans notre audit RGPD. »
- **Fallback si connect/kafka arrêtés :** montrer
  `connect-config/postgres-cdc.json` + `docs/SECURITY_RGPD.md`, et
  le préciser à l'oral (« service arrêté, configuration vérifiée »).

## Scène 4 — Spark : Bronze / Silver / Quarantine (3 min — live)

- **Commande :** `bash scripts/demo/run_demo.sh` (~3 min).
- **Écran :** terminal + à la fin, compteurs affichés.
- **Attendu :**
  ```
  bronze     = 6
  silver     = 1   (DEMO-V1 — doublon fusionné, exactement une fois)
  quarantine = 4   (temperature_out_of_bounds, humidity_out_of_range,
                    missing_event_id, malformed_json)
  ```
  Puis la phase « resume » du script : `silver_written=0
  quarantine_written=4` — preuve du rejeu idempotent après un arrêt
  simulé en plein commit.
- **Narration FR :** « J'injecte six événements isolés dans un topic de
  test dédié — pas de données de production. Bronze conserve tout ;
  Silver ne garde que l'événement valide ; les quatre rejets vont en
  quarantaine avec une raison. La phase de reprise montre qu'un kill
  en plein commit ne perd ni ne duplique — validé sur des scénarios
  isolés, pas une garantie exactly-once universelle. »
- **Fallback :** `bash scripts/demo/run_demo.sh --counts` ou les
  journaux/tableaux documentés dans `docs/STREAMING_PIPELINE.md`.

## Scène 5 — Qualité des données : Great Expectations (1 min)

- **Commande (si spark-jupyter up) :**
  ```bash
  docker exec -e PYSPARK_PYTHON=/opt/conda/bin/python \
    -e PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python spark-jupyter \
    bash /home/jovyan/work/coldguard_stage/spark-jobs/bin/spark-submit-coldguard.sh \
    --master local[2] \
    /home/jovyan/work/coldguard_stage/spark-jobs/quality/gx_silver_gate.py \
    --table-path /home/jovyan/work/coldguard_stage/lakehouse/silver/telemetry \
    --report-path /home/jovyan/work/coldguard_stage/audits/gx_silver_report.json
  # attendu : {"status":"ok","success":true,"evaluated":13,"successful":13}
  ```
- **Sinon :** `cat audits/gx_silver_report.json` (résultat vérifié :
  13/13 attendues réussies) + `audits/silver_quality_report.json`.
- **Narration FR :** « Double couche qualité : notre classifieur métier
  met en quarantaine avec motifs ; Great Expectations — la vraie
  librairie, version 1.25 — valide Silver avec 13 attendues, toutes
  réussies. »
- **Fallback :** les deux JSON d'audit.

## Scène 6 — KPIs Gold & analytique Spark SQL (1 min)

- **Écran :** `audits/kpi_report_latest.json` (ou `python -m json.tool`).
- **Attendu :** `kpis_ok: 10` ; KPI_6 `high_risk_rate ≈ 0.4167` ;
  KPI_8 `worst_max_temp = 14.6`.
- **Narration FR :** « La couche Gold produit dix indicateurs : taux
  d'excursions thermiques et d'humidité mesurés, événements manquants,
  requêtes Spark SQL. Distinction importante : ces taux sont des
  *mesures* ; l'étiquette de risque de détérioration est une
  *prédiction* ML — nous ne confondons pas les deux. »
- **Fallback :** `dashboards/kpi_report_latest.json` (snapshot).

## Scène 7 — Modèles ML : Random Forest & GBT (1 min 30)

- **Écran :** `audits/ml_eval_report_20261223.json` +
  `docs/ML_MODEL_REPORT.md`.
- **Attendu :** 106 envois de test, split par hash (aucun chevauchement) ;
  RF acc 0.726 / AUC 0.702 / rappel haut-risque 0.459 ;
  GBT 0.670 / 0.679 / 0.405 ; matrices de confusion affichées.
- **Narration FR :** « Deux classifieurs Spark MLlib — RandomForest et
  GBTClassifier — entraînés sur 600 envois synthétiques, évalués sur un
  split par hash. Les résultats sont honnêtes : rappel ~0,41–0,46 —
  signal de ranking, pas un système d'alerte prêt pour la production.
  Aucune réévaluation ou réentraînement n'a été faite pour cette vidéo. »
- **Fallback :** rapport PDF chapitre 10 ou `docs/ML_MODEL_REPORT.md`.

## Scène 8 — MLflow : suivi d'expériences (1 min)

- **Écran :** http://localhost:5000 — expériences
  `ColdGuard-Spoilage-Risk` (id=1) et `ColdGuard-Spoilage-Risk-Evaluation`
  (id=2) ; ouvrir un run : métriques + artefacts.
- **Attendu :** runs FINISHED préservés, 17 métriques d'évaluation.
- **Narration FR :** « MLflow trace chaque entraînement et évaluation :
  paramètres, métriques, artefacts. Ces runs sont intacts — lecture
  seule pour cette démonstration. »
- **Fallback :** `cat audits/ml_eval_report_20261223.json` +
  `docs/MLFLOW_EXPERIMENTS.md` si :5000 indisponible.

## Scène 9 — Airflow : orchestration (1 min 30)

- **Écran :** http://localhost:8088 — DAGs `coldguard_lambda_pipeline`
  (**paused — ne pas déclencher**) et `coldguard_demo_pipeline`.
- **Commandes (lecture seule) :**
  ```bash
  docker exec cg-airflow-scheduler airflow dags list
  docker exec cg-airflow-scheduler airflow dags list-import-errors
  ```
- **Option live (démo uniquement) :**
  ```bash
  docker exec cg-airflow-scheduler airflow dags unpause coldguard_demo_pipeline
  docker exec cg-airflow-scheduler airflow dags trigger coldguard_demo_pipeline
  ```
  → tasks `validate_inputs → silver_quality → gold_kpis` (jobs
  report-only via le broker allowlisté).
- **Narration FR :** « L'orchestration passe par un broker à liste
  blanche, verrou d'exécution unique et journal d'audit. Le DAG de
  production reste en pause par conception ; seul le DAG de
  démonstration — tâches en lecture/rapport — peut être déclenché.
  La chaîne complète n'a pas été validée de bout en bout : c'est une
  limite assumée. »
- **Fallback :** `airflow/dags/*.py` + `airflow/bridge/spark_submit_broker.py`.

## Scène 10 — Grafana : monitoring temps réel (1 min)

- **Écran :** http://localhost:3000 (admin/admin) → dashboard
  *ColdGuard AI — Platform Monitoring*.
- **Pré-requis panneau KPI :** `python -m http.server 8090 --directory audits`
  depuis la racine du projet (une fois, avant enregistrement).
- **Attendu :** panneaux Kafka/Spark/Airflow provisionnés ; sources de
  données configurées (Postgres, Prometheus, Airflow interne :8080).
- **Narration FR :** « Grafana centralise le monitoring : état des
  brokers, jobs Spark, DAG Airflow. Le panneau KPI lit le rapport
  d'audit — le serveur statique local est une béquille académique,
  documentée comme telle. »
- **Fallback :** panneau sans données KPI + explication orale.

## Scène 11 — Gouvernance : catalogue, sécurité RGPD (1 min)

- **Écran :** `catalog/DATA_CATALOG.md` (12 datasets, schémas,
  lignage) + `docs/SECURITY_RGPD.md` (exclusion drivers, topic
  résiduel, écarts restants).
- **Narration FR :** « Gouvernance : catalogue de métadonnées généré
  (snapshot daté), audit RGPD partiel — exclusion des données
  personnelles du CDC actif, chiffrement et rétention non implémentés,
  risques résiduels documentés honnêtement. »
- **Fallback :** `catalog/data_catalog.json`.

## Scène 12 — Conclusion (30 s)

- **Écran :** page de conclusion du rapport ou dashboard.
- **Narration FR :** « En résumé : plateforme Lambda bout-en-bout
  démontrée composant par composant sur un périmètre académique isolé —
  ingestion CDC, lakehouse Delta, qualité, KPIs, ML, orchestration,
  visualisation, gouvernance. Données synthétiques, pas de validation
  production, limites documentées. Merci. »
- **Fallback :** aucun.

---

## Vérifications post-enregistrement

- `docker ps` — aucun conteneur ne doit avoir été modifié ; les écritures
  live sont limitées à `coldguard.test.iot.demo`, `_tmp/demo_stream/*`,
  `checkpoints/demo_stream` et au rapport JSON KPI.
- `cat audits/kpi_report_latest.json` — timestamp cohérent avec la prise.
- Les écritures live vont dans l'arbre **stage**
  (`coldguard_stage/lakehouse/_tmp/demo_stream/*`,
  `coldguard_stage/checkpoints/demo_stream`, topic
  `coldguard.test.iot.demo`) — jamais dans les tables de production.
- Manifest SHA-256 lakehouse : `python
  C:/Users/HP/Downloads/work/coldguard_stage/lakehouse/_tmp/verify_manifest.py`
  (attendu : fichiers de production inchangés ; seules les tables
  `_tmp/demo_stream` sont autorisées à croître).

## Scène 11 (optionnelle, pipeline réparé) — repair_v1 E2E (~4 min)

Montre la chaîne **réparée et connectée** — alternative à la démo
composant-par-composant si le temps le permet.

1. Airflow UI :8088 → `coldguard_repair_pipeline` → onglet *Graph* :
   12 tâches `validate_inputs → … → mlflow_log`, expliquer que tout
   passe par le bridge allowlisté vers `spark-submit`.
2. Lancer : `docker exec cg-airflow-scheduler airflow dags trigger
   coldguard_repair_pipeline` — suivre les états passer au vert
   (~15–25 min ; peut être pré-enregistré si le direct est trop long).
3. Preuves à l'écran :
   - `lakehouse/repair_v1/bronze/cdc_events` — vrais événements CDC
     Debezium (payload JSON visible).
   - `audits/gx_promote_repair_v1.json` — gate GX bloquant.
   - `audits/kpi_report_repair_v1.json` — 10 KPIs sur Gold réparé.
   - `dashboards/business_dashboard.html` → sélecteur « Repair v1 » +
     bandeau de fraîcheur.
   - MLflow :5000 → expérience `ColdGuard-Repair-v1` → runs RF/GBT.
   - Grafana :3000 → panneaux 7–10 (tables, versions Delta, jobs bridge).
4. Conclusion : « deux mondes coexistent — les tables canoniques seed
   (référence) et la chaîne repair_v1 qui montre le flux réel
   ingestion→Gold. Les deux sont documentés honnêtement dans le
   catalogue et le rapport. »
