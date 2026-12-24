# ColdGuard AI — Matrice de couverture des exigences & readiness vidéo

> Référence : « Cahier des charges – Projet Processus Décisionnel BigData »
> (EMSI, 2 pages — `cdc projet Processus Decisionnel BigData (1).pdf`).
> Date d'audit : 2026-12-23. Statut : documentation + inspection runtime
> en lecture seule ; aucun service redémarré.

## 1. Matrice exigences → implémentation → démonstration

| # | Exigence du cahier des charges | Implémentation vérifiée | Comment le démontrer | Live ? | Statut |
|---|---|---|---|---|---|
| E1 | **Ingestion** : flux via Kafka Connect, Debezium ou NiFi ; ≥1 source flux ou CDC | Debezium `colduard-postgres-connector` (Connect REST :8083) → topics `coldguard_cdc.public.*` ; streaming Spark lit `coldguard.test.iot.demo` | Kafka-UI :8085, `docker exec cg-connect curl …/connectors`, `run_demo.sh` | Oui (si pile up) | ✅ Vérifié précédemment ; config inspectée |
| E2 | **Lakehouse** : Delta Lake (ou Iceberg), couches Bronze/Silver/Gold | `lakehouse/{bronze,silver,gold}` Delta ; `_tmp/demo_stream` isolé | `run_demo.sh` compteurs + `delta_table_stats.py` | Oui | ✅ Vérifié (démo 6/1/4 rejouable) |
| E3 | **Qualité** : Great Expectations sur entrée Silver | GX 1.25.0 `gx_silver_gate.py`, 13 attendues | `audits/gx_silver_report.json` ou relance spark-submit | Partiel (Spark lourd) | ✅ 13/13 vérifié |
| E4 | **Analytics** : cube analytique Spark SQL ou équivalent | `gold_build` + `run_gold_kpis.py` → 10 KPIs | `audits/kpi_report_latest.json`, dashboard | Oui (lecture) | ✅ Vérifié |
| E5 | **ML** : ≥1 modèle Spark MLlib + feature engineering | `RandomForestClassifier_v2`, `GBTClassifier_v2` sur `synthetic_v2` (600 envois) | `audits/ml_eval_report_20261223.json`, `docs/ML_MODEL_REPORT.md` | Non (pas de réentraînement) | ✅ Vérifié, limites honnêtes |
| E6 | **MLOps** : DAG Airflow + suivi MLflow | `coldguard_lambda_pipeline` (**paused**) + `coldguard_demo_pipeline` ; broker allowlisté ; MLflow exp 1 & 2 | Airflow UI :8088, MLflow :5000 | Partiel (demo DAG seulement) | ⚠️ Chaîne E2E non validée — limite documentée |
| E7 | **Restitution** : dashboard métier (Superset ou équivalent) | `dashboards/business_dashboard.html` (équivalent custom, données réelles du rapport KPI) | Navigateur, fichier local | Oui | ✅ Vérifié |
| E8 | **Monitoring** : Grafana temps réel | `cg-grafana` :3000, 4 datasources, dashboard `coldguard-platform` | Grafana UI | Oui | ✅ Vérifié ; panneau KPI = béquille :8090 documentée |
| E9 | **Gouvernance** : catalogue métadonnées, sécurité, RGPD | `catalog/DATA_CATALOG.md` + `data_catalog.json` (12 datasets, lignage) ; `docs/SECURITY_RGPD.md` ; exclusion `drivers` du CDC | Fichiers + Kafka topics | Oui (statique) | ⚠️ Partiel : catalogue = snapshot, pas de chiffrement/rétention |
| E10 | Livrable : dépôt Git + README + docker-compose + générateur | `README.md` (339 l.), `docker-compose.yml`, `data-generator/` | `git` — **aucun dépôt initialisé** | — | ⚠️ Pas de repo Git (à initialiser avant remise si exigé) |
| E11 | Livrable : rapport technique 15–20 p. | `docs/latex/ColdGuard_AI_Rapport.pdf` — **42 p.** | PDF | — | ⚠️ Dépasse la fourchette (documented) |
| E12 | Livrable : support 10–15 diapositives | `docs/PRESENTATION.md` — 14 slides | — | — | ✅ Conforme |
| E13 | Livrable : démo live chaîne complète | Scènes 1–12 du script vidéo + `DEMO_RUNBOOK.md` | Enregistrement | Oui | ⚠️ Composant par composant ; pas E2E production |
| E14 | Livrable : fiche contribution individuelle | `docs/latex/fiche_repartition.pdf` + `annex_contributions` (Appendix B) | PDF | — | ⚠️ Proposition en attente de validation signatures |
| E15 | Architecture justifiée Lambda/Kappa + médaillon + limites | `ch03_lambda.tex`, `ch04_architecture.tex`, rapport §archi | Rapport + Scène 1 | — | ✅ Documenté |

Légende : ✅ conforme · ⚠️ conforme avec réserve documentée · ❌ non couvert (aucun).

## 2. Runtime readiness (inspecté 2026-12-23, lecture seule)

| Service | État | Requis pour la vidéo | Action avant enregistrement |
|---|---|---|---|
| cg-postgres | Exited (255) | Scène 3 (CDC) | `docker compose --profile airflow up -d` |
| cg-kafka | Exited (255) | Scènes 3–4 | idem |
| cg-connect | Exited (255) | Scène 3 | idem |
| cg-kafka-ui | Exited (255) | Scène 3 (optionnel) | idem |
| cg-mlflow | Exited (255) | Scène 8 | idem |
| spark-jupyter | Exited (255) | Scènes 4–5 | `docker start spark-jupyter` |
| cg-airflow-scheduler | Up (unhealthy) | Scène 9 | redeviendra healthy quand deps up |
| cg-airflow-webserver | Up :8088 | Scène 9 | rien |
| cg-grafana | Up :3000 | Scène 10 | rien |

**Blocant principal : 6 conteneurs arrêtés (Exited 255, restart Docker/WSL).**
Récupération en une commande documentée ; aucune donnée touchée.

## 3. Blockers & risques d'enregistrement

| Bloquant | Impact | Mitigation |
|---|---|---|
| 6 conteneurs Exited | Scènes 3,4,5,8 impossible en live | Pré-vol §1 ; fallbacks documentés par scène |
| Spark jobs ~3 min chacun | Durée totale | Pré-enregistrer les audits JSON ; lancer `run_demo.sh` tôt |
| Réseau spark↔kafka manuel | `run_demo.sh` peut échouer si lien rompu | Vérifier `docker network connect` si échec ; fallback `--counts` |
| Pas de repo Git | Livrable E10 partiel | `git init` + commit avant remise (hors scope vidéo) |
| Rapport 42 p. > 20 p. exigées | Écart cahier des charges | Assume + justifié (profondeur vérifiée) ; à assumer oralement |
| Fiche contribution non signée | E14 | Faire signer avant soutenance |
| ML rappel ~0,45 | Crédibilité ML | Présenter honnêtement : ranking, pas alerte |
| Aucun E2E production | Scène 9 | Le dire explicitement — limite assumée |

## 4. Durée recommandée

- **Vidéo : 15–18 min** (scènes ≈ 14 min + intro/outro).
- Si contrainte de temps : version **10 min** = scènes 0,1,2,4,6,7,8,9,12
  (saute 3,5,10,11 en fallback statique).

## 5. Commandes sûres (résumé — détails dans VIDEO_DEMO_SCRIPT.md)

```bash
docker compose --profile airflow up -d && docker start spark-jupyter
docker ps                                                       # health
docker exec cg-airflow-scheduler airflow dags list-import-errors # doit être vide
bash scripts/demo/run_demo.sh                                   # live isolé
cat audits/kpi_report_latest.json audits/gx_silver_report.json audits/ml_eval_report_20261223.json
python -m http.server 8090 --directory audits                   # panneau KPI Grafana
```

**Jamais :** `docker compose down -v`, unpause/trigger de
`coldguard_lambda_pipeline`, réentraînement ML, écriture hors
`coldguard.test.*`/`_tmp`/`checkpoints/demo_stream`.
