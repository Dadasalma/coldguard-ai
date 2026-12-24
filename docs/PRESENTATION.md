# ColdGuard AI — Présentation

Format : 14 slides — à présenter avec `docs/PRESENTATION.md` (une slide par
section `---`). Durée conseillée : 15–20 min + démo.

---

## Slide 1 — Titre

**ColdGuard AI**
Chaîne du froid connectée : une plateforme Big Data pour la
traçabilité et le scoring de risque des expéditions réfrigérées.

*Projet académique — Big Data / EMSI — 2026*

---

## Slide 2 — Problème

- Produits pharma/agroalimentaires : une excursion thermique = cargaison
  perdue (50k–500k DH).
- Les capteurs existent, mais les données ne deviennent pas des décisions.
- Alertes tardives, pas de score de risque par expédition.

**Question** : comment transformer la télémétrie IoT en pilotage
opérationnel fiable ?

---

## Slide 3 — Objectifs

1. Pipeline **Lambda** batch + streaming + speed réconciliée.
2. Lakehouse **Bronze → Silver → Gold** (Delta Lake).
3. **Qualité** : gates custom + Great Expectations réel.
4. **Analytique** : KPI_1..KPI_10 en Spark SQL.
5. **ML** : score de risque spoilage (Spark MLlib + MLflow).
6. **MLOps** : Airflow + MLflow + dashboards + catalogue.

---

## Slide 4 — Architecture globale

*(voir `docs/ARCHITECTURE_DIAGRAM.md`)*

- Sources : simulateur IoT, Kafka, PostgreSQL (CDC Debezium).
- Lakehouse Delta : Bronze append-only → Silver validé → Gold analytique.
- Traitements : streaming foreachBatch, batch Spark SQL, réconciliation.
- Serving : dashboard métier, Grafana, catalogue JSON.

---

## Slide 5 — Ingestion

- **IoT** : `coldguard.iot.telemetry` — événements capteurs JSON.
- **CDC** : Debezium pgoutput → `coldguard_cdc.public.*`
  (carriers, products, trucks, shipments).
- **RGPD** : table `drivers` (nom, téléphone, CIN) **exclue du CDC**.
- Bronze = payload brut + offsets Kafka, append-only, rejouable.

---

## Slide 6 — Lakehouse médallion

| Couche | Rôle | Garantie |
|---|---|---|
| Bronze | brut + métadonnées Kafka | append-only, source de vérité |
| Silver | typé, validé, dédupliqué | `event_id` unique, quarantaine tracée |
| Gold | dims + faits | Spark SQL / ML-ready |

**Point fort** : bug P0 « kill-mid-commit » (perte silencieuse au replay)
**corrigé** — foreachBatch + appends idempotents, prouvé par tests
(détail : `docs/STREAMING_PIPELINE.md`).

---

## Slide 7 — Qualité des données

- **Moteur custom** : ~17 règles (champs requis, bornes physiques,
  timestamps, flags, geohash) → quarantaine avec `quarantine_reason`.
- **Great Expectations 1.25 réel** : 13 expectations sur Silver →
  **13/13 PASS** (`audits/gx_silver_report.json`).
- Fixtures : 4 valides / 20 rejetés, toutes raisons couvertes.
- Limite : GX en report-only ; pas d'ordre/référentiel dans le hot path.

---

## Slide 8 — Analytique Spark SQL

- `gold_analytics.sql` : KPI_1..KPI_5.
- `run_gold_kpis.py` : **KPI_1..KPI_10** → `kpi_report_latest.json`.
- Exemples : taux d'expéditions à haut risque = **41,7 %** (5/12) ;
  tendance journalière du risque ; exposition température.
- Gold en écriture protégée (`--dry-run` / flag explicite).

---

## Slide 9 — Machine Learning

- **Tâche** : classifier le risque de dégradation par expédition.
- **Modèles** : RandomForest & GradientBoosting (Spark MLlib),
  pipeline StringIndexer → Imputer → VectorAssembler → 8 features.
- **Split** : hash `shipment_id` 80/20 (494/106), seed reproductible.
- **MLflow** : exp. 1 = runs préservés ; exp. 2 = évaluation tracée.
- **Honnêteté** : rappel haut-risque 0,41–0,46 → signal de ranking,
  pas alerte prête ; données synthétiques uniquement.

---

## Slide 10 — MLOps : Airflow + MLflow

- DAG `coldguard_lambda_pipeline` (6 tasks) — **en pause**,
  exécution de bout en bout non réalisée (choix safety).
- Broker Spark : allowlist, single-flight, audit log, 403 `job_disabled`.
- MLflow : expériences, runs, artefacts, métriques comparées
  (reproductibilité bit-à-bit sur 4 exécutions).

---

## Slide 11 — Dashboard & monitoring

- **Dashboard métier** : `business_dashboard.html` lit le rapport KPI
  réel — bandeau « SYNTHETIC / DEMO DATA ».
- **Grafana** : 4 datasources JSON (Spark UI, MLflow, Airflow, KPI),
  dashboard `coldguard-platform` provisionné.
- **Catalogue** : 12 datasets documentés (schéma, owner, lineage
  table-level) — généré depuis les `_delta_log`.

---

## Slide 12 — Gouvernance & RGPD

- PII localisée : `drivers` (nom/téléphone/CIN) → **CDC exclu** (corrigé).
- Vérifié : aucune PII dans Silver/Gold ni dans les features ML.
- Résiduel documenté : topic historique drivers, pas de rétention,
  Grafana creds par défaut, pas d'auth sur UI internes.
- `docs/SECURITY_RGPD.md` + `docs/COMPLIANCE_MATRIX.md`.

---

## Slide 13 — Résultats & limites

**Prouvé** : pipeline Lambda complet, P0 corrigé, 10/10 KPI, GX 13/13,
ML reproductible, 22 tests passent, manifeste 124/124 intact.

**Limites** : données synthétiques, rappel ML faible, DAG non exécuté,
catalogue = snapshot, RGPD partiel — tout est documenté, rien de caché.

---

## Slide 14 — Démo & conclusion

**Démo (5 min)** :
1. `dashboards/business_dashboard.html` → KPI réels.
2. MLflow UI → runs RF/GBT + évaluation.
3. Grafana → monitoring platform.
4. `catalog/DATA_CATALOG.md` → lineage.

**Conclusion** : une plateforme Big Data complète et honnête —
correction, qualité et traçabilité au cœur ; le passage en production
demande données réelles, retraining et durcissement RGPD.

---

*ColdGuard AI — projet académique EMSI Big Data — 2026*
