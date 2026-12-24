# ColdGuard AI — Structure concise du rapport (15–20 pages)

> Objectif : ramener le rapport de 42 pages à la fourchette officielle
> 15–20 pages **sans toucher** au PDF existant
> (`docs/latex/ColdGuard_AI_Rapport.pdf` reste la version complète).
> Ce document est le plan de condensation ; la compilation se fait dans
> une variante LaTeX séparée (ex. `main_short.tex` →
> `ColdGuard_AI_Rapport_Synthese.pdf`).

## Plan proposé (cible ~18 pages)

| # | Section | Pages | Source (chapitres existants) | Contenu à conserver |
|---|---|---|---|---|
| 1 | Problématique & objectifs | 1.5 | ch01 | Contexte chaîne du froid, objectifs décisionnels, périmètre académique |
| 2 | Architecture Lambda justifiée | 2.5 | ch03 | Schéma, choix Lambda vs Kappa, médaillon, limites |
| 3 | Données & ingestion | 2 | ch04 partiel | PostgreSQL+Debezium (CDC), simulateur IoT, volumes réels (12 envois seeds / ~40 events repair / 600 ML synthétique) — honnêteté sur l'échelle |
| 4 | Lakehouse Bronze/Silver/Gold | 3 | ch05 | **Deux états documentés** : tables canoniques seed (référence) ET chaîne repair_v1 connectée (CDC→Bronze→GX→Silver→réconciliation→Gold) avec chemins exacts |
| 5 | Qualité des données | 1.5 | ch06 | GX réel (13 attendues), gate bloquant repair_v1, 17 motifs de rejet, tests positif/négatif |
| 6 | Analytique & KPIs | 1.5 | ch07 | Cube Spark SQL, 10 KPIs, double rapport (canonique + repair_v1) |
| 7 | ML Spark MLlib | 2 | ch08 | RF+GBT, feature engineering, split hash sans fuite, métriques honnêtes (rappel ~0,4), MLflow 2 expériences + exp repair |
| 8 | MLOps / Airflow | 1.5 | ch09 | DAG prod (paused) vs DAG repair (12 tâches), bridge allowlisté, runs MLflow |
| 9 | Dashboards & monitoring | 1 | ch10 | Dashboard métier (sélecteur dataset + fraîcheur), Grafana (panels pipeline), limites "pas de Prometheus" |
| 10 | Gouvernance & RGPD | 1.5 | ch11 | Catalogue = réalité physique (32 datasets), exclusions PII, secrets en clair assumés, rétention absente |
| 11 | Limites & perspectives | 1 | ch12 | Synthétique, petite échelle, pas d'exactly-once universel, RGPD partiel, pas de git |
| 12 | Annexes | ~1 | — | Fiche contribution (non signée), captures, bibliographie |

## Règles de condensation

- Supprimer : détails d'implémentation Spark de chaque job (garder
  chemins + rôle), captures redondantes, sections "comment reproduire"
  (→ runbook), digressions historiques des audits.
- Fusionner : Bronze+Silver+Gold en une section médaillon ; MLflow dans
  MLOps ; catalogue dans gouvernance.
- Conserver **toutes** les mentions honnêtes : données synthétiques,
  seed vs repair_v1, limites RGPD, absence de git.
- Mettre en avant repair_v1 comme preuve de chaîne connectée.

## Vérifications avant soumission de la variante

- [ ] pdfinfo : 15 ≤ pages ≤ 20
- [ ] Chaque exigence du cahier a au moins une phrase + une preuve
- [ ] Aucun chiffre inventé (reprises des artefacts JSON réels)
- [ ] PDF original 42 p. conservé tel quel
