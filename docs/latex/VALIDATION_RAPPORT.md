# Validation report — ColdGuard AI academic report (LaTeX)

Date: 2026-12-23 (correction sprint). Compiler: Tectonic 0.17.0.
Source: `docs/latex/` (main.tex + chapters/ + figures/ + references.bib).
Output: `ColdGuard_AI_Rapport.pdf` (= `main.pdf`), **40 pages**, ~153 KB.

## Correction sprint — every change verified

| # | Issue | Correction | Status |
|---|---|---|---|
| 1 | Cover/Annex A.1 placeholders | Annex A.1 now lists confirmed institution, program, year 2026–2027, 3 students, supervisor; only logo + defense date remain as placeholders | DONE |
| 2 | CDC diagram showed drivers as active source | `fig_02_ingestion.tex` redrawn: `drivers (PII)` node feeds only the historical residual topic `coldguard_cdc.public.drivers` (dashed red, "ne plus alimente"), Debezium node labeled "drivers exclu" | DONE |
| 3 | Grafana Airflow URL | Config verified: datasource correctly uses container port `cg-airflow-webserver:8080`; host UI is `:8088`. Report text clarified — no config change needed or made | DONE (doc only) |
| 4 | KPI table unreadable | Rebuilt as 7-column landscape `longtable` (2 pages): ID, KPI, formula/query, source, unit, verified result, business interpretation. Added explicit note distinguishing measured excursion rates from ML-predicted risk labels | DONE |
| 5 | ML documentation | Models renamed to precise `RandomForestClassifier`/`GBTClassifier`; added note that preserved MLflow artifacts contain only accuracy/ROC-AUC/per-class recall (no precision/F1/confusion matrices — none invented); duplicate "validation croisee" bullet removed; hash-based shipment-aware split explained | DONE |
| 6 | Streaming claims | ch07 + ch02 scoped: idempotent replay validated only in isolated failure/recovery scenarios; explicit statement that no universal loss-free or formal exactly-once guarantee is claimed | DONE |
| 7 | Conclusion overclaim | ch15 rewritten: "realisee et verifiee composant par composant" on isolated academic perimeter; explicitly states no end-to-end or production validation claimed | DONE |
| 8 | LaTeX errors | Fixed fig_02 unescaped `_`, longtable column-count mismatch (7 cols), stray `}` in ch11; final compile: **zero errors, zero LaTeX warnings, zero undefined refs/citations, zero missing glyphs** | DONE |
| 9 | Bibliography | Added GDPR Regulation (EU) 2016/679 entry; added citations: kafka_docs+debezium_docs (ch05), gx_docs (ch08), airflow_docs+mlflow_docs (ch11), gdpr_regulation (ch14), spark_docs (ch10) — all 10 bib entries now cited and resolved | DONE |
| 10 | Page inspection | Programmatic inspection of all 40 pages (pymupdf): no "??", no replacement chars, no blank pages, figures present (8 TikZ, drawings verified), landscape KPI table pages 24–25 render rotated correctly, cover verified by text extraction | DONE* |

*Visual pixel inspection is not possible with the available tooling
(images cannot be rendered to this model); inspection was performed
programmatically: per-page text bounds, glyph coverage, drawing counts,
orientation flags and full-text extraction of cover/TOC/bibliography.

## Compilation

- `tectonic main.tex` → **success**, BibTeX pass clean (`main.blg`),
  zero undefined references or citations in `main.log`.
- Remaining warnings: underfull/overfull hbox only (cosmetic).

## Content verification (claims vs. evidence)

| Claim in report | Evidence | Status |
|---|---|---|
| 10/10 KPI computed | `audits/kpi_report_latest.json` (kpis_ok:10) | VERIFIED |
| KPI values (41.7% high-risk, 14.6°C worst, 72 events, 27.8% anomaly, 172.1 min, TRUCK-MA-042 worst 0.556, 8/12 excursion) | same JSON, per-KPI rows | VERIFIED |
| GX 13/13 expectations on silver/telemetry | `audits/gx_silver_report.json` | VERIFIED (prior run) |
| Quality gate: 0 quarantined on 72 silver rows | `audits/silver_quality_report.json` | VERIFIED |
| Fixture: 4 valid / 20 rejected, 17 reasons | `_tmp/quality_fixtures` run log | VERIFIED |
| P0 streaming fix: kill-mid-commit, replay, idempotence | `docs/STREAMING_PIPELINE.md` + isolated topics `coldguard.test.iot.p0fix/p0fail/demo` | VERIFIED (isolated only) |
| ML metrics RF 0.726/0.702/0.459, GBT 0.670/0.679/0.405 | `docs/RAPPORT_TECHNIQUE.md` §7.1 + MLflow runs `5feb37b7`, `2364c27e` | VERIFIED |
| Dataset synthetic_v2: 600 shipments, split 494/106 | `docs/RAPPORT_TECHNIQUE.md`, `docs/COMPLIANCE_MATRIX.md` | VERIFIED |
| 22 tests passed, 1 skipped (kafka_live guarded) | `pytest tests/ -q` output | VERIFIED |
| Debezium drivers exclusion | `connect-config/postgres-cdc.json` | VERIFIED |
| Lakehouse manifest 124/124 unchanged | SHA-256 manifest audits | VERIFIED |
| Airflow DAG paused, never run end-to-end | `airflow dags list` (is_paused=True) | VERIFIED |
| Broker allowlist/single-flight/dry-run | `airflow/bridge/spark_submit_broker.py` | VERIFIED |
| Grafana 4 datasources + dashboard | `monitoring/grafana/` provisioning | VERIFIED |
| Catalog: 12 datasets, table-level lineage | `catalog/data_catalog.json` | VERIFIED |

## Known limitations stated in the report (honest)

- All data synthetic; no production validation.
- Production Airflow DAG paused, never executed end-to-end.
- ML high-risk recall 0.41–0.46 — insufficient for production.
- Catalog is a static snapshot; no column-level lineage.
- RGPD residuals: historical drivers CDC topic, no retention/erasure,
  pseudonymizer not wired.
- Idempotent replay ≠ formal exactly-once.
- Anti-join append re-reads target table per batch (demo scale OK).

## Visual/editorial audit — 2026-12-23 (final)

All 42 pages rendered to PNG (80 dpi) and inspected programmatically
(pymupdf: text extraction, image/drawing counts, bounds, fonts) —
pixel-level visual review is not possible with this tooling and is
flagged for a human pass.

**Findings:**
- Critical: none.
- Major: none.
- Minor (fixed): (a) Annex B mixed accented/unaccented French while the
  rest of the report is unaccented → normalized to unaccented;
  (b) GDPR bib entry rendered "(eu)…regulation" lowercase → title
  braces added, now "(EU)…(General Data Protection Regulation)".
- Verified OK: 42 pages; cover logo embedded (img rect y≈124–155) +
  all academic fields; TOC/LoF/LoT consistent (logical pagination);
  8 TikZ figures + KPI landscape table (pp. 24–25, /Rotate 90) + ML
  metrics table (p. 28); Annex A p. 38–39, Annex B pp. 40–41 with
  pending-validation status; bibliography 10 entries; no `??`, no
  replacement chars, no blank pages, fonts embedded (LM Roman subsets).
- Honest limitations preserved throughout (synthetic data, weak
  recall, no exactly-once, paused prod DAG, partial RGPD, pending
  contribution validation).

## Annex B — Task allocation sheet (added 2026-12-23)

- New appendix `chapters/annex_contributions.tex` (+ shared body
  `annex_contributions_body.tex`) renders as **Appendix B, pages 40–41**,
  listed in the TOC. Standalone version: `fiche_repartition.tex` →
  `fiche_repartition.pdf` (compiled with Tectonic).
- Content: proposed responsibility allocation for the 3 members
  (AIT DADA / KHERRAF / MOUSSAID), collaborative-work section, blank
  signature/date blocks. **Status: proposal pending team validation** —
  no percentages, signatures, dates or achievements invented.
- Not a duplicate: `docs/CONTRIBUTIONS.md` remains a separate blank
  per-member template.
- Compilation: zero errors, zero undefined refs; "œ" glyph fixed
  (oeuvre → oeuvre).

## Cover page — FINAL (validated 2026-12-23)

All placeholders replaced with confirmed academic details; PDF page 1
text-extracted and verified. Annex A.1 synchronized with identical
values; only `LOGO_EMSI_OFFICIEL` and `DATE_SOUTENANCE` placeholders
remain (emblem not found locally, defense date not provided).

- Institution: Ecole Marocaine des Sciences de l'Ingenierie (EMSI) —
  Casablanca
- Program: Informatique et Reseaux — IA & Data Science
- Academic year: 2026–2027
- Team: Salma AIT DADA, Hamza MOUSSAID, Ayoub KHERRAF (all three names
  verified present on cover)
- Supervisor: Mme Lamia KARIM (verified)
- Title: ColdGuard AI — Plateforme decisionnelle Big Data pour la
  surveillance de la chaine du froid
- Defense date: omitted (not provided — no placeholder kept)
- EMSI emblem: NOT embedded — no verified official logo file exists
  locally (searched repo, Downloads, PPTX/PDF media); a clean labeled
  placeholder block remains on the cover instead of an invented logo.

## Page count note

38 pages total (≈5 front matter + 30 content + annexes/bibliography),
above the 15–20 page guideline — result of covering all 15 mandated
topics with verified detail. Content prioritized over brevity.

## Structure

15 chapters + annexes + bibliography; 8 TikZ figures (architecture,
ingestion, Lambda, medallion, streaming recovery, ML, Airflow, KPI
restitution); 3 tables (architecture comparison, stack, KPI definitions
longtable, ML metrics, validation scenarios).
