# -*- coding: utf-8 -*-
"""Build Note_Validation_Final.docx — short validation note."""
import os
from docx import Document
from docx.shared import Pt, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH

OUT = os.path.join(os.path.dirname(__file__), "..", "..", "deliverables",
                   "Note_Validation_Final.docx")

doc = Document()
st = doc.styles["Normal"]; st.font.name = "Calibri"; st.font.size = Pt(10.5)
st.paragraph_format.space_after = Pt(5)
for name, size in [("Heading 1", 14), ("Heading 2", 11.5)]:
    s = doc.styles[name]; s.font.name = "Calibri"; s.font.size = Pt(size)
    s.font.bold = True; s.font.color.rgb = RGBColor(0x0F, 0x23, 0x42)
    s.paragraph_format.space_before = Pt(8); s.paragraph_format.space_after = Pt(4)

sec = doc.sections[0]
sec.page_height, sec.page_width = Cm(29.7), Cm(21.0)
sec.top_margin = sec.bottom_margin = Cm(2.2)
sec.left_margin = sec.right_margin = Cm(2.5)

doc.add_heading("Note de validation — Livrables finaux ColdGuard AI", level=1)
doc.add_paragraph("Date : 24 décembre 2026 — EMSI, Projet Processus Décisionnel BigData")

doc.add_heading("1. Fichiers produits", level=2)
for it in [
    "deliverables/ColdGuard_Rapport_Technique_Final.docx / .pdf — 16 pages "
    "(dans la fourchette 15–20), en français, avec page de garde, résumé, "
    "sommaire cliquable, 14 sections + annexes A (preuves) et B (fiche "
    "contributions), pagination et references aux artefacts réels.",
    "deliverables/Fiche_Repartition_Contributions_Final.docx / .pdf — 2 "
    "pages, composition, responsabilités, travaux collaboratifs, méthode "
    "d'attribution, champs signature/date vides.",
    "deliverables/Note_Validation_Final.docx / .pdf — le présent document.",
]:
    doc.add_paragraph(it, style="List Bullet")

doc.add_heading("2. Corrections et mises à jour par rapport aux versions antérieures", level=2)
for it in [
    "Le rapport intègre les résultats de la chaîne repair_v1 exécutée le "
    "24/12/2026 : DAG 12/12 succès, 19 événements CDC, 108 événements "
    "réconciliés, 10/10 KPIs, runs MLflow repair_v1.",
    "Distinction explicite et systématique entre tables canoniques "
    "(seed de démonstration) et chaîne repair_v1 (flux réel vérifié) — "
    "y compris dans les tableaux de volumes et le catalogue.",
    "Le DAG de production colduard_lambda_pipeline est décrit comme "
    "jamais exécuté (paused, dry-run) ; le DAG repair_v1 est présenté "
    "comme la preuve de chaîne connectée, sans extrapolation.",
    "ML : rappel classe à risque ≈0,41–0,46 et test repair_v1 de 2 "
    "exemples explicitement signalés ; aucune généralisation revendiquée.",
    "Grafana décrit honnêtement : panneaux pipeline sur snapshot JSON, "
    "pas de Prometheus ni d'alerting.",
    "Sécurité/RGPD : secrets en clair dans la config locale, "
    "pseudonymiseur non câblé, absence de rétention/purge, topic drivers "
    "résiduel — tous listés comme écarts assumés.",
    "Le catalogue est présenté comme régénéré sur les tables physiques "
    "(32 datasets) avec lignage honnête seed vs pipeline.",
    "Composition du groupe arrêtée à quatre membres officiels "
    "(Salma AIT DADA, Ayoub KHERRAF, Hamza MOUSSAID, Anass KHATTAB), "
    "approuvée par l'encadrant ; contributions individuelles validées "
    "par l'équipe et reportées sans modification.",
]:
    doc.add_paragraph(it, style="List Bullet")

doc.add_heading("3. Exigences couvertes", level=2)
for it in [
    "Problématique, objectifs, justification Lambda, ingestion "
    "(PostgreSQL/Debezium/Kafka), médallion Bronze/Silver/Gold Delta, "
    "qualité (règles métier + Great Expectations réel), Spark SQL/KPIs, "
    "MLlib + MLflow, Airflow, dashboards/Grafana, catalogue, sécurité/"
    "RGPD, tests, limites, conclusion — toutes les sections exigées "
    "sont présentes.",
    "Longueur : 16 pages, conforme à la fourchette 15–20.",
    "Fiche de répartition : document standalone + résumé en Annexe B ; "
    "signatures et dates vides.",
]:
    doc.add_paragraph(it, style="List Bullet")

doc.add_heading("4. Incertitudes restantes", level=2)
for it in [
    "Composition du groupe : quatre membres officiels approuvés par "
    "l'encadrant (Salma AIT DADA, Ayoub KHERRAF, Hamza MOUSSAID, Anass "
    "KHATTAB) — plus aucun écart à signaler.",
    "Année universitaire 2026–2027 reprise de la fiche initiale ; à "
    "confirmer si l'année réelle diffère.",
    "Dépôt GitHub créé (github.com/Dadasalma/coldguard-ai) et premier "
    "commit poussé ; l'historique Git débutne à ce commit, l'attribution "
    "individuelle repose donc sur la validation de l'équipe.",
    "Captures d'écran non intégrées (non vérifiées visuellement) ; le "
    "rapport référence les artefacts JSON/MLflow à la place.",
    "Le sommaire et la pagination Word sont corrects à l'export PDF ; "
    "une relecture visuelle finale dans Word reste recommandée.",
]:
    doc.add_paragraph(it, style="List Bullet")

doc.add_heading("5. Informations nécessitant confirmation de l'équipe", level=2)
for it in [
    "Signatures et dates de la fiche de répartition (champs volontairement "
    "vides) ; composition à quatre membres déjà approuvée par "
    "l'encadrant.",
    "Encadrant exact (Mme Lamia KARIM repris de la fiche initiale).",
    "Signatures et dates de la fiche de répartition.",
    "Éventuelle validation du sujet par l'administration (non trouvée "
    "dans les documents du projet).",
]:
    doc.add_paragraph(it, style="List Bullet")

doc.add_paragraph()
p = doc.add_paragraph(
    "Note : les fichiers sources des documents sont les scripts "
    "scripts/docs/build_final_report.py, build_fiche_contributions.py et "
    "build_validation_note.py ; les originaux (ColdGuard_AI_Rapport.pdf "
    "42 pages, fiche_repartition.pdf) sont conservés inchangés.")
p.runs[0].italic = True; p.runs[0].font.size = Pt(9)

os.makedirs(os.path.dirname(OUT), exist_ok=True)
doc.save(OUT)
print("SAVED", OUT)
