# -*- coding: utf-8 -*-
"""Build Fiche_Repartition_Contributions_Final.docx — standalone sheet.

Roster: FOUR confirmed members (user-validated 2026-12-24). The cahier
des charges requires a trinôme — the 4-member roster is explicitly flagged
for academic confirmation. Contributions are the team-validated scopes.
No percentages, no signatures, no dates.
"""
import os
from docx import Document
from docx.shared import Pt, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml.ns import qn
from docx.oxml import OxmlElement

OUT = os.path.join(os.path.dirname(__file__), "..", "..", "deliverables",
                   "Fiche_Repartition_Contributions_Final.docx")

NAVY = RGBColor(0x0F, 0x23, 0x42)
BLUE = RGBColor(0x18, 0x54, 0x94)
ORANGE = RGBColor(0xB4, 0x53, 0x09)

doc = Document()
st = doc.styles["Normal"]
st.font.name = "Calibri"; st.font.size = Pt(10.5)
st.paragraph_format.space_after = Pt(5); st.paragraph_format.line_spacing = 1.12
for name, size, color in [("Heading 1", 15, NAVY), ("Heading 2", 12, BLUE)]:
    s = doc.styles[name]; s.font.name = "Calibri"; s.font.size = Pt(size)
    s.font.bold = True; s.font.color.rgb = color
    s.paragraph_format.space_before = Pt(10); s.paragraph_format.space_after = Pt(5)

sec = doc.sections[0]
sec.page_height, sec.page_width = Cm(29.7), Cm(21.0)
sec.top_margin = sec.bottom_margin = Cm(2.2)
sec.left_margin = sec.right_margin = Cm(2.4)


def p(text="", bold=False, italic=False, size=10.5, align=None, space_after=5, color=None):
    par = doc.add_paragraph()
    r = par.add_run(text); r.bold, r.italic = bold, italic
    r.font.size = Pt(size)
    if color: r.font.color.rgb = color
    if align is not None: par.alignment = align
    par.paragraph_format.space_after = Pt(space_after)
    return par


def h1(t): doc.add_heading(t, level=1)
def h2(t): doc.add_heading(t, level=2)


def shade(cell, hexcolor):
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear"); shd.set(qn("w:fill"), hexcolor)
    cell._tc.get_or_add_tcPr().append(shd)


def table(headers, rows, widths, font=9.5):
    t = doc.add_table(rows=1 + len(rows), cols=len(headers))
    t.style = "Table Grid"; t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for j, htxt in enumerate(headers):
        c = t.rows[0].cells[j]; c.text = ""
        r = c.paragraphs[0].add_run(htxt); r.bold = True
        r.font.size = Pt(font); r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
        shade(c, "0F2342")
    for i, row in enumerate(rows):
        for j, val in enumerate(row):
            c = t.rows[i + 1].cells[j]; c.text = ""
            r = c.paragraphs[0].add_run(str(val)); r.font.size = Pt(font)
    for j, w in enumerate(widths):
        for row in t.rows:
            row.cells[j].width = Cm(w)
    return t


# ---------- header ----------
p("ÉCOLE MAROCAINE DES SCIENCES DE L'INGÉNIERIE", bold=True, size=11,
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=1)
p("Filière Informatique et Réseaux — Intelligence Artificielle & Data Science",
  size=9.5, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=8)
p("FICHE DE RÉPARTITION DES CONTRIBUTIONS", bold=True, size=16,
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=2, color=NAVY)
p("Projet : ColdGuard AI — Plateforme décisionnelle Big Data pour la "
  "surveillance de la chaîne du froid", size=10.5,
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=8)

table(
    ["Champ", "Valeur"],
    [
        ["Projet", "ColdGuard AI — Processus Décisionnel BigData"],
        ["Contexte académique", "EMSI Casablanca — Projet Big Data "
         "(cahier des charges « Processus Décisionnel BigData »)"],
        ["Année universitaire", "2026–2027"],
        ["Encadrant", "Mme Lamia KARIM"],
        ["Statut", "Document de travail — en attente de confirmation et "
         "de signatures"],
    ],
    widths=[4.5, 11.5], font=9.5,
)

# ---------- roster note ----------
p()
np_ = doc.add_paragraph()
nr = np_.add_run(
    "[ATTENTION] Écart avec le cahier des charges — composition du groupe : "
    "le cahier des charges exige un trinôme (3 membres), alors que l'équipe "
    "compte quatre membres confirmés (Salma AIT DADA, Ayoub KHERRAF, "
    "Hamza MOUSSAID, Anass KHATTAB). Cette divergence doit être validée "
    "académiquement auprès de l'encadrant avant le dépôt officiel ; la "
    "présente fiche documente l'équipe réelle en quatre membres sans "
    "revendiquer la conformité au format trinôme.")
nr.font.size = Pt(9.5); nr.bold = True; nr.font.color.rgb = ORANGE
np_.paragraph_format.space_after = Pt(6)

# ---------- table ----------
h1("1. Composition et responsabilités")
p(
    "Le tableau ci-dessous récapitule les contributions individuelles "
    "telles que validées par l'équipe. Le projet n'ayant pas d'historique "
    "Git au moment de la rédaction, l'attribution repose sur la "
    "validation collective et la documentation existante ; chaque membre "
    "reste libre d'ajuster sa fiche avant signature.",
    size=10
)
table(
    ["Membre", "Contribution individuelle validée par l'équipe"],
    [
        ["Salma AIT DADA",
         "Conception et réalisation de la chaîne de traitement et "
         "d'analyse Big Data : architecture Lakehouse médallion "
         "(Bronze/Silver/Gold) sur Delta Lake ; traitements Spark "
         "batch et streaming ; indicateurs KPI en Spark SQL ; modèles "
         "de Machine Learning Spark MLlib et leur évaluation ; suivi "
         "et traçabilité MLflow ; préparation des données pour le "
         "tableau de bord décisionnel Grafana ; structuration et "
         "documentation du catalogue de données et de la gouvernance."],
        ["Ayoub KHERRAF",
         "Qualité des données et Machine Learning : règles de "
         "validation et gates qualité (classifieur métier et suite "
         "Great Expectations), préparation du dataset d'entraînement, "
         "entraînement et évaluation des modèles Spark MLlib, suivi "
         "MLflow et analyse des métriques de risque."],
        ["Hamza MOUSSAID",
         "Orchestration, monitoring et documentation : DAGs Airflow et "
         "pont de soumission Spark sécurisé, monitoring Grafana et "
         "datasources, audit sécurité et conformité RGPD, rédaction de "
         "la documentation technique, des rapports et des supports de "
         "soutenance, animation des tests et de la validation."],
        ["Anass KHATTAB",
         "Ingestion et qualité des données : Kafka, Debezium et Kafka "
         "Connect pour la capture CDC, architecture Lakehouse "
         "médallion, contrôles qualité des données (règles métier et "
         "Great Expectations)."],
    ],
    widths=[3.0, 13.0], font=9,
)

# ---------- shared work ----------
h1("2. Travaux collaboratifs (non individualisables)")
for it in [
    "Conception globale de l'architecture Lambda et choix technologiques "
    "(Kafka, Debezium, Delta Lake, Spark, Airflow, MLflow, Grafana).",
    "Intégration de bout en bout des composants et résolution des incidents "
    "transverses (connectivité réseau, connecteurs, synchronisation des "
    "environnements Docker).",
    "Campagnes de tests isolés (streaming, réconciliation, quality gates, "
    "rejouabilité) et maintenance des manifestes SHA-256.",
    "Rédaction collective du rapport technique, de la documentation projet "
    "et du support de soutenance.",
    "Revue croisée des livrables et validation des résultats présentés.",
]:
    par = doc.add_paragraph(style="List Bullet")
    par.add_run(it); par.paragraph_format.space_after = Pt(2)
    for r in par.runs: r.font.size = Pt(10)

# ---------- methodology note ----------
h1("3. Méthode d'attribution")
p(
    "L'attribution ci-dessus distingue les contributions techniques "
    "individuelles validées par l'équipe, les contributions "
    "documentation/tests, les responsabilités de présentation orale "
    "(qui ne prouvent pas à elles seules un rôle d'implémentation) et "
    "les tâches collaboratives communes aux quatre membres. Aucun "
    "pourcentage, aucune date et aucune signature ne sont pré-remplis, "
    "conformément à la règle du projet.",
    size=10
)

# ---------- signatures ----------
h1("4. Validation et signatures")
p(
    "La présente fiche est une proposition de répartition. Elle devra être "
    "confirmée, ajustée ou rejetée par chaque membre. Les champs "
    "signature et date sont volontairement laissés vides.",
    size=10
)
table(
    ["Membre", "Signature", "Date"],
    [
        ["Salma AIT DADA", "", ""],
        ["Ayoub KHERRAF", "", ""],
        ["Hamza MOUSSAID", "", ""],
        ["Anass KHATTAB", "", ""],
    ],
    widths=[6.5, 5.0, 4.0], font=10,
)

# signature lines
for name in ["Salma AIT DADA", "Ayoub KHERRAF", "Hamza MOUSSAID",
             "Anass KHATTAB"]:
    t = doc.add_table(rows=1, cols=2)
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    c0, c1 = t.rows[0].cells
    c0.text = ""; c1.text = ""
    r0 = c0.paragraphs[0].add_run(name + " — Signature :")
    r0.font.size = Pt(10); r0.bold = True
    r1 = c1.paragraphs[0].add_run("Date :")
    r1.font.size = Pt(10); r1.bold = True
    c0.width, c1.width = Cm(9.0), Cm(7.0)

os.makedirs(os.path.dirname(OUT), exist_ok=True)
doc.save(OUT)
print("SAVED", OUT)
