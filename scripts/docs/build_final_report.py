# -*- coding: utf-8 -*-
"""Build ColdGuard_Rapport_Technique_Final.docx — French academic report.

Evidence-based: every figure comes from verified project artifacts
(repair_v1 pipeline run of 2026-12-24, MLflow experiments, KPI reports,
Delta table counts). Canonical seed tables and the repair_v1 chain are
always distinguished. Synthetic-data and small-sample limits are stated.
"""
import os
from docx import Document
from docx.shared import Pt, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml.ns import qn
from docx.oxml import OxmlElement

OUT = os.path.join(os.path.dirname(__file__), "..", "..", "deliverables",
                   "ColdGuard_Rapport_Technique_Final.docx")

NAVY = RGBColor(0x0F, 0x23, 0x42)
BLUE = RGBColor(0x18, 0x54, 0x94)

doc = Document()

# ---------- base styles ----------
st = doc.styles["Normal"]
st.font.name = "Calibri"
st.font.size = Pt(11)
st.paragraph_format.space_after = Pt(6)
st.paragraph_format.line_spacing = 1.15

for i, (name, size) in enumerate([("Heading 1", 16), ("Heading 2", 13),
                                  ("Heading 3", 11.5)]):
    s = doc.styles[name]
    s.font.name = "Calibri"
    s.font.size = Pt(size)
    s.font.bold = True
    s.font.color.rgb = NAVY if i == 0 else BLUE
    s.paragraph_format.space_before = Pt(14 if i == 0 else 10)
    s.paragraph_format.space_after = Pt(6)

sec = doc.sections[0]
sec.page_height, sec.page_width = Cm(29.7), Cm(21.0)
sec.top_margin = sec.bottom_margin = Cm(2.5)
sec.left_margin = sec.right_margin = Cm(2.5)


def p(text="", bold=False, italic=False, size=11, align=None, space_after=6):
    par = doc.add_paragraph()
    run = par.add_run(text)
    run.bold, run.italic = bold, italic
    run.font.size = Pt(size)
    if align is not None:
        par.alignment = align
    par.paragraph_format.space_after = Pt(space_after)
    return par


def h1(t): doc.add_heading(t, level=1)
def h2(t): doc.add_heading(t, level=2)
def h3(t): doc.add_heading(t, level=3)


def bullets(items):
    for it in items:
        par = doc.add_paragraph(style="List Bullet")
        par.add_run(it)
        par.paragraph_format.space_after = Pt(2)


def table(headers, rows, widths=None, font=9.5):
    t = doc.add_table(rows=1 + len(rows), cols=len(headers))
    t.style = "Table Grid"
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for j, htxt in enumerate(headers):
        c = t.rows[0].cells[j]
        c.text = ""
        r = c.paragraphs[0].add_run(htxt)
        r.bold = True
        r.font.size = Pt(font)
        r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
        shd = OxmlElement("w:shd")
        shd.set(qn("w:val"), "clear"); shd.set(qn("w:fill"), "0F2342")
        c._tc.get_or_add_tcPr().append(shd)
    for i, row in enumerate(rows):
        for j, val in enumerate(row):
            c = t.rows[i + 1].cells[j]
            c.text = ""
            r = c.paragraphs[0].add_run(str(val))
            r.font.size = Pt(font)
    if widths:
        for j, w in enumerate(widths):
            for row in t.rows:
                row.cells[j].width = Cm(w)
    doc.add_paragraph().paragraph_format.space_after = Pt(2)
    return t


def page_break():
    doc.add_page_break()


# ================= PAGE DE GARDE =================
for _ in range(5):
    p()
p("ÉCOLE MAROCAINE DES SCIENCES DE L'INGÉNIERIE", bold=True, size=13,
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=2)
p("Filière Informatique et Réseaux — Intelligence Artificielle & Data Science",
  size=11, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=18)
p("Projet Big Data — Processus Décisionnel", italic=True, size=12,
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
p("ColdGuard AI", bold=True, size=34, align=WD_ALIGN_PARAGRAPH.CENTER,
  space_after=10)
p("Plateforme décisionnelle pour la surveillance de la chaîne du froid",
  size=13, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=30)
p("Rapport technique final", bold=True, size=15,
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=40)

p("Année universitaire : 2026–2027", align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
p("Encadrant : Mme Lamia KARIM", align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
p("Membres du groupe : Salma AIT DADA — Ayoub KHERRAF — Hamza MOUSSAID — Anass KHATTAB",
  align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
p("(composition à 4 membres — le cahier des charges exige un trinôme ; "
  "validation académique requise — voir fiche de répartition)",
  italic=True, size=9.5, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
p("Date : décembre 2026", align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)

page_break()

# ================= RESUME =================
h1("Résumé")
p(
    "ColdGuard AI est une plateforme décisionnelle Big Data dédiée à la "
    "surveillance de la chaîne du froid pour les expéditions "
    "pharmaceutiques et agroalimentaires. Le projet met en œuvre une "
    "architecture Lambda autour d'un lakehouse médallion (Bronze, Silver, "
    "Gold) stocké sur Delta Lake : ingestion de données de télémétrie IoT "
    "via Kafka, capture des modifications (CDC) de PostgreSQL via Debezium "
    "et Kafka Connect, nettoyage et dédoublonnage en Silver, réconciliation "
    "des chemins batch et streaming, puis construction de tables Gold "
    "analytique servant à 10 indicateurs métier calculés en Spark SQL et à "
    "un modèle de scoring de risque de dégradation entraîné avec Spark "
    "MLlib et suivi dans MLflow. L'orchestration est assurée par Apache "
    "Airflow à travers un pont de soumission Spark sécurisé, et la "
    "restitution par un dashboard métier et Grafana."
)
p(
    "Ce rapport distingue explicitement deux états du système : les tables "
    "canoniques, générées par un jeu de données de démonstration (seed), et "
    "la chaîne « repair_v1 », qui démontre un flux de données réel et "
    "connecté de l'ingestion au Gold. La chaîne repair_v1 a été exécutée "
    "de bout en bout le 24 décembre 2026 via le DAG Airflow "
    "coldguard_repair_pipeline : 12 tâches sur 12 ont réussi. Les données "
    "restent synthétiques et de faible volume ; le projet est un prototype "
    "académique, pas un système de production. Les limites (volume des "
    "données, évaluation ML sur un échantillon minuscule, sécurité et "
    "RGPD partiels, absence de dépôt Git) sont documentées honnêtement en "
    "section 15."
)
p("Mots-clés : Big Data, Lambda, lakehouse, Delta Lake, Kafka, Debezium, "
  "Spark SQL, Spark MLlib, Great Expectations, Airflow, MLflow, Grafana, RGPD.",
  italic=True, size=10)

# ================= SOMMAIRE =================
h1("Sommaire")
# TOC field (populated by Word on open / updated at export)
par = doc.add_paragraph()
run = par.add_run()
f1 = OxmlElement("w:fldChar"); f1.set(qn("w:fldCharType"), "begin")
instr = OxmlElement("w:instrText"); instr.set(qn("xml:space"), "preserve")
instr.text = 'TOC \\o "1-2" \\h \\z \\u'
f2 = OxmlElement("w:fldChar"); f2.set(qn("w:fldCharType"), "separate")
t = OxmlElement("w:t"); t.text = "(table des matières générée à l'ouverture)"
f3 = OxmlElement("w:fldChar"); f3.set(qn("w:fldCharType"), "end")
for el in (f1, instr, f2, t, f3):
    run._r.append(el)
page_break()

# ================= 1. Contexte =================
h1("1. Contexte métier et problématique")
h2("1.1 Contexte")
p(
    "Les produits pharmaceutiques et agroalimentaires transportés par "
    "route réfrigérée (2–8 °C) se dégradent de façon irréversible dès que "
    "la température sort de la plage autorisée. Un arrêt compresseur de "
    "quelques heures, une porte mal fermée ou un transit estival peuvent "
    "rendre une cargaison entière invendable, avec un coût typique de "
    "50 000 à 500 000 DH par expédition et, pour le secteur pharmaceutique, "
    "un risque réglementaire (GDP — Good Distribution Practice)."
)
p(
    "Les véhicules disposent aujourd'hui de capteurs embarqués "
    "(température, humidité, géolocalisation, ouverture de porte, état du "
    "compresseur). Le problème n'est pas le manque de données mais leur "
    "transformation en décision : les superviseurs de flotte consultent des "
    "tableaux de bord statiques, les alertes arrivent trop tard et personne "
    "ne peut répondre à la question « quelle expédition présente le plus "
    "grand risque de dégradation à l'arrivée ? »."
)
h2("1.2 Problématique")
p(
    "Comment concevoir une plateforme Big Data capable d'absorber des flux "
    "de télémétrie à haute fréquence, de garantir leur qualité, de les "
    "réconcilier avec les données de référence (dimensions, manifestes), "
    "et de produire des indicateurs et des scores de risque exploitables "
    "en temps quasi réel — le tout orchestré, tracé et gouverné ?"
)

# ================= 2. Objectifs =================
h1("2. Objectifs et couverture du cahier des charges")
p("Les objectifs du projet couvrent l'intégralité des volets exigés par le "
  "cahier des charges EMSI « Projet Processus Décisionnel BigData » :")
bullets([
    "Ingestion : flux Kafka temps réel (télémétrie IoT) et CDC "
    "PostgreSQL via Debezium / Kafka Connect.",
    "Lakehouse : architecture médallion Bronze/Silver/Gold sur Delta Lake "
    "(ou Iceberg) avec contrôles qualité dont Great Expectations.",
    "Analytique : cube de données et indicateurs métier en Spark SQL.",
    "Machine Learning : au moins un modèle Spark MLlib avec "
    "feature engineering.",
    "MLOps : orchestration Airflow et suivi MLflow.",
    "Restitution : dashboard métier et monitoring Grafana.",
    "Gouvernance : catalogue de métadonnées, sécurité, conformité RGPD.",
    "Architecture Lambda ou Kappa justifiée, avec les deux chemins "
    "batch et temps réel et leur réconciliation.",
])
p(
    "Le tableau 1 résume la couverture effective au 24 décembre 2026. "
    "La distinction entre pipeline canonique (données seed de démonstration) "
    "et chaîne repair_v1 (flux réel vérifié) est centrale pour l'évaluation "
    "honnête du projet."
)
table(
    ["Exigence", "État"],
    [
        ["Ingestion Kafka / Debezium / NiFi", "Implémentée et vérifiée "
         "(connecteur RUNNING ; CDC consommé vers repair_v1/bronze)"],
        ["Lakehouse Delta + GX", "Implémenté ; gate GX bloquant vérifié "
         "sur repair_v1"],
        ["Analytique Spark SQL / KPIs", "10/10 KPIs calculés sur Gold canonique "
         "et repair_v1"],
        ["MLlib + MLflow", "RF + GBT entraînés/évalués ; runs MLflow réels "
         "(canonique + repair_v1)"],
        ["Airflow + MLflow", "DAG repair_v1 exécuté E2E : 12/12 tâches "
         "réussies ; DAG production jamais déclenché (volontaire)"],
        ["Dashboard + Grafana", "Dashboard métier + Grafana provisionné ; "
         "panels pipeline sur snapshot de métriques"],
        ["Gouvernance / RGPD", "Catalogue régénéré sur tables physiques ; "
         "RGPD partiel (voir §14)"],
        ["Lambda justifiée + réconciliée", "Lambda choisie et justifiée ; "
         "réconciliation câblée et exécutée sur repair_v1"],
    ],
    widths=[7.5, 9.0],
)

# ================= 3. Architecture =================
h1("3. Architecture globale et justification Lambda")
p(
    "L'architecture retenue est de type Lambda : un chemin batch autoritaire "
    "(données de référence, historique, dimensions) coexiste avec un chemin "
    "de vitesse (streaming IoT quasi temps réel), les deux alimentant une "
    "couche de service qui réconcilie et expose les résultats."
)
h2("3.1 Vue d'ensemble")
p(
    "Les sources sont : (i) un simulateur IoT produisant température, "
    "humidité, position GPS, vitesse, état de porte et de compresseur sur "
    "le topic Kafka colduard.iot.telemetry (et le topic de test isolé "
    "coldguard.test.iot.repair pour la chaîne repair_v1) ; (ii) une base "
    "PostgreSQL de référence (carriers, products, trucks, shipments) "
    "capturée en CDC par Debezium via Kafka Connect. Le lakehouse Delta "
    "Lake organise les données en trois couches médallion ; Spark assure "
    "le batch et le streaming ; Airflow orchestre ; MLflow trace les "
    "expériences ; Grafana et un dashboard HTML restitue les résultats."
)
h2("3.2 Justification du choix Lambda")
p(
    "Le Lambda a été choisi plutôt que Kappa pour deux raisons "
    "métier : (1) le CDC PostgreSQL produit un historique tabulaire "
    "naturellement batch — les dimensions (transporteurs, produits, "
    "camions, expéditions) sont des états courants, pas des flux ; "
    "(2) la télémétrie IoT exige une latence faible que le batch pur ne "
    "permettrait pas. L'alternative Kappa (Kafka comme unique source de "
    "vérité) a été écartée car le rejeu de l'historique relationnel "
    "serait coûteux et n'apporterait rien sur des tables de dimension "
    "volatiles. La contrepartie classique du Lambda — la double "
    "implémentation batch/vitesse — est traitée par une réconciliation "
    "explicite (§7.4 et §9)."
)
h2("3.3 Flux de données de bout en bout")
p(
    "Le flux nominal de la chaîne repair_v1 est le suivant : "
    "(1) PostgreSQL écrit dans ses tables de référence ; "
    "(2) Debezium capture les modifications WAL (pgoutput) et les publie "
    "sur les topics colduard_cdc.public.* ; "
    "(3) consume_cdc_bronze.py consomme ces topics dans un consumer group "
    "isolé et écrit les enveloppes brutes dans "
    "repair_v1/bronze/cdc_events ; "
    "(4) repair_silver_batch.py calcule l'état courant (latest-state) des "
    "dimensions métier dans repair_v1/silver_batch/* ; "
    "(5) le producteur de test injecte des événements IoT sur "
    "coldguard.test.iot.repair ; "
    "(6) le streaming foreachBatch écrit le Bronze "
    "repair_v1/bronze/iot_telemetry puis le staging "
    "repair_v1/silver_candidate/telemetry_iot et la quarantaine "
    "repair_v1/quarantine/telemetry_iot ; "
    "(7) gx_promote_gate.py valide les candidats avec Great Expectations "
    "et promeut les lignes conformes vers repair_v1/silver/telemetry_iot ; "
    "(8) reconcile_lambda.py fusionne le batch (silver/telemetry) et le "
    "speed (repair_v1/silver/telemetry_iot) dans "
    "repair_v1/reconciled/* ; "
    "(9) repair_gold_build.py construit les tables Gold repair_v1 ; "
    "(10) run_gold_kpis.py produit audits/kpi_report_repair_v1.json ; "
    "(11) train_repair_models.py entraîne RF et GBT et logue dans "
    "MLflow ; (12) pipeline_metrics_snapshot.py + merge host-side "
    "produisent pipeline_metrics_latest.json pour Grafana."
)
h2("3.4 Architecture logicielle déployée")
table(
    ["Couche", "Technologies"],
    [
        ["Ingestion", "Kafka 3.7 ; Debezium Connect 2.6 (pgoutput) ; "
         "producteur Python kafka-python"],
        ["Stockage", "Delta Lake 4.0 sur Spark 4.0 (SparkSession local[2] "
         "dans spark-jupyter)"],
        ["Traitement", "Spark SQL, Structured Streaming foreachBatch, "
         "réconciliation Lambda custom"],
        ["Qualité", "Great Expectations 1.x (suite GX 1.25) + classifieur "
         "métier custom (17 motifs de rejet)"],
        ["Analytique/ML", "Spark MLlib (RandomForestClassifier, "
         "GBTClassifier), VectorAssembler"],
        ["Orchestration", "Airflow 2.10 (DAGs paused par défaut) + pont "
         "HTTP spark_submit_broker (allowlist, token, audit)"],
        ["Suivi ML", "MLflow 2.x (4 expériences)"],
        ["Restitution", "Dashboard HTML statique + Grafana 11.3 "
         "(datasource Infinity)"],
        ["Déploiement", "Docker Compose, 9 services, volumes persistants"],
    ],
    widths=[3.2, 13.3],
)

# ================= 4. Ingestion =================
h1("4. Ingestion des données : PostgreSQL, Debezium et Kafka")
h2("4.1 Sources et connecteur CDC")
p(
    "PostgreSQL héberge cinq tables de référence : carriers, products, "
    "trucks, shipments et drivers. Le connecteur Debezium "
    "coldguard-postgres-connector (plugin pgoutput) publie les modifications "
    "sur les topics colduard_cdc.public.<table>. La table drivers — qui "
    "contient des données personnelles — est explicitement exclue de "
    "table.include.list pour des raisons RGPD (un topic historique "
    "coldguard_cdc.public.drivers subsiste et est documenté comme résidu)."
)
h2("4.2 Consommation CDC vers Bronze (repair_v1)")
p(
    "Le script spark-jobs/streaming/consume_cdc_bronze.py consomme les "
    "topics CDC avec un consumer group dédié "
    "(coldguard-cdc-bronze-repair) afin de ne jamais toucher aux offsets "
    "de production. Il gère l'enveloppe Debezium (champs schema/payload), "
    "les types d'opérations c/u/d/r, les tombstones, et préserve "
    "l'identité de l'événement (topic, partition, offset), l'horodatage "
    "source et l'horodatage d'ingestion. Les événements bruts sont écrits "
    "dans lakehouse/repair_v1/bronze/cdc_events (Delta)."
)
p(
    "Preuve : 19 événements CDC réels présents dans "
    "repair_v1/bronze/cdc_events après exécution du DAG repair_v1 "
    "(table Delta version 1, comptage vérifié par le job "
    "pipeline_metrics_snapshot)."
)
h2("4.3 Ingestion IoT")
p(
    "Le simulateur émet des événements JSON (event_id, shipment_id, "
    "truck_id, timestamp, temperature_c, humidity_pct, latitude, "
    "longitude, speed_kmh, door_open, compressor_on, anomaly_flag) sur le "
    "topic colduard.iot.telemetry. Pour la chaîne repair_v1, un topic de "
    "test isolé colduard.test.iot.repair est utilisé : 41 événements "
    "bruts ont été ingérés dans repair_v1/bronze/iot_telemetry "
    "(producteur de test, volume volontairement modeste)."
)

h2("4.4 Volumes et limites des données")
p(
    "Les volumes effectivement traités sont volontairement modestes : "
    "19 événements CDC, 41 événements IoT bruts, 36 candidats Silver, "
    "108 événements réconciliés, 18 expéditions Gold. Le dataset ML "
    "historique (synthetic_v2) compte 600 expéditions synthétiques. Ce "
    "volume ne justifie pas un déploiement distribué : Spark tourne en "
    "local[2] dans un conteneur unique. Le projet démontre la "
    "faisabilité architecturale, pas la montée en charge — limitation "
    "assumée et documentée."
)
h2("4.5 Robustesse de la consommation CDC")
p(
    "Le consumer utilise un groupId dédié et des offsets Kafka sans "
    "les reset : un redémarrage reprend là où il s'était arrêté "
    "(checkpointing Spark Streaming pour l'IoT, offset commit Kafka pour "
    "le CDC). Les événements sont append-only dans Bronze ; toute "
    "relecture est possible sans perte. La gestion des tombstones et des "
    "opérations de suppression (op='d') est implémentée : la donnée "
    "post-image est conservée avec son type d'opération pour permettre "
    "une reconstruction d'état en aval."
)

# ================= 5. Lakehouse =================
h1("5. Lakehouse : Bronze, Silver, Gold et Delta Lake")
h2("5.1 Choix de Delta Lake")
p(
    "Delta Lake 4.0 a été retenu (plutôt qu'Iceberg) pour ses tables "
    "ACID locales, son time travel et sa simplicité d'exploitation sur un "
    "filesystem unique — adapté à un déploiement Docker mono-hôte. La "
    "structure médallion est : Bronze = événements bruts infalsifiables ; "
    "Silver = données nettoyées, typées, dédoublonnées ; Gold = tables "
    "métier et analytiques ; Quarantaine = rejets tracés avec motif."
)
h2("5.2 Deux ensembles de tables coexistent")
p(
    "Il est essentiel de distinguer :"
)
bullets([
    "Tables canoniques (lakehouse/silver, lakehouse/gold) : écrites par "
    "le script de démonstration materialize_gold_seed.py (12 expéditions "
    "× 6 événements, mode overwrite). Elles servent de référence stable "
    "pour les KPIs, GX et le dashboard, mais ne sont PAS le produit d'un "
    "pipeline de bout en bout.",
    "Chaîne repair_v1 (lakehouse/repair_v1/) : sorties du pipeline réparé "
    "et connecté, versionnées et isolées — préfixe imposé par la règle de "
    "préservation des données.",
])
h2("5.3 Contenu physique vérifié (repair_v1)")
table(
    ["Table repair_v1", "Rôle", "Lignes (vérifié 24/12)"],
    [
        ["bronze/cdc_events", "Événements CDC bruts Debezium", "19"],
        ["bronze/iot_telemetry", "Événements IoT bruts", "41"],
        ["silver_batch/{carriers,products,trucks,shipments}",
         "Dimensions métier depuis CDC (latest-state)", "4/4/4/4"],
        ["silver_candidate/telemetry_iot", "Staging pré-porte qualité", "36"],
        ["silver/telemetry_iot", "Silver promu après gate GX", "36"],
        ["quarantine/telemetry_iot", "Rejets du classifieur stream", "4"],
        ["reconciled/events", "Événements fusionnés batch×vitesse", "108"],
        ["reconciled/shipments", "Agrégats par expédition", "18"],
        ["gold/fact_telemetry", "Fait télémétrie", "108"],
        ["gold/fact_shipments", "Fait expéditions", "18"],
        ["gold/fact_spoilage_risk", "Fait risque + label", "18"],
        ["gold/dim_{carrier,product,truck,date,geo_zone}",
         "Dimensions (dims CDC réelles)", "4/4/11/2/3"],
    ],
    widths=[5.6, 7.0, 3.4],
)
p(
    "Contrairement aux tables canoniques dont dim_carrier/dim_product ne "
    "contiennent que des lignes UNKNOWN, les dimensions repair_v1 proviennent "
    "des vraies données CDC (transporteurs, produits, camions réels de la "
    "base)."
)

# ================= 6. Qualité =================
h1("6. Data Quality : règles métier et Great Expectations")
h2("6.1 Double contrôle qualité")
p(
    "Deux mécanismes coexistent : un classifieur métier custom dans le "
    "pipeline streaming (17 motifs de rejet : température hors bornes, "
    "humidité hors plage, event_id manquant, JSON malformé, doublon, "
    "timestamp invraisemblable, etc.) qui route les rejets vers la "
    "quarantaine avec motif explicite ; et une suite Great Expectations "
    "1.x réelle (13 attendues : non-null, unicité des identifiants, "
    "plages physiques, longueur du geohash, domaine du flag anomalie, "
    "bornes de volumétrie)."
)
h2("6.2 Gate bloquant GX (repair_v1)")
p(
    "gx_silver_gate.py reste un rapport post-hoc sur les tables "
    "canoniques. Pour la chaîne repair_v1, gx_promote_gate.py implémente "
    "une porte bloquante : les candidats de "
    "repair_v1/silver_candidate/telemetry_iot ne sont promus vers "
    "repair_v1/silver/telemetry_iot qu'après succès GX ; en cas d'échec, "
    "les événements bruts restent en Bronze et dans le staging, rien "
    "n'est promu. Preuves : 36 candidats → 36 promus (succès) ; test "
    "négatif avec 4 lignes invalides → 0 promu. Le rapport d'audit "
    "audits/gx_promote_repair_v1.json trace chaque exécution."
)
h2("6.3 La suite GX en détail")
p(
    "La suite Great Expectations 1.x (fluent API) couvre 13 attendues "
    "regroupées en cinq familles : (a) complétude — event_id, shipment_id, "
    "truck_id non nuls ; (b) unicité — event_id unique dans le lot ; "
    "(c) plages physiques — température entre −40 et +40 °C, humidité "
    "entre 0 et 100 %, vitesse ≥ 0 ; (d) cohérence métier — longueur du "
    "geohash, domaine du flag anomaly, timestamps plausibles ; (e) "
    "volumétrie — bornes min/max sur le nombre de lignes du lot. Le "
    "rapport JSON produit liste chaque attente avec son statut, ce qui "
    "rend la porte auditable."
)
h2("6.4 Les 17 motifs de rejet du classifieur stream")
p(
    "Le classifieur streaming (bronze_silver_pipeline.py) évalue chaque "
    "événement brut avant Silver et affecte un motif de rejet explicite "
    "lorsqu'il échoue : missing_event_id, malformed_json, "
    "missing_shipment_id, missing_truck_id, temperature_out_of_bounds, "
    "humidity_out_of_range, speed_negative, timestamp_missing, "
    "timestamp_implausible, latitude_out_of_range, longitude_out_of_range, "
    "duplicate_event_id, door_state_invalid, compressor_state_invalid, "
    "anomaly_flag_invalid, event_type_unknown, schema_version_unsupported. "
    "Les rejets sont écrits dans repair_v1/quarantine/telemetry_iot avec "
    "leur motif — traçabilité complète, contrairement à un simple drop."
)
h2("6.5 Limites connues")
bullets([
    "Pas de validation référentielle (existence shipment/truck dans les "
    "dimensions) dans le chemin streaming.",
    "Le classifieur streaming dédoublonne par watermark sans quarantainer "
    "les doublons inter-batches (tracabilité partielle).",
    "L'ordre des événements par expédition n'est pas imposé.",
])

# ================= 7. Lakehouse suite / réconciliation =================
h1("7. Réconciliation Lambda et tables Gold")
h2("7.1 Principe")
p(
    "reconcile_lambda.py fusionne le chemin batch (silver/telemetry, "
    "données seed de référence) et le chemin speed "
    "(repair_v1/silver/telemetry_iot, flux IoT réel) selon une identité "
    "d'événement déterministe, avec dédoublonnage, précédence de source "
    "documentée et sortie idempotente. Il est désormais câblé dans la "
    "chaîne via le job bridge repair_reconcile (avant : script standalone "
    "non référencé)."
)
h2("7.2 Résultat vérifié")
p(
    "Sur repair_v1 : 108 événements réconciliés et 18 agrégats "
    "d'expéditions produits dans repair_v1/reconciled/{events,shipments,"
    "quarantine}. Les tables Gold repair_v1 (fait + dimensions) sont "
    "construites depuis ces sorties par repair_gold_build.py — sans "
    "aucune donnée codée en dur : les dimensions transporteur/produit/"
    "camion proviennent du CDC."
)

# ================= 8. Spark SQL / KPIs =================
h1("8. Traitements Spark SQL et KPIs")
p(
    "run_gold_kpis.py exécute 10 requêtes Spark SQL sur les tables Gold "
    "(et Silver pour KPI_5). Le même script, paramétré, produit le rapport "
    "canonique (audits/kpi_report_latest.json) et le rapport repair_v1 "
    "(audits/kpi_report_repair_v1.json)."
)
table(
    ["KPI", "Objet", "Résultat repair_v1 (extrait)"],
    [
        ["KPI_1", "Volume et durée d'expéditions par jour", "2 jours, "
         "12 + 6 expéditions"],
        ["KPI_2", "Excursion moyenne par camion", "11 camions"],
        ["KPI_3", "Expéditions à haut risque par zone", "2 zones "
         "(evfwg, evfwe)"],
        ["KPI_4", "Distribution du label de risque", "10 sûres / 8 à "
         "risque sur 18"],
        ["KPI_5", "Humidité par expédition (jointure Silver)", "18 lignes"],
        ["KPI_6", "Taux de risque flotte", "8/18 = 44,4 %"],
        ["KPI_7", "Pires camions (score composite)", "11 camions classés"],
        ["KPI_8", "Exposition excursion température", "8/18 expéditions "
         "concernées"],
        ["KPI_9", "Tendance quotidienne du risque", "2 points de tendance"],
        ["KPI_10", "Volume télémétrie + anomalies", "72 + 36 événements, "
         "taux anomalie ~25–28 %"],
    ],
    widths=[1.6, 8.2, 6.8],
)
p(
    "Les 10 KPIs sont calculés sans erreur sur les deux ensembles "
    "(kpi_errors vide). Le dashboard métier consomme ces rapports JSON ; "
    "un sélecteur permet de basculer entre le dataset canonique et "
    "repair_v1, avec bandeau de fraîcheur (âge du rapport)."
)

# ================= 9. ML =================
h1("9. Machine Learning avec Spark MLlib")
h2("9.1 Modèles et features")
p(
    "Deux classifieurs MLlib sont entraînés : RandomForestClassifier et "
    "GBTClassifier, via un Pipeline (VectorAssembler + classifieur). Les "
    "features dérivées des tables Gold incluent : distance, humidité "
    "moyenne, température moyenne et max, taux d'excursion, nombre "
    "d'anomalies, durée de l'expédition et indice produit. La cible est "
    "le label high_spoilage_risk_label (règle synthétique documentée — "
    "pas de labels réels de dégradation)."
)
h2("9.2 Deux entraînements distincts")
table(
    ["Entraînement", "Données", "Split", "Résultat"],
    [
        ["Modèles préservés (exp. ColdGuard-Spoilage-Risk)",
         "synthetic_v2 : 600 expéditions synthétiques",
         "hash(shipment_id) 80/20 déterministe — sans fuite",
         "RF : acc 0,726 / AUC 0,702 ; GBT : acc 0,670 / AUC 0,679 ; "
         "rappel classe à risque faible (≈0,41–0,46)"],
        ["Entraînement repair_v1 (exp. ColdGuard-Repair-v1)",
         "Gold repair_v1 : 18 expéditions",
         "hash split — 16 train / 2 test",
         "Runs MLflow réels avec métriques ; jeu de test "
         "trop petit pour toute conclusion de généralisation"],
    ],
    widths=[3.6, 4.4, 3.4, 5.2],
)
h2("9.3 Features et provenance")
p(
    "Les features sont dérivées exclusivement des tables Gold "
    "repair_v1 (ou du dataset synthetic_v2 pour les modèles préservés) : "
    "aggrégats par expédition calculés en Spark SQL (moyennes, max, "
    "taux d'excursion, comptages d'anomalies, durée) puis assemblés par "
    "VectorAssembler. Aucun identifiant brut (event_id, geohash fin) "
    "n'entre dans le vecteur de features — seuls des agrégats métier "
    "numériques/catégoriels encodés. La provenance est traçable : "
    "fact_spoilage_risk → train_repair_models.py → MLflow."
)
h2("9.4 Lecture honnête des métriques")
p(
    "Les métriques des modèles préservés sont correctes mais médiocres "
    "sur la classe minoritaire (rappel ≈0,41–0,46) : ils constituent un "
    "signal de classement, pas un outil d'alerte prêt pour la "
    "production. L'entraînement repair_v1 prouve la chaîne "
    "features→modèle→MLflow, mais avec 2 exemples de test aucune "
    "performance ne peut être extrapolée. Les labels étant synthétiques, "
    "aucune généralisation au monde réel n'est revendiquée."
)

# ================= 10. MLflow =================
h1("10. Expériences et traçabilité avec MLflow")
p(
    "MLflow 2.x héberge quatre expériences : ColdGuard-Spoilage-Risk "
    "(runs RF/GBT préservés : 5feb37b7…, 2364c27e…), "
    "ColdGuard-Spoilage-Risk-Evaluation, ColdGuard-Repair-v1 (runs "
    "8c052b1d… RF et 32fd9fc6… GBT sur features repair_v1), et "
    "coldguard_repair_orchestration (run aea7cae5… créé par le DAG, "
    "tags airflow_dag_run_id, pipeline_stage=repair_v1). Les métriques, "
    "paramètres et artefacts (modèles, rapports d'évaluation JSON) sont "
    "réels ; les runs préservés n'ont jamais été écrasés."
)

# ================= 11. Airflow =================
h1("11. Orchestration Airflow et validation du pipeline")
h2("11.1 Architecture d'orchestration")
p(
    "Les DAGs ne soumettent pas Spark directement : ils passent par un "
    "pont HTTP spark_submit_broker.py (127.0.0.1:8765) qui applique une "
    "allowlist de jobs, une authentification par jeton Bearer "
    "(SPARK_BRIDGE_TOKEN), un verrou single-flight et un journal "
    "d'audit JSONL. Chaque job exécute spark-submit-coldguard.sh dans le "
    "conteneur spark-jupyter."
)
h2("11.2 DAG repair_v1 — exécution réelle")
p(
    "Le DAG colduard_repair_pipeline (12 tâches) a été exécuté "
    "manuellement le 24 décembre 2026 : validate_inputs → cdc_bronze → "
    "cdc_dims → iot_stream → silver_batch → gx_gate → reconcile → "
    "gold_build → gold_kpis → ml_train → metrics_snapshot → mlflow_log. "
    "Résultat : 12/12 succès, run manual__2026-12-24T19:19:00+00:00. "
    "Tous les jobs sont idempotents (chemins versionnés, anti-jointures, "
    "rejouabilité vérifiée lors d'un second passage)."
)
h2("11.3 Détail d'exécution du DAG repair_v1")
table(
    ["Tâche", "Job bridge", "Durée (s)", "Rôle"],
    [
        ["validate_inputs", "validate_inputs", "≈6", "Pré-checks sources"],
        ["cdc_bronze", "repair_cdc_bronze", "55,6", "CDC → bronze CDC"],
        ["cdc_dims", "repair_cdc_dims", "100,2", "Dimensions silver_batch"],
        ["iot_stream", "repair_iot_stream", "70,6", "IoT → bronze→candidate→quarantaine"],
        ["silver_batch", "repair_silver_batch", "102,5", "Batch silver/shipments"],
        ["gx_gate", "repair_gx_gate", "77,0", "Promotion GX bloquante"],
        ["reconcile", "repair_reconcile", "87,6", "Fusion batch×speed"],
        ["gold_build", "repair_gold_build", "129,6", "Tables Gold repair_v1"],
        ["gold_kpis", "repair_kpis", "108,4", "10 KPIs → JSON"],
        ["ml_train", "repair_ml_train", "98,0", "RF+GBT → MLflow"],
        ["metrics_snapshot", "repair_metrics_snapshot", "≈116", "Snapshot métriques tables"],
        ["mlflow_log", "(local)", "≈1", "Run orchestration MLflow"],
    ],
    widths=[3.0, 4.0, 2.2, 6.8], font=9,
)
h2("11.4 DAG production — statut honnête")
p(
    "Le DAG de production colduard_lambda_pipeline existe, parse "
    "correctement et reste en pause : il n'a jamais été déclenché de "
    "bout en bout. Ses tâches gold_build sont en mode dry-run et "
    "ml_train_evaluate en mode verify-only. Le DAG de démonstration "
    "coldguard_demo_pipeline est également en pause. Ne pas confondre la "
    "réussite du DAG repair_v1 (preuve de chaîne connectée) avec une "
    "validation du pipeline de production."
)

# ================= 12. Dashboard/Grafana/catalogue =================
h1("12. Dashboard, Grafana et catalogue de métadonnées")
h2("12.1 Dashboard métier")
p(
    "dashboards/business_dashboard.html affiche les 10 KPIs (cartes "
    "synthétiques, tableaux par KPI, tendance KPI_9) depuis le rapport "
    "JSON. La version finale ajoute un sélecteur de dataset (canonique / "
    "repair_v1) et un bandeau de fraîcheur calculé depuis "
    "generated_at_utc. Données toujours étiquetées synthétiques/démo."
)
h2("12.2 Grafana")
p(
    "Grafana 11.3 est provisionné avec quatre datasources Infinity : "
    "Spark UI (:4040), MLflow (:5000), Airflow API et le serveur JSON de "
    "métriques (:8090). Le dashboard colduard-platform (v2) comporte 10 "
    "panneaux : applications/jobs Spark, expériences MLflow, DAGs "
    "Airflow, KPIs Gold, et — nouveauté — un tableau des tables "
    "lakehouse (lignes + version Delta) et l'historique des jobs du "
    "bridge Spark. Honnêteté : les panneaux pipeline reposent sur un "
    "snapshot JSON régénéré par pipeline_metrics_snapshot.py + "
    "merge_pipeline_metrics.py ; il n'y a PAS de stack Prometheus ni "
    "d'alerting. Ce n'est pas du monitoring temps réel continu."
)
h2("12.3 Catalogue de métadonnées")
p(
    "catalog/data_catalog.json + DATA_CATALOG.md sont régénérés par "
    "generate_catalog.py en ne retenant que les tables possédant "
    "physiquement un _delta_log (32 datasets). Le lignage a été réécrit "
    "pour refléter la réalité : chaque table canonique est marquée "
    "« seed:materialize_gold_seed.py » et chaque table repair_v1 porte "
    "sa source réelle (kafka:colduard_cdc…, gx_promote_gate, "
    "reconcile_lambda…). Fini les lignages fictifs (ex. dim_carrier "
    "canonique n'est plus présenté comme issu du CDC). Limite : catalogue "
    "snapshot, pas de serveur OpenMetadata/Amundsen."
)

# ================= 13. Sécurité/RGPD =================
h1("13. Sécurité, gouvernance et RGPD")
h2("13.1 Mesures en place")
bullets([
    "Exclusion de la table drivers (PII) du table.include.list Debezium.",
    "Bridge Spark : allowlist de jobs, jeton Bearer, verrou "
    "single-flight, journal d'audit.",
    "Secrets d'infrastructure via .env (gitignoré) pour Airflow DB, "
    "bridge token, Grafana admin.",
    "Pseudonymiseur HMAC disponible (governance/gdpr/pseudonymize.py).",
])
h2("13.2 Inventaire des données personnelles")
table(
    ["Donnée", "Où", "Traitement RGPD"],
    [
        ["drivers (table PostgreSQL)", "Source CDC",
         "Exclue de table.include.list — jamais publiée"],
        ["coldguard_cdc.public.drivers (topic)", "Kafka (résidu historique)",
         "Documenté ; aucune consommation ; purge non implémentée"],
        ["shipment_id / event_id / truck_id", "Lakehouse + MLflow",
         "Identifiants métier synthétiques ; pas de PII directe"],
        ["Features ML (8–10 colonnes numériques)", "Gold → MLlib",
         "Aucune feature PII ; prédictions = shipment_id + score"],
    ],
    widths=[4.6, 5.0, 6.8], font=9,
)
h2("13.3 Écarts assumés")
bullets([
    "Secrets externalisés pour le dépôt : POSTGRES_PASSWORD via .env "
    "et `${env:...}` côté Kafka Connect — le mot de passe n'apparaît "
    "plus en clair dans les fichiers versionnés ; reste à vérifier "
    "que .env n'est jamais commité.",
    "Le pseudonymiseur n'est pas câblé dans le pipeline (dormant).",
    "Aucune rétention ni purge RGPD implémentée ; le topic historique "
    "coldguard_cdc.public.drivers conserve des messages PII.",
    "Pas d'authentification sur Spark UI, Kafka-UI, MLflow ; Grafana "
    "admin/admin par défaut.",
    "Pas de chiffrement TLS interne.",
])
p(
    "Le projet ne prétend donc pas à la conformité RGPD : il documente "
    "une posture de prototype local avec inventaire honnête des données "
    "personnelles et des écarts."
)

# ================= 14. Tests/limites/conclusion =================
h1("14. Tests, résultats, limites et conclusion")
h2("14.1 Tests exécutés et preuves")
table(
    ["Test", "Résultat"],
    [
        ["CDC → repair_v1/bronze", "19 événements CDC réels ingérés "
         "(enveloppe Debezium gérée)"],
        ["IoT → Bronze/Candidate/Quarantine", "41 / 36 / 4 événements "
         "(rejets motivés)"],
        ["Gate GX positif", "36/36 candidats promus"],
        ["Gate GX négatif", "4 lignes invalides → 0 promues (bloquant)"],
        ["Réconciliation Lambda", "108 événements, 18 expéditions → "
         "repair_v1/reconciled"],
        ["Gold repair_v1", "8 tables dérivées, dims CDC réelles"],
        ["KPIs repair_v1", "10/10 sans erreur"],
        ["ML repair_v1 → MLflow", "Runs RF/GBT exp. ColdGuard-Repair-v1"],
        ["DAG repair_v1 E2E", "12/12 tâches success "
         "(manual__2026-12-24T19:19)"],
        ["Idempotence", "Second passage DAG complet : aucune écriture "
         "dupliquée, tables canoniques inchangées"],
        ["Run MLflow orchestration", "run aea7cae5… FINISHED, tags DAG"],
    ],
    widths=[6.5, 10.1],
)
h2("14.2 Limites")
bullets([
    "Données 100 % synthétiques, volume modeste (18 expéditions "
    "repair_v1, 600 pour le dataset ML) — ne justifie pas un cluster "
    "distribué ; prototype académique.",
    "ML : labels synthétiques, test repair_v1 = 2 exemples ; rappel "
    "classe à risque ≈0,41–0,46 sur les modèles préservés.",
    "Pas d'exactly-once universel : idempotence par foreachBatch + "
    "anti-jointure, prouvée sur scénarios isolés.",
    "DAG production jamais exécuté ; gold_build canonique en dry-run.",
    "Grafana = snapshots JSON, pas de métriques temps réel/alerting.",
    "RGPD partiel, pas de rétention/purge, pseudonymiseur non intégré ; "
    "secrets externalisés pour le dépôt mais .env à ne jamais committer.",
    "Dépôt Git : premier commit vers GitHub ; pas encore de CI/CD ni de "
    "protection de branche.",
    "Catalogue = snapshot daté, pas de catalog server.",
])
h2("14.3 Perspectives")
bullets([
    "Données réelles et volume industriel : capteurs terrain, labels de "
    "dégradation constatés, scale-out Spark/Kafka.",
    "Sécurité durcie : secrets externalisés (Vault/env), TLS, "
    "authentification sur les UI, chiffrement au repos.",
    "RGPD complet : pseudonymisation câblée à l'ingestion Silver, "
    "politique de rétention et procédures d'effacement, purge du topic "
    "drivers résiduel.",
    "MLOps : réentraînement planifié, model registry, alerting sur la "
    "dérive des métriques, monitoring Prometheus temps réel.",
    "Catalogage vivant (OpenMetadata/Amundsen) et lignée colonne.",
    "CI/CD et tests de non-régression sur le dépôt GitHub.",
])
h2("14.4 Conclusion")
p(
    "ColdGuard AI démontre une chaîne décisionnelle Big Data complète et "
    "vérifiable : ingestion Kafka/Debezium, lakehouse médallion Delta, "
    "contrôle qualité réel (GX bloquant), réconciliation Lambda, "
    "analytique Spark SQL, ML Spark MLlib tracé MLflow, orchestration "
    "Airflow exécutée de bout en bout sur la chaîne repair_v1, et "
    "restauration dashboard/Grafana. La rigueur du rapport tient à la "
    "distinction permanente entre démonstration connectée (repair_v1) et "
    "tables canoniques de référence (seed), ainsi qu'à l'absence de "
    "revendication de mise en production. Les perspectives incluent "
    "l'industrialisation (données réelles, scale-out, sécurité durcie), "
    "le catalogage vivant et l'industrialisation du MLOps."
)

# ================= ANNEXE A =================
h1("Annexe A — Preuves et artefacts")
bullets([
    "audits/kpi_report_latest.json et audits/kpi_report_repair_v1.json "
    "(10 KPIs chacun, kpi_errors vide).",
    "audits/gx_promote_repair_v1.json (gate GX bloquant).",
    "audits/pipeline_metrics_latest.json (32 tables, versions Delta, "
    "jobs bridge).",
    "MLflow : 4 expériences, runs RF/GBT préservés et runs repair_v1.",
    "Airflow : run manual__2026-12-24T19:19:00+00:00, 12/12 succès.",
    "catalog/DATA_CATALOG.md — 32 datasets, lignage physique.",
    "docs/CAHIER_DES_CHARGES_COMPARISON.md §6 — matrice de conformité "
    "avant/après réparation.",
])

# ================= ANNEXE B — fiche contributions =================
h1("Annexe B — Fiche de répartition des contributions (résumé)")
p(
    "La fiche complète et signable est fournie en document standalone "
    "Fiche_Repartition_Contributions_Final. Composition : quatre membres "
    "confirmés par l'équipe — Salma AIT DADA, Ayoub KHERRAF, Hamza "
    "MOUSSAID, Anass KHATTAB. Écart signalé : le cahier des charges "
    "exige un trinôme ; cette composition à quatre doit être validée "
    "académiquement. Aucune signature ni date n'est pré-remplie.",
    size=10,
)
table(
    ["Membre", "Domaine de responsabilité proposé"],
    [
        ["Salma AIT DADA",
         "Lakehouse médallion Delta, jobs Spark batch/streaming, KPI "
         "Spark SQL, dashboard métier, catalogue de métadonnées"],
        ["Ayoub KHERRAF",
         "Qualité des données (classifieur + Great Expectations), dataset "
         "ML, modèles Spark MLlib, suivi MLflow, évaluation"],
        ["Hamza MOUSSAID",
         "Orchestration Airflow + bridge Spark, monitoring Grafana, "
         "audit sécurité/RGPD, documentation et rapports"],
        ["Anass KHATTAB",
         "Ingestion et qualité : Kafka, Debezium, Kafka Connect (CDC), "
         "lakehouse médallion, contrôles qualité des données"],
    ],
    widths=[3.4, 13.2], font=9,
)
p(
    "Les travaux transverses (architecture Lambda, intégration E2E, "
    "tests, rédaction collective) sont communs à tous les membres. "
    "Détail et champs de signature : voir le document standalone.",
    size=10, italic=True,
)

# footer page numbers
footer = sec.footer.paragraphs[0]
footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = footer.add_run()
fld = OxmlElement("w:fldSimple"); fld.set(qn("w:instr"), "PAGE")
footer._p.append(fld)

os.makedirs(os.path.dirname(OUT), exist_ok=True)
doc.save(OUT)
print("SAVED", OUT)
