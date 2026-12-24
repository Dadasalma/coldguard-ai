# Rapport Technique LaTeX — ColdGuard AI (EMSI)

## Structure
- `main.tex` : document maître (identité visuelle EMSI, charte typographique, inclusion des 15 chapitres, annexes et figures).
- `references.bib` : bibliographie BibTeX (documentations officielles et références Big Data).
- `chapters/` : `ch01_intro.tex` à `ch15_conclusion.tex` et `annexes.tex`.
- `figures/` : `fig_01_architecture.tex` à `fig_08_restitution.tex` (diagrammes vectoriels TikZ).
- `logs/` : journaux `stdout`/`stderr` de compilation.
- `ColdGuard_AI_Rapport.pdf` : PDF compilé et vérifié.

## Compilation (pdfLaTeX + BibTeX)
```bash
cd docs/latex
pdflatex -interaction=nonstopmode main.tex
bibtex main
pdflatex -interaction=nonstopmode main.tex
pdflatex -interaction=nonstopmode main.tex
cp main.pdf ColdGuard_AI_Rapport.pdf
```

## Notes
- Logo officiel EMSI : aucun logo n'étant présent dans le dépôt, un emplacement explicite `[PLACEHOLDER: LOGO_EMSI_OFFICIEL]` est conservé sur la page de garde.
- Aucun fichier de production, volume Docker, checkpoint, table Delta, run MLflow ou DAG Airflow n'a été modifié.
