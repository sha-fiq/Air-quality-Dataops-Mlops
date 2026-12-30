# Modular technical report

The editable source for the detailed OpenAQ DataOps/MLOps report is
[`main.tex`](main.tex). Content is separated into `chapters/`, and the
repository-level compatibility entry point is
[`../AIR_QUALITY_TECHNICAL_REPORT.tex`](../AIR_QUALITY_TECHNICAL_REPORT.tex).

## Build from the repository root

Install a LaTeX distribution with TikZ, `booktabs`, `tabularx`, `longtable`,
`listings`, `hyperref`, and `bookmark`. Then run:

```powershell
New-Item -ItemType Directory -Force docs/technical_report/build
pdflatex -interaction=nonstopmode -halt-on-error -output-directory=docs/technical_report/build docs/technical_report/main.tex
pdflatex -interaction=nonstopmode -halt-on-error -output-directory=docs/technical_report/build docs/technical_report/main.tex
Copy-Item docs/technical_report/build/main.pdf docs/technical_report/AIR_QUALITY_TECHNICAL_REPORT.pdf
```

The second run updates the table of contents and cross-references. Add manually
captured images using the filenames in
[`screenshots/README.md`](screenshots/README.md). The report arranges its 24
screenshot slots across five appendix pages and shows a clearly labeled
placeholder for each missing image.

The source is designed for a 50-page submission, but the final count depends on
LaTeX pagination and the inserted images. Verify the page count in the compiled
PDF before describing it as exactly 50 pages. The report source is not a
substitute for a compiled PDF, live screenshots, test execution, or actual Jira
records.
