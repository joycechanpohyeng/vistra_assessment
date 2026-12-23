# Vistra GEP Data Engineer Assignment — PySpark implementation

This project implements a batch ETL pipeline for the supplied legacy entity data. It uses **PySpark** for ingestion, standardisation, duplicate handling, validation and output generation. MySQL loading is optional and requires a configured JDBC connection.

## Project structure

- `data/legacy_entities.csv` — input data converted from the supplied Excel workbook; original column names are preserved.
- `src/` — Spark session, configuration, transformations and orchestration.
- `sql/schema.sql` — target MySQL table definition.
- `docs/` — mapping, quality decisions and AWS deployment design.
- `output/` — generated clean dataset, quarantine dataset and JSON quality report.
- `utils/` — share use utility function, sparksession
## Requirements

- Python 3.10+
- Apache Spark / PySpark 3.5.x
- install dbeaver
- pip -r install requirements.txt

Install Python packages:

```bash
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## Run locally

```bash
python -m src.pipeline --input data/legacy_entities.csv --output output
```

Spark writes CSV output as directories containing part files:
- `output/clean_entities.csv`
- `output/quality_report.json`
- `output/rejected_entities.json`


## Data handling decisions

- Empty strings are converted to null; text is trimmed.
- Entity type, status and country values are mapped to target mapping values.
- Registration numbers are uppercased and whitespace is removed.
- Dates are parsed from supported source formats. 
- Registration number is the primary duplicate key. Repeated keys with conflicting incorporation dates are moved to rejected file for further monitoring.
- When registration number is absent, only an exact entity name + incorporation date + country-code key is considered a duplicate.
- Missing/invalid mandatory target fields and invalid email formats move to further monitoring. Optional fields such as state code, industry and contact email may remain null.
- Source `EntityID` is retained as `source_entity_id` for traceability

