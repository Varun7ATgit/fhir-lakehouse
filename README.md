# FHIR Medallion Lakehouse on Databricks

Incremental ingestion of the public HAPI FHIR R4 API (`Patient`, `Encounter`, `Observation`, `Condition`) into a Raw → Bronze → Silver (SCD Type 2) → Gold lakehouse on Databricks Free Edition (Unity Catalog, serverless, Delta).

## Run summary
- **Dates loaded:** 2026-12-17, 2026-12-18, 2026-12-19 (one `_lastUpdated` day window per run, UTC), plus 2026-12-20 for Patient to demonstrate SCD2.
- **Pagination:** 100 records per page, following the server's `next` link, capped at 20 pages per resource per day.
- **Row counts (current):** Patient `3145`, Encounter `78`, Observation `1392`, Condition `64` current silver rows (see `docs/pipeline_documentation.md`, section 9).
- **SCD2 proof:** test patient `1170607` has 2 silver rows (version 1 closed, version 2 current); screenshot in `Screenshots/`.
- **Run the job:** Databricks → Jobs & Pipelines → `fhir_daily_load` → *Run now with different parameters* → set `run_date` (YYYY-MM-DD, oldest day first). Blank = yesterday (UTC).
- **Task order:** `setup → patient → encounter → observation → condition → gold_views` (job definition in `Workflows/`).

## Repo layout
```
notebooks/
  00_config.py              all settings + silver column mapping (no hardcoding elsewhere)
  01_setup.py               schemas, volume, audit table (run once)
  02_raw_ingest.py          API -> raw JSON files (pagination) + call log
  03_bronze.py              raw JSON -> Delta (metadata columns)
  04_silver_scd2.py         clean, dedupe, SCD Type 2 merge
  05_gold_views.py          reporting views
  06_run_resource.py        raw -> bronze -> silver for one resource (used by the workflow)
  99_optional_scd2_demo.py  creates/updates a test patient to prove SCD2
Workflows/                  exported Databricks job definition
Screenshots/                evidence of runs and results
docs/                       pipeline_documentation.md (main document), architecture.md
```

## How to reproduce
1. Import this repo into Databricks as a **Git folder**.
2. Run `notebooks/01_setup` once (creates schemas, Volume and audit table).
3. Create the job `fhir_daily_load` from the definition in `Workflows/`, or build the six tasks by hand (each resource task runs `06_run_resource` with `resource=<name>`; `run_date` comes from the job parameter).
4. Run the job for each day, oldest first.

Full documentation: [`docs/pipeline_documentation.md`](docs/pipeline_documentation.md)
