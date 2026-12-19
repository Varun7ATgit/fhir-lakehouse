# FHIR Medallion Lakehouse on Databricks

Incremental ingestion of HAPI FHIR R4 (`Patient`, `Encounter`, `Observation`, `Condition`) into a Raw → Bronze → Silver (SCD2) → Gold lakehouse on Databricks Free Edition.

## Repo layout
```
notebooks/
  00_config.py              all settings + silver column mapping
  01_setup.py               schemas, volume, audit table (run once)
  02_raw_ingest.py          API -> raw JSON files (pagination) + call log
  03_bronze.py              raw JSON -> Delta (metadata columns)
  04_silver_scd2.py         clean, dedupe, SCD Type 2 merge
  05_gold_views.py          reporting views
  06_run_resource.py        raw -> bronze -> silver for one resource (used by the workflow)
  99_optional_scd2_demo.py  creates/updates a test patient to prove SCD2
docs/architecture.md        diagrams, table relationships, design decisions
```

## How to run
1. Import this repo as a Databricks **Git folder**.
2. Run `notebooks/01_setup` once.
3. Create the workflow from the README steps in the chat guide: tasks `setup → Patient → Encounter → Observation → Condition → gold_views`, each resource task calling `06_run_resource` with `resource=<name>` and `run_date={{job.parameters.run_date}}`.
4. Run the job for 2–3 consecutive days by setting the `run_date` job parameter (YYYY-MM-DD), oldest first. Blank = yesterday (UTC).
5. Verify with the SQL checks in the chat guide, then see `docs/architecture.md`.

## Notes
* Free Edition blocks most outbound internet. Verify your account with LinkedIn (Settings) or use the full 14-day Databricks trial if `hapi.fhir.org` is unreachable.
* Optional extensions (XML, Power BI) are described in the chat guide.
