# Architecture

```mermaid
flowchart LR
  API[HAPI FHIR R4 API] -->|"_lastUpdated window + pagination"| RAW
  RAW["RAW<br/>Volume: raw JSON pages<br/>Resource/ingest_date=YYYY-MM-DD/"] --> BRONZE
  BRONZE["BRONZE (Delta)<br/>1 row per resource version<br/>+ metadata"] --> SILVER
  SILVER["SILVER (Delta, SCD2)<br/>cleaned, deduped, history"] --> GOLD
  GOLD["GOLD (views)<br/>dim / fact / summary"] --> BI[Power BI]
  API -.-> LOG[(fhir_meta.api_call_log)]
```

## Orchestration (Databricks Workflow `fhir_daily_load`)
`setup` → `Patient` → `Encounter` → `Observation` → `Condition` → `gold_views`
Each resource task runs `06_run_resource` = `02_raw_ingest` → `03_bronze` → `04_silver_scd2`.

## Locations
| Layer | Location |
|---|---|
| Raw | `/Volumes/workspace/fhir_raw/landing/<Resource>/ingest_date=<date>/<Resource>_pNNNN_<yyyymmddHHMMSS>.json` |
| Bronze | `workspace.fhir_bronze.{patient,encounter,observation,condition}` |
| Silver | `workspace.fhir_silver.{patient,encounter,observation,condition}` |
| Gold | `workspace.fhir_gold.{dim_patient,fact_encounter,fact_observation,fact_condition,vw_*}` |
| Audit | `workspace.fhir_meta.api_call_log` |

## Metadata and versioning columns
* **api_call_log**: `api_called_at` (when API was called), `data_saved_at` (when file was saved), `api_url`, `http_status`, `page_number`, `entries_in_page`, `file_path`.
* **Bronze**: `extraction_timestamp`, `api_url_or_params`, `source_file`, `ingest_date`, `bronze_load_timestamp`, plus `resource_id`, `version_id`, `last_updated`.
* **Silver (SCD2)**: `effective_from`, `effective_to`, `is_current`, `row_hash`, `silver_load_timestamp`.

## Table relationships
```mermaid
erDiagram
  DIM_PATIENT ||--o{ FACT_ENCOUNTER : patient_id
  DIM_PATIENT ||--o{ FACT_OBSERVATION : patient_id
  DIM_PATIENT ||--o{ FACT_CONDITION : patient_id
  FACT_ENCOUNTER ||--o{ FACT_OBSERVATION : encounter_id
  FACT_ENCOUNTER ||--o{ FACT_CONDITION : encounter_id
```
The public HAPI server is a shared sandbox, so some encounters/observations point to patients that are not in the loaded window (orphan keys). Gold views use LEFT JOINs so no rows are lost.

## Design decisions
* **Incremental** = one `_lastUpdated` day window per run (`ge` day start, `lt` next day, UTC). Pages follow the server's `next` link.
* **Raw is never modified.** Re-running a day adds new files; bronze/silver de-duplicate.
* **Bronze keeps the full resource as JSON text**, so API schema changes never break ingestion; silver extracts typed columns using the mapping in `00_config.py`.
* **SCD2** compares a SHA-256 hash of all business columns against the current silver row. Changed → old row closed, new row inserted. Unchanged → nothing.
* **Assumptions/limits**: days are processed in chronological order; deletes on the server are not tracked; `MAX_PAGES` caps each resource/day.
