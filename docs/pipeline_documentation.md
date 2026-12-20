# FHIR Data Ingestion & Analytics – Pipeline Documentation

## 1. Overview
This project ingests four FHIR R4 resources (Patient, Encounter, Observation, Condition) from the public HAPI FHIR server, incrementally, and models them in a Medallion lakehouse on Databricks Free Edition. Every layer is built with Spark notebooks and orchestrated by a Databricks Workflow.

| Item | Choice |
|---|---|
| Platform | Databricks Free Edition (serverless compute, Unity Catalog, Delta Lake) |
| Source | `https://hapi.fhir.org/baseR4` (JSON) |
| Version control | GitHub, connected through a Databricks Git folder |
| Orchestration | Databricks Workflow `fhir_daily_load` |
| Language | PySpark / Spark SQL |

## 2. Architecture
```mermaid
flowchart LR
  API[HAPI FHIR R4 API] -->|"_lastUpdated day window + pagination"| RAW
  RAW["RAW<br/>Unity Catalog Volume<br/>raw JSON pages, unchanged"] --> BRONZE
  BRONZE["BRONZE (Delta)<br/>one row per resource version<br/>+ metadata"] --> SILVER
  SILVER["SILVER (Delta)<br/>cleaned, deduplicated<br/>SCD Type 2 history"] --> GOLD
  GOLD["GOLD (views)<br/>dimension, facts, summaries"]
  API -.-> LOG[(fhir_meta.api_call_log)]
```

## 3. Where everything lives
| Layer | Location |
|---|---|
| Raw | `/Volumes/workspace/fhir_raw/landing/<Resource>/ingest_date=<YYYY-MM-DD>/<Resource>_pNNNN_<yyyymmddHHMMSS>.json` |
| Bronze | `workspace.fhir_bronze.{patient, encounter, observation, condition}` |
| Silver | `workspace.fhir_silver.{patient, encounter, observation, condition}` |
| Gold | `workspace.fhir_gold.{dim_patient, fact_encounter, fact_observation, fact_condition, vw_patient_summary, vw_top_conditions, vw_encounters_by_day, vw_ingestion_audit}` |
| Audit | `workspace.fhir_meta.api_call_log` |

## 4. Orchestration
Workflow `fhir_daily_load` (definition exported in `Workflows/`). Tasks run in this order, each depending on the previous one:

`setup` → `patient` → `encounter` → `observation` → `condition` → `gold_views`

* `setup` runs `01_setup` (idempotent: `CREATE ... IF NOT EXISTS`).
* Each resource task runs `06_run_resource` with `resource=<Name>`. That notebook calls `02_raw_ingest` → `03_bronze` → `04_silver_scd2` in sequence, and fails the task if any step fails.
* `gold_views` runs `05_gold_views` (`CREATE OR REPLACE VIEW`, safe to re-run).
* **Job parameter `run_date`** (YYYY-MM-DD, UTC). Blank means yesterday. It is passed down to every notebook.
* Because the job takes a date, it can be scheduled daily or run manually to backfill days, oldest first.

### How to run
1. Jobs & Pipelines → `fhir_daily_load` → **Run now with different parameters**.
2. Enter `run_date`, for example `2026-12-17`, then run. Repeat for each later day.

## 5. Layer details

### 5.1 Raw
* Each API response page is saved **exactly as received** (no parsing or changes).
* Bucketed by date and resource: `<Resource>/ingest_date=<date>/`. One file per page.
* File names carry a page number and the UTC extraction time. Re-running a day adds new files and never overwrites old ones, so raw keeps the full history.

### 5.2 Bronze
One row per resource version found in the raw files. The full resource is kept as JSON text so API changes never break loading, and nothing is lost.

| Column | Meaning |
|---|---|
| `resource_type`, `resource_id`, `version_id`, `last_updated` | Identity and server version info |
| `resource_json` | The complete FHIR resource |
| `extraction_timestamp` | When the API page was fetched |
| `api_url_or_params` | The full request URL including query parameters |
| `source_file` | The raw file the row came from |
| `ingest_date` | The day window loaded |
| `bronze_load_timestamp` | When the row was written to bronze |

Re-running a day replaces that day's bronze rows (`replaceWhere`), so loads are idempotent.

### 5.3 Silver
Built by `04_silver_scd2`:
1. **Flatten** JSON into typed columns using the mapping in `00_config.py` (`SILVER_COLUMNS`). Adding a column means adding one line to the config.
2. **Clean:** trim text, turn empty strings into NULL, convert FHIR references such as `Patient/123` to `123`, use safe casts (`try_cast`) so bad values become NULL instead of failing.
3. **Deduplicate:** keep the latest version of each id in the batch (by `last_updated`, then `extraction_timestamp`).
4. **SCD Type 2:** see section 6.

### 5.4 Gold
Views on the *current* silver rows (`is_current = true`):

| View | Purpose |
|---|---|
| `dim_patient` | Patient dimension with computed age |
| `fact_encounter` | Encounters with duration in hours |
| `fact_observation` | Observations with values and units |
| `fact_condition` | Conditions with status and onset |
| `vw_patient_summary` | Encounter, observation and condition counts per patient |
| `vw_top_conditions` | Most frequent conditions |
| `vw_encounters_by_day` | Encounter counts by date, class and status |
| `vw_ingestion_audit` | Pages and entries per resource and day, from the call log |

## 6. Incremental loading and versioning

### 6.1 Incremental extraction
* Each run requests one day: `_lastUpdated=ge<day>T00:00:00Z` and `_lastUpdated<next day>`, sorted by `_lastUpdated`, 100 records per page.
* **Pagination:** the pipeline follows the Bundle's `next` link until there is none, or until `MAX_PAGES` (20, configurable) is reached, in which case it logs a warning.
* HTTP calls use a 60 second timeout and up to 4 retries with back-off.

### 6.2 Tracking calls and saves
`fhir_meta.api_call_log` has one row per API call:

| Column | Meaning |
|---|---|
| `run_id` | One id per notebook run |
| `resource_type`, `run_date`, `page_number` | What was loaded |
| `api_url`, `http_status`, `entries_in_page` | The call and its result |
| `file_path` | Where the raw page was saved |
| `api_called_at` | **When the API was called** |
| `data_saved_at` | **When the data was saved** |

### 6.3 SCD Type 2 (change detection and history)
Silver tables keep every version of a record.

| Column | Meaning |
|---|---|
| `row_hash` | SHA-256 of all business columns, used to detect change |
| `effective_from` | When this version became valid (the server's `last_updated`) |
| `effective_to` | When it was replaced (NULL for the current version) |
| `is_current` | `true` for the latest version |
| `silver_load_timestamp` | When the row was written to silver |

For each incoming record, the hash is compared with the current silver row:
* **New id:** insert as current.
* **Hash changed:** close the old row (`is_current = false`, `effective_to` set) and insert the new row as current, in one Delta `MERGE`.
* **Hash unchanged:** nothing happens, so re-running a day creates no duplicates.

**Demonstrated example** (test patient `1170607`, created and then updated on the HAPI server through `99_optional_scd2_demo`, with the day reloaded in between):

| id | city | version_id | effective_from | effective_to | is_current |
|---|---|---|---|---|---|
| 1170607 | Pune | 1 | `2026-12-20T14:44:19.790+00:00` | `2026-12-20T14:58:28.272+00:00` | false |
| 1170607 | Mumbai | 2 | `2026-12-20T14:58:28.272+00:00` | NULL | true |

## 7. Table relationships
```mermaid
erDiagram
  DIM_PATIENT ||--o{ FACT_ENCOUNTER : patient_id
  DIM_PATIENT ||--o{ FACT_OBSERVATION : patient_id
  DIM_PATIENT ||--o{ FACT_CONDITION : patient_id
  FACT_ENCOUNTER ||--o{ FACT_OBSERVATION : encounter_id
  FACT_ENCOUNTER ||--o{ FACT_CONDITION : encounter_id
```
| Relationship | Key |
|---|---|
| Encounter → Patient | `fact_encounter.patient_id = dim_patient.patient_id` |
| Observation → Patient / Encounter | `patient_id`, `encounter_id` |
| Condition → Patient / Encounter | `patient_id`, `encounter_id` |

The HAPI server is a shared public sandbox, so some encounters, observations or conditions reference patients that were not in the loaded window. Gold views use LEFT JOINs so no rows are lost.

## 8. Metadata and versioning by table
| Table | Metadata / versioning columns |
|---|---|
| `api_call_log` | `api_called_at`, `data_saved_at`, `api_url`, `file_path`, `run_id` |
| Bronze | `extraction_timestamp`, `api_url_or_params`, `source_file`, `ingest_date`, `bronze_load_timestamp`, `version_id`, `last_updated` |
| Silver | `row_hash`, `effective_from`, `effective_to`, `is_current`, `version_id`, `ingest_date`, `silver_load_timestamp` |
| Gold | Views over current silver rows; dimensions expose `last_changed_at`; load audit is available in `vw_ingestion_audit` |

## 9. Results of the run
**Dates loaded:** 2026-12-17, 2026-12-18, 2026-12-19 (full job), and 2026-12-20 for Patient (SCD2 demonstration).

| Resource | Raw pages | Bronze rows | Silver rows (all versions) | Silver rows (current) |
|---|---|---|---|---|
| Patient | `4374` | `3146` | `3145` | `48` |
| Encounter | `78` | `78` | `78` | `3` |
| Observation | `1392` | `1392` | `1392` | `16` |
| Condition | `64` | `64` | `64` | `3` |


Bronze can have more rows than silver because silver removes duplicates. Evidence is in `Screenshots/`.

## 10. Validation queries
```sql
-- Calls, pages and entries per resource and day
SELECT resource_type, run_date, count(*) AS pages, sum(entries_in_page) AS entries
FROM workspace.fhir_meta.api_call_log GROUP BY ALL ORDER BY 1, 2;

-- Versions per record (SCD2)
SELECT id, count(*) AS versions FROM workspace.fhir_silver.patient GROUP BY id HAVING count(*) > 1;

-- Gold
SELECT * FROM workspace.fhir_gold.vw_patient_summary LIMIT 20;
```

## 11. Design decisions, assumptions and limitations
* **Bronze stores JSON text** instead of inferred nested columns. This is robust against FHIR's variable structure; silver extracts typed columns from an explicit mapping.
* **Day windows** make runs repeatable and allow backfills. Days should be processed oldest first so SCD2 history is in order.
* **MAX_PAGES = 20** keeps usage within Free Edition limits. If a day has more data than 20 pages, the remainder is not loaded; raise the value in `00_config.py` to load everything.
* **Server-side deletes** are not tracked.
* **Only the current version** of a record is returned by the search API, so changes are detected when a record appears again in a later day window, not from the server's own history.
* **Dataflow Gen2** is a Microsoft Fabric feature; the assignment allows Spark for the silver layer, which is what is used.
* Optional extensions (XML ingestion, Power BI report) are **not** implemented.

## 12. Requirement checklist
| Requirement | Where it is met |
|---|---|
| Ingest 2–3 days with pagination | Dates 17–19 Dec 2026; `02_raw_ingest` follows `next` links |
| Raw responses stored as-is, bucketed by date, folder per object | Volume path in section 3 |
| JSON converted to Delta, in bronze | `03_bronze` |
| `extraction_timestamp`, `api_url_or_params` | Bronze columns |
| Track when API called and data saved | `api_call_log` |
| Detect daily changes, keep history (SCD2) | `04_silver_scd2`, section 6.3 |
| Silver cleaned and deduplicated with Spark | `04_silver_scd2` |
| Gold views for reporting | `05_gold_views` |
| Order Patient → Encounter → Observation → Condition, with logging and loading | Workflow `fhir_daily_load` |
| Modular, reusable, no hardcoding | Settings in `00_config.py`; one notebook per step, parameterised |
| Code, notebooks, pipeline setup, documentation | `notebooks/`, `Workflows/`, `docs/`, this document |
