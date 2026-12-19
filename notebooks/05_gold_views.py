# Databricks notebook source
# MAGIC %md
# MAGIC # 05_gold_views – GOLD layer
# MAGIC Reporting views on top of the *current* silver rows. Safe to re-run.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

S, G, M = f"{CATALOG}.{SCHEMA_SILVER}", f"{CATALOG}.{SCHEMA_GOLD}", f"{CATALOG}.{SCHEMA_META}"

views = {}

views["dim_patient"] = f"""
SELECT id AS patient_id, family_name, given_name, gender, birth_date,
       floor(months_between(current_date(), birth_date) / 12) AS age_years,
       active, city, state, postal_code, country, effective_from AS last_changed_at
FROM {S}.patient WHERE is_current"""

views["fact_encounter"] = f"""
SELECT id AS encounter_id, patient_id, status, class_code, type_text,
       period_start, period_end,
       (unix_timestamp(period_end) - unix_timestamp(period_start)) / 3600.0 AS duration_hours
FROM {S}.encounter WHERE is_current"""

views["fact_observation"] = f"""
SELECT id AS observation_id, patient_id, encounter_id, status, category_code,
       code_code, code_display, effective_datetime, value_number, value_unit, value_string
FROM {S}.observation WHERE is_current"""

views["fact_condition"] = f"""
SELECT id AS condition_id, patient_id, encounter_id, clinical_status, verification_status,
       category_code, code_code, code_display, onset_datetime, recorded_date
FROM {S}.condition WHERE is_current"""

views["vw_patient_summary"] = f"""
SELECT p.patient_id, p.given_name, p.family_name, p.gender, p.age_years,
       coalesce(e.n, 0) AS encounters, coalesce(o.n, 0) AS observations, coalesce(c.n, 0) AS conditions
FROM {G}.dim_patient p
LEFT JOIN (SELECT patient_id, count(*) n FROM {G}.fact_encounter   GROUP BY patient_id) e USING (patient_id)
LEFT JOIN (SELECT patient_id, count(*) n FROM {G}.fact_observation GROUP BY patient_id) o USING (patient_id)
LEFT JOIN (SELECT patient_id, count(*) n FROM {G}.fact_condition   GROUP BY patient_id) c USING (patient_id)"""

views["vw_top_conditions"] = f"""
SELECT code_code, code_display, count(*) AS cases, count(DISTINCT patient_id) AS patients
FROM {G}.fact_condition WHERE code_display IS NOT NULL
GROUP BY code_code, code_display ORDER BY cases DESC"""

views["vw_encounters_by_day"] = f"""
SELECT to_date(period_start) AS encounter_date, class_code, status, count(*) AS encounters
FROM {G}.fact_encounter WHERE period_start IS NOT NULL
GROUP BY to_date(period_start), class_code, status"""

views["vw_ingestion_audit"] = f"""
SELECT resource_type, run_date, count(*) AS pages, sum(entries_in_page) AS entries,
       min(api_called_at) AS first_call, max(data_saved_at) AS last_saved
FROM {M}.api_call_log GROUP BY resource_type, run_date"""

# dim/fact views must exist before the views that read them (dict keeps insertion order)
for name, sql in views.items():
    spark.sql(f"CREATE OR REPLACE VIEW {G}.{name} AS {sql}")
    print("created", f"{G}.{name}")
