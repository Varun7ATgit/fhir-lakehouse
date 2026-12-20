# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 99_optional_scd2_demo – prove SCD2 works without waiting days
# MAGIC 1. Run **action=create** -> a test Patient is added to the public HAPI server (note the id printed).
# MAGIC 2. Run the workflow with `run_date` = today (UTC).
# MAGIC 3. Run **action=update** with that `patient_id` (city is changed).
# MAGIC 4. Run the workflow again with the same `run_date`.
# MAGIC 5. `SELECT * FROM workspace.fhir_silver.patient WHERE id = '<id>' ORDER BY effective_from` -> 2 rows (1 closed, 1 current).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import requests
dbutils.widgets.dropdown("action", "create", ["create", "update"])
dbutils.widgets.text("patient_id", "", "patient_id (for update)")
action, pid = dbutils.widgets.get("action"), dbutils.widgets.get("patient_id")
H = {"Content-Type": "application/fhir+json", "Accept": "application/fhir+json"}

patient = {"resourceType": "Patient", "active": True, "gender": "female", "birthDate": "1990-05-17",
           "name": [{"family": "ScdDemo", "given": ["Test"]}],
           "address": [{"city": "Pune", "country": "IN"}]}

if action == "create":
    r = requests.post(f"{FHIR_BASE_URL}/Patient", json=patient, headers=H, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    print("Created Patient id =", r.json()["id"])
else:
    patient["id"] = pid
    patient["address"] = [{"city": "Mumbai", "country": "IN"}]       # the change
    r = requests.put(f"{FHIR_BASE_URL}/Patient/{pid}", json=patient, headers=H, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    print("Updated Patient", pid, "-> version", r.json()["meta"]["versionId"])
