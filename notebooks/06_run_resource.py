# Databricks notebook source
# MAGIC %md
# MAGIC # 06_run_resource – runs Raw -> Bronze -> Silver for ONE resource
# MAGIC The workflow calls this once per resource (Patient -> Encounter -> Observation -> Condition).

# COMMAND ----------

dbutils.widgets.text("resource", "Patient", "FHIR resource")
dbutils.widgets.text("run_date", "", "Run date YYYY-MM-DD (blank = yesterday UTC)")
args = {"resource": dbutils.widgets.get("resource"), "run_date": dbutils.widgets.get("run_date")}

for step in ["./02_raw_ingest", "./03_bronze", "./04_silver_scd2"]:
    print(f"--- {step} {args}")
    dbutils.notebook.run(step, 3600, args)       # raises if the child notebook fails -> task fails
print("done", args)
