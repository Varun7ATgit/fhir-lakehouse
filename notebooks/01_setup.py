# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_setup – run once: creates schemas, the raw Volume and the audit table

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

for s in [SCHEMA_RAW, SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD, SCHEMA_META]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_RAW}.{VOLUME_RAW}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {LOG_TABLE} (
  run_id            STRING    COMMENT 'one id per notebook run',
  resource_type     STRING,
  run_date          DATE      COMMENT 'the day whose _lastUpdated window was loaded',
  page_number       INT,
  api_url           STRING    COMMENT 'full URL incl. query params',
  http_status       INT,
  entries_in_page   INT,
  file_path         STRING    COMMENT 'where the raw JSON page was saved',
  api_called_at     TIMESTAMP COMMENT 'when the API was called',
  data_saved_at     TIMESTAMP COMMENT 'when the file was written to the Volume'
)
""")

print("Setup done. RAW_ROOT =", RAW_ROOT)
