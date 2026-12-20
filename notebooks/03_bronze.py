# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_bronze – BRONZE layer
# MAGIC Reads the raw JSON pages of one resource/day, explodes the Bundle into one row per FHIR resource
# MAGIC and appends it to a Delta table. The full resource is kept as a JSON string (`resource_json`),
# MAGIC so nothing is lost and schema changes in the API cannot break the load.
# MAGIC
# MAGIC Re-running the same day is safe: that day's partition of rows is replaced.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource", "Patient", "FHIR resource")
dbutils.widgets.text("run_date", "", "Run date YYYY-MM-DD (blank = yesterday UTC)")
resource = dbutils.widgets.get("resource")
run_date = resolve_run_date(dbutils.widgets.get("run_date"))

from pyspark.sql import functions as F

raw_dir  = f"{RAW_ROOT}/{resource}/ingest_date={run_date}/"
bronze_t = tbl(SCHEMA_BRONZE, resource.lower())

# Only the parts of the Bundle we need. "resource STRING" returns the whole resource object as JSON text.
bundle_schema = """
  link  ARRAY<STRUCT<relation: STRING, url: STRING>>,
  entry ARRAY<STRUCT<fullUrl: STRING, resource: STRING>>
"""

raw = (spark.read.schema(bundle_schema).option("multiLine", True).json(raw_dir)
       .select(F.col("_metadata.file_path").alias("source_file"),
               F.expr("filter(link, x -> x.relation = 'self')[0].url").alias("api_url_or_params"),
               F.explode("entry").alias("e")))

bronze = (raw
    .select("source_file", "api_url_or_params", F.col("e.resource").alias("resource_json"))
    .filter(F.get_json_object("resource_json", "$.resourceType") == resource)   # drop OperationOutcome etc.
    .withColumn("resource_type",  F.lit(resource))
    .withColumn("resource_id",    F.get_json_object("resource_json", "$.id"))
    .withColumn("version_id",     F.get_json_object("resource_json", "$.meta.versionId"))
    .withColumn("last_updated",   F.expr("try_cast(get_json_object(resource_json, '$.meta.lastUpdated') as timestamp)"))
    # extraction time is encoded in the file name written by 02_raw_ingest
    .withColumn("extraction_timestamp",
                F.expr("try_to_timestamp(regexp_extract(source_file, '_([0-9]{14})[.]json$', 1), 'yyyyMMddHHmmss')"))
    .withColumn("ingest_date",    F.lit(run_date).cast("date"))
    .withColumn("bronze_load_timestamp", F.current_timestamp())
    .select("resource_type", "resource_id", "version_id", "last_updated", "resource_json",
            "extraction_timestamp", "api_url_or_params", "source_file", "ingest_date", "bronze_load_timestamp"))

n = bronze.count()
print(f"{resource} {run_date}: {n} rows to write to {bronze_t}")

if n > 0:
    if table_exists(bronze_t):
        (bronze.write.format("delta").mode("overwrite")
               .option("replaceWhere", f"ingest_date = '{run_date}'").saveAsTable(bronze_t))
    else:
        bronze.write.format("delta").saveAsTable(bronze_t)
