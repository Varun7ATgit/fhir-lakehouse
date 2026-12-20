# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_silver_scd2 – SILVER layer (clean + dedupe + SCD Type 2)
# MAGIC 1. Read the day's bronze rows, flatten the JSON with the column map in `00_config`.
# MAGIC 2. Clean (trim, empty -> NULL, safe type casts) and deduplicate (latest version per id).
# MAGIC 3. Compare with the current silver row by hash. If new -> insert. If changed -> close the old row
# MAGIC    (`is_current=false`, `effective_to`) and insert the new row. Unchanged rows are ignored.
# MAGIC
# MAGIC Process days in chronological order.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource", "Patient", "FHIR resource")
dbutils.widgets.text("run_date", "", "Run date YYYY-MM-DD (blank = yesterday UTC)")
resource = dbutils.widgets.get("resource")
run_date = resolve_run_date(dbutils.widgets.get("run_date"))

from pyspark.sql import functions as F, Window

bronze_t = tbl(SCHEMA_BRONZE, resource.lower())
silver_t = tbl(SCHEMA_SILVER, resource.lower())
cols     = SILVER_COLUMNS[resource]
col_names = [c[0] for c in cols]

# COMMAND ----------

# MAGIC %md ## 1. Flatten + clean

# COMMAND ----------

def extract(path, dtype):
    if dtype == "string":
        return F.expr(f"nullif(trim(get_json_object(resource_json, '{path}')), '')")
    if dtype == "ref":      # "Patient/123" -> "123"
        return F.expr(f"nullif(regexp_extract(get_json_object(resource_json, '{path}'), '([^/]+)$', 1), '')")
    return F.expr(f"try_cast(get_json_object(resource_json, '{path}') as {dtype})")   # try_cast = NULL on bad data

if not table_exists(bronze_t):
    dbutils.notebook.exit(f"No bronze table {bronze_t} yet (nothing was ingested) - skipping silver")

src = spark.table(bronze_t).filter(F.col("ingest_date") == F.lit(run_date).cast("date"))

flat = src.select(
    F.col("resource_id").alias("id"),
    *[extract(p, t).alias(n) for n, p, t in cols],
    F.col("version_id"),
    F.col("last_updated"),
    F.col("extraction_timestamp"),
    F.col("ingest_date"),
).filter(F.col("id").isNotNull())

# keep only the latest version of each id in this batch
w = Window.partitionBy("id").orderBy(F.col("last_updated").desc(), F.col("extraction_timestamp").desc())
dedup = flat.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "extraction_timestamp")

# hash of all business columns -> used to detect change
hash_expr = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in col_names]), 256)

incoming = (dedup
    .withColumn("row_hash", hash_expr)
    .withColumn("effective_from", F.coalesce(F.col("last_updated"), F.current_timestamp()))
    .withColumn("effective_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
    .withColumn("silver_load_timestamp", F.current_timestamp()))

print(f"{resource} {run_date}: {incoming.count()} distinct resources in bronze")

# COMMAND ----------

# MAGIC %md ## 2. SCD Type 2 merge

# COMMAND ----------

if not table_exists(silver_t):                      # first run: create empty table with the right schema
    incoming.limit(0).write.format("delta").saveAsTable(silver_t)

current = (spark.table(silver_t).filter("is_current")
           .select(F.col("id").alias("c_id"), F.col("row_hash").alias("c_hash")))

changed = (incoming.join(current, incoming["id"] == current["c_id"], "left")
           .filter("c_hash IS NULL OR c_hash <> row_hash"))

new_versions   = changed.drop("c_id", "c_hash").withColumn("merge_key", F.lit(None).cast("string"))
rows_to_close  = (changed.filter("c_id IS NOT NULL").drop("c_id", "c_hash")
                  .withColumn("merge_key", F.col("id")))
staged = new_versions.unionByName(rows_to_close)
staged.createOrReplaceTempView("staged_changes")

target_cols = spark.table(silver_t).columns
insert_cols = ", ".join(target_cols)
insert_vals = ", ".join(f"s.{c}" for c in target_cols)

spark.sql(f"""
MERGE INTO {silver_t} t
USING staged_changes s
ON t.id = s.merge_key AND t.is_current = true
WHEN MATCHED THEN UPDATE SET t.is_current = false, t.effective_to = s.effective_from
WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
""")

stats = spark.sql(f"SELECT count(*) AS total_rows, sum(CAST(is_current AS INT)) AS current_rows FROM {silver_t}").first()
print(f"{silver_t}: total_rows={stats.total_rows}, current_rows={stats.current_rows}")
