# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_raw_ingest – RAW layer
# MAGIC Calls the FHIR API (with pagination) for one resource and one day (`_lastUpdated` window),
# MAGIC saves every response page **unchanged** to the Volume and logs each call.
# MAGIC
# MAGIC Folder: `<RAW_ROOT>/<Resource>/ingest_date=YYYY-MM-DD/<Resource>_p0001_<UTC yyyymmddHHmmss>.json`

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource", "Patient", "FHIR resource")
dbutils.widgets.text("run_date", "", "Run date YYYY-MM-DD (blank = yesterday UTC)")

resource = dbutils.widgets.get("resource")
run_date = resolve_run_date(dbutils.widgets.get("run_date"))
assert resource in RESOURCES, f"Unknown resource {resource}"
print(resource, run_date)

# COMMAND ----------

import os, time, uuid, requests
from pyspark.sql import types as T

def get_with_retry(url, params=None):
    last_err = None
    for attempt in range(1, HTTP_RETRIES + 1):
        try:
            r = requests.get(url, params=params, timeout=HTTP_TIMEOUT,
                             headers={"Accept": "application/fhir+json"})
            if r.status_code == 200:
                return r
            last_err = f"HTTP {r.status_code}: {r.text[:200]}"
        except requests.RequestException as e:
            last_err = str(e)
        time.sleep(2 ** attempt)          # 2,4,8,16 s back-off
    raise RuntimeError(f"API call failed after {HTTP_RETRIES} tries: {last_err}")

day_start = datetime.strptime(run_date, "%Y-%m-%d")
day_end   = day_start + timedelta(days=1)
fmt = "%Y-%m-%dT%H:%M:%SZ"

first_params = [
    ("_lastUpdated", "ge" + day_start.strftime(fmt)),
    ("_lastUpdated", "lt" + day_end.strftime(fmt)),
    ("_sort", "_lastUpdated"),
    ("_count", str(PAGE_SIZE)),
]

out_dir = f"{RAW_ROOT}/{resource}/ingest_date={run_date}"
os.makedirs(out_dir, exist_ok=True)

run_id = str(uuid.uuid4())
log_rows, page, total_entries = [], 0, 0
url, params = f"{FHIR_BASE_URL}/{resource}", first_params

while url:
    page += 1
    called_at = datetime.now(timezone.utc)
    resp = get_with_retry(url, params)
    bundle = resp.json()
    n_entries = len(bundle.get("entry", []))

    file_path = f"{out_dir}/{resource}_p{page:04d}_{called_at.strftime('%Y%m%d%H%M%S')}.json"
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(resp.text)                     # saved exactly as received
    saved_at = datetime.now(timezone.utc)

    log_rows.append((run_id, resource, datetime.strptime(run_date, "%Y-%m-%d").date(), page,
                     resp.url, resp.status_code, n_entries, file_path, called_at, saved_at))
    total_entries += n_entries

    # follow the server-provided "next" link (pagination)
    url = next((l["url"] for l in bundle.get("link", []) if l.get("relation") == "next"), None)
    params = None                              # next link already contains all params
    if url and MAX_PAGES and page >= MAX_PAGES:
        print(f"WARNING: MAX_PAGES={MAX_PAGES} reached, stopping early.")
        break

print(f"{resource}: {page} page(s), {total_entries} entries saved to {out_dir}")

# COMMAND ----------

log_schema = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("resource_type", T.StringType()),
    T.StructField("run_date", T.DateType()),
    T.StructField("page_number", T.IntegerType()),
    T.StructField("api_url", T.StringType()),
    T.StructField("http_status", T.IntegerType()),
    T.StructField("entries_in_page", T.IntegerType()),
    T.StructField("file_path", T.StringType()),
    T.StructField("api_called_at", T.TimestampType()),
    T.StructField("data_saved_at", T.TimestampType()),
])
spark.createDataFrame(log_rows, log_schema).write.mode("append").saveAsTable(LOG_TABLE)
