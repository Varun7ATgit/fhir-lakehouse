# Databricks notebook source
# MAGIC %md
# MAGIC # 00_config – single place for every setting (nothing is hard-coded elsewhere)
# MAGIC Other notebooks load this with `%run ./00_config`.

# COMMAND ----------

from datetime import date, datetime, timedelta, timezone

# ---------- Unity Catalog layout ----------
CATALOG       = "workspace"          # default catalog in Databricks Free Edition
SCHEMA_RAW    = "fhir_raw"           # holds the Volume with raw JSON files
SCHEMA_BRONZE = "fhir_bronze"
SCHEMA_SILVER = "fhir_silver"
SCHEMA_GOLD   = "fhir_gold"
SCHEMA_META   = "fhir_meta"          # pipeline/audit tables
VOLUME_RAW    = "landing"

RAW_ROOT = f"/Volumes/{CATALOG}/{SCHEMA_RAW}/{VOLUME_RAW}"
LOG_TABLE = f"{CATALOG}.{SCHEMA_META}.api_call_log"

# ---------- FHIR API ----------
FHIR_BASE_URL = "https://hapi.fhir.org/baseR4"
PAGE_SIZE     = 100      # _count per page
MAX_PAGES     = 20       # safety cap per resource/day (keeps free tier happy). Set None for no cap.
HTTP_TIMEOUT  = 60
HTTP_RETRIES  = 4

# Order matters: this is the orchestration order
RESOURCES = ["Patient", "Encounter", "Observation", "Condition"]

# ---------- Silver column mapping: (column_name, FHIR json path, type) ----------
# type "ref" = FHIR reference like "Patient/123" -> "123"
SILVER_COLUMNS = {
    "Patient": [
        ("family_name",   "$.name[0].family",        "string"),
        ("given_name",    "$.name[0].given[0]",      "string"),
        ("gender",        "$.gender",                "string"),
        ("birth_date",    "$.birthDate",             "date"),
        ("active",        "$.active",                "boolean"),
        ("phone",         "$.telecom[0].value",      "string"),
        ("city",          "$.address[0].city",       "string"),
        ("state",         "$.address[0].state",      "string"),
        ("postal_code",   "$.address[0].postalCode", "string"),
        ("country",       "$.address[0].country",    "string"),
    ],
    "Encounter": [
        ("status",        "$.status",                "string"),
        ("class_code",    "$.class.code",            "string"),
        ("type_text",     "$.type[0].text",          "string"),
        ("patient_id",    "$.subject.reference",     "ref"),
        ("period_start",  "$.period.start",          "timestamp"),
        ("period_end",    "$.period.end",            "timestamp"),
    ],
    "Observation": [
        ("status",              "$.status",                              "string"),
        ("category_code",       "$.category[0].coding[0].code",          "string"),
        ("code_system",         "$.code.coding[0].system",               "string"),
        ("code_code",           "$.code.coding[0].code",                 "string"),
        ("code_display",        "$.code.coding[0].display",              "string"),
        ("patient_id",          "$.subject.reference",                   "ref"),
        ("encounter_id",        "$.encounter.reference",                 "ref"),
        ("effective_datetime",  "$.effectiveDateTime",                   "timestamp"),
        ("value_number",        "$.valueQuantity.value",                 "double"),
        ("value_unit",          "$.valueQuantity.unit",                  "string"),
        ("value_string",        "$.valueString",                         "string"),
    ],
    "Condition": [
        ("clinical_status",     "$.clinicalStatus.coding[0].code",       "string"),
        ("verification_status", "$.verificationStatus.coding[0].code",   "string"),
        ("category_code",       "$.category[0].coding[0].code",          "string"),
        ("code_code",           "$.code.coding[0].code",                 "string"),
        ("code_display",        "$.code.coding[0].display",              "string"),
        ("patient_id",          "$.subject.reference",                   "ref"),
        ("encounter_id",        "$.encounter.reference",                 "ref"),
        ("onset_datetime",      "$.onsetDateTime",                       "timestamp"),
        ("recorded_date",       "$.recordedDate",                        "date"),
    ],
}

# ---------- helpers ----------
def tbl(schema, name):
    return f"{CATALOG}.{schema}.{name}"

def resolve_run_date(value):
    """Blank -> yesterday (UTC). Otherwise validate YYYY-MM-DD and return the string."""
    if not value or not value.strip():
        return (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    return datetime.strptime(value.strip(), "%Y-%m-%d").date().isoformat()

def table_exists(full_name):
    return spark.catalog.tableExists(full_name)
