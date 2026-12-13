# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_setup
# Creates the process control tables in `lh_process_control`. No files need to be uploaded.
#
# `source_control` and `landingBronze_control` are overwritten from the definitions below on every run, so change
# them here. State and log tables are only created if missing.

# PARAMETERS CELL ********************

environment = "dev"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %run nb_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Seed rows
# The only place where the source and its endpoints are defined. Add an endpoint by adding it to `ENDPOINTS`.

# CELL ********************

SOURCES = [
    {"source_id": 1, "source_name": "hapi_fhir", "base_url": "https://hapi.fhir.org/baseR4",
     "auth_type": "none", "secret_ref": None},
]

# In load order.
ENDPOINTS = ["Patient", "Encounter", "Observation", "Condition"]

LANDING = [
    {"id": order, "source_id": 1, "endpoint": endpoint, "url": None,
     "api_parameters": json.dumps({"_count": 100, "_sort": "_lastUpdated"}), "response_format": "json",
     "watermark_column": "_lastUpdated", "incremental_days": 3, "overlap_minutes": 5, "max_pages": 0,
     "load_order": order, "destination_bronze_table": endpoint.lower(), "schema": "dbo", "bronze_load": "append"}
    for order, endpoint in enumerate(ENDPOINTS, start=1)
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table, rows in {"source_control": SOURCES, "landingBronze_control": LANDING}.items():
    stamped = [{**row, "is_active": True, "environment": environment, "modified_at": utc_now()} for row in rows]
    write_control_table(table, stamped, mode="overwrite")
    print(f"{table}: {len(stamped)} rows")

for table in ["watermark_log", "audit_log", "api_call_log"]:
    write_control_table(table, [], mode="ignore")
    print(f"{table}: ready")

for table in ["source_control", "landingBronze_control"]:
    display(read_control_table(table))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
