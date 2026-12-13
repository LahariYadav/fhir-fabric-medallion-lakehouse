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
# Creates the control, state and log tables in `lh_process_control`.
# # Before running, upload the repo's `config/*.json` files to `lh_process_control` under `Files/config/`.
# Control tables are overwritten from those files on every run. State and log tables are only created if missing.

# PARAMETERS CELL ********************

config_folder = "Files/config"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_utils%run nb_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

CONTROL_FILES = {
    "source_control": "source_control.json",
    "landingBronze_control": "landing_control.json",
    "silver_config": "silver_config.json",
    "gold_control": "gold_control.json",
}
STATE_TABLES = ["watermark_log", "audit_log", "api_call_log"]


def read_config_file(file_name):
    path = f"{lakehouse_path('control')}/{config_folder}/{file_name}"
    return json.loads(notebookutils.fs.head(path, 1024 * 1024))


for table, file_name in CONTROL_FILES.items():
    rows = read_config_file(file_name)
    for row in rows:
        row["modified_at"] = utc_now()
        # Nested values are stored as JSON strings.
        for key, value in row.items():
            if isinstance(value, (dict, list)):
                row[key] = json.dumps(value)
    write_control_table(table, rows, mode="overwrite")
    print(f"{table}: seeded {len(rows)} rows")

for table in STATE_TABLES:
    write_control_table(table, [], mode="ignore")
    print(f"{table}: ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
