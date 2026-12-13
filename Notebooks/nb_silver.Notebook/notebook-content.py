# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_silver
# Cleans, types and deduplicates new bronze rows, then merges them into SCD Type 2 tables in `lh_silver`.
# Columns, types, keys and change tracking come from `silver_config`. Columns that are not configured pass through as strings.

# PARAMETERS CELL ********************

source_name = "hapi_fhir"
environment = "dev"
entity = ""           # one endpoint, or empty for all active endpoints in load_order
run_mode = "incremental"  # "incremental" or "full" (re-read all of bronze)
pipeline_run_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Load metadata describes the load, not the resource, so it never creates a new version.
LOAD_COLUMNS = ["file_path", "extraction_timestamp", "api_url_or_params", "fabric_created_at"]


def column_config(landing_id):
    """silver_config rows for one entity, including the rows shared by all entities."""
    rows = load_config("silver_config").filter(
        F.col("landing_id").isNull() | (F.col("landing_id") == landing_id)).collect()
    return {row["column_name"]: row for row in rows}


def clean(bronze, columns):
    """Trim strings, turn blanks into nulls and apply silver_config."""
    source = bronze.select(*[
        F.col(f"`{name}`") if name in LOAD_COLUMNS
        else F.expr(f"nullif(trim(`{name}`), '')").alias(name) for name in bronze.columns])
    selected = [F.col(f"`{name}`") for name in source.columns if name not in columns]
    for name, rule in columns.items():
        source_column = rule["source_column"] or name
        # Configured columns always exist, even when no record in this batch has them.
        value = F.col(f"`{source_column}`") if source_column in source.columns else F.lit(None).cast("string")
        if rule["json_path"]:
            value = F.get_json_object(value, rule["json_path"])
        selected.append(value.alias(name))
    typed = source.select(*selected)
    return typed.select(*[
        F.expr(f"try_cast(`{name}` AS {columns[name]['data_type']})").alias(name) if name in columns
        else F.col(f"`{name}`") for name in typed.columns])


def load_silver(config, run_id):
    table, landing_id = config["destination_table"], config["landing_id"]
    with audit("silver", landing_id, table, run_id, pipeline_run_id) as record:
        if not table_exists("bronze", table):
            print(f"{table}: no bronze data yet")
            return
        watermark = None if run_mode == "full" else get_watermark("silver", landing_id)
        bronze = read_table("bronze", table).filter(is_new_since(watermark))
        new_watermark = latest_load(bronze)
        record["watermark_from"], record["watermark_to"] = watermark, new_watermark or watermark
        if new_watermark is None:
            print(f"{table}: no new rows")
            return

        columns = column_config(landing_id)
        keys = [name for name, rule in columns.items() if rule["is_primary_key"]]
        sequence = [name for name, rule in columns.items() if rule["is_sequence"]]
        if not keys or len(sequence) != 1:
            raise ValueError(f"{table}: silver_config needs at least one key and exactly one sequence column")

        rows = (clean(bronze, columns)
                .dropna(subset=keys + sequence)
                .withColumn("fabric_created_at", F.lit(utc_now())))
        untracked = LOAD_COLUMNS + [name for name, rule in columns.items() if not rule["is_tracked_for_scd2"]]

        record["rows_read"] = bronze.count()
        record["rows_written"] = scd2_merge(rows, "silver", table, keys, sequence[0], untracked)
        set_watermark("silver", landing_id, new_watermark)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = str(uuid.uuid4())
for config in load_entities(source_name, environment, entity):
    load_silver(config, run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
