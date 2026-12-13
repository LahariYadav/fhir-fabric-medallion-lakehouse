# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_utils
# Shared helpers, loaded by other notebooks with `%run nb_utils`: lakehouse paths, table IO, config, watermarks and auditing.

# CELL ********************

import json
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

LAKEHOUSES = {
    "bronze": "lh_bronze",
    "silver": "lh_silver",
    "gold": "lh_gold",
    "control": "lh_process_control",
}

# Columns of every control, state and log table (all in the control lakehouse).
_COMMON = "`is_active` boolean, `environment` string, `modified_at` timestamp"
TABLE_SCHEMAS = {
    "source_control": "`source_id` int, `source_name` string, `base_url` string, `auth_type` string, "
                      "`secret_ref` string, " + _COMMON,
    "landingBronze_control": "`id` int, `source_id` int, `endpoint` string, `url` string, `api_parameters` string, "
                             "`response_format` string, `watermark_column` string, `incremental_days` int, "
                             "`overlap_minutes` int, `max_pages` int, `load_order` int, "
                             "`destination_bronze_table` string, `schema` string, `bronze_load` string, " + _COMMON,
    "silver_config": "`table` string, `column_name` string, `data_type` string, `is_primary_key` boolean, "
                     "`is_tracked_for_scd2` boolean, " + _COMMON,
    "gold_control": "`gold_table` string, `type` string, `source_tables` string, `watermark_column` string, "
                    "`scd2_columns` string, `load_order` int, " + _COMMON,
    "watermark_log": "`source` string, `entity` string, `layer` string, `environment` string, "
                     "`last_loaded_value` string, `updated_at` timestamp",
    "audit_log": "`run_id` string, `pipeline_run_id` string, `layer` string, `source` string, `entity` string, "
                 "`name` string, `start_time` timestamp, `end_time` timestamp, `duration_sec` double, "
                 "`status` string, `rows_read` long, `rows_written` long, `watermark_from` string, "
                 "`watermark_to` string, `error` string",
    "api_call_log": "`run_id` string, `source` string, `entity` string, `page_number` int, `url` string, "
                    "`params` string, `status_code` int, `called_at` timestamp, `record_count` int, "
                    "`response_file_path` string",
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def utc_now():
    return datetime.now(timezone.utc)


def to_iso(value):
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_iso(value):
    """Parse a date or timestamp string; values without an offset are read as UTC."""
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


_lakehouse_paths = {}


def lakehouse_path(layer):
    if layer not in _lakehouse_paths:
        _lakehouse_paths[layer] = notebookutils.lakehouse.get(LAKEHOUSES[layer]).properties["abfsPath"]
    return _lakehouse_paths[layer]


def table_path(layer, table, schema="dbo"):
    return f"{lakehouse_path(layer)}/Tables/{schema}/{table}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def read_control_table(table):
    return spark.read.format("delta").load(table_path("control", table))


def write_control_table(table, rows, mode="append"):
    """Write dict rows to a control-lakehouse table using its declared schema."""
    schema = TABLE_SCHEMAS[table]
    columns = [part.strip().split("`")[1] for part in schema.split(",")]
    data = [tuple(row.get(column) for column in columns) for row in rows]
    writer = spark.createDataFrame(data, schema).write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.save(table_path("control", table))


def load_config(table, environment):
    """Active rows of a control table for one environment, as dicts."""
    df = read_control_table(table)
    rows = df.filter((df.is_active == True) & (df.environment == environment)).collect()
    return [row.asDict() for row in rows]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_watermark(source, entity, layer, environment):
    df = read_control_table("watermark_log")
    rows = df.filter(
        (df.source == source) & (df.entity == entity) & (df.layer == layer) & (df.environment == environment)
    ).collect()
    return rows[0]["last_loaded_value"] if rows else None


def set_watermark(source, entity, layer, environment, value):
    from delta.tables import DeltaTable

    update = spark.createDataFrame(
        [(source, entity, layer, environment, value, utc_now())], TABLE_SCHEMAS["watermark_log"]
    )
    (DeltaTable.forPath(spark, table_path("control", "watermark_log")).alias("t")
        .merge(update.alias("s"),
               "t.source = s.source AND t.entity = s.entity AND t.layer = s.layer AND t.environment = s.environment")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


@contextmanager
def audit(layer, source, entity, name, run_id, pipeline_run_id=""):
    """Write one audit_log row for the wrapped step; failures are logged and re-raised.

    The caller may set rows_read, rows_written, watermark_from and watermark_to on the yielded dict.
    """
    record = {"run_id": run_id, "pipeline_run_id": pipeline_run_id, "layer": layer, "source": source,
              "entity": entity, "name": name, "start_time": utc_now(), "status": "success"}
    try:
        yield record
    except Exception as exc:
        record["status"] = "failure"
        record["error"] = f"{type(exc).__name__}: {exc}"[:4000]
        raise
    finally:
        record["end_time"] = utc_now()
        record["duration_sec"] = (record["end_time"] - record["start_time"]).total_seconds()
        write_control_table("audit_log", [record])
        print(f"[audit] {layer}/{entity}: {record['status']} in {record['duration_sec']:.1f}s, "
              f"read={record.get('rows_read')}, written={record.get('rows_written')}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
