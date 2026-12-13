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
# Shared helpers, loaded by other notebooks with `%run nb_utils`: paths, table IO, metadata, watermarks, auditing and merges.

# CELL ********************

import json
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")
# New source columns are added to existing tables automatically.
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

LAKEHOUSES = {
    "bronze": "lh_bronze",
    "silver": "lh_silver",
    "gold": "lh_gold",
    "control": "lh_process_control",
}

# Tables in the control lakehouse. Each fact is stored once; tables refer to each other by id:
#   landingBronze_control.source_id -> source_control
#   silver_config.landing_id        -> landingBronze_control (null = applies to every entity)
#   gold_source.gold_id             -> gold_control
#   gold_source.landing_id / source_gold_id -> the silver table / gold table it reads
#   audit_log.control_id            -> landing_id (landing, bronze, silver) or gold_id (gold)
#   watermark_log.control_id        -> landing_id (landing, silver) or gold_source_id (gold)
#   api_call_log.audit_id           -> audit_log
CONFIG_SCHEMAS = {
    "source_control": "`source_id` int, `source_name` string, `base_url` string, `auth_type` string, "
                      "`secret_ref` string, `environment` string, `is_active` boolean, `modified_at` timestamp",
    "landingBronze_control": "`landing_id` int, `source_id` int, `endpoint` string, `api_parameters` string, "
                             "`response_format` string, `watermark_column` string, `incremental_days` int, "
                             "`overlap_minutes` int, `max_pages` int, `load_order` int, `destination_table` string, "
                             "`is_active` boolean, `modified_at` timestamp",
    "silver_config": "`landing_id` int, `column_name` string, `source_column` string, `json_path` string, "
                     "`data_type` string, `is_primary_key` boolean, `is_sequence` boolean, "
                     "`is_tracked_for_scd2` boolean, `is_active` boolean, `modified_at` timestamp",
    "gold_control": "`gold_id` int, `gold_table` string, `gold_type` string, `key_column` string, "
                    "`load_order` int, `is_active` boolean, `modified_at` timestamp",
    "gold_source": "`gold_source_id` int, `gold_id` int, `landing_id` int, `source_gold_id` int, "
                   "`is_active` boolean, `modified_at` timestamp",
}
LOG_SCHEMAS = {
    "watermark_log": "`layer` string, `control_id` int, `last_loaded_value` string, `updated_at` timestamp",
    "audit_log": "`audit_id` string, `run_id` string, `pipeline_run_id` string, `layer` string, `control_id` int, "
                 "`start_time` timestamp, `end_time` timestamp, `duration_sec` double, `status` string, "
                 "`rows_read` long, `rows_written` long, `watermark_from` string, `watermark_to` string, "
                 "`error` string",
    "api_call_log": "`audit_id` string, `page_number` int, `url` string, `params` string, `status_code` int, "
                    "`called_at` timestamp, `record_count` int, `response_file_path` string",
}
TABLE_SCHEMAS = {**CONFIG_SCHEMAS, **LOG_SCHEMAS}


def schema_columns(table):
    return [part.strip().split("`")[1] for part in TABLE_SCHEMAS[table].split(",")]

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


def table_exists(layer, table):
    return DeltaTable.isDeltaTable(spark, table_path(layer, table))


def read_table(layer, table):
    return spark.read.format("delta").load(table_path(layer, table))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def write_control_table(table, rows, mode="append"):
    """Write dict rows to a control-lakehouse table using its declared schema."""
    columns = schema_columns(table)
    data = [tuple(row.get(column) for column in columns) for row in rows]
    writer = spark.createDataFrame(data, TABLE_SCHEMAS[table]).write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.save(table_path("control", table))


def load_config(table):
    """Active rows of a config table."""
    return read_table("control", table).filter("is_active")


def load_entities(source_name, environment, entity=""):
    """Active entities joined to their source by source_id, in load order. `entity` limits it to one endpoint."""
    sources = load_config("source_control").filter(
        (F.col("source_name") == source_name) & (F.col("environment") == environment))
    joined = load_config("landingBronze_control").drop("is_active", "modified_at").join(
        sources.drop("is_active", "modified_at"), "source_id")
    if entity:
        joined = joined.filter(F.col("endpoint") == entity)
    entities = [row.asDict() for row in joined.orderBy("load_order").collect()]
    if not entities:
        raise ValueError(f"No active entities for source '{source_name}' ({environment}), entity '{entity or 'all'}'")
    return entities

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_watermark(layer, control_id):
    rows = (read_table("control", "watermark_log")
            .filter((F.col("layer") == layer) & (F.col("control_id") == control_id)).collect())
    return rows[0]["last_loaded_value"] if rows else None


def set_watermark(layer, control_id, value):
    update = spark.createDataFrame([(layer, control_id, value, utc_now())], TABLE_SCHEMAS["watermark_log"])
    (DeltaTable.forPath(spark, table_path("control", "watermark_log")).alias("t")
        .merge(update.alias("s"), "t.layer = s.layer AND t.control_id = s.control_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


def is_new_since(watermark):
    """Filter for rows loaded after the watermark; every row when there is none."""
    return F.col("fabric_created_at") > F.lit(parse_iso(watermark)) if watermark else F.lit(True)


def latest_load(df):
    """Newest fabric_created_at as an ISO string, or None when df is empty."""
    newest = df.agg(F.max("fabric_created_at")).first()[0]
    return to_iso(newest) if newest else None


@contextmanager
def audit(layer, control_id, label, run_id, pipeline_run_id=""):
    """Write one audit_log row for the wrapped step; failures are logged and re-raised.

    The caller may set rows_read, rows_written, watermark_from and watermark_to on the yielded dict.
    `label` is only printed: the table keeps control_id.
    """
    record = {"audit_id": str(uuid.uuid4()), "run_id": run_id, "pipeline_run_id": pipeline_run_id, "layer": layer,
              "control_id": control_id, "start_time": utc_now(), "status": "success",
              "rows_read": 0, "rows_written": 0}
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
        print(f"[audit] {layer}/{label}: {record['status']} in {record['duration_sec']:.1f}s, "
              f"read={record['rows_read']}, written={record['rows_written']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def _merge(df, layer, table, keys, add_clauses):
    """Merge df (alias s) into the table (alias t), creating it if needed. Returns the number of rows written."""
    path = table_path(layer, table)
    if not table_exists(layer, table):
        df.limit(0).write.format("delta").save(path)
    target = DeltaTable.forPath(spark, path)
    version_before = target.history(1).first()["version"]
    merge = target.alias("t").merge(df.alias("s"), " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys))
    add_clauses(merge).execute()

    commit = target.history(1).first()
    if commit["version"] == version_before:  # Delta skips the commit when nothing changed.
        return 0
    metrics = commit["operationMetrics"]
    return int(metrics.get("numTargetRowsInserted", 0)) + int(metrics.get("numTargetRowsUpdated", 0))


def upsert(df, layer, table, keys):
    """Insert new keys and overwrite existing ones. Returns the number of rows written."""
    return _merge(df, layer, table, keys, lambda m: m.whenMatchedUpdateAll().whenNotMatchedInsertAll())


def scd2_merge(df, layer, table, keys, sequence_column, untracked):
    """Add new versions to an SCD2 table and close the ones they replace. Returns the number of rows written.

    A version is stored only if a tracked column differs from the version before it. Versions are ordered by
    sequence_column, so replays and late-arriving older versions are handled.
    """
    tracked = sorted(c for c in df.columns if c not in untracked)
    incoming = (df
        # to_json leaves nulls out, so adding an empty column does not change the hash.
        .withColumn("row_hash", F.sha2(F.to_json(F.struct(*[F.col(f"`{c}`") for c in tracked])), 256))
        .withColumn("effective_from", F.col(sequence_column))
        .dropDuplicates(keys + ["effective_from"]))
    version = keys + ["effective_from"]
    timeline = incoming.select(*version, "row_hash", F.lit(False).alias("_stored"))
    if table_exists(layer, table):
        stored = (read_table(layer, table).join(incoming.select(*keys).distinct(), keys, "left_semi")
                  .select(*version, "row_hash", F.lit(True).alias("_stored")))
        timeline = timeline.join(stored, version, "left_anti").unionByName(stored)

    order = Window.partitionBy(*keys).orderBy("effective_from")
    timeline = (timeline
        .withColumn("_previous", F.lag("row_hash").over(order))
        .filter("_stored OR _previous IS NULL OR _previous <> row_hash")
        .withColumn("effective_to", F.lead("effective_from").over(order))
        .withColumn("is_current", F.col("effective_to").isNull())
        .select(*version, "effective_to", "is_current"))

    return _merge(
        timeline.join(incoming, version, "left"), layer, table, version,
        lambda m: m.whenMatchedUpdate(
            condition="t.is_current <> s.is_current OR NOT (t.effective_to <=> s.effective_to)",
            set={"effective_to": "s.effective_to", "is_current": "s.is_current"}).whenNotMatchedInsertAll())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
