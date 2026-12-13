# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_bronze
# Parses landed JSON files that are not in bronze yet and appends one row per resource to `lh_bronze`.
# Nested objects are flattened with `_` (`meta_lastUpdated`), arrays are kept as JSON strings, and every value stays a string.

# PARAMETERS CELL ********************

source_name = "hapi_fhir"
environment = "dev"
entity = ""           # one endpoint, or empty for all active endpoints in load_order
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

from pyspark.sql.types import ArrayType, StructType


def flatten(schema, parents=()):
    """Select expressions that flatten nested structs and turn arrays into JSON strings."""
    for field in schema.fields:
        path = (*parents, field.name)
        if isinstance(field.dataType, StructType):
            yield from flatten(field.dataType, path)
        else:
            column = F.col(".".join(f"`{part}`" for part in path))
            if isinstance(field.dataType, ArrayType):
                column = F.to_json(column)
            yield column.alias("_".join(path))


def landed_files(landing_id, table):
    """API calls whose saved response is not in the bronze table yet, as rows."""
    landing_audits = read_table("control", "audit_log").filter(
        (F.col("layer") == "landing") & (F.col("control_id") == landing_id)).select("audit_id")
    files = (read_table("control", "api_call_log").join(landing_audits, "audit_id")
             .filter("response_file_path IS NOT NULL AND record_count > 0")
             .select(F.col("response_file_path").alias("file_path"),
                     F.col("called_at").alias("extraction_timestamp"),
                     F.col("url").alias("api_url_or_params"), "record_count"))
    if table_exists("bronze", table):
        files = files.join(read_table("bronze", table).select("file_path").distinct(), "file_path", "left_anti")
    return files.collect()


def load_bronze(config, run_id):
    table = config["destination_table"]
    with audit("bronze", config["landing_id"], table, run_id, pipeline_run_id) as record:
        if config["response_format"] != "json":
            raise NotImplementedError(f"nb_bronze cannot parse {config['response_format']} files yet")

        files = landed_files(config["landing_id"], table)
        if not files:
            print(f"{table}: no new files")
            return
        record["rows_read"] = sum(file["record_count"] for file in files)

        entries = (spark.read
            .option("multiLine", True).option("primitivesAsString", True).option("mode", "FAILFAST")
            .json([f"{lakehouse_path('bronze')}/{file['file_path']}" for file in files])
            .select(F.regexp_extract("_metadata.file_path", "(Files/raw/.*)$", 1).alias("file_path"),
                    F.explode("entry").alias("entry"))
            .select("file_path", "entry.resource.*")
            # Leaves out anything else the server adds to a page, such as an OperationOutcome.
            .filter(F.col("resourceType") == config["endpoint"]))

        resource_schema = StructType([f for f in entries.schema.fields if f.name != "file_path"])
        rows = (entries.select("file_path", *flatten(resource_schema))
                .join(F.broadcast(spark.createDataFrame(files).drop("record_count")), "file_path")
                .withColumn("fabric_created_at", F.lit(utc_now())))

        parsed = rows.count()
        if parsed != record["rows_read"]:
            raise RuntimeError(f"{table}: landed {record['rows_read']} records but parsed {parsed}")
        rows.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path("bronze", table))
        record["rows_written"] = parsed

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = str(uuid.uuid4())
for config in load_entities(source_name, environment, entity):
    load_bronze(config, run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
