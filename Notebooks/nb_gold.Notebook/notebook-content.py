# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_gold
# Builds the dimension, fact and reporting tables in `lh_gold`. Which tables to build, their keys, order and sources come from `gold_control` and `gold_source`; each table's SQL is a function below.

# PARAMETERS CELL ********************

run_mode = "incremental"  # "incremental" or "full" (rebuild from every source row)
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

# MARKDOWN ********************

# ## SQL per table
# Each source is available as a view with its table name. Silver views hold current versions only. `_is_new` marks rows loaded since the gold table last read that source.

# CELL ********************

def reference_id(column, resource):
    """SQL that takes the id out of a relative reference such as 'Patient/123'."""
    return f"nullif(regexp_extract({column}, '^{resource}/([^/]+)', 1), '')"


def dim_patient():
    return """
        SELECT xxhash64(id) AS patient_key, id AS patient_id,
               coalesce(name_text, nullif(concat_ws(' ', given_name, family_name), ''), 'Unknown') AS patient_name,
               coalesce(gender, 'unknown') AS gender, birthDate AS birth_date, active AS is_active,
               coalesce(deceasedBoolean, deceasedDateTime IS NOT NULL) AS is_deceased,
               marital_status_code, city, state, country,
               meta_lastUpdated AS source_updated_at, extraction_timestamp, api_url_or_params
        FROM patient WHERE _is_new
        UNION ALL
        SELECT -1, NULL, 'Unknown', 'unknown', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    """


def fact_encounter():
    patient_id = reference_id("e.subject_reference", "Patient")
    return f"""
        SELECT e.id AS encounter_id, coalesce(p.patient_key, -1) AS patient_key, {patient_id} AS patient_id,
               e.status, e.class_code, e.class_display, e.type_code, coalesce(e.type_display, e.type_text) AS type_display,
               e.reason_display, e.period_start AS started_at, e.period_end AS ended_at,
               CAST(e.period_start AS date) AS encounter_date,
               (unix_timestamp(e.period_end) - unix_timestamp(e.period_start)) / 60 AS duration_minutes,
               e.meta_lastUpdated AS source_updated_at, e.extraction_timestamp, e.api_url_or_params
        FROM encounter e LEFT JOIN dim_patient p ON p.patient_id = {patient_id}
        WHERE e._is_new OR p._is_new
    """


def fact_observation():
    patient_id = reference_id("o.subject_reference", "Patient")
    observed_at = "coalesce(o.effectiveDateTime, o.effectivePeriod_start, o.issued)"
    return f"""
        SELECT o.id AS observation_id, coalesce(p.patient_key, -1) AS patient_key, {patient_id} AS patient_id,
               {reference_id("o.encounter_reference", "Encounter")} AS encounter_id,
               o.status, o.category_code, o.code_system, o.code_code AS code,
               coalesce(o.code_display, o.code_text) AS code_display,
               o.valueQuantity_value AS value_quantity, o.valueQuantity_unit AS value_unit,
               coalesce(o.valueString, o.valueCodeableConcept_text) AS value_text,
               {observed_at} AS observed_at, CAST({observed_at} AS date) AS observation_date,
               o.meta_lastUpdated AS source_updated_at, o.extraction_timestamp, o.api_url_or_params
        FROM observation o LEFT JOIN dim_patient p ON p.patient_id = {patient_id}
        WHERE o._is_new OR p._is_new
    """


def fact_condition():
    patient_id = reference_id("c.subject_reference", "Patient")
    return f"""
        SELECT c.id AS condition_id, coalesce(p.patient_key, -1) AS patient_key, {patient_id} AS patient_id,
               {reference_id("c.encounter_reference", "Encounter")} AS encounter_id,
               c.clinical_status, c.verification_status, c.severity_display, c.category_code,
               c.code_system, c.code_code AS code, coalesce(c.code_display, c.code_text) AS code_display,
               c.onsetDateTime AS onset_at, c.onsetAge_value AS onset_age, c.abatementDateTime AS abated_at,
               CAST(c.recordedDate AS date) AS recorded_date,
               c.meta_lastUpdated AS source_updated_at, c.extraction_timestamp, c.api_url_or_params
        FROM condition c LEFT JOIN dim_patient p ON p.patient_id = {patient_id}
        WHERE c._is_new OR p._is_new
    """


def rpt_encounters_by_day():
    return """
        SELECT encounter_date, class_code, status, count(*) AS encounter_count,
               count(DISTINCT patient_id) AS patient_count, avg(duration_minutes) AS avg_duration_minutes
        FROM fact_encounter
        GROUP BY encounter_date, class_code, status
    """


def rpt_observations_by_code():
    return """
        SELECT code_system, code, max(code_display) AS code_display, value_unit, count(*) AS observation_count,
               count(DISTINCT patient_id) AS patient_count, avg(value_quantity) AS avg_value,
               min(value_quantity) AS min_value, max(value_quantity) AS max_value, max(observed_at) AS last_observed_at
        FROM fact_observation
        GROUP BY code_system, code, value_unit
    """


def rpt_patient_summary():
    return """
        WITH activity AS (
            SELECT patient_key, 1 AS encounters, 0 AS observations, 0 AS conditions, encounter_date AS activity_date
            FROM fact_encounter
            UNION ALL SELECT patient_key, 0, 1, 0, observation_date FROM fact_observation
            UNION ALL SELECT patient_key, 0, 0, 1, recorded_date FROM fact_condition
        )
        SELECT p.patient_key, p.patient_id, p.patient_name, p.gender, p.birth_date, p.country,
               coalesce(sum(a.encounters), 0) AS encounter_count,
               coalesce(sum(a.observations), 0) AS observation_count,
               coalesce(sum(a.conditions), 0) AS condition_count,
               max(a.activity_date) AS last_activity_date
        FROM dim_patient p LEFT JOIN activity a ON a.patient_key = p.patient_key
        GROUP BY p.patient_key, p.patient_id, p.patient_name, p.gender, p.birth_date, p.country
    """

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run

# CELL ********************

def load_gold_plan():
    """Active gold tables in load order, each with its sources resolved from ids to a layer and table name."""
    gold = load_config("gold_control")
    sources = (load_config("gold_source").alias("s")
        .join(load_config("landingBronze_control").alias("l"), F.col("s.landing_id") == F.col("l.landing_id"), "left")
        .join(gold.alias("g"), F.col("s.source_gold_id") == F.col("g.gold_id"), "left")
        .select("s.gold_source_id", "s.gold_id",
                F.when(F.col("s.landing_id").isNotNull(), "silver").otherwise("gold").alias("layer"),
                F.coalesce("l.destination_table", "g.gold_table").alias("table"))
        .collect())
    unresolved = [row["gold_source_id"] for row in sources if row["table"] is None]
    if unresolved:
        raise ValueError(f"gold_source {unresolved} point to inactive or missing tables")
    return [(target, [s for s in sources if s["gold_id"] == target["gold_id"]])
            for target in gold.orderBy("load_order").collect()]


def load_gold(target, sources, run_id):
    table = target["gold_table"]
    with audit("gold", target["gold_id"], table, run_id, pipeline_run_id) as record:
        if not sources:
            raise ValueError(f"{table} has no rows in gold_source")
        before, after = {}, {}
        for source in sources:
            source_id = source["gold_source_id"]
            watermark = None if run_mode == "full" else get_watermark("gold", source_id)
            rows = read_table(source["layer"], source["table"])
            if source["layer"] == "silver":
                rows = rows.filter("is_current")
            rows = rows.withColumn("_is_new", is_new_since(watermark))
            rows.createOrReplaceTempView(source["table"])

            new_rows = rows.filter("_is_new")
            record["rows_read"] += new_rows.count()
            before[source_id], after[source_id] = watermark, latest_load(new_rows) or watermark
        record["watermark_from"], record["watermark_to"] = json.dumps(before), json.dumps(after)
        if not record["rows_read"]:
            print(f"{table}: no new rows")
            return

        result = spark.sql(globals()[table]()).withColumn("fabric_created_at", F.lit(utc_now()))
        if target["gold_type"] == "report":
            (result.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
                .save(table_path("gold", table)))
            record["rows_written"] = read_table("gold", table).count()
        else:
            record["rows_written"] = upsert(result, "gold", table, [target["key_column"]])
        for source_id, value in after.items():
            if value:
                set_watermark("gold", source_id, value)


run_id = str(uuid.uuid4())
for target, sources in load_gold_plan():
    load_gold(target, sources, run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
