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
# Config tables are overwritten from the rows below on every run, so change them here and run again. Ids must stay stable, because logs and watermarks refer to them.
# Log tables are kept. If one has an outdated structure it is emptied and recreated; the old rows stay available in its Delta history.

# PARAMETERS CELL ********************

environment = "dev"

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

# ## Sources and entities
# To add an entity, add a row to `LANDING` (and typed columns to `SILVER_COLUMNS` if needed).

# CELL ********************

SOURCES = [
    {"source_id": 1, "source_name": "hapi_fhir", "base_url": "https://hapi.fhir.org/baseR4",
     "auth_type": "none", "secret_ref": None, "environment": environment},
]

LANDING = [
    {"landing_id": landing_id, "source_id": 1, "endpoint": endpoint,
     "api_parameters": json.dumps({"_count": 100, "_sort": "_lastUpdated"}), "response_format": "json",
     "watermark_column": "_lastUpdated", "incremental_days": 3, "overlap_minutes": 5, "max_pages": 0,
     "load_order": landing_id, "destination_table": endpoint.lower()}
    for landing_id, endpoint in [(1, "Patient"), (2, "Encounter"), (3, "Observation"), (4, "Condition")]
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Silver columns
# Key is `landing_id`; `None` applies to every entity. Each row is (column, data type, source column, JSON path).
# Source column and JSON path are only needed to pull a value out of an array. Columns that are not listed still flow through as strings.

# CELL ********************

KEY, SEQUENCE, UNTRACKED = {"is_primary_key": True}, {"is_sequence": True}, {"is_tracked_for_scd2": False}

SILVER_COLUMNS = {
    None: [
        ("id", "string", None, None, KEY),
        ("meta_lastUpdated", "timestamp", None, None, {**SEQUENCE, **UNTRACKED}),
        ("meta_versionId", "string", None, None, UNTRACKED),
        ("meta_source", "string", None, None, UNTRACKED),
        ("text_status", "string", None, None, UNTRACKED),
        ("text_div", "string", None, None, UNTRACKED),
    ],
    1: [
        ("active", "boolean"), ("gender", "string"), ("birthDate", "date"),
        ("deceasedBoolean", "boolean"), ("deceasedDateTime", "timestamp"),
        ("name_text", "string", "name", "$[0].text"),
        ("given_name", "string", "name", "$[0].given[0]"),
        ("family_name", "string", "name", "$[0].family"),
        ("city", "string", "address", "$[0].city"),
        ("state", "string", "address", "$[0].state"),
        ("country", "string", "address", "$[0].country"),
        ("marital_status_code", "string", "maritalStatus_coding", "$[0].code"),
    ],
    2: [
        ("status", "string"), ("class_code", "string"), ("class_display", "string"),
        ("subject_reference", "string"), ("period_start", "timestamp"), ("period_end", "timestamp"),
        ("type_code", "string", "type", "$[0].coding[0].code"),
        ("type_display", "string", "type", "$[0].coding[0].display"),
        ("type_text", "string", "type", "$[0].text"),
        ("reason_display", "string", "reasonCode", "$[0].coding[0].display"),
    ],
    3: [
        ("status", "string"), ("subject_reference", "string"), ("encounter_reference", "string"),
        ("effectiveDateTime", "timestamp"), ("effectivePeriod_start", "timestamp"),
        ("effectivePeriod_end", "timestamp"), ("issued", "timestamp"),
        ("valueQuantity_value", "double"), ("valueQuantity_unit", "string"),
        ("valueString", "string"), ("valueCodeableConcept_text", "string"), ("code_text", "string"),
        ("code_system", "string", "code_coding", "$[0].system"),
        ("code_code", "string", "code_coding", "$[0].code"),
        ("code_display", "string", "code_coding", "$[0].display"),
        ("category_code", "string", "category", "$[0].coding[0].code"),
    ],
    4: [
        ("subject_reference", "string"), ("encounter_reference", "string"), ("code_text", "string"),
        ("recordedDate", "timestamp"), ("onsetDateTime", "timestamp"), ("abatementDateTime", "timestamp"),
        ("onsetAge_value", "double"),
        ("code_system", "string", "code_coding", "$[0].system"),
        ("code_code", "string", "code_coding", "$[0].code"),
        ("code_display", "string", "code_coding", "$[0].display"),
        ("category_code", "string", "category", "$[0].coding[0].code"),
        ("clinical_status", "string", "clinicalStatus_coding", "$[0].code"),
        ("verification_status", "string", "verificationStatus_coding", "$[0].code"),
        ("severity_display", "string", "severity_coding", "$[0].display"),
    ],
}

SILVER = []
for landing_id, columns in SILVER_COLUMNS.items():
    for name, data_type, source_column, json_path, flags in (
            (*c, None, None, {}) if len(c) == 2 else (*c, {}) if len(c) == 4 else c for c in columns):
        SILVER.append({
            "landing_id": landing_id, "column_name": name, "source_column": source_column, "json_path": json_path,
            "data_type": data_type, "is_primary_key": False, "is_sequence": False,
            # Extracted values are covered by tracking the array they come from.
            "is_tracked_for_scd2": json_path is None, **flags})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold tables
# `GOLD_SOURCES` lists what each gold table reads: a silver table (`landing_id`) or another gold table (`source_gold_id`). The SQL for each table is in `nb_gold`.

# CELL ********************

GOLD = [
    {"gold_id": gold_id, "gold_table": table, "gold_type": gold_type, "key_column": key, "load_order": gold_id}
    for gold_id, table, gold_type, key in [
        (1, "dim_patient", "dim", "patient_key"),
        (2, "fact_encounter", "fact", "encounter_id"),
        (3, "fact_observation", "fact", "observation_id"),
        (4, "fact_condition", "fact", "condition_id"),
        (5, "rpt_encounters_by_day", "report", None),
        (6, "rpt_observations_by_code", "report", None),
        (7, "rpt_patient_summary", "report", None),
    ]
]

GOLD_SOURCES = [
    {"gold_source_id": gold_source_id, "gold_id": gold_id, "landing_id": landing_id, "source_gold_id": source_gold_id}
    for gold_source_id, gold_id, landing_id, source_gold_id in [
        (1, 1, 1, None),                                          # dim_patient
        (2, 2, 2, None), (3, 2, None, 1),                         # fact_encounter
        (4, 3, 3, None), (5, 3, None, 1),                         # fact_observation
        (6, 4, 4, None), (7, 4, None, 1),                         # fact_condition
        (8, 5, None, 2),                                          # rpt_encounters_by_day
        (9, 6, None, 3),                                          # rpt_observations_by_code
        (10, 7, None, 1), (11, 7, None, 2), (12, 7, None, 3), (13, 7, None, 4),  # rpt_patient_summary
    ]
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Check the ids, then write

# CELL ********************

CONFIG = {
    "source_control": SOURCES,
    "landingBronze_control": LANDING,
    "silver_config": SILVER,
    "gold_control": GOLD,
    "gold_source": GOLD_SOURCES,
}
PRIMARY_KEYS = {
    "source_control": ["source_id"],
    "landingBronze_control": ["landing_id"],
    "silver_config": ["landing_id", "column_name"],
    "gold_control": ["gold_id"],
    "gold_source": ["gold_source_id"],
}
FOREIGN_KEYS = [
    ("landingBronze_control", "source_id", "source_control", "source_id"),
    ("silver_config", "landing_id", "landingBronze_control", "landing_id"),
    ("gold_source", "gold_id", "gold_control", "gold_id"),
    ("gold_source", "landing_id", "landingBronze_control", "landing_id"),
    ("gold_source", "source_gold_id", "gold_control", "gold_id"),
]

for table, key in PRIMARY_KEYS.items():
    values = [tuple(row[c] for c in key) for row in CONFIG[table]]
    if len(values) != len(set(values)):
        raise ValueError(f"{table}: duplicate {key}")
for table, column, parent, parent_column in FOREIGN_KEYS:
    missing = {r[column] for r in CONFIG[table]} - {r[parent_column] for r in CONFIG[parent]} - {None}
    if missing:
        raise ValueError(f"{table}.{column} has ids that are not in {parent}: {missing}")
for row in GOLD_SOURCES:
    if (row["landing_id"] is None) == (row["source_gold_id"] is None):
        raise ValueError(f"gold_source {row['gold_source_id']}: set exactly one of landing_id and source_gold_id")

for table, rows in CONFIG.items():
    write_control_table(table, [{"is_active": True, "modified_at": utc_now(), **row} for row in rows], mode="overwrite")
    print(f"{table}: {len(rows)} rows")

for table in LOG_SCHEMAS:
    if table_exists("control", table) and read_table("control", table).columns != schema_columns(table):
        write_control_table(table, [], mode="overwrite")
        print(f"{table}: structure replaced, now empty")
    else:
        write_control_table(table, [], mode="ignore")
        print(f"{table}: ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table in CONFIG:
    display(read_table("control", table))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
