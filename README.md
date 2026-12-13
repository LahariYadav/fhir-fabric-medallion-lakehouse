# fhir-fabric-medallion-lakehouse

Incremental ingestion of FHIR resources (Patient, Encounter, Observation, Condition) from the public
[HAPI FHIR server](https://hapi.fhir.org/baseR4) into a medallion lakehouse on Microsoft Fabric.

## Pipeline

`pl_master` runs four notebooks in order. Each one loops over its entities or tables in `load_order`.

```mermaid
flowchart LR
    API[HAPI FHIR API] --> L[nb_landing] --> B[nb_bronze] --> S[nb_silver] --> G[nb_gold]
    L -.-> RAW[(lh_bronze Files/raw)]
    B -.-> BT[(lh_bronze tables)]
    S -.-> ST[(lh_silver SCD2)]
    G -.-> GT[(lh_gold)]
```

| Notebook | What it does |
|---|---|
| `nb_setup` | Creates and fills the control tables. Run it once, and again after changing its rows. |
| `nb_utils` | Shared paths, metadata, watermark, audit and merge helpers. |
| `nb_landing` | Calls the API page by page (Patient → Encounter → Observation → Condition) and saves each response unchanged. |
| `nb_bronze` | Parses new files. Objects are flattened with `_`, arrays stay as JSON strings, all values are strings. |
| `nb_silver` | Cleans, types and deduplicates, then keeps history with SCD Type 2. |
| `nb_gold` | Builds the dimension, facts and reporting tables. |

### Run it

1. In Fabric, open **Source control** and update the workspace from Git.
2. Run `nb_setup`.
3. Run `pl_master`.

| Parameter | Default | Use |
|---|---|---|
| `source_name`, `environment` | `hapi_fhir`, `dev` | Select the row in `source_control`. |
| `entity` | empty | Limit landing, bronze and silver to one endpoint. |
| `run_mode` | `incremental` | `full` ignores watermarks. Safe to repeat: it adds no duplicate versions. |
| `start_date`, `end_date` | empty | Backfill window for landing. |

## Control tables (`lh_process_control`)

Everything that varies by entity is metadata. Each fact is stored once and tables join by id.

```mermaid
erDiagram
    source_control ||--o{ landingBronze_control : source_id
    landingBronze_control |o--o{ silver_config : landing_id
    landingBronze_control |o--o{ gold_source : landing_id
    gold_control ||--o{ gold_source : gold_id
    gold_control |o--o{ gold_source : source_gold_id
    landingBronze_control |o--o{ audit_log : control_id
    gold_control |o--o{ audit_log : control_id
    audit_log ||--o{ api_call_log : audit_id
    landingBronze_control |o--o{ watermark_log : control_id
    gold_source |o--o{ watermark_log : control_id
```

| Table | One row per |
|---|---|
| `source_control` | API source |
| `landingBronze_control` | Entity: endpoint, parameters, load window, load order and table name |
| `silver_config` | Typed, key or extracted column. A null `landing_id` applies to every entity. |
| `gold_control` | Gold table |
| `gold_source` | Table that a gold table reads: a silver table (`landing_id`) or a gold table (`source_gold_id`) |
| `watermark_log` | Layer and `control_id`: `landing_id` for landing and silver, `gold_source_id` for gold |
| `audit_log` | Step run. `control_id` is `gold_id` for the gold layer, otherwise `landing_id`. |
| `api_call_log` | API request, including failed attempts |

To add an entity, add it to `LANDING` in `nb_setup`. Gold tables also need a SQL function in `nb_gold`.

## Layers

**Raw.** `Files/raw/<source>/<yyyy>/<mm>/<dd>/<endpoint>_<timestamp>/page_<n>.json`, never overwritten. The load window runs
from the `_lastUpdated` watermark (minus `overlap_minutes`) to the start of the run; the first run goes back
`incremental_days`. The watermark moves only after the pages are saved.

**Bronze.** Loads files listed in `api_call_log` that the table does not contain yet.

**Silver.** A new version is stored only if a tracked column changed. `effective_from`, `effective_to` and `is_current`
describe each version, ordered by `meta_lastUpdated`.

**Gold.** Reads current versions only.

Bronze and silver rows, the dimension and the facts carry `extraction_timestamp`, `api_url_or_params` and
`fabric_created_at`. Reporting tables are aggregates and carry `fabric_created_at`.

## Gold model (`lh_gold`)

```mermaid
erDiagram
    dim_patient ||--o{ fact_encounter : patient_key
    dim_patient ||--o{ fact_observation : patient_key
    dim_patient ||--o{ fact_condition : patient_key
    fact_encounter |o--o{ fact_observation : encounter_id
    fact_encounter |o--o{ fact_condition : encounter_id
```

| Report table | Content |
|---|---|
| `rpt_encounters_by_day` | Encounters, patients and average duration by day, class and status |
| `rpt_observations_by_code` | Count, average, minimum and maximum by observation code and unit |
| `rpt_patient_summary` | Encounters, observations and conditions per patient |

Facts whose patient was not loaded use the "Unknown" patient (`patient_key = -1`) and keep the original `patient_id`.
They are linked automatically once that patient arrives.

## Limits

- Bronze parses JSON only. Landing can also store XML.
- Resources deleted on the server are not detected.
- Observation components, such as the two values of a blood pressure, stay as JSON in silver.
