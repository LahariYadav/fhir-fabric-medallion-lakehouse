# fhir-fabric-medallion-lakehouse

Incremental ingestion of FHIR resources (Patient, Encounter, Observation, Condition) from the public
[HAPI FHIR server](https://hapi.fhir.org/baseR4) into a medallion lakehouse on Microsoft Fabric.

## Status

| Layer | Notebook | State |
|---|---|---|
| Setup | `nb_setup` | Built |
| Raw / landing | `nb_landing` | Built |
| Bronze | `nb_bronze` | Planned |
| Silver (SCD2) | `nb_silver` | Planned |
| Gold | `nb_gold` | Planned |
| Orchestration | `pl_master` | Planned |

## Lakehouses

| Lakehouse | Holds |
|---|---|
| `lh_bronze` | Raw API responses (`Files/raw`) and bronze Delta tables |
| `lh_silver` | Cleaned, typed, SCD2 tables |
| `lh_gold` | Dimensions, facts and reporting views |
| `lh_process_control` | Config, watermark, audit and API call log tables |

## Setup

1. In Fabric, open **Source control** and update the workspace from Git.
2. Upload the four files in `config/` to `lh_process_control` under `Files/config/`.
3. Run `nb_setup`. Run it again after any config change.
4. Run `nb_landing`.

## Landing

`nb_landing` loads every active endpoint in `load_order`, or one if `entity` is set.

- **Window:** `_lastUpdated` from the stored watermark (minus `overlap_minutes`) to the start of the run.
  The first run, or `run_mode = "full"`, goes back `incremental_days`. `start_date` and `end_date` allow backfills.
- **Pagination:** follows the Bundle `next` link until none is left. `max_pages` can cap a run; the next run
  continues from the newest record fetched.
- **Raw files:** `Files/raw/<source>/<yyyy>/<mm>/<dd>/<endpoint>_<timestamp>/page_<n>.json`, stored as received
  and never overwritten.
- **Tracking:** `api_call_log` has one row per request (including failed attempts) with URL, parameters, status,
  time, record count and file path. `audit_log` has one row per endpoint per run.
- **Watermark:** moves only after the pages are saved.

Set `response_format` to `xml` in the landing config to store XML responses.

## Table relationships

```mermaid
erDiagram
    PATIENT ||--o{ ENCOUNTER : "subject"
    PATIENT ||--o{ OBSERVATION : "subject"
    PATIENT ||--o{ CONDITION : "subject"
    ENCOUNTER |o--o{ OBSERVATION : "encounter"
    ENCOUNTER |o--o{ CONDITION : "encounter"
```

References can point to resources outside the loaded window, so gold facts keep those rows and map them to an
"Unknown" dimension member.
