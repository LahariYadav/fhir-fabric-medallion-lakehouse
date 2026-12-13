# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_landing
# Calls the source API incrementally, follows pagination, and writes each response unchanged to
# `lh_bronze` `Files/raw/<source>/<yyyy>/<mm>/<dd>/<endpoint>_<timestamp>/page_<n>.<json|xml>`.
# Every request is recorded in `api_call_log`.

# PARAMETERS CELL ********************

source_name = "hapi_fhir"
environment = "dev"
entity = ""           # one endpoint, or empty for all active endpoints in load_order
run_mode = "incremental"  # "incremental" or "full" (ignore the watermark)
start_date = ""       # optional backfill bounds, e.g. "2026-12-10"
end_date = ""
max_pages = ""        # optional override of the configured page cap; 0 = no cap
pipeline_run_id = ""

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

import xml.etree.ElementTree as ET
from datetime import timedelta

import requests

FHIR_XML = "{http://hl7.org/fhir}"
RETRY_STATUSES = {429, 500, 502, 503, 504}
MAX_ATTEMPTS = 4
TIMEOUT_SEC = 120


def read_bundle(text, response_format):
    """Return (record_count, next_url, newest_last_updated) of a FHIR Bundle page.

    Entries added by the server (search mode other than "match") are not counted.
    """
    if response_format == "xml":
        root = ET.fromstring(text)
        if root.tag != f"{FHIR_XML}Bundle":
            raise ValueError(f"Expected a Bundle, got {root.tag}")
        entries = [e for e in root.findall(f"{FHIR_XML}entry")
                   if _xml_value(e, "search/mode") in (None, "match")]
        next_url = next((_xml_value(link, "url") for link in root.findall(f"{FHIR_XML}link")
                         if _xml_value(link, "relation") == "next"), None)
        stamps = [_xml_value(e, "resource/*/meta/lastUpdated") for e in entries]
    else:
        bundle = json.loads(text)
        if bundle.get("resourceType") != "Bundle":
            raise ValueError(f"Expected a Bundle, got {bundle.get('resourceType')}")
        entries = [e for e in bundle.get("entry", [])
                   if e.get("search", {}).get("mode", "match") == "match"]
        next_url = next((l["url"] for l in bundle.get("link", []) if l["relation"] == "next"), None)
        stamps = [e.get("resource", {}).get("meta", {}).get("lastUpdated") for e in entries]
    newest = max((parse_iso(s) for s in stamps if s), default=None)
    return len(entries), next_url, newest


def _xml_value(element, path):
    found = element.find("/".join(p if p == "*" else FHIR_XML + p for p in path.split("/")))
    return None if found is None else found.get("value")


def call_api(session, url, params, on_attempt):
    """GET with exponential backoff. on_attempt(url, status_code, called_at) runs once per failed attempt."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        called_at = utc_now()
        try:
            response = session.get(url, params=params, timeout=TIMEOUT_SEC)
        except (requests.ConnectionError, requests.Timeout):
            on_attempt(url, None, called_at)
            if attempt == MAX_ATTEMPTS:
                raise
        else:
            if response.ok:
                return response, called_at
            on_attempt(response.url, response.status_code, called_at)
            if response.status_code not in RETRY_STATUSES or attempt == MAX_ATTEMPTS:
                response.raise_for_status()
        time.sleep(2 ** attempt)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def load_window(config, watermark):
    """Return (window_start, window_end) for this run."""
    window_end = parse_iso(end_date) if end_date else utc_now()
    if start_date:
        window_start = parse_iso(start_date)
    elif watermark and run_mode != "full":
        # Small overlap picks up records indexed late; silver removes the duplicates.
        window_start = parse_iso(watermark) - timedelta(minutes=config["overlap_minutes"] or 0)
    else:
        window_start = window_end - timedelta(days=config["incremental_days"])
    return window_start, window_end


def ingest_endpoint(source, config, run_id):
    endpoint = config["endpoint"]
    response_format = config["response_format"]
    if response_format not in ("json", "xml"):
        raise ValueError(f"Unsupported response_format: {response_format}")

    with audit("landing", source["source_name"], endpoint, "nb_landing", run_id, pipeline_run_id) as record:
        watermark = get_watermark(source["source_name"], endpoint, "landing", environment)
        window_start, window_end = load_window(config, watermark)
        record["watermark_from"] = to_iso(window_start)

        column = config["watermark_column"]
        params = [(column, f"ge{to_iso(window_start)}"), (column, f"lt{to_iso(window_end)}")]
        params += list(json.loads(config["api_parameters"] or "{}").items())
        url = config["url"] or f"{source['base_url'].rstrip('/')}/{endpoint}"

        started = utc_now()
        folder = (f"{lakehouse_path('bronze')}/Files/raw/{source['source_name']}/{started:%Y/%m/%d}/"
                  f"{endpoint}_{started:%Y%m%dT%H%M%S%f}Z")
        page_cap = int(max_pages) if str(max_pages).strip() else (config["max_pages"] or 0)

        calls = []

        def log_call(call_url, status_code, called_at, page, record_count=None, file_path=None):
            calls.append({"run_id": run_id, "source": source["source_name"], "entity": endpoint,
                          "page_number": page, "url": call_url, "params": json.dumps(params),
                          "status_code": status_code, "called_at": called_at,
                          "record_count": record_count, "response_file_path": file_path})

        session = requests.Session()
        session.headers["Accept"] = f"application/fhir+{response_format}"
        page, total, newest, seen = 0, 0, None, set()
        try:
            while url:
                page += 1
                seen.add(url)
                response, called_at = call_api(
                    session, url, params if page == 1 else None,
                    lambda u, status, at: log_call(u, status, at, page))
                response.encoding = "utf-8"
                count, next_url, page_newest = read_bundle(response.text, response_format)

                file_path = f"{folder}/page_{page}.{response_format}"
                notebookutils.fs.put(file_path, response.text, False)
                log_call(response.url, response.status_code, called_at, page, count, file_path)

                total += count
                if page_newest and (newest is None or page_newest > newest):
                    newest = page_newest
                print(f"{endpoint} page {page}: {count} records (total {total})")

                if next_url in seen:
                    raise RuntimeError(f"Pagination loop at page {page}")
                url = next_url
                if url and page_cap and page >= page_cap:
                    break
        finally:
            if calls:
                write_control_table("api_call_log", calls)

        # A capped run resumes from the newest record fetched (results are sorted ascending).
        truncated = bool(url)
        if truncated and newest is None:
            raise RuntimeError("Page cap reached without a lastUpdated value to resume from")
        new_value = newest if truncated else window_end
        record["rows_read"] = record["rows_written"] = total
        record["watermark_to"] = to_iso(new_value)

        # Never move the watermark backwards, or past a gap left by a backfill that starts after it.
        if watermark is None or (window_start <= parse_iso(watermark) < new_value):
            set_watermark(source["source_name"], endpoint, "landing", environment, to_iso(new_value))
        if truncated:
            print(f"{endpoint}: stopped at the {page_cap}-page cap; the next run continues from {to_iso(new_value)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sources = [s for s in load_config("source_control", environment) if s["source_name"] == source_name]
if len(sources) != 1:
    raise ValueError(f"Expected one active source '{source_name}' in {environment}, found {len(sources)}")
source = sources[0]
if source["auth_type"] != "none":
    raise NotImplementedError(f"auth_type '{source['auth_type']}' is not supported yet")

endpoints = sorted(
    (c for c in load_config("landingBronze_control", environment)
     if c["source_id"] == source["source_id"] and (not entity or c["endpoint"] == entity)),
    key=lambda c: c["load_order"])
if not endpoints:
    raise ValueError(f"No active endpoints for source '{source_name}' and entity '{entity}'")

run_id = str(uuid.uuid4())
for config in endpoints:
    ingest_endpoint(source, config, run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
