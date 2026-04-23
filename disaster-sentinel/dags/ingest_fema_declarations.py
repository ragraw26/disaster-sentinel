"""
DAG 3: OpenFEMA Disaster Declarations Ingestion
-------------------------------------------------
Pulls active and recent FEMA disaster declarations from the OpenFEMA API,
normalizes them to the common disaster_event schema, and loads them into
Postgres. Also maintains a county-level historical risk baseline table
(declaration frequency per county over the past 10 years) used by the
risk scoring model.

Data source: https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries
No API key required.
Schedule: Daily at 06:00 UTC (declarations update infrequently).

Author: Rajat Agrawal
Project: disaster-sentinel
"""

from datetime import datetime, timedelta
import json
import logging
import requests
from typing import Dict, Any, List, Optional

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

# ─── Constants ────────────────────────────────────────────────────────────────

FEMA_API_BASE = "https://www.fema.gov/api/open/v2"
FEMA_DECLARATIONS_URL = f"{FEMA_API_BASE}/DisasterDeclarationsSummaries"
FEMA_HEADERS = {
    "User-Agent": "disaster-sentinel/1.0 (github.com/ragraw26/disaster-sentinel)"
}
REQUEST_TIMEOUT = 45
PAGE_SIZE = 1000

# Look back 30 days for recent declarations
RECENT_DAYS = 30

# FEMA incident types → normalized event types
FEMA_INCIDENT_TYPE_MAP = {
    "Flood": "FLOOD_WARNING",
    "Hurricane": "HURRICANE_WARNING",
    "Tornado": "TORNADO_WARNING",
    "Wildfire": "FIRE_WARNING",
    "Winter Storm": "WINTER_STORM",
    "Severe Storm(s)": "EXTREME_WIND",
    "Tropical Storm": "HURRICANE_WARNING",
    "Typhoon": "HURRICANE_WARNING",
    "Earthquake": "INFRASTRUCTURE_ALERT",
    "Drought": "EXCESSIVE_HEAT",
    "Snow": "WINTER_STORM",
    "Ice Storm": "WINTER_STORM",
    "Freezing": "WINTER_STORM",
    "Dam/Levee Break": "FLOOD_WARNING",
    "Coastal Storm": "HURRICANE_WATCH",
}

default_args = {
    "owner": "disaster-sentinel",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

# ─── Helper Functions ─────────────────────────────────────────────────────────

def _normalize_fema_declaration(record: Dict[str, Any], ingested_at: str) -> Optional[Dict[str, Any]]:
    """Normalize a single FEMA declaration record to the common disaster_event schema."""

    disaster_number = record.get("disasterNumber")
    fips = record.get("fipsCountyCode", "")
    state_code = record.get("fipsStateCode", "")

    # Build 5-digit county FIPS
    county_fips = f"{state_code}{fips}".zfill(5) if fips and state_code else "00000"

    incident_type = record.get("incidentType", "")
    event_type = FEMA_INCIDENT_TYPE_MAP.get(incident_type, "DISASTER_DECLARATION")

    declaration_date = record.get("declarationDate") or ingested_at
    incident_begin = record.get("incidentBeginDate") or declaration_date

    # Determine severity from declaration type
    decl_type = record.get("declarationType", "")
    if decl_type == "Major Disaster":
        severity = "SEVERE"
    elif decl_type == "Emergency":
        severity = "MODERATE"
    else:
        severity = "MINOR"

    county_name = record.get("designatedArea", f"County FIPS {county_fips}")
    state = record.get("state", "")

    disaster_number_str = f"DR-{disaster_number}" if disaster_number else "UNKNOWN"
    event_id = f"FEMA-{disaster_number}-{county_fips}"

    parameters = {
        "disaster_number": disaster_number_str,
        "declaration_type": decl_type,
        "incident_type": incident_type,
        "program_declared": record.get("programTypeCode", ""),
    }

    headline = (
        f"FEMA {decl_type} Declaration {disaster_number_str}: "
        f"{incident_type} in {county_name}, {state}"
    )

    return {
        "event_id": event_id,
        "source": "FEMA",
        "event_type": event_type,
        "severity": severity,
        "county_fips": county_fips,
        "county_name": county_name,
        "state": state,
        "timestamp_utc": incident_begin,
        "expires_utc": record.get("incidentEndDate"),
        "ingested_at_utc": ingested_at,
        "headline": headline[:500],
        "description": record.get("declarationTitle", "")[:2000],
        "parameters": json.dumps(parameters),
        "risk_score": None,
        "risk_level": "HIGH" if decl_type == "Major Disaster" else "MODERATE",
        "alert_generated": False,
        "alert_languages": json.dumps([]),
        "schema_version": "1.0.0",
        "source_raw": json.dumps({
            "disaster_number": disaster_number,
            "declaration_type": decl_type,
            "incident_type": incident_type,
        })
    }


# ─── Core Task Functions ──────────────────────────────────────────────────────

def fetch_recent_declarations(**context) -> int:
    """
    Fetch FEMA disaster declarations from the past RECENT_DAYS days.
    Normalizes to common schema and pushes to XCom.
    """
    ingested_at = datetime.utcnow().isoformat() + "Z"
    cutoff_date = (datetime.utcnow() - timedelta(days=RECENT_DAYS)).strftime("%Y-%m-%dT00:00:00Z")

    all_records = []
    skip = 0

    while True:
        params = {
            "$filter": f"declarationDate ge '{cutoff_date}'",
            "$orderby": "declarationDate desc",
            "$top": PAGE_SIZE,
            "$skip": skip,
            "$format": "json",
        }
        try:
            response = requests.get(
                FEMA_DECLARATIONS_URL,
                params=params,
                headers=FEMA_HEADERS,
                timeout=REQUEST_TIMEOUT
            )
            response.raise_for_status()
            data = response.json()
        except requests.RequestException as e:
            logging.error(f"FEMA API request failed at skip={skip}: {e}")
            break

        batch = data.get("DisasterDeclarationsSummaries", [])
        if not batch:
            break

        for raw in batch:
            normalized = _normalize_fema_declaration(raw, ingested_at)
            if normalized:
                all_records.append(normalized)

        if len(batch) < PAGE_SIZE:
            break
        skip += PAGE_SIZE

    logging.info(f"Fetched {len(all_records)} FEMA declaration records (last {RECENT_DAYS} days)")
    context["ti"].xcom_push(key="fema_records", value=all_records)
    return len(all_records)


def build_county_risk_baseline(**context) -> None:
    """
    Compute and store county-level historical risk baseline.
    Counts FEMA disaster declarations per county over the past 10 years.
    This baseline is used by the flood_risk_scorer model as a feature.
    """
    pg_hook = PostgresHook(postgres_conn_id="disaster_sentinel_db")

    create_baseline_table = """
    CREATE TABLE IF NOT EXISTS county_risk_baseline (
        county_fips         CHAR(5) PRIMARY KEY,
        county_name         VARCHAR(100),
        state               CHAR(2),
        declarations_10yr   INTEGER DEFAULT 0,
        declarations_5yr    INTEGER DEFAULT 0,
        declarations_1yr    INTEGER DEFAULT 0,
        most_common_hazard  VARCHAR(50),
        baseline_updated_at TIMESTAMPTZ DEFAULT NOW()
    );
    """
    pg_hook.run(create_baseline_table)

    # Build baseline from full FEMA historical dataset
    # We pull the last 10 years of data for baseline computation
    ten_years_ago = (datetime.utcnow() - timedelta(days=3650)).strftime("%Y-%m-%dT00:00:00Z")
    five_years_ago = (datetime.utcnow() - timedelta(days=1825)).strftime("%Y-%m-%dT00:00:00Z")
    one_year_ago = (datetime.utcnow() - timedelta(days=365)).strftime("%Y-%m-%dT00:00:00Z")

    try:
        # Pull lightweight summary — just counts and most common hazard
        params = {
            "$filter": f"declarationDate ge '{ten_years_ago}'",
            "$select": "fipsCountyCode,fipsStateCode,designatedArea,state,incidentType,declarationDate",
            "$top": 10000,
            "$format": "json",
        }
        response = requests.get(
            FEMA_DECLARATIONS_URL, params=params,
            headers=FEMA_HEADERS, timeout=REQUEST_TIMEOUT
        )
        response.raise_for_status()
        data = response.json()
        records = data.get("DisasterDeclarationsSummaries", [])

        # Aggregate by county
        county_data: Dict[str, Dict] = {}
        for r in records:
            fips_state = r.get("fipsStateCode", "")
            fips_county = r.get("fipsCountyCode", "")
            county_fips = f"{fips_state}{fips_county}".zfill(5)
            if county_fips == "00000":
                continue

            if county_fips not in county_data:
                county_data[county_fips] = {
                    "county_name": r.get("designatedArea", ""),
                    "state": r.get("state", ""),
                    "all_decl": [],
                    "hazard_counts": {}
                }

            decl_date = r.get("declarationDate", "")
            county_data[county_fips]["all_decl"].append(decl_date)

            hazard = r.get("incidentType", "Unknown")
            county_data[county_fips]["hazard_counts"][hazard] = (
                county_data[county_fips]["hazard_counts"].get(hazard, 0) + 1
            )

        # Upsert baseline records
        upsert_sql = """
        INSERT INTO county_risk_baseline
            (county_fips, county_name, state, declarations_10yr, declarations_5yr,
             declarations_1yr, most_common_hazard, baseline_updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (county_fips) DO UPDATE SET
            declarations_10yr = EXCLUDED.declarations_10yr,
            declarations_5yr = EXCLUDED.declarations_5yr,
            declarations_1yr = EXCLUDED.declarations_1yr,
            most_common_hazard = EXCLUDED.most_common_hazard,
            baseline_updated_at = NOW();
        """

        updated = 0
        for fips, cd in county_data.items():
            all_dates = cd["all_decl"]
            count_10yr = len(all_dates)
            count_5yr = sum(1 for d in all_dates if d >= five_years_ago)
            count_1yr = sum(1 for d in all_dates if d >= one_year_ago)
            most_common = max(cd["hazard_counts"], key=cd["hazard_counts"].get) if cd["hazard_counts"] else "Unknown"

            pg_hook.run(upsert_sql, parameters=(
                fips, cd["county_name"], cd["state"],
                count_10yr, count_5yr, count_1yr, most_common
            ))
            updated += 1

        logging.info(f"Updated county risk baseline for {updated} counties")

    except Exception as e:
        logging.error(f"Failed to build county risk baseline: {e}")


def load_fema_declarations(**context) -> int:
    """Load normalized FEMA declaration records into Postgres disaster_events table."""
    records = context["ti"].xcom_pull(key="fema_records", task_ids="fetch_recent_declarations")
    if not records:
        logging.info("No FEMA records to load.")
        return 0

    pg_hook = PostgresHook(postgres_conn_id="disaster_sentinel_db")

    upsert_sql = """
    INSERT INTO disaster_events (
        event_id, source, event_type, severity, county_fips, county_name,
        state, timestamp_utc, expires_utc, ingested_at_utc, headline,
        description, parameters, risk_score, risk_level, alert_generated,
        alert_languages, schema_version, source_raw, updated_at
    ) VALUES (
        %(event_id)s, %(source)s, %(event_type)s, %(severity)s,
        %(county_fips)s, %(county_name)s, %(state)s, %(timestamp_utc)s,
        %(expires_utc)s, %(ingested_at_utc)s, %(headline)s, %(description)s,
        %(parameters)s::jsonb, %(risk_score)s, %(risk_level)s,
        %(alert_generated)s, %(alert_languages)s::jsonb, %(schema_version)s,
        %(source_raw)s::jsonb, NOW()
    )
    ON CONFLICT (event_id) DO NOTHING;
    """

    loaded = 0
    for record in records:
        try:
            pg_hook.run(upsert_sql, parameters=record)
            loaded += 1
        except Exception as e:
            logging.error(f"Failed to load FEMA record {record.get('event_id')}: {e}")

    logging.info(f"Loaded {loaded}/{len(records)} FEMA records into disaster_events")
    return loaded


# ─── DAG Definition ───────────────────────────────────────────────────────────

with DAG(
    dag_id="disaster_sentinel_ingest_fema",
    description="Ingest FEMA disaster declarations and build county risk baseline",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="0 6 * * *",  # Daily at 06:00 UTC
    catchup=False,
    max_active_runs=1,
    tags=["disaster-sentinel", "fema", "ingestion", "component-1"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_recent_declarations",
        python_callable=fetch_recent_declarations,
        provide_context=True,
    )

    baseline_task = PythonOperator(
        task_id="build_county_risk_baseline",
        python_callable=build_county_risk_baseline,
        provide_context=True,
        doc_md="""
        Computes county-level historical disaster risk baseline from 10 years
        of FEMA declaration data. Output is used as a feature in the
        flood_risk_scorer model.
        """
    )

    load_task = PythonOperator(
        task_id="load_fema_declarations",
        python_callable=load_fema_declarations,
        provide_context=True,
    )

    fetch_task >> [baseline_task, load_task]
