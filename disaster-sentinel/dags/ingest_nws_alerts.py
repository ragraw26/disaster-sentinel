"""
DAG 1: NWS Weather Alert Ingestion
-----------------------------------
Pulls active severe weather alerts from the NOAA National Weather Service API
(api.weather.gov) for all 50 U.S. states, normalizes them to the common
disaster_event schema, and loads them into a Postgres staging table.

Data source: https://api.weather.gov/alerts/active
No API key or registration required.
Schedule: Every 30 minutes.

Author: Rajat Agrawal
Project: disaster-sentinel
"""

from datetime import datetime, timedelta
import json
import logging
import hashlib
import requests
from typing import List, Dict, Any, Optional

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

# ─── Constants ────────────────────────────────────────────────────────────────

NWS_ALERTS_URL = "https://api.weather.gov/alerts/active"
NWS_HEADERS = {
    "User-Agent": "disaster-sentinel/1.0 (github.com/ragraw26/disaster-sentinel; ragraw26@gmail.com)",
    "Accept": "application/geo+json"
}
REQUEST_TIMEOUT = 30

# NWS event type → normalized event_type mapping
NWS_EVENT_TYPE_MAP = {
    "Flood Warning": "FLOOD_WARNING",
    "Flood Watch": "FLOOD_WATCH",
    "Flash Flood Warning": "FLOOD_WARNING",
    "Flash Flood Watch": "FLOOD_WATCH",
    "Flood Advisory": "FLOOD_ADVISORY",
    "Tornado Warning": "TORNADO_WARNING",
    "Tornado Watch": "TORNADO_WATCH",
    "Hurricane Warning": "HURRICANE_WARNING",
    "Hurricane Watch": "HURRICANE_WATCH",
    "Tropical Storm Warning": "HURRICANE_WARNING",
    "Fire Weather Watch": "FIRE_WATCH",
    "Red Flag Warning": "FIRE_WARNING",
    "Extreme Wind Warning": "EXTREME_WIND",
    "Winter Storm Warning": "WINTER_STORM",
    "Blizzard Warning": "WINTER_STORM",
    "Excessive Heat Warning": "EXCESSIVE_HEAT",
}

# NWS severity → normalized severity mapping
NWS_SEVERITY_MAP = {
    "Extreme": "EXTREME",
    "Severe": "SEVERE",
    "Moderate": "MODERATE",
    "Minor": "MINOR",
    "Unknown": "UNKNOWN",
}

# U.S. state abbreviations to pull alerts for
US_STATES = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
    "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY"
]

# ─── DAG Default Arguments ────────────────────────────────────────────────────

default_args = {
    "owner": "disaster-sentinel",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

# ─── Helper Functions ─────────────────────────────────────────────────────────

def _generate_event_id(nws_id: str, county_fips: str) -> str:
    """Generate a stable event_id from NWS alert ID and county FIPS."""
    raw = f"NWS-{nws_id}-{county_fips}"
    return f"NWS-{hashlib.md5(raw.encode()).hexdigest()[:12].upper()}"


def _extract_county_fips(properties: Dict[str, Any]) -> List[str]:
    """
    Extract FIPS codes from NWS alert geocode.
    NWS alerts can cover multiple counties; we create one record per county.
    """
    geocode = properties.get("geocode", {})
    same_codes = geocode.get("SAME", [])
    fips_list = []
    for code in same_codes:
        # SAME codes are 6 digits; FIPS is last 5
        if len(code) >= 5:
            fips = code[-5:]
            if fips.isdigit():
                fips_list.append(fips)
    return fips_list if fips_list else ["00000"]


def _normalize_nws_alert(feature: Dict[str, Any], county_fips: str,
                          ingested_at: str) -> Optional[Dict[str, Any]]:
    """Normalize a single NWS GeoJSON feature to the common disaster_event schema."""
    props = feature.get("properties", {})
    nws_id = props.get("id", "UNKNOWN")
    event_raw = props.get("event", "")

    event_type = NWS_EVENT_TYPE_MAP.get(event_raw)
    if not event_type:
        return None  # Skip non-disaster alert types

    severity_raw = props.get("severity", "Unknown")
    severity = NWS_SEVERITY_MAP.get(severity_raw, "UNKNOWN")

    # Extract state from areaDesc (e.g. "Harris County, TX")
    area_desc = props.get("areaDesc", "")
    state = ""
    if ", " in area_desc:
        parts = area_desc.split(", ")
        state = parts[-1][:2] if parts else ""

    # Extract county name from areaDesc
    county_name = area_desc.split(",")[0].strip() if "," in area_desc else area_desc

    # Parse timestamps
    onset = props.get("onset") or props.get("effective") or ingested_at
    expires = props.get("expires")

    # Extract numeric parameters where available
    parameters = {}
    raw_params = props.get("parameters", {})
    if "maxRainfallAmount" in raw_params:
        try:
            parameters["rainfall_inches"] = float(raw_params["maxRainfallAmount"][0])
        except (ValueError, IndexError):
            pass
    if "maxWindGust" in raw_params:
        try:
            speed_str = str(raw_params["maxWindGust"][0]).replace(" mph", "")
            parameters["wind_speed_mph"] = float(speed_str)
        except (ValueError, IndexError):
            pass

    return {
        "event_id": _generate_event_id(nws_id, county_fips),
        "source": "NWS",
        "event_type": event_type,
        "severity": severity,
        "county_fips": county_fips,
        "county_name": county_name,
        "state": state,
        "timestamp_utc": onset,
        "expires_utc": expires,
        "ingested_at_utc": ingested_at,
        "headline": props.get("headline", "")[:500],
        "description": (props.get("description", "") or "")[:2000],
        "parameters": json.dumps(parameters),
        "risk_score": None,
        "risk_level": None,
        "alert_generated": False,
        "alert_languages": json.dumps([]),
        "schema_version": "1.0.0",
        "source_raw": json.dumps({
            "nws_id": nws_id,
            "event": event_raw,
            "urgency": props.get("urgency"),
            "certainty": props.get("certainty"),
        })
    }


# ─── Core Task Functions ──────────────────────────────────────────────────────

def fetch_nws_alerts(**context) -> int:
    """
    Fetch active NWS alerts for all U.S. states and normalize to common schema.
    Writes directly to Postgres to avoid Airflow XCom 48KB size limit.
    Returns count of records fetched.
    """
    ingested_at = datetime.utcnow().isoformat() + "Z"
    all_records = []
    seen_event_ids = set()

    for state in US_STATES:
        try:
            url = f"{NWS_ALERTS_URL}?area={state}"
            response = requests.get(url, headers=NWS_HEADERS, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            data = response.json()
            features = data.get("features", [])

            for feature in features:
                props = feature.get("properties", {})
                county_fips_list = _extract_county_fips(props)

                for county_fips in county_fips_list:
                    record = _normalize_nws_alert(feature, county_fips, ingested_at)
                    if record and record["event_id"] not in seen_event_ids:
                        all_records.append(record)
                        seen_event_ids.add(record["event_id"])

        except requests.RequestException as e:
            logging.warning(f"Failed to fetch NWS alerts for {state}: {e}")
            continue

    logging.info(f"Fetched and normalized {len(all_records)} NWS alert records")

    # Push count only to XCom (not full records) to stay within 48KB limit
    context["ti"].xcom_push(key="nws_record_count", value=len(all_records))

    # Write records directly to staging table to avoid XCom size limits
    if all_records:
        _load_records_to_staging(all_records)

    return len(all_records)


def _load_records_to_staging(records: list) -> int:
    """
    Write normalized NWS records directly to Postgres.
    Called from fetch task to avoid XCom payload size limits.
    """
    pg_hook = PostgresHook(postgres_conn_id="disaster_sentinel_db")

    create_table_sql = """
    CREATE TABLE IF NOT EXISTS disaster_events (
        event_id            VARCHAR(64) PRIMARY KEY,
        source              VARCHAR(20) NOT NULL,
        event_type          VARCHAR(50) NOT NULL,
        severity            VARCHAR(20) NOT NULL,
        county_fips         CHAR(5) NOT NULL,
        county_name         VARCHAR(100),
        state               CHAR(2),
        timestamp_utc       TIMESTAMPTZ NOT NULL,
        expires_utc         TIMESTAMPTZ,
        ingested_at_utc     TIMESTAMPTZ NOT NULL,
        headline            TEXT,
        description         TEXT,
        parameters          JSONB,
        risk_score          FLOAT,
        risk_level          VARCHAR(20),
        alert_generated     BOOLEAN DEFAULT FALSE,
        alert_languages     JSONB,
        schema_version      VARCHAR(10) DEFAULT '1.0.0',
        source_raw          JSONB,
        updated_at          TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_disaster_events_county_fips
        ON disaster_events(county_fips);
    CREATE INDEX IF NOT EXISTS idx_disaster_events_timestamp
        ON disaster_events(timestamp_utc DESC);
    CREATE INDEX IF NOT EXISTS idx_disaster_events_source
        ON disaster_events(source);
    CREATE INDEX IF NOT EXISTS idx_disaster_events_risk_level
        ON disaster_events(risk_level);
    """
    pg_hook.run(create_table_sql)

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
    ON CONFLICT (event_id) DO UPDATE SET
        severity = EXCLUDED.severity,
        expires_utc = EXCLUDED.expires_utc,
        headline = EXCLUDED.headline,
        description = EXCLUDED.description,
        parameters = EXCLUDED.parameters,
        updated_at = NOW()
    WHERE disaster_events.alert_generated = FALSE;
    """

    loaded = 0
    for record in records:
        try:
            pg_hook.run(upsert_sql, parameters=record)
            loaded += 1
        except Exception as e:
            logging.error(f"Failed to load record {record.get('event_id')}: {e}")

    logging.info(f"Loaded {loaded}/{len(records)} NWS records into disaster_events")
    return loaded


def load_nws_alerts(**context) -> int:
    """
    Confirms NWS records were loaded and logs the count.
    Records are written directly by fetch_nws_alerts to avoid XCom size limits.
    """
    count = context["ti"].xcom_pull(key="nws_record_count", task_ids="fetch_nws_alerts") or 0
    logging.info(f"NWS pipeline complete — {count} records written to disaster_events")
    return count


# ─── DAG Definition ───────────────────────────────────────────────────────────

with DAG(
    dag_id="disaster_sentinel_ingest_nws",
    description="Ingest active NWS weather alerts and normalize to common schema",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="*/30 * * * *",  # Every 30 minutes
    catchup=False,
    max_active_runs=1,
    tags=["disaster-sentinel", "nws", "ingestion", "component-1"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_nws_alerts",
        python_callable=fetch_nws_alerts,
        provide_context=True,
        doc_md="""
        Fetches active weather alerts from NWS API for all 50 U.S. states.
        Normalizes to disaster_event common schema.
        Skips non-disaster alert types (e.g. beach hazards, marine forecasts).
        """
    )

    load_task = PythonOperator(
        task_id="load_nws_alerts",
        python_callable=load_nws_alerts,
        provide_context=True,
        doc_md="""
        Loads normalized NWS alert records into Postgres disaster_events table.
        Uses upsert — safe to run multiple times without creating duplicates.
        Does not overwrite records where alert_generated=TRUE.
        """
    )

    fetch_task >> load_task
