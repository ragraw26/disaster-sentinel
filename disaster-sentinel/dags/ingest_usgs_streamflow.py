"""
DAG 2: USGS Stream Gauge Ingestion
------------------------------------
Pulls real-time stream gauge readings from the USGS Water Services API
for flood-prone counties across the United States. Computes exceedance
above flood stage and normalizes to the common disaster_event schema.

Data source: https://waterservices.usgs.gov/nwis/iv/
No API key or registration required.
Data updated every 15 minutes at source.
Schedule: Every 15 minutes.

The USGS operates over 10,000 stream gauge stations nationwide.
This DAG targets stations in counties with the highest historical
disaster declaration frequency, based on OpenFEMA data.

Author: Rajat Agrawal
Project: disaster-sentinel
"""

from datetime import datetime, timedelta
import json
import logging
import requests
from typing import Dict, Any, List, Optional, Tuple

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

# ─── Constants ────────────────────────────────────────────────────────────────

USGS_IV_URL = "https://waterservices.usgs.gov/nwis/iv/"
USGS_HEADERS = {
    "User-Agent": "disaster-sentinel/1.0 (github.com/ragraw26/disaster-sentinel)"
}
REQUEST_TIMEOUT = 30

# High-priority states based on FEMA declaration frequency
# These states have the highest historical rates of flood disasters
HIGH_PRIORITY_STATES = [
    "TX", "FL", "LA", "NC", "SC", "VA", "WV",  # Hurricane/flood corridor
    "CA", "OR", "WA",                             # Western floods
    "MO", "IA", "IL", "KY", "TN",               # Midwest river flooding
    "KS", "OK", "AR", "MS", "AL", "GA"          # Central/Southeast
]

# Flood stage thresholds by gage height parameter code
# parameterCd 00065 = gage height in feet
GAGE_HEIGHT_PARAM = "00065"

# Risk thresholds (fraction of flood stage)
RISK_THRESHOLDS = {
    "CRITICAL": 1.5,   # 150% of flood stage
    "HIGH": 1.2,       # 120% of flood stage
    "MODERATE": 1.0,   # At flood stage
    "LOW": 0.75,       # 75% of flood stage
    "MINIMAL": 0.0,    # Below 75%
}

# Approximate flood stages for well-known gauge stations
# In production, these would be fetched from USGS site metadata
# This is a representative sample for the prototype
KNOWN_FLOOD_STAGES = {
    "08074000": {"name": "Buffalo Bayou at Houston TX", "flood_stage_ft": 22.0, "fips": "48201"},
    "02087500": {"name": "Neuse River at Kinston NC", "flood_stage_ft": 19.0, "fips": "37107"},
    "11425500": {"name": "Sacramento River at Sacramento CA", "flood_stage_ft": 30.0, "fips": "06067"},
    "07374000": {"name": "Mississippi River at Baton Rouge LA", "flood_stage_ft": 35.0, "fips": "22033"},
    "02335000": {"name": "Chattahoochee River at Atlanta GA", "flood_stage_ft": 15.0, "fips": "13121"},
    "03611500": {"name": "Ohio River at Paducah KY", "flood_stage_ft": 40.0, "fips": "21145"},
    "06934500": {"name": "Missouri River at Hermann MO", "flood_stage_ft": 22.0, "fips": "29073"},
    "02479000": {"name": "Chickasawhay River at Leakesville MS", "flood_stage_ft": 16.0, "fips": "28061"},
    "08178000": {"name": "San Antonio River at San Antonio TX", "flood_stage_ft": 12.0, "fips": "48029"},
    "01573000": {"name": "Susquehanna River at Harrisburg PA", "flood_stage_ft": 17.0, "fips": "42043"},
    "14211720": {"name": "Willamette River at Portland OR", "flood_stage_ft": 25.0, "fips": "41051"},
    "12112600": {"name": "Green River near Auburn WA", "flood_stage_ft": 18.0, "fips": "53033"},
    "02339500": {"name": "Flint River at Albany GA", "flood_stage_ft": 27.0, "fips": "13095"},
    "07263620": {"name": "Arkansas River at Little Rock AR", "flood_stage_ft": 25.0, "fips": "05119"},
    "03378500": {"name": "Wabash River at Mount Carmel IL", "flood_stage_ft": 20.0, "fips": "17185"},
}

# ─── DAG Default Arguments ────────────────────────────────────────────────────

default_args = {
    "owner": "disaster-sentinel",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=3),
}

# ─── Helper Functions ─────────────────────────────────────────────────────────

def _compute_risk_level(gage_height: float, flood_stage: float) -> Tuple[str, float]:
    """
    Compute risk level and exceedance percentage from gage height vs flood stage.
    Returns (risk_level, exceedance_pct).
    """
    if flood_stage <= 0:
        return "UNKNOWN", 0.0

    ratio = gage_height / flood_stage
    exceedance_pct = round((ratio - 1.0) * 100, 2)

    if ratio >= RISK_THRESHOLDS["CRITICAL"]:
        return "CRITICAL", exceedance_pct
    elif ratio >= RISK_THRESHOLDS["HIGH"]:
        return "HIGH", exceedance_pct
    elif ratio >= RISK_THRESHOLDS["MODERATE"]:
        return "MODERATE", exceedance_pct
    elif ratio >= RISK_THRESHOLDS["LOW"]:
        return "LOW", exceedance_pct
    else:
        return "MINIMAL", exceedance_pct


def _normalize_usgs_reading(
    site_code: str,
    gage_height_ft: float,
    timestamp_utc: str,
    ingested_at: str,
    site_info: Dict[str, Any]
) -> Optional[Dict[str, Any]]:
    """Normalize a USGS gage reading to the common disaster_event schema."""

    flood_stage = site_info.get("flood_stage_ft", 0.0)
    county_fips = site_info.get("fips", "00000")
    station_name = site_info.get("name", f"USGS Station {site_code}")

    risk_level, exceedance_pct = _compute_risk_level(gage_height_ft, flood_stage)

    # Only create events for readings at or above LOW risk threshold
    if risk_level == "MINIMAL":
        return None

    # Determine event type and severity based on risk
    event_type = "STREAM_GAUGE_HIGH"
    if risk_level == "CRITICAL":
        event_type = "STREAM_GAUGE_CRITICAL"
        severity = "EXTREME"
    elif risk_level == "HIGH":
        severity = "SEVERE"
    elif risk_level == "MODERATE":
        severity = "MODERATE"
    else:
        severity = "MINOR"

    state = county_fips[:2] if len(county_fips) >= 2 else "XX"

    # Rough county name from station name
    county_name = station_name.split(" at ")[-1].strip() if " at " in station_name else station_name

    event_id = f"USGS-{site_code}-{timestamp_utc[:10].replace('-', '')}"

    parameters = {
        "gage_height_ft": round(gage_height_ft, 2),
        "flood_stage_ft": flood_stage,
        "exceedance_pct": exceedance_pct,
        "site_code": site_code
    }

    headline = (
        f"Stream gauge {station_name}: {gage_height_ft:.1f} ft "
        f"({'above' if exceedance_pct >= 0 else 'below'} flood stage by "
        f"{abs(exceedance_pct):.1f}%)"
    )

    return {
        "event_id": event_id,
        "source": "USGS",
        "event_type": event_type,
        "severity": severity,
        "county_fips": county_fips,
        "county_name": county_name,
        "state": state,
        "timestamp_utc": timestamp_utc,
        "expires_utc": None,
        "ingested_at_utc": ingested_at,
        "headline": headline[:500],
        "description": None,
        "parameters": json.dumps(parameters),
        "risk_score": None,
        "risk_level": risk_level,
        "alert_generated": False,
        "alert_languages": json.dumps([]),
        "schema_version": "1.0.0",
        "source_raw": json.dumps({"site_code": site_code, "raw_value": gage_height_ft})
    }


# ─── Core Task Functions ──────────────────────────────────────────────────────

def fetch_usgs_gauges(**context) -> int:
    """
    Fetch real-time gage height readings for all monitored USGS stations.
    Only records readings at or above LOW risk threshold (75% of flood stage).
    """
    ingested_at = datetime.utcnow().isoformat() + "Z"
    site_codes = ",".join(KNOWN_FLOOD_STAGES.keys())

    try:
        params = {
            "sites": site_codes,
            "parameterCd": GAGE_HEIGHT_PARAM,
            "format": "json",
            "siteType": "ST",
        }
        response = requests.get(
            USGS_IV_URL, params=params,
            headers=USGS_HEADERS, timeout=REQUEST_TIMEOUT
        )
        response.raise_for_status()
        data = response.json()

    except requests.RequestException as e:
        logging.error(f"Failed to fetch USGS data: {e}")
        context["ti"].xcom_push(key="usgs_records", value=[])
        return 0

    records = []
    time_series = data.get("value", {}).get("timeSeries", [])

    for ts in time_series:
        site_info_raw = ts.get("sourceInfo", {})
        site_code = site_info_raw.get("siteCode", [{}])[0].get("value", "")

        if site_code not in KNOWN_FLOOD_STAGES:
            continue

        site_info = KNOWN_FLOOD_STAGES[site_code]
        values = ts.get("values", [{}])[0].get("value", [])

        if not values:
            continue

        # Take the most recent reading
        latest = values[-1]
        try:
            gage_height = float(latest.get("value", -999))
            if gage_height < 0:
                continue  # Invalid or missing data sentinel value
            timestamp_utc = latest.get("dateTime", ingested_at)
        except (ValueError, TypeError):
            continue

        record = _normalize_usgs_reading(
            site_code, gage_height, timestamp_utc, ingested_at, site_info
        )
        if record:
            records.append(record)
            logging.info(
                f"USGS {site_code}: {gage_height:.1f} ft | "
                f"Risk: {record['risk_level']} | "
                f"Exceedance: {json.loads(record['parameters'])['exceedance_pct']:.1f}%"
            )

    logging.info(f"Fetched {len(records)} actionable USGS gauge readings")
    context["ti"].xcom_push(key="usgs_records", value=records)
    return len(records)


def load_usgs_gauges(**context) -> int:
    """Load normalized USGS gauge records into Postgres disaster_events table."""
    records = context["ti"].xcom_pull(key="usgs_records", task_ids="fetch_usgs_gauges")
    if not records:
        logging.info("No USGS records to load.")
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
    ON CONFLICT (event_id) DO UPDATE SET
        severity = EXCLUDED.severity,
        parameters = EXCLUDED.parameters,
        risk_level = EXCLUDED.risk_level,
        headline = EXCLUDED.headline,
        updated_at = NOW()
    WHERE disaster_events.alert_generated = FALSE;
    """

    loaded = 0
    for record in records:
        try:
            pg_hook.run(upsert_sql, parameters=record)
            loaded += 1
        except Exception as e:
            logging.error(f"Failed to load USGS record {record.get('event_id')}: {e}")

    logging.info(f"Loaded {loaded}/{len(records)} USGS records into disaster_events")
    return loaded


# ─── DAG Definition ───────────────────────────────────────────────────────────

with DAG(
    dag_id="disaster_sentinel_ingest_usgs",
    description="Ingest real-time USGS stream gauge data and normalize to common schema",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="*/15 * * * *",  # Every 15 minutes matching USGS update frequency
    catchup=False,
    max_active_runs=1,
    tags=["disaster-sentinel", "usgs", "ingestion", "component-1"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_usgs_gauges",
        python_callable=fetch_usgs_gauges,
        provide_context=True,
        doc_md="""
        Fetches real-time gage height readings from USGS Water Services API.
        Only records readings at or above LOW risk threshold (75% of flood stage).
        Computes exceedance percentage and risk level for each station.
        """
    )

    load_task = PythonOperator(
        task_id="load_usgs_gauges",
        python_callable=load_usgs_gauges,
        provide_context=True,
        doc_md="""
        Loads normalized USGS gauge records into Postgres disaster_events table.
        Uses upsert — safe to run at 15-minute intervals without duplicates.
        """
    )

    fetch_task >> load_task
