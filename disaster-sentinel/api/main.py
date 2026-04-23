"""
disaster-sentinel API
----------------------
Lightweight FastAPI backend that serves disaster event data, risk scores,
and generated alerts from the Postgres database to the dashboard frontend.

Endpoints:
  GET /api/events          - Active disaster events with risk scores
  GET /api/alerts          - Generated multilingual alerts
  GET /api/summary         - Counts by risk level
  GET /api/events/{id}     - Single event detail with full alert text
  GET /health              - Health check

Author: Rajat Agrawal
Project: disaster-sentinel
"""

import os
import json
import logging
from datetime import datetime
from typing import List, Optional, Dict, Any

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel

# ─── App Setup ────────────────────────────────────────────────────────────────

app = FastAPI(
    title="disaster-sentinel API",
    description="Real-time disaster data infrastructure for U.S. emergency response coordination",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Database ─────────────────────────────────────────────────────────────────

def get_db():
    return psycopg2.connect(
        host=os.environ.get("DB_HOST", "postgres"),
        port=int(os.environ.get("DB_PORT", 5432)),
        dbname=os.environ.get("DB_NAME", "disaster_sentinel"),
        user=os.environ.get("DB_USER", "sentinel"),
        password=os.environ.get("DB_PASSWORD", "sentinel"),
        cursor_factory=psycopg2.extras.RealDictCursor
    )

def query_db(sql: str, params=None) -> List[Dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()

def query_one(sql: str, params=None) -> Optional[Dict]:
    results = query_db(sql, params)
    return results[0] if results else None

# ─── Pydantic Models ──────────────────────────────────────────────────────────

class EventSummary(BaseModel):
    total: int
    critical: int
    high: int
    moderate: int
    low: int
    alerted: int
    sources: Dict[str, int]
    last_updated: Optional[str]

class DisasterEvent(BaseModel):
    event_id: str
    source: str
    event_type: str
    severity: str
    county_fips: str
    county_name: str
    state: str
    timestamp_utc: str
    headline: str
    risk_score: Optional[float]
    risk_level: Optional[str]
    alert_generated: bool
    parameters: Optional[Dict]

# ─── Routes ───────────────────────────────────────────────────────────────────

@app.get("/health")
def health():
    try:
        conn = get_db()
        conn.close()
        return {"status": "healthy", "database": "connected", "timestamp": datetime.utcnow().isoformat()}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {e}")


@app.get("/api/summary")
def get_summary():
    """Summary counts for the dashboard header panels."""
    try:
        sql = """
        SELECT
            COUNT(*)                                        AS total,
            COUNT(*) FILTER (WHERE risk_level = 'CRITICAL') AS critical,
            COUNT(*) FILTER (WHERE risk_level = 'HIGH')     AS high,
            COUNT(*) FILTER (WHERE risk_level = 'MODERATE') AS moderate,
            COUNT(*) FILTER (WHERE risk_level = 'LOW')      AS low,
            COUNT(*) FILTER (WHERE alert_generated = TRUE)  AS alerted,
            MAX(ingested_at_utc)::TEXT                      AS last_updated
        FROM disaster_events
        WHERE timestamp_utc >= NOW() - INTERVAL '24 hours';
        """
        row = query_one(sql) or {}

        source_sql = """
        SELECT source, COUNT(*) as cnt
        FROM disaster_events
        WHERE timestamp_utc >= NOW() - INTERVAL '24 hours'
        GROUP BY source;
        """
        sources = {r["source"]: r["cnt"] for r in query_db(source_sql)}

        return {
            "total": row.get("total", 0),
            "critical": row.get("critical", 0),
            "high": row.get("high", 0),
            "moderate": row.get("moderate", 0),
            "low": row.get("low", 0),
            "alerted": row.get("alerted", 0),
            "sources": sources,
            "last_updated": row.get("last_updated")
        }
    except Exception as e:
        logging.error(f"Summary query failed: {e}")
        return {"total": 0, "critical": 0, "high": 0, "moderate": 0, "low": 0, "alerted": 0, "sources": {}, "last_updated": None}


@app.get("/api/events")
def get_events(
    risk_level: Optional[str] = Query(None, description="Filter by risk level"),
    source: Optional[str] = Query(None, description="Filter by source (NWS, USGS, FEMA)"),
    state: Optional[str] = Query(None, description="Filter by state code"),
    hours: int = Query(24, description="Look back N hours"),
    limit: int = Query(100, le=500)
):
    """Active disaster events with risk scores — the main data feed for the map and table."""
    conditions = ["timestamp_utc >= NOW() - INTERVAL %(hours)s"]
    params: Dict[str, Any] = {"hours": f"{hours} hours", "limit": limit}

    if risk_level:
        conditions.append("risk_level = %(risk_level)s")
        params["risk_level"] = risk_level.upper()
    if source:
        conditions.append("source = %(source)s")
        params["source"] = source.upper()
    if state:
        conditions.append("state = %(state)s")
        params["state"] = state.upper()

    where = " AND ".join(conditions)

    sql = f"""
    SELECT
        event_id, source, event_type, severity,
        county_fips, county_name, state,
        timestamp_utc::TEXT, expires_utc::TEXT,
        ingested_at_utc::TEXT, headline,
        parameters::TEXT AS parameters_json,
        risk_score, risk_level, alert_generated,
        alert_languages::TEXT AS alert_languages_json,
        updated_at::TEXT
    FROM disaster_events
    WHERE {where}
    ORDER BY
        CASE risk_level
            WHEN 'CRITICAL' THEN 0
            WHEN 'HIGH'     THEN 1
            WHEN 'MODERATE' THEN 2
            WHEN 'LOW'      THEN 3
            ELSE 4
        END,
        risk_score DESC NULLS LAST,
        timestamp_utc DESC
    LIMIT %(limit)s;
    """

    rows = query_db(sql, params)

    # Parse JSON fields
    for row in rows:
        try:
            row["parameters"] = json.loads(row.pop("parameters_json") or "{}")
        except (json.JSONDecodeError, TypeError):
            row["parameters"] = {}
        try:
            row["alert_languages"] = json.loads(row.pop("alert_languages_json") or "[]")
        except (json.JSONDecodeError, TypeError):
            row["alert_languages"] = []

    return {"events": rows, "count": len(rows), "generated_at": datetime.utcnow().isoformat()}


@app.get("/api/events/{event_id}")
def get_event_detail(event_id: str):
    """Full event detail including generated alert text in all languages."""
    event_sql = """
    SELECT
        e.*,
        e.parameters::TEXT AS parameters_json,
        e.alert_languages::TEXT AS alert_languages_json,
        a.alert_en_sms, a.alert_en_social, a.alert_en_briefing,
        a.alert_es_sms, a.alert_es_social, a.alert_es_briefing,
        a.alert_zh_sms, a.alert_zh_social, a.alert_zh_briefing,
        a.generation_time_sec, a.validation_passed, a.validation_notes,
        a.generated_at_utc::TEXT AS alert_generated_at
    FROM disaster_events e
    LEFT JOIN alert_log a ON e.event_id = a.event_id
    WHERE e.event_id = %(event_id)s
    ORDER BY a.generated_at_utc DESC
    LIMIT 1;
    """
    row = query_one(event_sql, {"event_id": event_id})
    if not row:
        raise HTTPException(status_code=404, detail=f"Event {event_id} not found")

    # Parse JSON fields
    try:
        row["parameters"] = json.loads(row.pop("parameters_json") or "{}")
    except Exception:
        row["parameters"] = {}
    try:
        row["alert_languages"] = json.loads(row.pop("alert_languages_json") or "[]")
    except Exception:
        row["alert_languages"] = []

    # Structure multilingual alerts
    row["alerts"] = {
        "en": {
            "sms": row.pop("alert_en_sms", None),
            "social": row.pop("alert_en_social", None),
            "briefing": row.pop("alert_en_briefing", None),
        },
        "es": {
            "sms": row.pop("alert_es_sms", None),
            "social": row.pop("alert_es_social", None),
            "briefing": row.pop("alert_es_briefing", None),
        },
        "zh": {
            "sms": row.pop("alert_zh_sms", None),
            "social": row.pop("alert_zh_social", None),
            "briefing": row.pop("alert_zh_briefing", None),
        }
    }

    return row


@app.get("/api/alerts")
def get_alerts(
    hours: int = Query(24),
    limit: int = Query(50, le=200)
):
    """Recent generated alerts — powers the alert feed panel."""
    sql = """
    SELECT
        a.alert_id, a.event_id, a.generated_at_utc::TEXT,
        a.generation_time_sec, a.risk_level,
        a.validation_passed, a.validation_notes,
        a.alert_en_sms, a.alert_en_social, a.alert_en_briefing,
        a.alert_es_sms, a.alert_es_social, a.alert_es_briefing,
        a.alert_zh_sms, a.alert_zh_social, a.alert_zh_briefing,
        e.county_name, e.state, e.event_type, e.headline
    FROM alert_log a
    JOIN disaster_events e ON a.event_id = e.event_id
    WHERE a.generated_at_utc >= NOW() - INTERVAL %(hours)s
    ORDER BY a.generated_at_utc DESC
    LIMIT %(limit)s;
    """
    rows = query_db(sql, {"hours": f"{hours} hours", "limit": limit})

    # Structure each alert
    for row in rows:
        row["alerts"] = {
            "en": {"sms": row.pop("alert_en_sms"), "social": row.pop("alert_en_social"), "briefing": row.pop("alert_en_briefing")},
            "es": {"sms": row.pop("alert_es_sms"), "social": row.pop("alert_es_social"), "briefing": row.pop("alert_es_briefing")},
            "zh": {"sms": row.pop("alert_zh_sms"), "social": row.pop("alert_zh_social"), "briefing": row.pop("alert_zh_briefing")},
        }

    return {"alerts": rows, "count": len(rows)}


@app.get("/api/county-baseline")
def get_county_baseline(state: Optional[str] = Query(None)):
    """County risk baseline data — used for the choropleth map layer."""
    conditions = ["declarations_10yr > 0"]
    params: Dict[str, Any] = {"limit": 500}

    if state:
        conditions.append("state = %(state)s")
        params["state"] = state.upper()

    where = " AND ".join(conditions)
    sql = f"""
    SELECT county_fips, county_name, state,
           declarations_10yr, declarations_5yr, declarations_1yr,
           most_common_hazard
    FROM county_risk_baseline
    WHERE {where}
    ORDER BY declarations_10yr DESC
    LIMIT %(limit)s;
    """
    return {"counties": query_db(sql, params)}


# Serve the dashboard as the root
@app.get("/")
def serve_dashboard():
    return FileResponse("/app/static/index.html")


app.mount("/static", StaticFiles(directory="/app/static"), name="static")
