"""
DAG 4: Risk Scoring and Alert Trigger
---------------------------------------
The integration layer — joins data from all three sources, runs the
FloodRiskScorer model on unscored events, and triggers alert generation
for events meeting the risk threshold.

This DAG is what makes the three components work together as a pipeline:
  Component 1 output (normalized events) → Component 2 scoring → Component 3 alerts

Schedule: Every 30 minutes, after NWS ingestion completes.

Author: Rajat Agrawal
Project: disaster-sentinel
"""

from datetime import datetime, timedelta
import json
import logging
import sys
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from models.flood_risk_scorer import FloodRiskScorer, extract_features_from_event
from alerts.alert_generator import generate_alert_from_event

# ─── Configuration ────────────────────────────────────────────────────────────

ALERT_RISK_THRESHOLD = "HIGH"   # Generate alerts for HIGH and CRITICAL events
SCORE_BATCH_SIZE = 100          # Score up to 100 events per run
ALERT_BATCH_SIZE = 10           # Generate alerts for up to 10 events per run

RISK_LEVEL_ORDER = {"MINIMAL": 0, "LOW": 1, "MODERATE": 2, "HIGH": 3, "CRITICAL": 4}

default_args = {
    "owner": "disaster-sentinel",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ─── Task Functions ───────────────────────────────────────────────────────────

def score_unscored_events(**context) -> int:
    """
    Fetch unscored events from disaster_events, run FloodRiskScorer,
    and update risk_score and risk_level in the database.
    """
    pg_hook = PostgresHook(postgres_conn_id="disaster_sentinel_db")

    # Fetch unscored events from the past 24 hours
    fetch_sql = """
    SELECT
        e.event_id, e.source, e.event_type, e.severity,
        e.county_fips, e.county_name, e.state,
        e.timestamp_utc, e.headline, e.parameters,
        b.declarations_10yr, b.declarations_5yr, b.declarations_1yr
    FROM disaster_events e
    LEFT JOIN county_risk_baseline b ON e.county_fips = b.county_fips
    WHERE e.risk_score IS NULL
      AND e.timestamp_utc >= NOW() - INTERVAL '24 hours'
    ORDER BY e.ingested_at_utc DESC
    LIMIT %(batch_size)s;
    """

    rows = pg_hook.get_records(fetch_sql, parameters={"batch_size": SCORE_BATCH_SIZE})
    if not rows:
        logging.info("No unscored events found in the past 24 hours.")
        return 0

    columns = [
        "event_id", "source", "event_type", "severity",
        "county_fips", "county_name", "state",
        "timestamp_utc", "headline", "parameters",
        "declarations_10yr", "declarations_5yr", "declarations_1yr"
    ]
    events = [dict(zip(columns, row)) for row in rows]
    logging.info(f"Scoring {len(events)} unscored events")

    scorer = FloodRiskScorer()
    update_sql = """
    UPDATE disaster_events
    SET risk_score = %(risk_score)s,
        risk_level = %(risk_level)s,
        updated_at = NOW()
    WHERE event_id = %(event_id)s;
    """

    scored_count = 0
    for event in events:
        try:
            # Build county baseline dict from joined columns
            county_baseline = {
                "declarations_10yr": event.get("declarations_10yr") or 0,
                "declarations_5yr": event.get("declarations_5yr") or 0,
                "declarations_1yr": event.get("declarations_1yr") or 0,
            }
            features = extract_features_from_event(event, county_baseline)
            risk_result = scorer.score(features)

            pg_hook.run(update_sql, parameters={
                "risk_score": risk_result.raw_score,
                "risk_level": risk_result.risk_level,
                "event_id": event["event_id"],
            })
            scored_count += 1

            logging.info(
                f"Scored {event['event_id']}: "
                f"{risk_result.raw_score:.3f} ({risk_result.risk_level})"
            )

        except Exception as e:
            logging.error(f"Failed to score event {event.get('event_id')}: {e}")

    logging.info(f"Successfully scored {scored_count}/{len(events)} events")
    context["ti"].xcom_push(key="scored_count", value=scored_count)
    return scored_count


def trigger_alerts(**context) -> int:
    """
    Find HIGH and CRITICAL risk events that have not yet had alerts generated,
    call the alert generator, and save results to alert_log table.
    """
    pg_hook = PostgresHook(postgres_conn_id="disaster_sentinel_db")

    # Create alert log table if it doesn't exist
    create_alert_log = """
    CREATE TABLE IF NOT EXISTS alert_log (
        alert_id            SERIAL PRIMARY KEY,
        event_id            VARCHAR(64) NOT NULL REFERENCES disaster_events(event_id),
        generated_at_utc    TIMESTAMPTZ DEFAULT NOW(),
        generation_time_sec FLOAT,
        risk_level          VARCHAR(20),
        validation_passed   BOOLEAN,
        validation_notes    TEXT,
        alert_en_sms        TEXT,
        alert_en_social     TEXT,
        alert_en_briefing   TEXT,
        alert_es_sms        TEXT,
        alert_es_social     TEXT,
        alert_es_briefing   TEXT,
        alert_zh_sms        TEXT,
        alert_zh_social     TEXT,
        alert_zh_briefing   TEXT
    );
    """
    pg_hook.run(create_alert_log)

    # Fetch high-risk events needing alerts
    fetch_sql = """
    SELECT
        event_id, source, event_type, severity, county_fips,
        county_name, state, timestamp_utc, headline, parameters,
        risk_score, risk_level
    FROM disaster_events
    WHERE alert_generated = FALSE
      AND risk_level IN ('HIGH', 'CRITICAL')
      AND risk_score IS NOT NULL
      AND timestamp_utc >= NOW() - INTERVAL '24 hours'
    ORDER BY risk_score DESC
    LIMIT %(batch_size)s;
    """

    rows = pg_hook.get_records(fetch_sql, parameters={"batch_size": ALERT_BATCH_SIZE})
    if not rows:
        logging.info("No high-risk events requiring alerts at this time.")
        return 0

    columns = [
        "event_id", "source", "event_type", "severity", "county_fips",
        "county_name", "state", "timestamp_utc", "headline", "parameters",
        "risk_score", "risk_level"
    ]
    events = [dict(zip(columns, row)) for row in rows]
    logging.info(f"Generating alerts for {len(events)} high-risk events")

    insert_alert_sql = """
    INSERT INTO alert_log (
        event_id, generation_time_sec, risk_level, validation_passed, validation_notes,
        alert_en_sms, alert_en_social, alert_en_briefing,
        alert_es_sms, alert_es_social, alert_es_briefing,
        alert_zh_sms, alert_zh_social, alert_zh_briefing
    ) VALUES (
        %(event_id)s, %(generation_time_sec)s, %(risk_level)s,
        %(validation_passed)s, %(validation_notes)s,
        %(alert_en_sms)s, %(alert_en_social)s, %(alert_en_briefing)s,
        %(alert_es_sms)s, %(alert_es_social)s, %(alert_es_briefing)s,
        %(alert_zh_sms)s, %(alert_zh_social)s, %(alert_zh_briefing)s
    );
    """

    mark_alerted_sql = """
    UPDATE disaster_events
    SET alert_generated = TRUE,
        alert_languages = '["en", "es", "zh"]'::jsonb,
        updated_at = NOW()
    WHERE event_id = %(event_id)s;
    """

    alerted_count = 0
    for event in events:
        try:
            alert_result = generate_alert_from_event(event)
            if not alert_result:
                logging.warning(f"Alert generation returned None for {event['event_id']}")
                continue

            alerts = alert_result.get("alerts", {})
            en = alerts.get("en", {})
            es = alerts.get("es", {})
            zh = alerts.get("zh", {})

            pg_hook.run(insert_alert_sql, parameters={
                "event_id": event["event_id"],
                "generation_time_sec": alert_result.get("generation_time_seconds"),
                "risk_level": event["risk_level"],
                "validation_passed": alert_result.get("validation_passed", False),
                "validation_notes": alert_result.get("validation_notes", ""),
                "alert_en_sms": en.get("sms", ""),
                "alert_en_social": en.get("social", ""),
                "alert_en_briefing": en.get("briefing", ""),
                "alert_es_sms": es.get("sms", ""),
                "alert_es_social": es.get("social", ""),
                "alert_es_briefing": es.get("briefing", ""),
                "alert_zh_sms": zh.get("sms", ""),
                "alert_zh_social": zh.get("social", ""),
                "alert_zh_briefing": zh.get("briefing", ""),
            })

            pg_hook.run(mark_alerted_sql, parameters={"event_id": event["event_id"]})
            alerted_count += 1

            logging.info(
                f"Alert generated for {event['event_id']} "
                f"({event['county_name']}, {event['state']}) | "
                f"Risk: {event['risk_level']} | "
                f"Time: {alert_result.get('generation_time_seconds', 0):.1f}s"
            )

        except Exception as e:
            logging.error(f"Failed to generate/store alert for {event.get('event_id')}: {e}")

    logging.info(f"Generated and stored alerts for {alerted_count}/{len(events)} high-risk events")
    return alerted_count


def log_pipeline_summary(**context) -> None:
    """Log a summary of this pipeline run for monitoring."""
    scored = context["ti"].xcom_pull(key="scored_count", task_ids="score_unscored_events") or 0
    pg_hook = PostgresHook(postgres_conn_id="disaster_sentinel_db")

    try:
        summary = pg_hook.get_first("""
        SELECT
            COUNT(*) FILTER (WHERE risk_level = 'CRITICAL') as critical,
            COUNT(*) FILTER (WHERE risk_level = 'HIGH') as high,
            COUNT(*) FILTER (WHERE risk_level = 'MODERATE') as moderate,
            COUNT(*) FILTER (WHERE alert_generated = TRUE) as alerted,
            MAX(ingested_at_utc) as last_ingested
        FROM disaster_events
        WHERE timestamp_utc >= NOW() - INTERVAL '24 hours';
        """)
        logging.info(
            f"\n=== disaster-sentinel Pipeline Summary ===\n"
            f"  Events scored this run: {scored}\n"
            f"  Active events (24hr): CRITICAL={summary[0]}, HIGH={summary[1]}, MODERATE={summary[2]}\n"
            f"  Alerts generated: {summary[3]}\n"
            f"  Last ingestion: {summary[4]}\n"
        )
    except Exception as e:
        logging.warning(f"Could not generate pipeline summary: {e}")


# ─── DAG Definition ───────────────────────────────────────────────────────────

with DAG(
    dag_id="disaster_sentinel_risk_and_alert",
    description="Score disaster events and generate multilingual alerts for high-risk events",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="5,35 * * * *",  # 5 minutes after NWS ingestion runs
    catchup=False,
    max_active_runs=1,
    tags=["disaster-sentinel", "risk-scoring", "alerts", "component-2", "component-3"],
) as dag:

    score_task = PythonOperator(
        task_id="score_unscored_events",
        python_callable=score_unscored_events,
        provide_context=True,
        doc_md="""
        Scores all unscored events in the past 24 hours using FloodRiskScorer.
        Updates risk_score (0.0-1.0) and risk_level in disaster_events table.
        """
    )

    alert_task = PythonOperator(
        task_id="trigger_alerts",
        python_callable=trigger_alerts,
        provide_context=True,
        doc_md="""
        Generates multilingual (EN/ES/ZH) alerts for HIGH and CRITICAL risk events.
        Saves alerts to alert_log table and marks events as alerted.
        Requires ANTHROPIC_API_KEY environment variable.
        """
    )

    summary_task = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_pipeline_summary,
        provide_context=True,
    )

    score_task >> alert_task >> summary_task
