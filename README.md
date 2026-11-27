# Disaster Sentinel

**Real-time disaster data integration and multilingual alert pipeline**

[Live dashboard](https://ragraw26.github.io/disaster-sentinel/) · [Methodology](docs/METHODOLOGY.md) · [Full technical README](disaster-sentinel/README.md)

Disaster Sentinel pulls live data from official U.S. government sources, normalizes it into one common event schema, scores county-level flood risk with a machine learning model, and generates public alerts in English, Spanish and Mandarin within minutes of a threshold event.

It's a working proof of concept for open, vendor-neutral disaster data infrastructure that any state or county emergency management office could run.

## What it does

| Step | What happens | Code |
|------|--------------|------|
| 1. Ingest | Airflow DAGs pull NWS weather alerts, USGS stream gauge readings and OpenFEMA disaster declarations | `disaster-sentinel/dags/` |
| 2. Normalize | Every record is mapped to one shared disaster event schema, so sources can be joined by county and time | `disaster-sentinel/schema/disaster_event.json` |
| 3. Score | A logistic regression model trained on FEMA declarations and USGS history scores flood risk per county | `disaster-sentinel/models/flood_risk_scorer.py` |
| 4. Alert | High-risk events trigger alerts in English, Spanish and Mandarin for SMS, social media and agency briefings | `disaster-sentinel/alerts/alert_generator.py` |
| 5. Serve | A REST API and a static dashboard expose events, risk scores and alerts | `disaster-sentinel/api/`, `docs/` |

## Architecture

```
 NWS API          USGS Water API        OpenFEMA API
    │                   │                    │
    └──────────┬────────┴─────────┬──────────┘
               ▼                  ▼
      Apache Airflow DAGs (ingest + normalize to common schema)
               │
               ▼
      PostgreSQL  ──►  Flood risk scorer (logistic regression)
               │
               ▼
      Multilingual alert generator (EN / ES / ZH)
               │
               ▼
      REST API  +  Dashboard on GitHub Pages
```

## Tech stack

- **Orchestration:** Apache Airflow (4 DAGs)
- **Storage:** PostgreSQL
- **Modeling:** Python logistic regression model
- **Alerts:** LLM API (Claude or OpenAI) for multilingual text
- **Serving:** Python REST API, static HTML dashboard on GitHub Pages
- **Infra:** Docker Compose, GitHub Actions for Pages deploys
- **Testing:** pytest schema normalization tests

## Data sources

All free, official U.S. government APIs. No API keys needed for the data.

| Source | Provides |
|--------|----------|
| [NOAA National Weather Service](https://api.weather.gov) | Real-time weather alerts and observations |
| [USGS Water Data](https://waterservices.usgs.gov) | Stream gauge readings from 10,000+ stations, every 15 minutes |
| [OpenFEMA](https://www.fema.gov/about/openfema/developer-resources) | Disaster declarations for every U.S. county since 1953 |

## Run it locally

You need Docker, Docker Compose and Python 3.9+. An LLM API key is only needed for alert generation.

```bash
git clone https://github.com/ragraw26/disaster-sentinel.git
cd disaster-sentinel/disaster-sentinel

cp .env.example .env          # add your LLM API key
docker-compose up -d          # starts Airflow + Postgres
```

Open Airflow at http://localhost:8080 and turn on the DAGs in this order:

1. `disaster_sentinel_ingest_nws`
2. `disaster_sentinel_ingest_usgs`
3. `disaster_sentinel_ingest_fema`
4. `disaster_sentinel_risk_and_alert`

Run the tests:

```bash
pip install -r requirements.txt
pytest tests/
```

## Repository layout

```
.
├── disaster-sentinel/        # Pipeline code (see its README for full details)
│   ├── dags/                 # Airflow ingestion and scoring DAGs
│   ├── schema/               # Common disaster event schema (JSON)
│   ├── models/               # Flood risk scoring model
│   ├── alerts/               # Multilingual alert generator
│   ├── api/                  # REST API
│   ├── dashboard/            # Dashboard source
│   ├── tests/                # Schema normalization tests
│   └── docker-compose.yml    # Local Airflow + Postgres
├── docs/                     # GitHub Pages site: dashboard, analytics, alerts, methodology
└── .github/workflows/        # Pages deployment
```

## Author

**Rajat Agrawal**, Senior Data Engineer, Seattle
[Portfolio](https://ragraw26.github.io) · [LinkedIn](https://www.linkedin.com/in/ragraw26) · [GitHub](https://github.com/ragraw26)

*Independent personal project. Not affiliated with or endorsed by Amazon.*
