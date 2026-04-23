# disaster-sentinel

**Real-Time Disaster Data Integration and Alert Pipeline**

A working proof-of-concept for open-standards disaster data infrastructure — ingesting live data from official U.S. government sources, scoring county-level flood risk using machine learning, and generating multilingual public alerts automatically.

Built by [Rajat Agrawal](https://linkedin.com/in/rajatagrawal) as part of ongoing work on real-time data infrastructure for U.S. disaster response coordination.

---

## What This Does

The United States loses an average of $149 billion annually to weather and climate disasters (NOAA, 2024). A large share of that cost is attributable not to the disasters themselves but to the fragmentation of how agencies respond — data sitting in disconnected systems, predictive models running on stale inputs, and public alerts reaching only English-speaking communities.

This pipeline directly addresses three specific, documented failures:

**Failure 1 — Data Integration:** More than 70% of disaster management agencies maintain isolated datasets (NIST). During Hurricane Harvey (2017), real-time flood sensor data existed but could not be correlated with road closures or shelter capacity because the systems were not connected. This pipeline builds the normalization layer that connects them.

**Failure 2 — Predictive Accuracy:** During the 2020 California wildfires, fire behavior models underestimated spread because they were not receiving real-time environmental data. This pipeline connects predictive models to live NOAA and USGS feeds.

**Failure 3 — Communication Equity:** In California, 44% of households speak a language other than English at home (U.S. Census Bureau). During the 2018 Camp Fire, evacuation orders reached many non-English-speaking residents only through word of mouth. This pipeline generates calibrated alerts in English, Spanish, and Mandarin within minutes of a threshold event.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    DATA SOURCES (Free, Official)             │
│  NWS API (weather.gov) │ USGS Water API │ OpenFEMA API      │
└──────────────┬─────────────────┬──────────────┬─────────────┘
               │                 │              │
               ▼                 ▼              ▼
┌─────────────────────────────────────────────────────────────┐
│              COMPONENT 1: Data Integration Pipeline          │
│         Apache Airflow Orchestration │ Common Schema         │
│      ingest_nws.py │ ingest_usgs.py │ ingest_fema.py        │
└──────────────────────────────┬──────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│           COMPONENT 2: Predictive Analytics Engine           │
│     Logistic Regression Flood Risk Scorer                    │
│     Trained on FEMA Declarations + USGS Historical Data      │
│     risk_score_and_alert.py │ flood_risk_scorer.py          │
└──────────────────────────────┬──────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│         COMPONENT 3: Multilingual Alert Generator            │
│         English │ Spanish │ Mandarin                         │
│         SMS │ Social Media │ Agency Briefing formats         │
│                 alert_generator.py                           │
└─────────────────────────────────────────────────────────────┘
```

---

## Data Sources

All data sources are **free, official U.S. government APIs** requiring no API key or registration:

| Source | What It Provides | Endpoint |
|--------|-----------------|----------|
| NOAA National Weather Service | Real-time weather alerts, observations, forecasts | `https://api.weather.gov` |
| USGS Water Data API | Real-time stream gauge readings (10,000+ stations, 15-min intervals) | `https://waterservices.usgs.gov` |
| OpenFEMA | Disaster declaration history since 1953, all U.S. counties | `https://www.fema.gov/api/open/v2` |

---

## Project Structure

```
disaster-sentinel/
├── dags/
│   ├── ingest_nws_alerts.py          # DAG 1: NWS weather alert ingestion
│   ├── ingest_usgs_streamflow.py     # DAG 2: USGS stream gauge ingestion
│   ├── ingest_fema_declarations.py   # DAG 3: OpenFEMA disaster history
│   └── risk_score_and_alert.py       # DAG 4: Risk scoring + alert trigger
├── schema/
│   └── disaster_event.json           # Common normalized event schema
├── models/
│   └── flood_risk_scorer.py          # Risk scoring model
├── alerts/
│   └── alert_generator.py            # Multilingual alert generation
├── notebooks/
│   └── historical_analysis.ipynb     # FEMA + USGS correlation analysis
├── tests/
│   ├── test_schema_normalization.py  # Schema validation tests
│   └── test_alert_generator.py       # Alert generation tests
├── data/
│   └── sample_outputs/               # Example normalized records + alerts
├── docker-compose.yml                # Airflow + Postgres local setup
└── requirements.txt
```

---

## Quick Start

### Prerequisites
- Docker and Docker Compose
- Python 3.9+
- An LLM API key (Claude or OpenAI) for alert generation

### 1. Clone the repository
```bash
git clone https://github.com/ragraw26/disaster-sentinel/disaster-sentinel.git
cd disaster-sentinel
```

### 2. Set environment variables
```bash
cp .env.example .env
# Edit .env and add your LLM API key
```

### 3. Start Airflow locally
```bash
docker-compose up -d
# Access Airflow UI at http://localhost:8080
# Default credentials: airflow / airflow
```

### 4. Enable the DAGs
In the Airflow UI, enable the following DAGs in order:
1. `disaster_sentinel_ingest_nws`
2. `disaster_sentinel_ingest_usgs`
3. `disaster_sentinel_ingest_fema`
4. `disaster_sentinel_risk_and_alert`

### 5. Run the historical analysis notebook
```bash
pip install -r requirements.txt
jupyter notebook notebooks/historical_analysis.ipynb
```

---

## Sample Output

### Normalized Event Record (Common Schema)
```json
{
  "event_id": "NWS-2024-TX-001",
  "source": "NWS",
  "event_type": "FLOOD_WARNING",
  "severity": "SEVERE",
  "county_fips": "48201",
  "county_name": "Harris County",
  "state": "TX",
  "timestamp_utc": "2024-09-26T14:30:00Z",
  "headline": "Flood Warning issued for Harris County",
  "parameters": {
    "gage_height_ft": 32.4,
    "flood_stage_ft": 22.0,
    "exceedance_pct": 47.3
  },
  "risk_score": 0.87,
  "risk_level": "HIGH"
}
```

### Generated Alert (English)
```
FLOOD WARNING - Harris County, TX
Gage height at Buffalo Bayou: 32.4 ft (flood stage: 22.0 ft)
Risk score: HIGH (0.87)
Immediate evacuation recommended for low-lying areas.
Move to higher ground now. Do not attempt to drive through flooded roads.
Emergency shelters open at: NRG Center, George R. Brown Convention Center.
For updates: weather.gov/houston | 713-WEATHER
```

### Generated Alert (Spanish)
```
AVISO DE INUNDACIÓN - Condado de Harris, TX
Nivel del agua en Buffalo Bayou: 32.4 pies (nivel de inundación: 22.0 pies)
Nivel de riesgo: ALTO (0.87)
Se recomienda evacuación inmediata de zonas bajas.
Vaya a terrenos más altos ahora. No intente manejar por caminos inundados.
Albergues de emergencia abiertos: NRG Center, Centro de Convenciones George R. Brown.
Para actualizaciones: weather.gov/houston | 713-WEATHER
```

### Generated Alert (Mandarin)
```
洪水警报 - 德克萨斯州哈里斯县
Buffalo Bayou水位：32.4英尺（洪水水位：22.0英尺）
风险等级：高（0.87）
建议立即撤离低洼地区。
立即前往高地。请勿驾车穿越洪水道路。
紧急避难所：NRG中心，乔治·R·布朗会议中心。
获取更新：weather.gov/houston | 713-WEATHER
```

---

## National Importance

This project directly addresses priorities established in:
- **EO 14179** (January 2025): Deploying AI to strengthen U.S. national security and human flourishing
- **NSM-22** (April 2024): Federal coordination to protect critical infrastructure against all hazards
- **EO 14028** (May 2021): Cybersecurity architecture for platforms handling federal agency data

The U.S. lost $182.7 billion to climate disasters in 2024 alone (NOAA). This pipeline's open-standards architecture enables any state or county emergency management office to deploy it without vendor lock-in or high licensing costs — the primary barrier preventing smaller municipalities from accessing advanced disaster analytics.

---

## Roadmap

- [x] Common disaster event schema
- [x] NWS alert ingestion DAG
- [x] USGS stream gauge ingestion DAG
- [x] OpenFEMA declaration ingestion DAG
- [x] Flood risk scoring model (logistic regression)
- [x] Multilingual alert generator (EN, ES, ZH)
- [x] Historical analysis notebook
- [ ] Kafka streaming layer for high-velocity ingestion
- [ ] Integration with CAL FIRE sensor network
- [ ] Wildfire spread trajectory model
- [ ] Hurricane impact zone model
- [ ] State emergency management agency pilot deployment
- [ ] Open-source release with governance model

---

## References

- NOAA NCEI. (2024). U.S. Billion-Dollar Weather and Climate Disasters. https://www.ncei.noaa.gov/access/billions/
- Imran, M., et al. (2023). A Systematic Review of Disaster Management Systems. Land, 12(8), 1514.
- Drakaki, M., et al. (2023). ML Predictive Analytics for Disaster Resource Allocation. Engineering Proceedings, 59(1), 19.
- USGS Water Data APIs. https://waterservices.usgs.gov/
- OpenFEMA Developer Resources. https://www.fema.gov/about/openfema/developer-resources

---

## Author

**Rajat Agrawal**
Business Intelligence Engineer II, Amazon Web Services
[LinkedIn](https://linkedin.com/in/rajatagrawal) | [GitHub](https://github.com/ragraw26)

*This project is independent personal research and is not affiliated with or endorsed by Amazon Web Services.*
