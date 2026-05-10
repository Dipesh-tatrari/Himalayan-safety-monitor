# 🏔️ Himalayan Trekking Safety Monitor

> A production-grade real-time trekker safety monitoring system built on the
> **Delta Medallion Architecture** — Bronze → Silver → Gold → Serve.

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue?logo=python)](https://python.org)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.57-red?logo=streamlit)](https://streamlit.io)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-1.5-orange)](https://delta.io)
[![License: MIT](https://img.shields.io/badge/License-MIT-green)](LICENSE)

---

## 📋 Table of Contents

1. [Project Overview](#project-overview)
2. [Medallion Architecture](#medallion-architecture)
3. [Key Technical Decisions](#key-technical-decisions)
4. [Project Structure](#project-structure)
5. [Quick Start](#quick-start)
6. [Running the Full Pipeline](#running-the-full-pipeline)
7. [Streamlit App — Four Tabs](#streamlit-app--four-tabs)
8. [Configuration & Secrets](#configuration--secrets)
9. [Deploying to Streamlit Community Cloud](#deploying-to-streamlit-community-cloud)
10. [Risk Score Formula](#risk-score-formula)
11. [Data Schemas](#data-schemas)
12. [Future Roadmap](#future-roadmap)

---

## Project Overview

This system monitors trekking groups moving through the **Garhwal Himalayas**
(Kedarnath, Tungnath, Chandrashila Summit and 4 other locations) in real time.
It ingests raw weather and GPS data, enriches it through a multi-stage ETL
pipeline, scores each group's safety risk, and presents everything in a
professional dark-mode Streamlit dashboard.

**What it does right now:**
- Ingests weather for **7 Garhwal locations** from Open-Meteo API (free, no key)
- Simulates realistic GPS pings for **5 trekking groups** (26 trekkers total)
- Computes a **composite risk score** and flags Critical / Warning / Safe groups
- Stores all data in **Delta Lake tables** with full ACID guarantees and time travel
- Serves a **4-tab Streamlit dashboard** with live map, analytics, time travel, and admin

---

## Medallion Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                    DATA PIPELINE OVERVIEW                        │
└──────────────────────────────────────────────────────────────────┘

  SOURCE                BRONZE                 SILVER
  ──────                ──────                 ──────
  Open-Meteo API   ──▶  /data/bronze/         /data/silver/
  GPS Simulator    ──▶  weather/    ──ETL──▶  trekker_status/
                        gps/
                        (raw, immutable,       (cleaned, joined,
                         ACID, append-only)     risk-scored, validated)

  GOLD                          SERVE
  ────                          ─────
  In-memory aggregations   ──▶  Streamlit App (4 tabs)
  (risk_trend, group_summary,   Folium map · Plotly charts
   weather_summary, dq_summary)  Time travel · Admin panel
```

### Why Three Layers?

| Layer  | Guarantee                        | Never does                    |
|--------|----------------------------------|-------------------------------|
| Bronze | Immutable raw history            | Clean, join, or transform     |
| Silver | One clean, enriched record set   | Aggregate or serve UI         |
| Gold   | Fast, pre-aggregated views       | Touch raw data                |

This separation means you can re-run any layer independently without
corrupting upstream data. Bronze always preserves the original API response.

---

## Key Technical Decisions

### HashSet-Based Deduplication (O(1))

The Silver ETL uses a Python `set` of SHA-256 fingerprints to deduplicate
GPS pings in a single O(N) pass — no pandas `groupby`, no SQL `DISTINCT`:

```python
def deduplicate_dataframe(df, key_columns, prefer="last"):
    seen: set[str] = set()
    keep: list[bool] = []
    for _, row in df.iterrows():
        key = hashlib.sha256("::".join(str(row[c]) for c in key_columns)
                             .encode()).hexdigest()
        keep.append(key not in seen)
        seen.add(key)
    return df[keep].reset_index(drop=True)
```

Why SHA-256?
- Fixed 64-char key regardless of how many columns are in the compound key
- Immune to delimiter collision (`"A::B"` vs `"A"` + `"::B"`)
- Reproducible: same input always produces the same hash

### Haversine Spatial Join (Vectorised)

Weather is attached to each GPS ping via the nearest weather station using
a fully vectorised numpy Haversine computation — one broadcast call per ping,
no Python loops:

```python
def haversine_vectorised(lat1, lon1, lat2_arr, lon2_arr):
    phi1 = np.radians(lat1)
    phi2 = np.radians(lat2_arr)
    dphi = phi2 - phi1
    dlam = np.radians(lon2_arr - lon1)
    a = np.sin(dphi/2)**2 + np.cos(phi1)*np.cos(phi2)*np.sin(dlam/2)**2
    return 2 * 6371.0 * np.arctan2(np.sqrt(a), np.sqrt(1 - a))
```

### Delta Lake Caching Strategy

```
st.cache_resource   →  DeltaTable connection objects
                        (one per worker, shared across all sessions)

st.cache_data TTL60 →  Silver DataFrame + Gold aggregations
                        (invalidated every 60 s for live freshness)

st.cache_data TTL300→  Bronze DataFrames
                        (slower-changing, 5-min TTL)

No cache            →  load_silver_version(v)
                        (Time Travel tab needs arbitrary version reads)
```

### Six Validation Checks (V1–V6)

The Silver ETL refuses to write unless all six pass:

| Check | Validates |
|-------|-----------|
| V1 | `risk_score > 70` → `is_critical = True` for every record |
| V2 | `safety_level == "Critical"` ↔ `is_critical` consistency |
| V3 | `dedup_key` uniqueness across all rows |
| V4 | All 54 Silver schema columns present |
| V5 | Zero nulls in non-nullable columns |
| V6 | `risk_score` arithmetic matches its three components ±0.01 |

---

## Project Structure

```
MyProject/                              ← run ETL scripts from here
│
├── himalayan_bronze_ingestion.py       ← Phase 1: Bronze ETL
├── himalayan_silver_etl.py             ← Phase 2: Silver ETL
│
├── data/                               ← auto-created by ETL
│   ├── bronze/
│   │   ├── gps/                        ← Delta Table v2 (15 rows)
│   │   └── weather/                    ← Delta Table v2 (21 rows)
│   └── silver/
│       └── trekker_status/             ← Delta Table v0 (15 rows, 54 cols)
│
└── himalayan_app/                      ← Streamlit app root
    ├── app.py                          ← Entry point, CSS, sidebar, tab routing
    ├── requirements.txt                ← All dependencies (pinned)
    ├── .gitignore
    ├── README.md
    │
    ├── .streamlit/
    │   ├── config.toml                 ← Dark theme, server settings
    │   └── secrets.toml                ← API keys (gitignored)
    │
    ├── src/
    │   ├── __init__.py
    │   ├── data_engine.py              ← Delta I/O, caching, Gold agg, health
    │   └── utils.py                    ← Haversine, HashSet, risk score, formatters
    │
    └── tabs/
        ├── __init__.py
        ├── tab1_command_center.py      ← Folium map, critical alerts, telemetry cards
        ├── tab2_analytics.py           ← 8 Plotly charts, Gold layer views
        ├── tab3_time_travel.py         ← Delta version slider, side-by-side diff
        └── tab4_admin.py               ← Health, schema, file listing, logs
```

---

## Quick Start

### Prerequisites

- Python 3.10 or higher
- pip

### 1 — Clone / download the project

```bash
git clone https://github.com/your-org/himalayan-safety-monitor.git
cd himalayan-safety-monitor
```

### 2 — Create a virtual environment (recommended)

```bash
# Mac / Linux
python -m venv .venv
source .venv/bin/activate

# Windows
python -m venv .venv
.venv\Scripts\activate
```

### 3 — Install dependencies

```bash
pip install -r himalayan_app/requirements.txt
```

---

## Running the Full Pipeline

Run **from the project root** (`MyProject/`), not from inside `himalayan_app/`:

```bash
# Step 1 — Bronze ingestion (creates data/bronze/)
# Fetches weather from Open-Meteo, simulates 3 GPS batches for 5 groups
python himalayan_bronze_ingestion.py

# Expected output:
# BronzeIngestionPipeline | SUCCESS | weather=7 | gps=5 | 1.2s   ×3 cycles
# Bronze Ingestion Complete | Cycles=3 | Weather=21 | GPS=15 | Errors=0


# Step 2 — Silver ETL (creates data/silver/)
# Deduplicates, spatial-joins, risk-scores, validates, writes Delta v0
python himalayan_silver_etl.py

# Expected output:
# SilverValidator | ✔ V1 — is_critical flag consistency
# SilverValidator | ✔ V2 — safety_level / is_critical alignment
# SilverValidator | ✔ V3 — dedup_key uniqueness
# SilverValidator | ✔ V4 — all Silver schema columns present
# SilverValidator | ✔ V5 — no nulls in non-nullable columns
# SilverValidator | ✔ V6 — risk_score arithmetic consistency
# SilverWriter    | ✔ Wrote 15 rows → ./data/silver/trekker_status (Delta v0)


# Step 3 — Launch the Streamlit app
cd himalayan_app
streamlit run app.py
# Opens at http://localhost:8501
```

---

## Streamlit App — Four Tabs

### 🗺️ Tab 1: Live Command Center
- **Folium/Leaflet map** — trekker positions colour-coded by risk level
  (🔴 Critical · 🟡 Warning · 🟢 Safe)
- Risk-pulsing circle markers with rich tooltips and click-to-expand popups
- Dashed trail lines from current position to each group's destination
- Weather station markers with WMO condition icons
- **Critical Alerts panel** — red/amber banners for groups exceeding thresholds
- Group telemetry cards: altitude, speed, battery, signal, progress
- Controls: group multi-select, map tile picker, station/trail toggles
- **Data pruning**: loads only the 50 most-recent records for map performance

### 📈 Tab 2: Safety Analytics (Gold Layer)
Eight Plotly charts using pre-aggregated Gold views:
1. Risk score trajectory with Safe/Warning/Critical threshold bands
2. Score decomposition stacked bar (altitude + wind − temperature)
3. GPS altitude area chart per group across steps
4. Wind speed vs risk score scatter (marker size = altitude)
5. Spider/radar multi-metric group comparison
6. Weather station conditions dual bar (wind + temperature)
7. Data quality flag distribution
8. Route progress bar chart

### ⏱️ Tab 3: Incident History (Time Travel)
- **Table selector**: Bronze GPS · Bronze Weather · Silver
- **Version slider** (0 → HEAD) — calls `DeltaTable(path, version=v)` directly
- Plotly commit timeline with selected version highlighted
- Side-by-side Folium maps comparing selected version vs HEAD
- Risk score Δ diff table between any two versions
- Full raw table view at any historical version

### 🛠️ Tab 4: Admin & Logs
- Traffic-light health strip for all three Delta Tables
- Delta metadata expanders (version, history, file count, schema JSON)
- Silver 54-column schema viewer with dtype, null count, sample values
- Parquet file listing per table
- Searchable raw table explorer with CSV download
- ETL log viewer (`silver_etl.log` + `bronze_ingestion.log`)
- Session state inspector with clear button

---

## Configuration & Secrets

### Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `HIMALAYAN_DATA_ROOT` | `../data` relative to app | Override data directory path |
| `HIMALAYAN_DEBUG_PATHS` | `""` | Set to `1` to print resolved paths on startup |

### API keys (`.streamlit/secrets.toml`)

```toml
[api]
OPENWEATHER_API_KEY = "your_key_here"   # optional; Open-Meteo needs no key

[app]
# HIMALAYAN_DATA_ROOT = "/mount/src/data"  # uncomment for Streamlit Cloud
```

Access in code via `get_secret("OPENWEATHER_API_KEY")` from `src/data_engine.py`.
Falls back to `os.environ` for local development without a secrets file.

---

## Deploying to Streamlit Community Cloud

### 1 — Push to GitHub

```bash
# Make sure secrets.toml is gitignored
cat himalayan_app/.gitignore | grep secrets   # should print: .streamlit/secrets.toml

git init
git add .
git commit -m "feat: Himalayan Trekking Safety Monitor v1.0.0"
git remote add origin https://github.com/your-org/himalayan-safety-monitor.git
git push -u origin main
```

### 2 — Connect on Streamlit Cloud

1. Go to [share.streamlit.io](https://share.streamlit.io)
2. Click **New app**
3. Set **Main file path** → `himalayan_app/app.py`
4. Set **Python version** → 3.11

### 3 — Add secrets

In your app → **Settings → Secrets**, paste:

```toml
[api]
OPENWEATHER_API_KEY = ""

[app]
HIMALAYAN_DATA_ROOT = "/mount/src/data"
```

### 4 — Add data to the repo (small datasets only)

Since our Delta Tables are only ~15 rows, you can commit them:

```bash
# Remove data/ from .gitignore temporarily
# Then:
git add data/
git commit -m "feat: add Delta Table data for Streamlit Cloud demo"
```

For production with large data, use S3/ADLS and set `HIMALAYAN_DATA_ROOT` accordingly.

---

## Risk Score Formula

```
risk_score = (altitude_m / 100) + (windspeed_kmh × 1.5) − (temperature_c × 2)
```

| Component | Weight | Rationale |
|---|---|---|
| `altitude_m / 100` | Altitude ÷ 100 | Higher altitude = thinner air, greater exposure |
| `windspeed_kmh × 1.5` | Wind × 1.5 | Wind chill and instability are the primary killers |
| `temperature_c × 2` | Temp × 2 (subtracted) | Warmer = lower risk; cold amplifies all other factors |

**Thresholds:**

| Level    | Score     | Colour |
|----------|-----------|--------|
| Safe     | < 40      | 🟢 Green  |
| Warning  | 40 – 70   | 🟡 Amber  |
| Critical | > 70      | 🔴 Red    |

---

## Data Schemas

### Bronze GPS (raw, 19 columns)
Key fields: `group_id`, `latitude`, `longitude`, `altitude_m`, `speed_kmh`,
`battery_pct`, `signal_strength_dbm`, `sim_step`, `ingestion_timestamp`, `batch_id`

### Bronze Weather (raw, 22 columns)
Key fields: `location_name`, `latitude`, `longitude`, `temperature_2m`,
`windspeed_10m`, `precipitation`, `weathercode`, `api_response_raw`, `batch_id`

### Silver Trekker Status (enriched, 54+ columns)
Key additions over Bronze:
- Spatial join: `wx_station_name`, `wx_dist_km`, all `wx_*` weather fields
- Risk: `risk_score`, `risk_score_alt_component`, `risk_score_wind_component`,
  `risk_score_temp_component`, `safety_level`, `is_critical`
- Navigation: `dist_to_dest_km`, `progress_pct`
- DQ flags: `dq_is_out_of_bounds`, `dq_is_noisy_gps`, `dq_battery_low`,
  `dq_signal_weak`, `dq_weather_joined`, `dq_is_resting`
- Lineage: `dedup_key`, `silver_record_id`, `silver_processing_id`,
  `source_gps_ingestion_id`, `source_weather_ingestion_id`

---

## Future Roadmap

- **Real GPS integration** — Garmin inReach / SPOT Gen4 REST APIs
- **Streaming ingestion** — Apache Kafka → Bronze micro-batches every 30s
- **ML risk model** — XGBoost replacing the hand-crafted formula
- **Avalanche zone overlay** — Global Avalanche Centre API integration
- **Route deviation alerts** — GeoJSON trail database comparison
- **SMS/push notifications** — Twilio alerts on Critical transitions
- **Cloud deployment** — S3/ADLS Delta Tables, ECS/Azure Container Apps
- **Mobile companion** — React Native trekker registration and live tracking

---

## License

MIT — see [LICENSE](LICENSE) for details.

---

*Built with ❤️ for trekker safety in the Himalayas.*
*Data sourced from [Open-Meteo](https://open-meteo.com) (free, no API key required).*
