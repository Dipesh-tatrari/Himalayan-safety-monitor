"""
src/data_engine.py
==================
Data access layer — Production-hardened for Streamlit Community Cloud.

Caching Strategy
----------------
- st.cache_resource : DeltaTable connection objects — one per worker process,
                      shared across all user sessions. Avoids reopening file
                      handles on every widget interaction.
- st.cache_data     : Transformed DataFrames — serialised per unique input,
                      auto-invalidated by TTL. Safe for multi-user deployments.
- No cache          : load_silver_version() — Time Travel needs arbitrary
                      version reads that must never be served stale.

Graceful Failure Strategy
-------------------------
Every public function catches all exceptions. The app never shows a Python
traceback — instead render_setup_guide() gives actionable instructions.

Schema Validation
-----------------
validate_silver_schema() checks the live table against REQUIRED_SILVER_COLUMNS
before any tab attempts to render data.

Data Pruning  (Live Tab)
------------------------
load_silver_live(n) returns only the N most-recent records so the Folium map
stays responsive as the Silver table grows. Time Travel always reads the full log.

Secrets
-------
API keys are read from st.secrets["api"] (Streamlit Cloud) with os.environ
fallback for local dev. Never hardcoded.
"""

from __future__ import annotations

import logging
import os
from typing import Optional

import pandas as pd
import streamlit as st
from deltalake import DeltaTable

from src.utils import (
    GROUP_COLOURS,
    SAFETY_COLOURS,
    decode_wmo_code,
    risk_score_to_colour,
    risk_score_to_level,
    severity_sort_key,
)

logger = logging.getLogger(__name__)

# ── App constants ─────────────────────────────────────────────────────────────
APP_VERSION    = "1.0.0"
LIVE_N_RECORDS = 50   # max rows shown in the live Command Center tab

# Silver schema contract — all of these must exist before any tab renders
REQUIRED_SILVER_COLUMNS: frozenset[str] = frozenset({
    "group_id", "group_name", "member_count", "sim_step",
    "gps_latitude", "gps_longitude", "gps_altitude_m",
    "gps_speed_kmh", "gps_battery_pct", "gps_signal_dbm",
    "gps_heading_deg", "gps_accuracy_m", "gps_ingestion_ts",
    "dest_latitude", "dest_longitude", "dist_to_dest_km", "progress_pct",
    "wx_station_name", "wx_station_lat", "wx_station_lon",
    "wx_temperature_c", "wx_apparent_temp_c", "wx_humidity_pct",
    "wx_windspeed_kmh", "wx_winddirection_deg", "wx_precipitation_mm",
    "wx_weathercode", "wx_cloudcover_pct", "wx_visibility_m", "wx_pressure_hpa",
    "risk_score", "risk_score_alt_component",
    "risk_score_wind_component", "risk_score_temp_component",
    "safety_level", "is_critical",
    "dq_is_out_of_bounds", "dq_is_noisy_gps", "dq_battery_low",
    "dq_signal_weak", "dq_weather_joined", "dq_is_resting",
    "silver_timestamp", "dedup_key",
})

# ─────────────────────────────────────────────────────────────────────────────
# PATH RESOLUTION
# Walks up: data_engine.py → src/ → himalayan_app/ → PROJECT_ROOT/data/
# Override with env var HIMALAYAN_DATA_ROOT for custom deployments.
# ─────────────────────────────────────────────────────────────────────────────

_THIS_FILE    = os.path.abspath(__file__)
_SRC_DIR      = os.path.dirname(_THIS_FILE)
_APP_DIR      = os.path.dirname(_SRC_DIR)
_PROJECT_ROOT = os.path.dirname(_APP_DIR)

_DATA_ROOT = os.environ.get(
    "HIMALAYAN_DATA_ROOT",
    os.path.join(_PROJECT_ROOT, "data"),
)

SILVER_PATH         = os.path.join(_DATA_ROOT, "silver", "trekker_status")
BRONZE_GPS_PATH     = os.path.join(_DATA_ROOT, "bronze", "gps")
BRONZE_WEATHER_PATH = os.path.join(_DATA_ROOT, "bronze", "weather")

if os.environ.get("HIMALAYAN_DEBUG_PATHS", "").lower() in ("1", "true", "yes"):
    logger.info("DATA_ROOT  : %s", _DATA_ROOT)
    logger.info("SILVER     : %s", SILVER_PATH)
    logger.info("BRONZE GPS : %s", BRONZE_GPS_PATH)
    logger.info("BRONZE WX  : %s", BRONZE_WEATHER_PATH)


# ─────────────────────────────────────────────────────────────────────────────
# SECRETS / API KEYS
# ─────────────────────────────────────────────────────────────────────────────

def get_secret(key: str, default: str = "") -> str:
    """
    Read a secret from st.secrets["api"] (Cloud) or os.environ (local).

    Args:
        key     : Secret name, e.g. "OPENWEATHER_API_KEY".
        default : Returned when secret is absent (empty = feature disabled).
    """
    try:
        return st.secrets["api"][key]
    except (KeyError, AttributeError, FileNotFoundError):
        pass
    return os.environ.get(key, default)


# ─────────────────────────────────────────────────────────────────────────────
# DELTA TABLE CONNECTIONS  — st.cache_resource
# ─────────────────────────────────────────────────────────────────────────────

@st.cache_resource(show_spinner=False)
def _get_delta_connection(path: str) -> Optional[DeltaTable]:
    """
    Open and cache a DeltaTable connection for ``path``.

    Returns None on failure — never raises. Callers handle None gracefully.
    Cached as a resource so one connection object is shared across all
    sessions in the same Streamlit worker process.
    """
    if not os.path.isdir(path):
        logger.warning("Delta path missing: %s", path)
        return None
    try:
        return DeltaTable(path)
    except Exception as exc:
        logger.error("Cannot open Delta Table %s: %s", path, exc)
        return None


def is_data_configured() -> bool:
    """True when the Silver Delta Table directory exists on disk."""
    return os.path.isdir(SILVER_PATH)


# ─────────────────────────────────────────────────────────────────────────────
# SCHEMA VALIDATION
# ─────────────────────────────────────────────────────────────────────────────

def validate_silver_schema(df: pd.DataFrame) -> tuple[bool, list[str]]:
    """
    Check that ``df`` contains every column in REQUIRED_SILVER_COLUMNS.

    Returns:
        (is_valid, missing_columns) — missing_columns is [] when valid.
    """
    if df.empty:
        return False, ["DataFrame is empty"]
    missing = sorted(REQUIRED_SILVER_COLUMNS - set(df.columns))
    return len(missing) == 0, missing


# ─────────────────────────────────────────────────────────────────────────────
# SETUP GUIDE  — rendered instead of a traceback when data is missing
# ─────────────────────────────────────────────────────────────────────────────

def render_setup_guide() -> None:
    """
    Render an actionable "Setup Required" panel for first-time users.
    Called by app.py when is_data_configured() is False.
    """
    st.error("⚠️ Delta Table data not found — please complete setup before using the app.")
    st.markdown("### 🚀 Setup Guide")

    with st.expander("**Step 1 — Required folder layout**", expanded=True):
        st.code(
            "MyProject/\n"
            "├── himalayan_bronze_ingestion.py\n"
            "├── himalayan_silver_etl.py\n"
            "├── data/                   ← auto-created by ETL\n"
            "│   ├── bronze/gps/\n"
            "│   ├── bronze/weather/\n"
            "│   └── silver/trekker_status/\n"
            "└── himalayan_app/          ← run app from here\n"
            "    ├── app.py\n"
            "    ├── src/\n"
            "    └── tabs/",
            language="text",
        )

    with st.expander("**Step 2 — Run the ETL scripts**", expanded=True):
        st.code(
            "# From MyProject/ root:\n"
            "pip install deltalake pyarrow pandas numpy requests\n\n"
            "python himalayan_bronze_ingestion.py   # creates data/bronze/\n"
            "python himalayan_silver_etl.py         # creates data/silver/",
            language="bash",
        )

    with st.expander("**Step 3 — Launch the app**", expanded=True):
        st.code(
            "cd himalayan_app\n"
            "pip install streamlit folium streamlit-folium plotly deltalake pyarrow pandas numpy\n"
            "streamlit run app.py",
            language="bash",
        )

    with st.expander("**Custom data path**"):
        st.code(
            "# Windows\n"
            "set HIMALAYAN_DATA_ROOT=C:\\Users\\You\\my_data\n\n"
            "# Mac / Linux\n"
            "export HIMALAYAN_DATA_ROOT=/home/you/my_data",
            language="bash",
        )

    st.info(
        "**Resolved paths this session:**\n\n"
        f"- Silver  : `{SILVER_PATH}`\n"
        f"- Bronze GPS : `{BRONZE_GPS_PATH}`\n"
        f"- Bronze Weather : `{BRONZE_WEATHER_PATH}`",
    )


# ─────────────────────────────────────────────────────────────────────────────
# SILVER LAYER
# ─────────────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=60, show_spinner=False)
def load_silver() -> pd.DataFrame:
    """
    Load the full Silver Delta Table (HEAD version). Cached 60 s.

    Schema is validated before returning. Returns empty DataFrame on any failure.
    """
    dt = _get_delta_connection(SILVER_PATH)
    if dt is None:
        return pd.DataFrame()
    try:
        df  = dt.to_pandas()
        ok, missing = validate_silver_schema(df)
        if not ok:
            st.warning(
                f"⚠️ Silver schema mismatch — missing: {missing}\n\n"
                "Re-run `himalayan_silver_etl.py` to regenerate the table."
            )
            return pd.DataFrame()
        return _enrich_display_columns(df)
    except Exception as exc:
        logger.error("load_silver failed: %s", exc)
        st.error(f"❌ Failed to read Silver table: {exc}")
        return pd.DataFrame()


@st.cache_data(ttl=60, show_spinner=False)
def load_silver_live(n: int = LIVE_N_RECORDS) -> pd.DataFrame:
    """
    Pruned Silver load for the live Command Center tab.

    Returns only the N most-recent records (highest sim_step) so the
    Folium map stays responsive as data volumes grow.

    Args:
        n : Maximum number of records (default LIVE_N_RECORDS = 50).
    """
    full = load_silver()
    if full.empty:
        return full
    return (
        full
        .sort_values("sim_step", ascending=False)
        .head(n)
        .sort_values(["group_id", "sim_step"])
        .reset_index(drop=True)
    )


def load_silver_version(version: int) -> pd.DataFrame:
    """
    Load a specific Delta Table version — NOT cached (Time Travel tab).

    Args:
        version : Delta version integer (0-based).
    """
    if not os.path.isdir(SILVER_PATH):
        st.error("Silver table path not found. Run the ETL pipeline first.")
        return pd.DataFrame()
    try:
        dt = DeltaTable(SILVER_PATH, version=version)
        return _enrich_display_columns(dt.to_pandas())
    except Exception as exc:
        logger.error("load_silver_version(%d): %s", version, exc)
        st.error(f"❌ Time travel to v{version} failed: {exc}")
        return pd.DataFrame()


def get_silver_metadata() -> dict:
    """Return Delta Table metadata for the Admin tab."""
    dt = _get_delta_connection(SILVER_PATH)
    if dt is None:
        return {"error": f"Not found: {SILVER_PATH}"}
    try:
        return {
            "version"  : dt.version(),
            "history"  : dt.history(),
            "schema"   : dt.schema().to_json(),
            "files"    : dt.file_uris(),
            "path"     : SILVER_PATH,
            "row_count": len(dt.to_pandas()),
        }
    except Exception as exc:
        return {"error": str(exc)}


# ─────────────────────────────────────────────────────────────────────────────
# BRONZE LAYERS
# ─────────────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=300, show_spinner=False)
def load_bronze_gps() -> pd.DataFrame:
    """Bronze GPS Delta Table (HEAD). Cached 5 min."""
    dt = _get_delta_connection(BRONZE_GPS_PATH)
    if dt is None:
        return pd.DataFrame()
    try:
        return dt.to_pandas()
    except Exception as exc:
        logger.error("load_bronze_gps: %s", exc)
        return pd.DataFrame()


@st.cache_data(ttl=300, show_spinner=False)
def load_bronze_weather() -> pd.DataFrame:
    """Bronze Weather Delta Table (HEAD). Cached 5 min."""
    dt = _get_delta_connection(BRONZE_WEATHER_PATH)
    if dt is None:
        return pd.DataFrame()
    try:
        return dt.to_pandas()
    except Exception as exc:
        logger.error("load_bronze_weather: %s", exc)
        return pd.DataFrame()


def get_bronze_metadata() -> dict[str, dict]:
    """Metadata dicts for both Bronze tables."""
    meta: dict[str, dict] = {}
    for label, path in [("GPS", BRONZE_GPS_PATH), ("Weather", BRONZE_WEATHER_PATH)]:
        dt = _get_delta_connection(path)
        if dt is None:
            meta[label] = {"error": f"Not found: {path}"}
            continue
        try:
            meta[label] = {
                "version"  : dt.version(),
                "history"  : dt.history(),
                "files"    : dt.file_uris(),
                "path"     : path,
                "row_count": len(dt.to_pandas()),
            }
        except Exception as exc:
            meta[label] = {"error": str(exc)}
    return meta


def get_available_versions(path: str) -> list[int]:
    """Sorted list of all committed Delta Table version numbers."""
    dt = _get_delta_connection(path)
    if dt is None:
        return [0]
    try:
        return sorted(h["version"] for h in dt.history())
    except Exception:
        return [0]


# ─────────────────────────────────────────────────────────────────────────────
# GOLD LAYER  — in-memory aggregations; no Delta write
# ─────────────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=60, show_spinner=False)
def build_gold_risk_trend(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Gold: risk score trend per group × step. Sorted (group_id, sim_step)."""
    if silver_df.empty:
        return pd.DataFrame()
    cols = [
        "group_id", "group_name", "sim_step",
        "risk_score", "safety_level", "is_critical",
        "gps_altitude_m", "wx_windspeed_kmh", "wx_temperature_c",
        "wx_precipitation_mm", "wx_humidity_pct", "wx_cloudcover_pct",
        "dist_to_dest_km", "progress_pct", "member_count",
        "risk_score_alt_component", "risk_score_wind_component",
        "risk_score_temp_component",
    ]
    df = silver_df[[c for c in cols if c in silver_df.columns]].copy()
    df["colour"]     = df["group_id"].map(GROUP_COLOURS).fillna("#8B949E")
    df["risk_colour"] = df["risk_score"].apply(risk_score_to_colour)
    df["step_label"] = "Step " + df["sim_step"].astype(str)
    return df.sort_values(["group_id", "sim_step"]).reset_index(drop=True)


@st.cache_data(ttl=60, show_spinner=False)
def build_gold_group_summary(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Gold: latest-step summary per group (one row per group), sorted by severity."""
    if silver_df.empty:
        return pd.DataFrame()
    latest = (
        silver_df
        .sort_values("sim_step", ascending=False)
        .drop_duplicates(subset="group_id")
        .copy()
    )
    latest.rename(columns={"sim_step": "latest_step"}, inplace=True)
    latest["colour"]          = latest["group_id"].map(GROUP_COLOURS).fillna("#8B949E")
    latest["risk_colour"]     = latest["risk_score"].apply(risk_score_to_colour)
    latest["safety_icon"]     = latest["safety_level"].map(
        {"Critical": "🔴", "Warning": "🟡", "Safe": "🟢"}
    ).fillna("⚪")
    latest["wx_weatherlabel"] = latest["wx_weathercode"].apply(decode_wmo_code)
    latest["severity_order"]  = latest["safety_level"].apply(severity_sort_key)
    return latest.sort_values("severity_order").reset_index(drop=True)


@st.cache_data(ttl=60, show_spinner=False)
def build_gold_weather_summary(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Gold: one weather snapshot row per station, max risk annotated."""
    if silver_df.empty:
        return pd.DataFrame()
    agg = (
        silver_df
        .groupby("wx_station_name", as_index=False)
        .agg(
            wx_temperature_c    = ("wx_temperature_c",    "mean"),
            wx_windspeed_kmh    = ("wx_windspeed_kmh",    "mean"),
            wx_humidity_pct     = ("wx_humidity_pct",     "mean"),
            wx_precipitation_mm = ("wx_precipitation_mm", "mean"),
            wx_cloudcover_pct   = ("wx_cloudcover_pct",   "mean"),
            wx_pressure_hpa     = ("wx_pressure_hpa",     "mean"),
            wx_weathercode      = ("wx_weathercode",      "first"),
            wx_station_lat      = ("wx_station_lat",      "first"),
            wx_station_lon      = ("wx_station_lon",      "first"),
            wx_station_alt_m    = ("wx_station_alt_m",    "first"),
            max_risk_score      = ("risk_score",          "max"),
            groups_served       = ("group_id",            "nunique"),
        )
    )
    agg["wx_weatherlabel"]    = agg["wx_weathercode"].apply(decode_wmo_code)
    agg["station_risk_level"] = agg["max_risk_score"].apply(risk_score_to_level)
    return agg.sort_values("max_risk_score", ascending=False).reset_index(drop=True)


@st.cache_data(ttl=60, show_spinner=False)
def build_gold_dq_summary(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Gold: data-quality flag counts and percentages."""
    if silver_df.empty:
        return pd.DataFrame()
    dq_cols = [c for c in silver_df.columns if c.startswith("dq_")]
    total   = len(silver_df)
    return pd.DataFrame([
        {
            "flag"   : c.replace("dq_", "").replace("_", " ").title(),
            "raw_col": c,
            "count"  : int(silver_df[c].sum()),
            "total"  : total,
            "pct"    : round(int(silver_df[c].sum()) / total * 100, 1) if total else 0.0,
        }
        for c in dq_cols
    ])


# ─────────────────────────────────────────────────────────────────────────────
# SYSTEM HEALTH CHECK
# ─────────────────────────────────────────────────────────────────────────────

def system_health() -> dict:
    """Ping all three Delta Table paths. Returns status dict for Admin tab."""
    checks = {
        "Silver Trekker Status": SILVER_PATH,
        "Bronze GPS"           : BRONZE_GPS_PATH,
        "Bronze Weather"       : BRONZE_WEATHER_PATH,
    }
    result: dict = {}
    for name, path in checks.items():
        dt = _get_delta_connection(path)
        if dt is None:
            result[name] = {"status": "❌ ERROR",
                            "error" : f"Not found: {path}", "path": path}
        else:
            try:
                result[name] = {"status" : "✅ OK",
                                "version": dt.version(),
                                "files"  : len(dt.file_uris()),
                                "path"   : path}
            except Exception as exc:
                result[name] = {"status": "❌ ERROR",
                                "error" : str(exc), "path": path}
    return result


# ─────────────────────────────────────────────────────────────────────────────
# INTERNAL HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def _enrich_display_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add display-only computed columns. Never mutates raw Silver values."""
    if df.empty:
        return df
    df = df.copy()
    for col in df.columns:
        if col.startswith("dq_") and df[col].dtype == object:
            try:
                df[col] = df[col].astype(bool)
            except Exception:
                pass
    if "risk_score"    in df.columns:
        df["risk_colour"]     = df["risk_score"].apply(risk_score_to_colour)
    if "safety_level"  in df.columns:
        df["safety_icon"]     = df["safety_level"].map(SAFETY_COLOURS).fillna("#8B949E")
    if "group_id"      in df.columns:
        df["group_colour"]    = df["group_id"].map(GROUP_COLOURS).fillna("#8B949E")
    if "wx_weathercode" in df.columns:
        df["wx_weatherlabel"] = df["wx_weathercode"].apply(decode_wmo_code)
    try:
        df["silver_dt"] = pd.to_datetime(df["silver_timestamp"], utc=True)
    except Exception:
        df["silver_dt"] = pd.NaT
    return df
