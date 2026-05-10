"""
================================================================================
  HIMALAYAN TREKKING SAFETY MONITOR — SILVER LAYER (Enrichment & Transformation)
  Delta Architecture | ETL Pipeline | Risk-Scored Trekker Status
================================================================================

  Author      : Expert Data Engineer & Data Scientist
  Layer       : Silver (Cleaned · Enriched · Joined · Risk-Scored)
  Architecture: Delta / Medallion Architecture
  Python      : 3.10+

  Pipeline Summary
  ────────────────
    EXTRACT   → Load raw Bronze Delta Tables (weather + GPS)
    TRANSFORM → Deduplicate · Filter noise · Spatial join · Feature engineer
    LOAD      → Write enriched Silver Delta Table with ACID guarantees

  Silver Produces
  ───────────────
    /data/silver/trekker_status/
      One row per unique GPS ping (group × sim_step), enriched with:
        • Nearest-station weather snapshot (Haversine spatial join)
        • Derived distance to destination
        • Composite risk_score   (formula-driven, 0–100+ float)
        • Safety_Level           ('Safe' | 'Warning' | 'Critical')
        • Data-quality flags     (is_noisy, is_out_of_bounds, dedup_key)
        • Full ETL audit trail   (silver_processing_id, silver_timestamp, etc.)

  Constraints
  ───────────
    • No raw API blobs (api_response_raw dropped — Silver is cleaned).
    • All joins are non-destructive: unmatched GPS pings kept with null weather.
    • Deduplication uses a HashSet (O(1) lookup) — not row-wise DataFrame ops.
    • Critical-risk records are validated post-write via a hard assertion.
    • Schema is PyArrow-enforced at write time.
================================================================================
"""

# ── Standard Library ───────────────────────────────────────────────────────────
import hashlib
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Final, NamedTuple

# ── Third-Party Libraries ──────────────────────────────────────────────────────
import numpy as np
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

# ══════════════════════════════════════════════════════════════════════════════
#  LOGGING CONFIGURATION
# ══════════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)-32s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("silver_etl.log", mode="a"),
    ],
)
logger = logging.getLogger("SilverLayer")


# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURATION — Single source of truth; change once, applies everywhere.
# ══════════════════════════════════════════════════════════════════════════════

class Config:
    """Immutable pipeline configuration.  All tunables live here."""

    # ── Storage paths ─────────────────────────────────────────────────────────
    BRONZE_WEATHER_PATH : Final[str] = "./data/bronze/weather"
    BRONZE_GPS_PATH     : Final[str] = "./data/bronze/gps"
    SILVER_STATUS_PATH  : Final[str] = "./data/silver/trekker_status"

    # ── Garhwal trekking corridor bounding box (WGS-84) ───────────────────────
    # Derived from station positions + 0.05° safety margin (~5.5 km)
    LAT_MIN : Final[float] = 30.40
    LAT_MAX : Final[float] = 30.75
    LON_MIN : Final[float] = 78.95
    LON_MAX : Final[float] = 79.40

    # ── Data-quality thresholds ───────────────────────────────────────────────
    GPS_ACCURACY_THRESHOLD_M  : Final[float] = 20.0   # metres; above = "noisy"
    SPATIAL_JOIN_MAX_DIST_KM  : Final[float] = 15.0   # km; beyond = no weather joined
    BATTERY_LOW_THRESHOLD_PCT : Final[float] = 20.0   # %
    SIGNAL_WEAK_THRESHOLD_DBM : Final[float] = -110.0 # dBm

    # ── Risk scoring formula coefficients ────────────────────────────────────
    #   risk_score = (alt / ALT_COEFF) + (wind × WIND_COEFF) - (temp × TEMP_COEFF)
    ALT_COEFF  : Final[float] = 100.0
    WIND_COEFF : Final[float] = 1.5
    TEMP_COEFF : Final[float] = 2.0

    # ── Risk classification thresholds ───────────────────────────────────────
    RISK_SAFE_UPPER    : Final[float] = 40.0   # score < 40  → Safe
    RISK_WARNING_UPPER : Final[float] = 70.0   # score 40-70 → Warning  else Critical

    # ── Earth radius (km) for Haversine ──────────────────────────────────────
    EARTH_RADIUS_KM : Final[float] = 6371.0


# ══════════════════════════════════════════════════════════════════════════════
#  SILVER SCHEMA  — PyArrow-enforced at write time.
#  Every field carries a doc-comment; serves as the schema contract for Gold.
# ══════════════════════════════════════════════════════════════════════════════

SILVER_SCHEMA = pa.schema([

    # ── Silver ETL audit trail ─────────────────────────────────────────────
    pa.field("silver_record_id",       pa.string(),  nullable=False),
    # ^ UUID for this Silver row; stable across re-runs for the same dedup_key.

    pa.field("silver_processing_id",   pa.string(),  nullable=False),
    # ^ UUID for this ETL run; all rows produced by one run share it.

    pa.field("silver_timestamp",       pa.string(),  nullable=False),
    # ^ ISO-8601 UTC when this row was produced by the Silver pipeline.

    pa.field("silver_layer_version",   pa.string(),  nullable=False),
    # ^ Semantic version of the transformation logic (change when formula changes).

    # ── Deduplication & lineage ────────────────────────────────────────────
    pa.field("dedup_key",              pa.string(),  nullable=False),
    # ^ SHA-256(group_id || sim_step) — HashSet lookup key; globally unique.

    pa.field("source_gps_ingestion_id",    pa.string(), nullable=False),
    # ^ Foreign key → bronze GPS ingestion_id for lineage tracing.

    pa.field("source_weather_ingestion_id",pa.string(), nullable=True),
    # ^ Foreign key → bronze weather ingestion_id (null if no station in range).

    pa.field("gps_batch_id",           pa.string(),  nullable=False),
    # ^ Bronze batch that produced this GPS ping.

    pa.field("weather_batch_id",       pa.string(),  nullable=True),
    # ^ Bronze batch that produced the joined weather snapshot.

    # ── Trekker identity ───────────────────────────────────────────────────
    pa.field("group_id",               pa.string(),  nullable=False),
    pa.field("group_name",             pa.string(),  nullable=False),
    pa.field("member_count",           pa.int32(),   nullable=False),
    pa.field("device_id",              pa.string(),  nullable=True),
    pa.field("sim_step",               pa.int32(),   nullable=False),

    # ── Cleaned GPS measurements ───────────────────────────────────────────
    pa.field("gps_latitude",           pa.float64(), nullable=False),
    pa.field("gps_longitude",          pa.float64(), nullable=False),
    pa.field("gps_altitude_m",         pa.float64(), nullable=False),
    pa.field("gps_speed_kmh",          pa.float64(), nullable=True),
    pa.field("gps_heading_deg",        pa.float64(), nullable=True),
    pa.field("gps_accuracy_m",         pa.float64(), nullable=True),
    pa.field("gps_battery_pct",        pa.float64(), nullable=True),
    pa.field("gps_signal_dbm",         pa.float64(), nullable=True),
    pa.field("gps_ingestion_ts",       pa.string(),  nullable=False),

    # ── Destination & progress ─────────────────────────────────────────────
    pa.field("dest_latitude",          pa.float64(), nullable=True),
    pa.field("dest_longitude",         pa.float64(), nullable=True),
    pa.field("dist_to_dest_km",        pa.float64(), nullable=True),
    # ^ Haversine distance to group's declared destination.

    pa.field("progress_pct",           pa.float64(), nullable=True),
    # ^ Estimated % of route completed (based on sim_step / max_step).

    # ── Spatially joined weather (from nearest station) ────────────────────
    pa.field("wx_station_name",        pa.string(),  nullable=True),
    pa.field("wx_station_lat",         pa.float64(), nullable=True),
    pa.field("wx_station_lon",         pa.float64(), nullable=True),
    pa.field("wx_station_alt_m",       pa.int32(),   nullable=True),
    pa.field("wx_dist_km",             pa.float64(), nullable=True),
    # ^ Haversine distance from GPS ping to the joined weather station.

    pa.field("wx_temperature_c",       pa.float64(), nullable=True),
    pa.field("wx_apparent_temp_c",     pa.float64(), nullable=True),
    pa.field("wx_humidity_pct",        pa.float64(), nullable=True),
    pa.field("wx_windspeed_kmh",       pa.float64(), nullable=True),
    pa.field("wx_winddirection_deg",   pa.float64(), nullable=True),
    pa.field("wx_precipitation_mm",    pa.float64(), nullable=True),
    pa.field("wx_weathercode",         pa.int32(),   nullable=True),
    pa.field("wx_cloudcover_pct",      pa.float64(), nullable=True),
    pa.field("wx_visibility_m",        pa.float64(), nullable=True),
    pa.field("wx_pressure_hpa",        pa.float64(), nullable=True),

    # ── Engineered risk features ───────────────────────────────────────────
    pa.field("risk_score",             pa.float64(), nullable=False),
    # ^ Formula: (alt/100) + (wind*1.5) - (temp*2)

    pa.field("risk_score_alt_component",  pa.float64(), nullable=False),
    pa.field("risk_score_wind_component", pa.float64(), nullable=False),
    pa.field("risk_score_temp_component", pa.float64(), nullable=False),
    # ^ Decomposed components for explainability (important for Gold layer).

    pa.field("safety_level",           pa.string(),  nullable=False),
    # ^ 'Safe' | 'Warning' | 'Critical'  — derived from risk_score thresholds.

    pa.field("is_critical",            pa.bool_(),   nullable=False),
    # ^ True iff safety_level == 'Critical' — explicit boolean for fast filtering.

    # ── Data-quality flags (transparent, not silently dropped) ────────────
    pa.field("dq_is_out_of_bounds",    pa.bool_(),   nullable=False),
    # ^ True if GPS coordinates were outside the Garhwal trekking corridor.
    # (Records are KEPT with flag; dropping is a Gold-layer policy decision.)

    pa.field("dq_is_noisy_gps",        pa.bool_(),   nullable=False),
    # ^ True if gps_accuracy_m > GPS_ACCURACY_THRESHOLD_M.

    pa.field("dq_battery_low",         pa.bool_(),   nullable=False),
    # ^ True if battery_pct < BATTERY_LOW_THRESHOLD_PCT.

    pa.field("dq_signal_weak",         pa.bool_(),   nullable=False),
    # ^ True if signal_strength_dbm < SIGNAL_WEAK_THRESHOLD_DBM.

    pa.field("dq_weather_joined",      pa.bool_(),   nullable=False),
    # ^ True if a weather station was found within SPATIAL_JOIN_MAX_DIST_KM.

    pa.field("dq_is_resting",          pa.bool_(),   nullable=False),
    # ^ True if gps_speed_kmh == 0.0 (group at rest / camp stop).
])


# ══════════════════════════════════════════════════════════════════════════════
#  DATA CLASSES  — typed containers passed between pipeline stages.
# ══════════════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class PipelineContext:
    """Immutable context shared across all stages of one ETL run."""
    processing_id : str       # UUID for this run
    started_at    : str       # ISO-8601 UTC
    layer_version : str = "1.0.0"


@dataclass
class PipelineReport:
    """Mutable summary populated as the pipeline progresses."""
    processing_id           : str  = ""
    started_at              : str  = ""
    ended_at                : str  = ""
    duration_s              : float = 0.0

    # Extract
    bronze_weather_rows     : int  = 0
    bronze_gps_rows         : int  = 0
    bronze_weather_version  : int  = 0
    bronze_gps_version      : int  = 0

    # Transform
    gps_duplicates_removed  : int  = 0
    gps_out_of_bounds       : int  = 0
    gps_noisy               : int  = 0
    gps_clean_rows          : int  = 0
    weather_reference_rows  : int  = 0

    # Join
    weather_joined          : int  = 0
    weather_unjoined        : int  = 0

    # Feature engineering
    critical_count          : int  = 0
    warning_count           : int  = 0
    safe_count              : int  = 0
    risk_score_min          : float = 0.0
    risk_score_max          : float = 0.0
    risk_score_mean         : float = 0.0

    # Load
    silver_rows_written     : int  = 0
    silver_delta_version    : int  = 0
    silver_path             : str  = ""
    validation_passed       : bool  = False
    errors                  : list  = field(default_factory=list)


# ══════════════════════════════════════════════════════════════════════════════
#  UTILITY FUNCTIONS
# ══════════════════════════════════════════════════════════════════════════════

def haversine_vectorized(
    lat1: float,
    lon1: float,
    lat2_arr: np.ndarray,
    lon2_arr: np.ndarray,
) -> np.ndarray:
    """
    Vectorised Haversine distance from a single point to an array of points.

    Performs a single-row-to-N-row broadcast — O(N) with no Python loop.

    Args:
        lat1, lon1  : Reference point (degrees).
        lat2_arr    : Array of target latitudes (degrees).
        lon2_arr    : Array of target longitudes (degrees).

    Returns:
        np.ndarray of distances in kilometres (same length as lat2_arr).
    """
    phi1   = np.radians(lat1)
    phi2   = np.radians(lat2_arr)
    dphi   = phi2 - phi1
    dlambda = np.radians(lon2_arr - lon1)

    a = (np.sin(dphi / 2.0) ** 2
         + np.cos(phi1) * np.cos(phi2) * np.sin(dlambda / 2.0) ** 2)
    return 2.0 * Config.EARTH_RADIUS_KM * np.arctan2(np.sqrt(a), np.sqrt(1.0 - a))


def build_dedup_key(group_id: str, sim_step: int) -> str:
    """
    SHA-256 fingerprint of the logical GPS ping identity.

    Using a hash (not a raw compound string) means:
      • Key length is always fixed (64 hex chars) — indexing-friendly in Delta.
      • Immune to delimiter collision attacks.
      • Naturally extensible: add more fields into the hash without key length inflation.

    Args:
        group_id : e.g. 'GRP-ALPHA'
        sim_step : integer simulation tick

    Returns:
        64-character lowercase hex SHA-256 digest.
    """
    payload = f"{group_id}::{sim_step}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def classify_risk(score: float) -> tuple[str, bool]:
    """
    Classify a numeric risk score into a safety level.

    Args:
        score : Computed risk score (float, may exceed 100).

    Returns:
        Tuple of (safety_level: str, is_critical: bool).
    """
    if score < Config.RISK_SAFE_UPPER:
        return "Safe", False
    if score < Config.RISK_WARNING_UPPER:
        return "Warning", False
    return "Critical", True


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 1 — EXTRACT
# ══════════════════════════════════════════════════════════════════════════════

class BronzeExtractor:
    """
    Loads the latest Bronze Delta Tables into pandas DataFrames.

    Design decisions:
      • Always reads the HEAD version (no time-travel here — Silver always
        processes the most current raw data).
      • Records Bronze table versions in PipelineReport for full lineage.
      • Validates that essential columns exist before returning.
    """

    # Columns required from each bronze table (fail-fast on schema drift)
    _REQUIRED_GPS_COLS: frozenset[str] = frozenset({
        "ingestion_id", "ingestion_timestamp", "batch_id",
        "group_id", "group_name", "member_count",
        "latitude", "longitude", "altitude_m",
        "speed_kmh", "heading_deg", "accuracy_m",
        "device_id", "battery_pct", "signal_strength_dbm",
        "sim_step", "dest_latitude", "dest_longitude",
    })

    _REQUIRED_WEATHER_COLS: frozenset[str] = frozenset({
        "ingestion_id", "ingestion_timestamp", "batch_id",
        "location_name", "latitude", "longitude", "altitude_m",
        "temperature_2m", "apparent_temperature",
        "relative_humidity_2m", "windspeed_10m", "winddirection_10m",
        "precipitation", "weathercode", "cloudcover", "visibility", "pressure_msl",
    })

    def __init__(self) -> None:
        logger.info("BronzeExtractor | Initialised.")

    # ──────────────────────────────────────────────────────────────────────────
    def extract(self, report: PipelineReport) -> tuple[pd.DataFrame, pd.DataFrame]:
        """
        Load both Bronze tables.

        Returns:
            (gps_df, weather_df) — raw pandas DataFrames exactly as stored in Bronze.

        Raises:
            FileNotFoundError : If either Delta Table path does not exist.
            ValueError        : If required columns are missing (schema drift).
        """
        logger.info("BronzeExtractor | Loading GPS Bronze table → %s", Config.BRONZE_GPS_PATH)
        gps_dt     = DeltaTable(Config.BRONZE_GPS_PATH)
        gps_df     = gps_dt.to_pandas()
        report.bronze_gps_rows    = len(gps_df)
        report.bronze_gps_version = gps_dt.version()

        logger.info("BronzeExtractor | Loading Weather Bronze table → %s", Config.BRONZE_WEATHER_PATH)
        wx_dt     = DeltaTable(Config.BRONZE_WEATHER_PATH)
        wx_df     = wx_dt.to_pandas()
        report.bronze_weather_rows    = len(wx_df)
        report.bronze_weather_version = wx_dt.version()

        self._validate_columns(gps_df,  self._REQUIRED_GPS_COLS,     "GPS Bronze")
        self._validate_columns(wx_df,   self._REQUIRED_WEATHER_COLS,  "Weather Bronze")

        logger.info(
            "BronzeExtractor | ✔ GPS: %d rows (v%d) | Weather: %d rows (v%d)",
            report.bronze_gps_rows,    report.bronze_gps_version,
            report.bronze_weather_rows, report.bronze_weather_version,
        )
        return gps_df, wx_df

    # ──────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _validate_columns(df: pd.DataFrame, required: frozenset[str], label: str) -> None:
        missing = required - set(df.columns)
        if missing:
            raise ValueError(
                f"Schema drift detected in {label}: missing columns {sorted(missing)}"
            )


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 2 — TRANSFORM
# ══════════════════════════════════════════════════════════════════════════════

class SilverTransformer:
    """
    Transforms raw Bronze data into a clean, enriched Silver DataFrame.

    Sub-stages (in order):
      1. Deduplicate GPS pings using a HashSet (O(1) per lookup).
      2. Annotate data-quality flags (out-of-bounds, noisy GPS, battery, signal).
      3. Build weather reference table (latest batch, one row per station).
      4. Spatial join: attach nearest weather station via Haversine matrix.
      5. Feature engineering: risk_score, safety_level, decomposed components.
      6. Compute destination distance and progress percentage.
      7. Assemble final Silver rows with full audit trail.
    """

    def __init__(self, ctx: PipelineContext) -> None:
        self._ctx = ctx
        logger.info("SilverTransformer | Initialised | processing_id=%s", ctx.processing_id)

    # ──────────────────────────────────────────────────────────────────────────
    def transform(
        self,
        gps_df : pd.DataFrame,
        wx_df  : pd.DataFrame,
        report : PipelineReport,
    ) -> pd.DataFrame:
        """
        Run all transformation sub-stages.

        Args:
            gps_df : Raw GPS Bronze DataFrame.
            wx_df  : Raw Weather Bronze DataFrame.
            report : Mutable report to populate with transform statistics.

        Returns:
            Enriched Silver DataFrame ready for PyArrow conversion.
        """
        # ── 2.1 Deduplication ────────────────────────────────────────────────
        gps_deduped, n_dups = self._deduplicate_gps(gps_df)
        report.gps_duplicates_removed = n_dups

        # ── 2.2 Data-quality annotation ──────────────────────────────────────
        gps_annotated = self._annotate_quality_flags(gps_deduped)
        report.gps_out_of_bounds = int(gps_annotated["dq_is_out_of_bounds"].sum())
        report.gps_noisy         = int(gps_annotated["dq_is_noisy_gps"].sum())
        report.gps_clean_rows    = len(gps_annotated)

        # ── 2.3 Weather reference table ──────────────────────────────────────
        wx_ref = self._build_weather_reference(wx_df)
        report.weather_reference_rows = len(wx_ref)

        # ── 2.4 + 2.5 + 2.6 + 2.7 — Per-ping enrichment ────────────────────
        silver_rows = self._enrich_pings(gps_annotated, wx_ref, report)

        logger.info(
            "SilverTransformer | ✔ %d Silver rows produced "
            "| Critical=%d | Warning=%d | Safe=%d",
            len(silver_rows),
            report.critical_count, report.warning_count, report.safe_count,
        )
        return pd.DataFrame(silver_rows)

    # ──────────────────────────────────────────────────────────────────────────
    def _deduplicate_gps(self, gps_df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
        """
        HashSet-based deduplication: O(1) lookup per record.

        Logic:
          For each row, compute the dedup_key (SHA-256 of group_id + sim_step).
          Insert into a Python set(); if already present → duplicate → discard.
          Keep only the LATEST ingestion_timestamp among duplicates (so the most
          recent re-ingestion of a ping wins, preserving idempotency).

        Time complexity  : O(N)  — single pass over rows.
        Space complexity : O(K)  — where K = number of unique pings.

        Returns:
            (deduplicated DataFrame, number of rows removed)
        """
        logger.info("SilverTransformer | Deduplicating GPS pings (HashSet, O(N))…")

        # Sort descending by ingestion_timestamp so the LATEST appears first
        sorted_df = gps_df.sort_values("ingestion_timestamp", ascending=False)

        seen_keys : set[str] = set()
        keep_mask : list[bool] = []

        for _, row in sorted_df.iterrows():
            key = build_dedup_key(str(row["group_id"]), int(row["sim_step"]))
            if key in seen_keys:
                keep_mask.append(False)
            else:
                seen_keys.add(key)
                keep_mask.append(True)

        deduped   = sorted_df[keep_mask].copy()
        n_removed = len(gps_df) - len(deduped)

        logger.info(
            "SilverTransformer | Dedup complete | input=%d | kept=%d | removed=%d",
            len(gps_df), len(deduped), n_removed,
        )
        return deduped.reset_index(drop=True), n_removed

    # ──────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _annotate_quality_flags(df: pd.DataFrame) -> pd.DataFrame:
        """
        Compute and attach DQ flags to GPS DataFrame (non-destructive).

        Flags computed as boolean Series using vectorised pandas ops — no loops.
        Records are KEPT regardless of flag values; filtering is a Gold policy.
        """
        logger.info("SilverTransformer | Annotating data-quality flags (vectorised)…")

        out = df.copy()

        # Out-of-bounds: outside the Garhwal trekking corridor bounding box
        out["dq_is_out_of_bounds"] = ~(
            out["latitude"].between(Config.LAT_MIN, Config.LAT_MAX) &
            out["longitude"].between(Config.LON_MIN, Config.LON_MAX)
        )

        # Noisy GPS: horizontal accuracy exceeds threshold
        out["dq_is_noisy_gps"] = out["accuracy_m"] > Config.GPS_ACCURACY_THRESHOLD_M

        # Device-health flags
        out["dq_battery_low"]  = out["battery_pct"] < Config.BATTERY_LOW_THRESHOLD_PCT
        out["dq_signal_weak"]  = out["signal_strength_dbm"] < Config.SIGNAL_WEAK_THRESHOLD_DBM

        # Rest detection: speed exactly 0 (set explicitly by simulator on rest stops)
        out["dq_is_resting"]   = out["speed_kmh"] == 0.0

        n_oob    = out["dq_is_out_of_bounds"].sum()
        n_noisy  = out["dq_is_noisy_gps"].sum()
        n_bat    = out["dq_battery_low"].sum()
        n_sig    = out["dq_signal_weak"].sum()
        n_rest   = out["dq_is_resting"].sum()

        logger.info(
            "SilverTransformer | DQ flags | OOB=%d | Noisy=%d | BattLow=%d | "
            "SigWeak=%d | Resting=%d",
            n_oob, n_noisy, n_bat, n_sig, n_rest,
        )
        return out

    # ──────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _build_weather_reference(wx_df: pd.DataFrame) -> pd.DataFrame:
        """
        Build the weather reference table used for spatial joins.

        Strategy: take the single most-recent ingestion timestamp per location.
        This ensures we always join against the freshest available observation,
        not an average across batches (which would corrupt temporal integrity).

        Returns:
            DataFrame with one row per weather station; index is reset.
        """
        logger.info("SilverTransformer | Building weather reference (latest-per-location)…")

        # Sort by timestamp, keep last ingested per location
        wx_ref = (
            wx_df
            .sort_values("ingestion_timestamp", ascending=True)
            .drop_duplicates(subset=["location_name"], keep="last")
            .reset_index(drop=True)
        )
        # Pre-extract numpy arrays for fast vectorised access in the join loop
        wx_ref["_lat_arr"] = wx_ref["latitude"]
        wx_ref["_lon_arr"] = wx_ref["longitude"]

        logger.info(
            "SilverTransformer | Weather reference: %d unique stations", len(wx_ref)
        )
        return wx_ref

    # ──────────────────────────────────────────────────────────────────────────
    def _enrich_pings(
        self,
        gps_df : pd.DataFrame,
        wx_ref : pd.DataFrame,
        report : PipelineReport,
    ) -> list[dict]:
        """
        Core enrichment loop: spatial join + risk scoring per GPS ping.

        Performance design:
          • Pre-extract weather lat/lon as numpy arrays (done once, reused N times).
          • Haversine computation is fully vectorised (numpy broadcasting).
          • All column assignments use pre-computed scalars — no per-cell Python ops.
          • Result is accumulated as a list-of-dicts, then converted to DataFrame
            once — avoids O(N²) DataFrame.append() anti-pattern.

        Args:
            gps_df : Deduplicated, quality-annotated GPS DataFrame.
            wx_ref : Latest-per-station weather reference DataFrame.
            report : Mutable report object.

        Returns:
            List of Silver row dicts; one per GPS ping.
        """
        logger.info(
            "SilverTransformer | Enriching %d GPS pings (spatial join + risk score)…",
            len(gps_df),
        )

        # Pre-extract numpy arrays: shape (n_stations,)
        wx_lats   = wx_ref["latitude"].to_numpy(dtype=np.float64)
        wx_lons   = wx_ref["longitude"].to_numpy(dtype=np.float64)
        wx_alts   = wx_ref["altitude_m"].to_numpy(dtype=np.int32)

        # Max sim_step (for progress % calculation)
        max_step  = int(gps_df["sim_step"].max()) if len(gps_df) else 1

        silver_rows : list[dict] = []
        n_joined = 0
        n_unjoined = 0

        for _, gps in gps_df.iterrows():

            # ── Spatial join: Haversine matrix ───────────────────────────────
            distances_km = haversine_vectorized(
                gps["latitude"], gps["longitude"], wx_lats, wx_lons
            )
            nearest_idx  = int(np.argmin(distances_km))
            nearest_dist = float(distances_km[nearest_idx])
            wx_joined    = nearest_dist <= Config.SPATIAL_JOIN_MAX_DIST_KM

            # ── Extract weather for the nearest station ───────────────────────
            if wx_joined:
                wx       = wx_ref.iloc[nearest_idx]
                temp_c   = float(wx["temperature_2m"])
                wind_kmh = float(wx["windspeed_10m"])
                n_joined += 1
            else:
                # No station in range — risk score uses GPS altitude only,
                # with conservative neutral weather assumptions.
                wx          = None
                temp_c      = 0.0   # neutral — neither helps nor hurts score
                wind_kmh    = 0.0
                n_unjoined += 1
                logger.warning(
                    "SilverTransformer | %s step=%d | No weather station within "
                    "%.1f km (nearest=%.2f km) — weather fields null.",
                    gps["group_id"], gps["sim_step"],
                    Config.SPATIAL_JOIN_MAX_DIST_KM, nearest_dist,
                )

            # ── Risk score formula ────────────────────────────────────────────
            alt_m       = float(gps["altitude_m"])
            alt_comp    = round(alt_m   / Config.ALT_COEFF,  4)
            wind_comp   = round(wind_kmh * Config.WIND_COEFF, 4)
            temp_comp   = round(temp_c   * Config.TEMP_COEFF, 4)
            risk_score  = round(alt_comp + wind_comp - temp_comp, 4)

            safety_level, is_critical = classify_risk(risk_score)

            # ── Distance to destination ───────────────────────────────────────
            dist_to_dest_km: float | None = None
            if pd.notna(gps["dest_latitude"]) and pd.notna(gps["dest_longitude"]):
                dist_to_dest_km = round(
                    haversine_vectorized(
                        gps["latitude"], gps["longitude"],
                        np.array([gps["dest_latitude"]]),
                        np.array([gps["dest_longitude"]]),
                    )[0],
                    4,
                )

            progress_pct = round(min(gps["sim_step"] / max_step * 100.0, 100.0), 2)

            # ── Assemble Silver row ───────────────────────────────────────────
            dedup_key = build_dedup_key(str(gps["group_id"]), int(gps["sim_step"]))

            row: dict = {
                # Silver audit trail
                "silver_record_id"         : str(uuid.uuid5(uuid.NAMESPACE_DNS, dedup_key)),
                "silver_processing_id"     : self._ctx.processing_id,
                "silver_timestamp"         : datetime.now(timezone.utc).isoformat(),
                "silver_layer_version"     : self._ctx.layer_version,

                # Lineage
                "dedup_key"                : dedup_key,
                "source_gps_ingestion_id"  : str(gps["ingestion_id"]),
                "source_weather_ingestion_id": str(wx["ingestion_id"]) if wx_joined else None,
                "gps_batch_id"             : str(gps["batch_id"]),
                "weather_batch_id"         : str(wx["batch_id"]) if wx_joined else None,

                # Trekker identity
                "group_id"                 : str(gps["group_id"]),
                "group_name"               : str(gps["group_name"]),
                "member_count"             : int(gps["member_count"]),
                "device_id"                : str(gps["device_id"]) if pd.notna(gps["device_id"]) else None,
                "sim_step"                 : int(gps["sim_step"]),

                # Cleaned GPS
                "gps_latitude"             : round(float(gps["latitude"]),  7),
                "gps_longitude"            : round(float(gps["longitude"]), 7),
                "gps_altitude_m"           : round(alt_m, 1),
                "gps_speed_kmh"            : round(float(gps["speed_kmh"]), 2) if pd.notna(gps["speed_kmh"]) else None,
                "gps_heading_deg"          : round(float(gps["heading_deg"]), 2) if pd.notna(gps["heading_deg"]) else None,
                "gps_accuracy_m"           : round(float(gps["accuracy_m"]), 2) if pd.notna(gps["accuracy_m"]) else None,
                "gps_battery_pct"          : round(float(gps["battery_pct"]), 2) if pd.notna(gps["battery_pct"]) else None,
                "gps_signal_dbm"           : round(float(gps["signal_strength_dbm"]), 2) if pd.notna(gps["signal_strength_dbm"]) else None,
                "gps_ingestion_ts"         : str(gps["ingestion_timestamp"]),

                # Destination & progress
                "dest_latitude"            : float(gps["dest_latitude"]) if pd.notna(gps["dest_latitude"]) else None,
                "dest_longitude"           : float(gps["dest_longitude"]) if pd.notna(gps["dest_longitude"]) else None,
                "dist_to_dest_km"          : dist_to_dest_km,
                "progress_pct"             : progress_pct,

                # Weather (joined or null)
                "wx_station_name"          : str(wx["location_name"])         if wx_joined else None,
                "wx_station_lat"           : float(wx["latitude"])            if wx_joined else None,
                "wx_station_lon"           : float(wx["longitude"])           if wx_joined else None,
                "wx_station_alt_m"         : int(wx["altitude_m"])            if wx_joined else None,
                "wx_dist_km"               : round(nearest_dist, 4)           if wx_joined else None,
                "wx_temperature_c"         : round(float(wx["temperature_2m"]), 2)        if wx_joined else None,
                "wx_apparent_temp_c"       : round(float(wx["apparent_temperature"]), 2)  if wx_joined else None,
                "wx_humidity_pct"          : round(float(wx["relative_humidity_2m"]), 1)  if wx_joined else None,
                "wx_windspeed_kmh"         : round(wind_kmh, 1)               if wx_joined else None,
                "wx_winddirection_deg"     : round(float(wx["winddirection_10m"]), 1)     if wx_joined else None,
                "wx_precipitation_mm"      : round(float(wx["precipitation"]), 2)         if wx_joined else None,
                "wx_weathercode"           : int(wx["weathercode"])           if wx_joined else None,
                "wx_cloudcover_pct"        : round(float(wx["cloudcover"]), 1)            if wx_joined else None,
                "wx_visibility_m"          : round(float(wx["visibility"]), 0)            if wx_joined else None,
                "wx_pressure_hpa"          : round(float(wx["pressure_msl"]), 1)          if wx_joined else None,

                # Risk scoring
                "risk_score"               : risk_score,
                "risk_score_alt_component" : alt_comp,
                "risk_score_wind_component": wind_comp,
                "risk_score_temp_component": temp_comp,
                "safety_level"             : safety_level,
                "is_critical"              : is_critical,

                # DQ flags
                "dq_is_out_of_bounds"      : bool(gps["dq_is_out_of_bounds"]),
                "dq_is_noisy_gps"          : bool(gps["dq_is_noisy_gps"]),
                "dq_battery_low"           : bool(gps["dq_battery_low"]),
                "dq_signal_weak"           : bool(gps["dq_signal_weak"]),
                "dq_weather_joined"        : wx_joined,
                "dq_is_resting"            : bool(gps["dq_is_resting"]),
            }
            silver_rows.append(row)

        # Update report counters
        report.weather_joined   = n_joined
        report.weather_unjoined = n_unjoined

        scores = [r["risk_score"] for r in silver_rows]
        report.critical_count  = sum(1 for r in silver_rows if r["safety_level"] == "Critical")
        report.warning_count   = sum(1 for r in silver_rows if r["safety_level"] == "Warning")
        report.safe_count      = sum(1 for r in silver_rows if r["safety_level"] == "Safe")
        report.risk_score_min  = round(min(scores), 2)
        report.risk_score_max  = round(max(scores), 2)
        report.risk_score_mean = round(float(np.mean(scores)), 2)

        return silver_rows


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 3 — VALIDATE
# ══════════════════════════════════════════════════════════════════════════════

class SilverValidator:
    """
    Post-transform validation gate before writing to Delta.

    Validation Contract:
      V1. Every record with risk_score > RISK_WARNING_UPPER has is_critical=True.
      V2. Every is_critical=True record has safety_level='Critical'.
      V3. No dedup_key appears more than once (HashSet dedup correctness).
      V4. All required Silver schema columns are present in the DataFrame.
      V5. No null values in non-nullable critical columns.
      V6. risk_score is arithmetically consistent with its components.
    """

    _TOLERANCE: float = 0.01  # floating-point tolerance for V6

    def __init__(self) -> None:
        logger.info("SilverValidator | Initialised.")

    def validate(self, df: pd.DataFrame, report: PipelineReport) -> None:
        """
        Run all validation checks.

        Args:
            df     : Silver DataFrame to validate.
            report : Updated with validation_passed flag.

        Raises:
            AssertionError : On any V1–V6 failure (critical — halts pipeline).
        """
        logger.info("SilverValidator | Running validation suite (V1–V6)…")
        failures: list[str] = []

        # V1: Critical flags match score threshold
        mask_score_critical = df["risk_score"] > Config.RISK_WARNING_UPPER
        mask_flag_critical  = df["is_critical"]
        v1_bad = df[mask_score_critical & ~mask_flag_critical]
        if not v1_bad.empty:
            failures.append(
                f"V1 FAIL: {len(v1_bad)} records with risk_score > "
                f"{Config.RISK_WARNING_UPPER} have is_critical=False: "
                f"{v1_bad[['group_id','sim_step','risk_score']].to_dict('records')}"
            )
        else:
            logger.info("SilverValidator | ✔ V1 — is_critical flag consistency")

        # V2: safety_level='Critical' iff is_critical=True
        v2_bad = df[df["is_critical"] != (df["safety_level"] == "Critical")]
        if not v2_bad.empty:
            failures.append(
                f"V2 FAIL: {len(v2_bad)} records have mismatched is_critical / safety_level."
            )
        else:
            logger.info("SilverValidator | ✔ V2 — safety_level / is_critical alignment")

        # V3: Dedup key uniqueness
        dup_keys = df["dedup_key"].duplicated()
        if dup_keys.any():
            failures.append(
                f"V3 FAIL: {dup_keys.sum()} duplicate dedup_keys detected — "
                "HashSet deduplication failed."
            )
        else:
            logger.info("SilverValidator | ✔ V3 — dedup_key uniqueness")

        # V4: Required columns present
        required_cols = {f.name for f in SILVER_SCHEMA}
        missing_cols  = required_cols - set(df.columns)
        if missing_cols:
            failures.append(f"V4 FAIL: Missing Silver columns: {sorted(missing_cols)}")
        else:
            logger.info("SilverValidator | ✔ V4 — all Silver schema columns present")

        # V5: Non-nullable columns have no nulls
        non_nullable = [f.name for f in SILVER_SCHEMA if not f.nullable]
        for col in non_nullable:
            if col in df.columns and df[col].isnull().any():
                failures.append(f"V5 FAIL: Non-nullable column '{col}' contains nulls.")
        if not any(f.startswith("V5") for f in failures):
            logger.info("SilverValidator | ✔ V5 — no nulls in non-nullable columns")

        # V6: risk_score arithmetic consistency
        computed = (
            df["risk_score_alt_component"]
            + df["risk_score_wind_component"]
            - df["risk_score_temp_component"]
        )
        delta = (df["risk_score"] - computed).abs()
        v6_bad = df[delta > self._TOLERANCE]
        if not v6_bad.empty:
            failures.append(
                f"V6 FAIL: {len(v6_bad)} records have arithmetically inconsistent risk_score."
            )
        else:
            logger.info("SilverValidator | ✔ V6 — risk_score arithmetic consistency")

        # ── Result ────────────────────────────────────────────────────────────
        if failures:
            for msg in failures:
                logger.error("SilverValidator | %s", msg)
                report.errors.append(msg)
            raise AssertionError(
                f"Silver validation failed with {len(failures)} violation(s). "
                "Write to Silver aborted."
            )

        report.validation_passed = True
        logger.info("SilverValidator | ✔ ALL CHECKS PASSED — proceeding to write.")


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 4 — LOAD
# ══════════════════════════════════════════════════════════════════════════════

class SilverWriter:
    """
    Writes the validated Silver DataFrame to a Delta Table.

    Write semantics:
      • Mode: 'overwrite' with schema_mode='overwrite' — Silver is deterministic;
        re-running the pipeline on the same Bronze input produces an identical result.
        This makes Silver idempotent: safe to re-trigger on failure or new Bronze data.
      • Schema enforcement: SILVER_SCHEMA is always applied, preventing schema drift.
    """

    def __init__(self) -> None:
        os.makedirs(Config.SILVER_STATUS_PATH, exist_ok=True)
        logger.info("SilverWriter | Output path ready → %s", Config.SILVER_STATUS_PATH)

    def write(self, df: pd.DataFrame, report: PipelineReport) -> None:
        """
        Cast DataFrame to SILVER_SCHEMA and write to Delta Table.

        Args:
            df     : Validated Silver DataFrame.
            report : Updated with write statistics.

        Raises:
            Exception : Propagates any Delta write failure after logging.
        """
        logger.info("SilverWriter | Casting %d rows to PyArrow schema…", len(df))

        # Build PyArrow Table with strict schema casting
        arrays = []
        for schema_field in SILVER_SCHEMA:
            col = schema_field.name
            if col not in df.columns:
                arrays.append(pa.array([None] * len(df), type=schema_field.type))
                logger.warning("SilverWriter | Column '%s' absent — filled with nulls.", col)
            else:
                try:
                    arrays.append(pa.array(df[col].tolist(), type=schema_field.type))
                except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
                    logger.error("SilverWriter | Cast failed for '%s': %s", col, exc)
                    raise

        pa_table = pa.Table.from_arrays(arrays, schema=SILVER_SCHEMA)

        try:
            write_deltalake(
                Config.SILVER_STATUS_PATH,
                pa_table,
                mode        = "overwrite",
                schema_mode = "overwrite",
            )
            dt = DeltaTable(Config.SILVER_STATUS_PATH)
            report.silver_rows_written  = len(df)
            report.silver_delta_version = dt.version()
            report.silver_path          = Config.SILVER_STATUS_PATH

            logger.info(
                "SilverWriter | ✔ Wrote %d rows → %s (Delta v%d)",
                report.silver_rows_written,
                report.silver_path,
                report.silver_delta_version,
            )
        except Exception as exc:
            logger.error("SilverWriter | ✘ Write failed: %s", exc, exc_info=True)
            raise


# ══════════════════════════════════════════════════════════════════════════════
#  SILVER PIPELINE ORCHESTRATOR
# ══════════════════════════════════════════════════════════════════════════════

class SilverETLPipeline:
    """
    Orchestrates the full Bronze → Silver ETL pipeline.

    Stage sequence:
      1. Extract  (BronzeExtractor)
      2. Transform (SilverTransformer)
      3. Validate  (SilverValidator)
      4. Load      (SilverWriter)
      5. Report

    Error handling:
      • AssertionError from Validator → logged, re-raised (pipeline halted).
      • Any other exception → logged with stack trace, re-raised.
      • report.errors accumulates all non-fatal warnings for auditing.
    """

    def __init__(self) -> None:
        self._ctx = PipelineContext(
            processing_id = str(uuid.uuid4()),
            started_at    = datetime.now(timezone.utc).isoformat(),
        )
        self._extractor   = BronzeExtractor()
        self._transformer = SilverTransformer(self._ctx)
        self._validator   = SilverValidator()
        self._writer      = SilverWriter()
        logger.info(
            "SilverETLPipeline | Initialised | processing_id=%s",
            self._ctx.processing_id,
        )

    # ──────────────────────────────────────────────────────────────────────────
    def run(self) -> PipelineReport:
        """
        Execute the full ETL pipeline and return a PipelineReport.

        Returns:
            PipelineReport with full statistics and status.

        Raises:
            Exception : On validation failure or unrecoverable write error.
        """
        report = PipelineReport(
            processing_id = self._ctx.processing_id,
            started_at    = self._ctx.started_at,
        )

        logger.info("═" * 70)
        logger.info("  SILVER ETL PIPELINE — START")
        logger.info("  processing_id = %s", self._ctx.processing_id)
        logger.info("═" * 70)

        t0 = time.perf_counter()

        # ── Stage 1: Extract ─────────────────────────────────────────────────
        logger.info("─── STAGE 1: EXTRACT ───────────────────────────────────")
        gps_df, wx_df = self._extractor.extract(report)

        # ── Stage 2: Transform ───────────────────────────────────────────────
        logger.info("─── STAGE 2: TRANSFORM ──────────────────────────────────")
        silver_df = self._transformer.transform(gps_df, wx_df, report)

        # ── Stage 3: Validate ────────────────────────────────────────────────
        logger.info("─── STAGE 3: VALIDATE ───────────────────────────────────")
        self._validator.validate(silver_df, report)

        # ── Stage 4: Load ────────────────────────────────────────────────────
        logger.info("─── STAGE 4: LOAD ───────────────────────────────────────")
        self._writer.write(silver_df, report)

        # ── Stage 5: Report ──────────────────────────────────────────────────
        report.ended_at   = datetime.now(timezone.utc).isoformat()
        report.duration_s = round(time.perf_counter() - t0, 3)

        self._print_report(report)
        return report

    # ──────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _print_report(r: PipelineReport) -> None:
        sep = "═" * 70
        logger.info(sep)
        logger.info("  SILVER ETL PIPELINE — COMPLETE")
        logger.info(sep)
        logger.info("  Processing ID     : %s", r.processing_id)
        logger.info("  Duration          : %.3fs", r.duration_s)
        logger.info("  Validation Passed : %s", r.validation_passed)
        logger.info("")
        logger.info("  ── Extract ──────────────────────────────────────────")
        logger.info("  Bronze GPS Rows   : %d (v%d)", r.bronze_gps_rows,     r.bronze_gps_version)
        logger.info("  Bronze Weather    : %d (v%d)", r.bronze_weather_rows, r.bronze_weather_version)
        logger.info("")
        logger.info("  ── Transform ────────────────────────────────────────")
        logger.info("  Dedup Removed     : %d", r.gps_duplicates_removed)
        logger.info("  Out-of-Bounds     : %d (flagged, kept)", r.gps_out_of_bounds)
        logger.info("  Noisy GPS         : %d (flagged, kept)", r.gps_noisy)
        logger.info("  Clean Pings       : %d", r.gps_clean_rows)
        logger.info("  Weather Joined    : %d", r.weather_joined)
        logger.info("  Weather Unjoined  : %d", r.weather_unjoined)
        logger.info("")
        logger.info("  ── Risk Distribution ────────────────────────────────")
        logger.info("  Critical          : %d  ⚠", r.critical_count)
        logger.info("  Warning           : %d  ⚡", r.warning_count)
        logger.info("  Safe              : %d  ✓", r.safe_count)
        logger.info("  Score Range       : %.2f → %.2f (mean: %.2f)",
                    r.risk_score_min, r.risk_score_max, r.risk_score_mean)
        logger.info("")
        logger.info("  ── Load ─────────────────────────────────────────────")
        logger.info("  Silver Rows       : %d", r.silver_rows_written)
        logger.info("  Silver Path       : %s", r.silver_path)
        logger.info("  Delta Version     : v%d", r.silver_delta_version)
        if r.errors:
            logger.info("  Errors            : %d", len(r.errors))
            for e in r.errors:
                logger.warning("    • %s", e)
        logger.info(sep)


# ══════════════════════════════════════════════════════════════════════════════
#  SILVER TABLE INSPECTOR  — Post-write verification utility
# ══════════════════════════════════════════════════════════════════════════════

class SilverTableInspector:
    """
    Read-only utility: prints schema, statistics, and a sample of the Silver table.
    Used for human verification; not called in the production pipeline flow.
    """

    @staticmethod
    def inspect(path: str = Config.SILVER_STATUS_PATH) -> None:
        """Print a formatted summary of the Silver Delta Table."""
        try:
            dt      = DeltaTable(path)
            df      = dt.to_pandas()
            version = dt.version()

            sep = "═" * 80
            print(f"\n{sep}")
            print(f"  SILVER TABLE INSPECTION")
            print(f"  Path          : {path}")
            print(f"  Delta Version : v{version}")
            print(f"  Total Rows    : {len(df):,}")
            print(f"  Columns       : {len(df.columns)}")
            print(f"{sep}")

            # Risk summary
            print("\n  ── Risk Level Distribution ──────────────────────────────────────────")
            print(df["safety_level"].value_counts().to_string())

            print("\n  ── Risk Score Stats ─────────────────────────────────────────────────")
            print(df["risk_score"].describe().round(2).to_string())

            # Critical record alert
            crit = df[df["is_critical"]]
            print(f"\n  ── CRITICAL RECORDS ({len(crit)}) ─────────────────────────────────────")
            if not crit.empty:
                print(crit[[
                    "group_id", "sim_step", "gps_altitude_m",
                    "wx_windspeed_kmh", "wx_temperature_c",
                    "risk_score", "safety_level",
                    "wx_station_name", "wx_dist_km",
                ]].sort_values("risk_score", ascending=False).to_string(index=False))
            else:
                print("  None.")

            print(f"\n  ── Sample (5 rows — all columns) ────────────────────────────────────")
            key_cols = [
                "group_id", "sim_step", "gps_latitude", "gps_longitude",
                "gps_altitude_m", "gps_speed_kmh",
                "wx_station_name", "wx_dist_km",
                "wx_temperature_c", "wx_windspeed_kmh",
                "risk_score", "risk_score_alt_component",
                "risk_score_wind_component", "risk_score_temp_component",
                "safety_level", "is_critical",
                "dq_is_out_of_bounds", "dq_is_noisy_gps",
                "dq_battery_low", "dq_signal_weak",
                "dist_to_dest_km", "progress_pct",
            ]
            print(df[key_cols].sort_values(["sim_step","group_id"]).to_string(index=False))

            # DQ flag summary
            print(f"\n  ── Data Quality Flags ───────────────────────────────────────────────")
            dq_cols = [c for c in df.columns if c.startswith("dq_")]
            for col in dq_cols:
                n_true = int(df[col].sum())
                print(f"  {col:<30} : {n_true:>3} / {len(df)}")

            print(f"\n{sep}\n")

        except Exception as exc:
            print(f"[SilverTableInspector] Cannot read {path}: {exc}")


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

def main() -> PipelineReport:
    """
    Run the Silver ETL pipeline and inspect the result.

    Returns:
        PipelineReport with full statistics.

    Exit codes:
        0 : Success
        1 : Pipeline failed (validation error or write error)
    """
    logger.info("Python %s | Silver ETL pipeline starting…", sys.version.split()[0])

    try:
        pipeline = SilverETLPipeline()
        report   = pipeline.run()

        # Post-write human-readable inspection
        SilverTableInspector.inspect()

        return report

    except AssertionError as exc:
        logger.critical("PIPELINE HALTED — validation failed: %s", exc)
        sys.exit(1)
    except Exception as exc:
        logger.critical("PIPELINE HALTED — unexpected error: %s", exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
