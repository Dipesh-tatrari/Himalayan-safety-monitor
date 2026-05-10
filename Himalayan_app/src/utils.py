"""
src/utils.py
============
Pure utility functions for the Himalayan Trekking Safety Monitor.

Responsibilities
----------------
- Haversine distance (vectorised & scalar)
- HashSet-based O(1) deduplication
- Risk score computation & colour mapping
- WMO weather-code decoding
- Heading → compass-bearing conversion
- Signal-strength quality labels
- General formatting helpers

Design: zero Streamlit imports — this module is framework-agnostic so
it can be unit-tested in isolation.
"""

from __future__ import annotations

import hashlib
import math
from typing import NamedTuple

import numpy as np
import pandas as pd

# ─────────────────────────────────────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────────────────────────────────────

EARTH_RADIUS_KM: float = 6371.0

# Garhwal Himalayan trekking corridor bounding box
TREK_BOUNDS = {
    "lat_min": 30.40,
    "lat_max": 30.75,
    "lon_min": 78.95,
    "lon_max": 79.40,
}

# Risk thresholds (must match Silver ETL config)
RISK_SAFE_UPPER:    float = 40.0
RISK_WARNING_UPPER: float = 70.0

# Risk formula coefficients
ALT_COEFF:  float = 100.0
WIND_COEFF: float = 1.5
TEMP_COEFF: float = 2.0

# Colour palette — consistent across all tabs
SAFETY_COLOURS = {
    "Critical": "#E5534B",   # vivid red
    "Warning":  "#E3B341",   # amber
    "Safe":     "#3FB950",   # green
    "Unknown":  "#8B949E",   # grey
}

SAFETY_ICONS = {
    "Critical": "🔴",
    "Warning":  "🟡",
    "Safe":     "🟢",
    "Unknown":  "⚪",
}

GROUP_COLOURS = {
    "GRP-ALPHA":   "#58A6FF",
    "GRP-BRAVO":   "#F78166",
    "GRP-CHARLIE": "#56D364",
    "GRP-DELTA":   "#D2A8FF",
    "GRP-ECHO":    "#FFA657",
}

# WMO weather interpretation codes → human label
WMO_CODES: dict[int, str] = {
    0: "Clear Sky", 1: "Mainly Clear", 2: "Partly Cloudy", 3: "Overcast",
    45: "Foggy", 48: "Icy Fog",
    51: "Light Drizzle", 53: "Drizzle", 55: "Heavy Drizzle",
    61: "Slight Rain", 63: "Rain", 65: "Heavy Rain",
    71: "Slight Snow", 73: "Snow", 75: "Heavy Snow",
    77: "Snow Grains",
    80: "Slight Showers", 81: "Showers", 82: "Heavy Showers",
    85: "Snow Showers", 86: "Heavy Snow Showers",
    95: "Thunderstorm", 96: "Thunderstorm+Hail", 99: "Severe Thunderstorm",
}

COMPASS_POINTS = [
    "N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
    "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW",
]


# ─────────────────────────────────────────────────────────────────────────────
# HAVERSINE DISTANCE
# ─────────────────────────────────────────────────────────────────────────────

def haversine_scalar(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """
    Great-circle distance between two points (degrees) → kilometres.

    Uses the Haversine formula; accurate to within ~0.3% for any distance.

    Args:
        lat1, lon1 : Origin (WGS-84 degrees).
        lat2, lon2 : Destination (WGS-84 degrees).

    Returns:
        Distance in kilometres (float).
    """
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi       = math.radians(lat2 - lat1)
    dlambda    = math.radians(lon2 - lon1)
    a = (math.sin(dphi / 2) ** 2
         + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2)
    return 2.0 * EARTH_RADIUS_KM * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def haversine_vectorised(
    lat1: float,
    lon1: float,
    lat2_arr: np.ndarray,
    lon2_arr: np.ndarray,
) -> np.ndarray:
    """
    Vectorised Haversine: single point → N-point array.

    Single numpy broadcast pass — O(N) with no Python loop.

    Args:
        lat1, lon1  : Reference point (degrees).
        lat2_arr    : Target latitudes array (degrees).
        lon2_arr    : Target longitudes array (degrees).

    Returns:
        np.ndarray of distances in km.
    """
    phi1    = np.radians(lat1)
    phi2    = np.radians(lat2_arr)
    dphi    = phi2 - phi1
    dlambda = np.radians(lon2_arr - lon1)
    a = (np.sin(dphi / 2.0) ** 2
         + np.cos(phi1) * np.cos(phi2) * np.sin(dlambda / 2.0) ** 2)
    return 2.0 * EARTH_RADIUS_KM * np.arctan2(np.sqrt(a), np.sqrt(1.0 - a))


# ─────────────────────────────────────────────────────────────────────────────
# HASHSET-BASED DEDUPLICATION
# ─────────────────────────────────────────────────────────────────────────────

def deduplicate_dataframe(
    df: pd.DataFrame,
    key_columns: list[str],
    prefer: str = "last",
) -> pd.DataFrame:
    """
    O(N) HashSet deduplication using SHA-256 fingerprints.

    Builds a compound key from ``key_columns``, hashes it, and inserts into
    a Python set for O(1) membership testing.  No pandas groupby/merge needed.

    Args:
        df          : Input DataFrame.
        key_columns : Columns that together identify a unique record.
        prefer      : Which duplicate to keep — ``'first'`` or ``'last'``.
                      ``'last'`` retains the most recently ingested row.

    Returns:
        Deduplicated DataFrame (copy), index reset.

    Example:
        >>> deduped = deduplicate_dataframe(df, ["group_id", "sim_step"])
    """
    if prefer == "last":
        df = df.iloc[::-1].reset_index(drop=True)

    seen:      set[str]  = set()
    keep_mask: list[bool] = []

    for _, row in df.iterrows():
        raw = "::".join(str(row[c]) for c in key_columns)
        key = hashlib.sha256(raw.encode()).hexdigest()
        if key in seen:
            keep_mask.append(False)
        else:
            seen.add(key)
            keep_mask.append(True)

    result = df[keep_mask].copy()
    if prefer == "last":
        result = result.iloc[::-1]
    return result.reset_index(drop=True)


def build_dedup_key(group_id: str, sim_step: int) -> str:
    """SHA-256 fingerprint matching the Silver ETL dedup logic."""
    return hashlib.sha256(f"{group_id}::{sim_step}".encode()).hexdigest()


def filter_to_bounding_box(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Partition a DataFrame into in-bounds and out-of-bounds rows.

    Uses the Garhwal trekking corridor bounding box defined in TREK_BOUNDS.

    Args:
        df : DataFrame with ``gps_latitude`` and ``gps_longitude`` columns.

    Returns:
        Tuple of (in_bounds_df, out_of_bounds_df).
    """
    mask = (
        df["gps_latitude"].between(TREK_BOUNDS["lat_min"], TREK_BOUNDS["lat_max"])
        & df["gps_longitude"].between(TREK_BOUNDS["lon_min"], TREK_BOUNDS["lon_max"])
    )
    return df[mask].reset_index(drop=True), df[~mask].reset_index(drop=True)


# ─────────────────────────────────────────────────────────────────────────────
# RISK SCORING
# ─────────────────────────────────────────────────────────────────────────────

class RiskResult(NamedTuple):
    """Structured output of compute_risk_score()."""
    score:           float
    safety_level:    str
    is_critical:     bool
    alt_component:   float
    wind_component:  float
    temp_component:  float
    colour:          str
    icon:            str


def compute_risk_score(
    altitude_m: float,
    windspeed_kmh: float,
    temperature_c: float,
) -> RiskResult:
    """
    Compute the composite risk score and classify safety level.

    Formula (Phase 2 Silver contract):
        score = (altitude_m / 100) + (windspeed_kmh × 1.5) − (temperature_c × 2)

    Thresholds:
        Safe     : score < 40
        Warning  : 40 ≤ score < 70
        Critical : score ≥ 70

    Args:
        altitude_m    : GPS altitude in metres.
        windspeed_kmh : Wind speed in km/h.
        temperature_c : Air temperature in °C.

    Returns:
        RiskResult named-tuple with score, label, flag, components and colours.
    """
    alt_comp  = round(altitude_m   / ALT_COEFF,  4)
    wind_comp = round(windspeed_kmh * WIND_COEFF, 4)
    temp_comp = round(temperature_c * TEMP_COEFF, 4)
    score     = round(alt_comp + wind_comp - temp_comp, 4)

    if score < RISK_SAFE_UPPER:
        level       = "Safe"
        is_critical = False
    elif score < RISK_WARNING_UPPER:
        level       = "Warning"
        is_critical = False
    else:
        level       = "Critical"
        is_critical = True

    return RiskResult(
        score          = score,
        safety_level   = level,
        is_critical    = is_critical,
        alt_component  = alt_comp,
        wind_component = wind_comp,
        temp_component = temp_comp,
        colour         = SAFETY_COLOURS[level],
        icon           = SAFETY_ICONS[level],
    )


def risk_score_to_colour(score: float) -> str:
    """Map a raw risk score float to its hex colour string."""
    if score < RISK_SAFE_UPPER:
        return SAFETY_COLOURS["Safe"]
    if score < RISK_WARNING_UPPER:
        return SAFETY_COLOURS["Warning"]
    return SAFETY_COLOURS["Critical"]


def risk_score_to_level(score: float) -> str:
    """Map a raw risk score float to its safety level string."""
    if score < RISK_SAFE_UPPER:
        return "Safe"
    if score < RISK_WARNING_UPPER:
        return "Warning"
    return "Critical"


# ─────────────────────────────────────────────────────────────────────────────
# FORMATTING HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def decode_wmo_code(code: int | None) -> str:
    """Convert a WMO weather interpretation code to a human-readable label."""
    if code is None:
        return "Unknown"
    return WMO_CODES.get(int(code), f"Code {code}")


def heading_to_compass(degrees: float | None) -> str:
    """
    Convert a heading in degrees (0–360) to a 16-point compass bearing.

    Args:
        degrees : Heading in degrees; None returns 'N/A'.

    Returns:
        Compass point string, e.g. 'NNE', 'SW'.
    """
    if degrees is None or math.isnan(degrees):
        return "N/A"
    index = int((degrees % 360) / 22.5 + 0.5) % 16
    return COMPASS_POINTS[index]


def signal_quality_label(dbm: float | None) -> str:
    """
    Categorise a dBm signal strength reading into a quality label.

    Thresholds match typical cellular/satellite device specs:
        ≥ -70 dBm : Excellent
        ≥ -85     : Good
        ≥ -100    : Fair
        ≥ -110    : Poor
        < -110    : Critical
    """
    if dbm is None:
        return "Unknown"
    if dbm >= -70:
        return "Excellent"
    if dbm >= -85:
        return "Good"
    if dbm >= -100:
        return "Fair"
    if dbm >= -110:
        return "Poor"
    return "Critical"


def format_distance(km: float | None) -> str:
    """Format a kilometre distance for display (switches to metres below 1 km)."""
    if km is None:
        return "N/A"
    if km < 1.0:
        return f"{km * 1000:.0f} m"
    return f"{km:.2f} km"


def format_speed(kmh: float | None) -> str:
    """Format speed; returns 'AT REST' when value is exactly 0."""
    if kmh is None:
        return "N/A"
    if kmh == 0.0:
        return "AT REST"
    return f"{kmh:.1f} km/h"


def format_battery(pct: float | None) -> str:
    """Return battery percentage with a visual indicator."""
    if pct is None:
        return "N/A"
    if pct >= 60:
        bar = "🔋"
    elif pct >= 25:
        bar = "🪫"
    else:
        bar = "⚡"
    return f"{bar} {pct:.1f}%"


def severity_sort_key(level: str) -> int:
    """Return sort key so Critical > Warning > Safe."""
    return {"Critical": 0, "Warning": 1, "Safe": 2}.get(level, 3)
