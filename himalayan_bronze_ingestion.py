"""
================================================================================
  HIMALAYAN TREKKING SAFETY MONITOR — BRONZE LAYER (Data Ingestion)
  Delta Architecture | Raw Ingestion | No Transformations Applied
================================================================================

  Author      : Expert Data Engineer
  Layer       : Bronze (Raw Ingestion)
  Architecture: Delta / Medallion Architecture
  Python      : 3.10+

  Description :
    This module implements the Bronze Layer of the Himalayan Trekking Safety
    Monitor. Its SOLE responsibility is ingesting RAW data from two sources:

      1. Weather API  — Open-Meteo (free, no key required) for Garhwal peaks.
      2. Trekker GPS  — Simulated GPS pings from TrekkerSimulator for 5 groups.

    Data is persisted as Delta Tables to guarantee:
      * ACID transactions      (no partial writes)
      * Schema enforcement     (rejects malformed records at write time)
      * Append-only semantics  (Bronze = immutable raw history)
      * Time-travel capability (audit every ingestion run)

  Storage Layout:
      /data/bronze/
        ├── weather/   → Delta Table (weather pings)
        └── gps/       → Delta Table (GPS pings)

  CONSTRAINT: Zero cleaning, zero joining, zero enrichment.
              This layer stores data exactly as received / generated.
================================================================================
"""

# ── Standard Library ──────────────────────────────────────────────────────────
import json
import logging
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional

# ── Third-Party Libraries ─────────────────────────────────────────────────────
import pandas as pd
import pyarrow as pa
import requests
from deltalake import DeltaTable, write_deltalake

# ══════════════════════════════════════════════════════════════════════════════
#  LOGGING CONFIGURATION
#  Professional structured logging — timestamps, level, module source.
# ══════════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)-28s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),                    # Console output
        logging.FileHandler("bronze_ingestion.log", mode="a"), # Persistent log
    ],
)
logger = logging.getLogger("BronzeLayer")


# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURATION CONSTANTS
#  Centralised — change once, applies everywhere.
# ══════════════════════════════════════════════════════════════════════════════

# --- Storage paths ------------------------------------------------------------
BRONZE_BASE_PATH   : str = "./data/bronze"
WEATHER_DELTA_PATH : str = f"{BRONZE_BASE_PATH}/weather"
GPS_DELTA_PATH     : str = f"{BRONZE_BASE_PATH}/gps"

# --- Weather API (Open-Meteo — Free, No API Key Required) --------------------
WEATHER_API_BASE_URL: str = "https://api.open-meteo.com/v1/forecast"

# Garhwal Himalayan trek locations for weather monitoring
# Format: (location_name, latitude, longitude, altitude_m)
GARHWAL_LOCATIONS: list[tuple] = [
    ("Kedarnath",          30.7346,  79.0669, 3583),
    ("Tungnath",           30.4882,  79.2181, 3680),
    ("Chopta",             30.5107,  79.1681, 2680),
    ("Gaurikund",          30.6550,  79.0498, 1982),
    ("Triyuginarayan",     30.6980,  79.0060, 1989),
    ("Deoriatal",          30.5200,  79.3200, 2438),
    ("Chandrashila_Summit",30.4820,  79.2250, 4130),
]

# Weather variables to fetch from Open-Meteo
WEATHER_VARIABLES: str = (
    "temperature_2m,relative_humidity_2m,windspeed_10m,"
    "winddirection_10m,precipitation,weathercode,cloudcover,"
    "apparent_temperature,visibility,pressure_msl"
)

# --- GPS Simulation -----------------------------------------------------------
# 5 trekking groups, each with a name, start, and destination coordinate
TREKKER_GROUPS: list[dict] = [
    {
        "group_id"   : "GRP-ALPHA",
        "group_name" : "Alpha Trekkers",
        "start_lat"  : 30.6550,   # Gaurikund
        "start_lon"  : 79.0498,
        "dest_lat"   : 30.7346,   # Kedarnath
        "dest_lon"   : 79.0669,
        "members"    : 6,
    },
    {
        "group_id"   : "GRP-BRAVO",
        "group_name" : "Bravo Explorers",
        "start_lat"  : 30.5107,   # Chopta
        "start_lon"  : 79.1681,
        "dest_lat"   : 30.4882,   # Tungnath
        "dest_lon"   : 79.2181,
        "members"    : 4,
    },
    {
        "group_id"   : "GRP-CHARLIE",
        "group_name" : "Charlie Himalayan Club",
        "start_lat"  : 30.6980,   # Triyuginarayan
        "start_lon"  : 79.0060,
        "dest_lat"   : 30.6550,   # Gaurikund
        "dest_lon"   : 79.0498,
        "members"    : 8,
    },
    {
        "group_id"   : "GRP-DELTA",
        "group_name" : "Delta Summit Squad",
        "start_lat"  : 30.5200,   # Deoriatal
        "start_lon"  : 79.3200,
        "dest_lat"   : 30.4820,   # Chandrashila Summit
        "dest_lon"   : 79.2250,
        "members"    : 3,
    },
    {
        "group_id"   : "GRP-ECHO",
        "group_name" : "Echo Valley Wanderers",
        "start_lat"  : 30.4820,   # Chandrashila Summit
        "start_lon"  : 79.2250,
        "dest_lat"   : 30.5107,   # Chopta
        "dest_lon"   : 79.1681,
        "members"    : 5,
    },
]

# GPS noise bounds (degrees) — realistic for mountain terrain
GPS_NOISE_MAGNITUDE : float = 0.0002   # ~22m jitter per axis
GPS_STEP_FRACTION   : float = 0.015    # fraction of remaining distance per tick


# ══════════════════════════════════════════════════════════════════════════════
#  RAW DATA SCHEMAS  (Bronze Layer — no derived/cleaned fields)
#  PyArrow schemas enforce column types at Delta Table write time.
# ══════════════════════════════════════════════════════════════════════════════

# ---------------------------------------------------------------------------
#  WEATHER RAW SCHEMA
#  One row per API call per location.
#  All values stored as raw strings or primitives — no unit conversion.
# ---------------------------------------------------------------------------
WEATHER_RAW_SCHEMA = pa.schema([
    # ── Ingestion Metadata ──────────────────────────────────────────────────
    pa.field("ingestion_id",        pa.string(),  nullable=False),  # UUID for this record
    pa.field("ingestion_timestamp", pa.string(),  nullable=False),  # ISO-8601 UTC wall-clock
    pa.field("batch_id",            pa.string(),  nullable=False),  # Groups all records in one run
    pa.field("source_system",       pa.string(),  nullable=False),  # "open-meteo-api" | "mock"
    pa.field("api_status_code",     pa.int32(),   nullable=True),   # HTTP status; null if mock
    pa.field("api_response_raw",    pa.string(),  nullable=True),   # Full JSON string from API
    pa.field("api_latency_ms",      pa.int64(),   nullable=True),   # Round-trip time in ms

    # ── Location Context ────────────────────────────────────────────────────
    pa.field("location_name",       pa.string(),  nullable=False),  # Human-readable trek point
    pa.field("latitude",            pa.float64(), nullable=False),  # WGS-84 latitude
    pa.field("longitude",           pa.float64(), nullable=False),  # WGS-84 longitude
    pa.field("altitude_m",          pa.int32(),   nullable=False),  # Elevation in metres

    # ── Raw Weather Measurements (as returned by API — Bronze, no rounding) ─
    pa.field("temperature_2m",          pa.float64(), nullable=True),  # °C
    pa.field("apparent_temperature",    pa.float64(), nullable=True),  # °C (feels-like)
    pa.field("relative_humidity_2m",    pa.float64(), nullable=True),  # %
    pa.field("windspeed_10m",           pa.float64(), nullable=True),  # km/h
    pa.field("winddirection_10m",       pa.float64(), nullable=True),  # degrees (0–360)
    pa.field("precipitation",           pa.float64(), nullable=True),  # mm
    pa.field("weathercode",             pa.int32(),   nullable=True),  # WMO code
    pa.field("cloudcover",              pa.float64(), nullable=True),  # %
    pa.field("visibility",              pa.float64(), nullable=True),  # metres
    pa.field("pressure_msl",            pa.float64(), nullable=True),  # hPa
    pa.field("observation_time",        pa.string(),  nullable=True),  # ISO string from API
])

# ---------------------------------------------------------------------------
#  GPS RAW SCHEMA
#  One row per GPS ping per trekking group.
#  Stores raw simulated device output — no snapping, no geofencing.
# ---------------------------------------------------------------------------
GPS_RAW_SCHEMA = pa.schema([
    # ── Ingestion Metadata ──────────────────────────────────────────────────
    pa.field("ingestion_id",        pa.string(),  nullable=False),  # UUID for this record
    pa.field("ingestion_timestamp", pa.string(),  nullable=False),  # ISO-8601 UTC wall-clock
    pa.field("batch_id",            pa.string(),  nullable=False),  # Groups all records in one run
    pa.field("source_system",       pa.string(),  nullable=False),  # "gps-simulator"

    # ── Trekker Group Identity ───────────────────────────────────────────────
    pa.field("group_id",            pa.string(),  nullable=False),  # e.g. "GRP-ALPHA"
    pa.field("group_name",          pa.string(),  nullable=False),  # Human-readable name
    pa.field("member_count",        pa.int32(),   nullable=False),  # Persons in group

    # ── Raw GPS Measurements ─────────────────────────────────────────────────
    pa.field("latitude",            pa.float64(), nullable=False),  # WGS-84 latitude
    pa.field("longitude",           pa.float64(), nullable=False),  # WGS-84 longitude
    pa.field("altitude_m",          pa.float64(), nullable=True),   # Simulated altitude (m)
    pa.field("speed_kmh",           pa.float64(), nullable=True),   # Simulated speed
    pa.field("heading_deg",         pa.float64(), nullable=True),   # Direction of travel (0–360)
    pa.field("accuracy_m",          pa.float64(), nullable=True),   # Simulated GPS accuracy radius

    # ── Device Metadata (raw — as a device would transmit) ──────────────────
    pa.field("device_id",           pa.string(),  nullable=True),   # Simulated device UUID
    pa.field("battery_pct",         pa.float64(), nullable=True),   # Simulated battery %
    pa.field("signal_strength_dbm", pa.float64(), nullable=True),   # Simulated dBm

    # ── Simulation Internals (retain for reproducibility / debugging) ────────
    pa.field("sim_step",            pa.int32(),   nullable=True),   # Which tick produced this ping
    pa.field("dest_latitude",       pa.float64(), nullable=True),   # Group destination lat
    pa.field("dest_longitude",      pa.float64(), nullable=True),   # Group destination lon
])


# ══════════════════════════════════════════════════════════════════════════════
#  TREKKER SIMULATOR
#  Generates realistic GPS pings for each group, simulating trail movement.
# ══════════════════════════════════════════════════════════════════════════════

class TrekkerSimulator:
    """
    Simulates GPS device pings for multiple trekking groups moving through
    the Garhwal Himalayas.

    Each call to `generate_ping()` advances a group one step closer to
    its destination and returns a raw GPS record dict, including realistic
    noise, battery drain, and signal fluctuation.

    Design Principles:
      - Stateful: tracks current position per group across ticks.
      - Deterministic seed: pass `random_seed` for reproducibility in testing.
      - Bronze-safe: outputs raw primitives only; no derived safety flags.
    """

    def __init__(
        self,
        groups: list[dict],
        random_seed: Optional[int] = None,
    ) -> None:
        """
        Initialise simulator with group configs.

        Args:
            groups      : List of group config dicts (see TREKKER_GROUPS).
            random_seed : Optional seed for reproducible simulation runs.
        """
        if random_seed is not None:
            random.seed(random_seed)
            logger.info("TrekkerSimulator | Seeded RNG with seed=%d", random_seed)

        # Build mutable state dict from static config
        self._state: dict[str, dict] = {}
        for g in groups:
            self._state[g["group_id"]] = {
                # Position — will advance each tick
                "current_lat"  : g["start_lat"],
                "current_lon"  : g["start_lon"],
                # Destination
                "dest_lat"     : g["dest_lat"],
                "dest_lon"     : g["dest_lon"],
                # Static metadata
                "group_id"     : g["group_id"],
                "group_name"   : g["group_name"],
                "member_count" : g["members"],
                # Simulated device
                "device_id"    : str(uuid.uuid4()),
                "battery_pct"  : round(random.uniform(75.0, 100.0), 2),
                # Tick counter
                "step"         : 0,
            }

        logger.info(
            "TrekkerSimulator | Initialised %d trekking groups.", len(self._state)
        )

    # ------------------------------------------------------------------
    def generate_ping(self, group_id: str) -> dict:
        """
        Advance a group one GPS step and return a raw ping record.

        Movement model:
          new_pos = current + (fraction × remaining_distance) + gaussian_noise

        Args:
            group_id : Unique identifier of the group (e.g. "GRP-ALPHA").

        Returns:
            dict matching the GPS_RAW_SCHEMA field names.

        Raises:
            KeyError : If group_id is not registered.
        """
        if group_id not in self._state:
            raise KeyError(f"Unknown group_id: '{group_id}'. "
                           f"Valid IDs: {list(self._state.keys())}")

        state = self._state[group_id]
        state["step"] += 1

        # ── 1. Compute directional step toward destination ──────────────────
        delta_lat = (state["dest_lat"] - state["current_lat"]) * GPS_STEP_FRACTION
        delta_lon = (state["dest_lon"] - state["current_lon"]) * GPS_STEP_FRACTION

        # ── 2. Add Gaussian GPS noise (simulates device + multipath error) ──
        noise_lat = random.gauss(0, GPS_NOISE_MAGNITUDE)
        noise_lon = random.gauss(0, GPS_NOISE_MAGNITUDE)

        # ── 3. Advance position ─────────────────────────────────────────────
        new_lat = state["current_lat"] + delta_lat + noise_lat
        new_lon = state["current_lon"] + delta_lon + noise_lon

        state["current_lat"] = new_lat
        state["current_lon"] = new_lon

        # ── 4. Simulate altitude (crude linear interp + terrain noise) ───────
        dist_fraction = state["step"] * GPS_STEP_FRACTION
        base_alt      = 2000 + (dist_fraction * 1800)          # 2000m → ~3800m
        altitude      = round(base_alt + random.gauss(0, 30), 1)

        # ── 5. Simulate heading (bearing toward destination + noise) ─────────
        import math
        lat_diff = state["dest_lat"] - new_lat
        lon_diff = state["dest_lon"] - new_lon
        heading  = (math.degrees(math.atan2(lon_diff, lat_diff)) + 360) % 360
        heading  = round(heading + random.gauss(0, 3.0), 2)    # ±3° noise

        # ── 6. Drain battery realistically ───────────────────────────────────
        state["battery_pct"] = max(
            0.0,
            round(state["battery_pct"] - random.uniform(0.05, 0.25), 2)
        )

        # ── 7. Simulate signal strength (higher altitude = weaker) ────────────
        signal_dbm = round(random.uniform(-115.0, -60.0) - (altitude / 200), 2)

        # ── 8. Simulate GPS accuracy (better in open terrain) ─────────────────
        accuracy_m = round(random.uniform(3.0, 18.0), 2)

        # ── 9. Simulate speed (trek pace: 2–5 km/h, rests ~0 km/h) ──────────
        is_resting = random.random() < 0.08   # 8% chance of a rest stop
        speed_kmh  = 0.0 if is_resting else round(random.uniform(1.8, 5.2), 2)

        return {
            # Ingestion metadata — filled by the ingestion pipeline caller
            "ingestion_id"        : str(uuid.uuid4()),
            "ingestion_timestamp" : datetime.now(timezone.utc).isoformat(),
            "batch_id"            : "",       # Injected by pipeline
            "source_system"       : "gps-simulator",

            # Group identity
            "group_id"            : state["group_id"],
            "group_name"          : state["group_name"],
            "member_count"        : state["member_count"],

            # Raw GPS measurements
            "latitude"            : round(new_lat, 7),
            "longitude"           : round(new_lon, 7),
            "altitude_m"          : altitude,
            "speed_kmh"           : speed_kmh,
            "heading_deg"         : heading,
            "accuracy_m"          : accuracy_m,

            # Device metadata
            "device_id"           : state["device_id"],
            "battery_pct"         : state["battery_pct"],
            "signal_strength_dbm" : signal_dbm,

            # Simulation internals (Bronze retains for reproducibility)
            "sim_step"            : state["step"],
            "dest_latitude"       : state["dest_lat"],
            "dest_longitude"      : state["dest_lon"],
        }

    # ------------------------------------------------------------------
    def generate_all_pings(self, batch_id: str) -> list[dict]:
        """
        Generate one GPS ping per registered group in one call.

        Args:
            batch_id : The current ingestion batch UUID.

        Returns:
            List of raw GPS ping dicts, one per group.
        """
        pings = []
        for gid in self._state:
            record = self.generate_ping(gid)
            record["batch_id"] = batch_id
            pings.append(record)
            logger.debug(
                "GPS ping | group=%s | lat=%.6f | lon=%.6f | alt=%.1fm | step=%d",
                gid,
                record["latitude"],
                record["longitude"],
                record["altitude_m"],
                record["sim_step"],
            )
        return pings


# ══════════════════════════════════════════════════════════════════════════════
#  WEATHER INGESTION MODULE
# ══════════════════════════════════════════════════════════════════════════════

class WeatherIngester:
    """
    Fetches raw weather data from Open-Meteo for Garhwal Himalayan locations.

    Responsibilities:
      - Construct API requests with the correct parameter set.
      - Measure API latency.
      - Store the raw JSON response string (no parsing of values).
      - Fall back to a deterministic mock response if the API is unreachable.

    Bronze Compliance:
      - Stores api_response_raw as a JSON string (unmodified).
      - Does NOT correct units, interpolate missing values, or flag outliers.
    """

    BASE_URL: str = WEATHER_API_BASE_URL

    def __init__(self, timeout_sec: int = 10) -> None:
        """
        Args:
            timeout_sec : HTTP request timeout in seconds.
        """
        self._timeout = timeout_sec
        self._session = requests.Session()
        self._session.headers.update({"Accept": "application/json"})
        logger.info(
            "WeatherIngester | Initialised | API=%s | timeout=%ds",
            self.BASE_URL,
            self._timeout,
        )

    # ------------------------------------------------------------------
    def fetch_location(
        self,
        location_name : str,
        latitude      : float,
        longitude     : float,
        altitude_m    : int,
        batch_id      : str,
    ) -> dict:
        """
        Fetch current weather for a single location.

        Args:
            location_name : Human-readable name (e.g. "Kedarnath").
            latitude      : WGS-84 latitude.
            longitude     : WGS-84 longitude.
            altitude_m    : Elevation (metadata only, not sent to API).
            batch_id      : Current ingestion batch UUID.

        Returns:
            dict matching WEATHER_RAW_SCHEMA field names.
        """
        params = {
            "latitude"         : latitude,
            "longitude"        : longitude,
            "current_weather"  : "true",
            "hourly"           : WEATHER_VARIABLES,
            "timezone"         : "Asia/Kolkata",
            "forecast_days"    : 1,
        }

        ingestion_id = str(uuid.uuid4())
        status_code  = None
        raw_response = None
        latency_ms   = None
        source       = "open-meteo-api"
        parsed       = {}

        try:
            t0 = time.time()
            resp = self._session.get(
                self.BASE_URL, params=params, timeout=self._timeout
            )
            latency_ms  = int((time.time() - t0) * 1000)
            status_code = resp.status_code
            resp.raise_for_status()

            raw_response = resp.text          # Store raw JSON string (Bronze)
            data         = resp.json()
            parsed       = self._extract_current(data)

            logger.info(
                "WeatherIngester | ✔ %s | HTTP %d | %dms",
                location_name, status_code, latency_ms,
            )

        except requests.exceptions.ConnectionError as exc:
            logger.warning(
                "WeatherIngester | ✘ %s | Connection error: %s — using mock.",
                location_name, exc,
            )
            source, raw_response, parsed = self._mock_response(
                location_name, latitude, longitude
            )

        except requests.exceptions.Timeout:
            logger.warning(
                "WeatherIngester | ✘ %s | Request timed out — using mock.",
                location_name,
            )
            source, raw_response, parsed = self._mock_response(
                location_name, latitude, longitude
            )

        except requests.exceptions.HTTPError as exc:
            logger.warning(
                "WeatherIngester | ✘ %s | HTTP error %s — using mock.",
                location_name, exc,
            )
            source, raw_response, parsed = self._mock_response(
                location_name, latitude, longitude
            )

        return {
            # ── Ingestion metadata ─────────────────────────────────────────
            "ingestion_id"        : ingestion_id,
            "ingestion_timestamp" : datetime.now(timezone.utc).isoformat(),
            "batch_id"            : batch_id,
            "source_system"       : source,
            "api_status_code"     : status_code,
            "api_response_raw"    : raw_response,
            "api_latency_ms"      : latency_ms,

            # ── Location context ───────────────────────────────────────────
            "location_name"       : location_name,
            "latitude"            : latitude,
            "longitude"           : longitude,
            "altitude_m"          : altitude_m,

            # ── Raw weather values (may be None if extraction failed) ──────
            **parsed,
        }

    # ------------------------------------------------------------------
    @staticmethod
    def _extract_current(data: dict) -> dict:
        """
        Pull current-hour values from Open-Meteo's hourly response.

        Open-Meteo returns arrays; index 0 is the current hour.
        Values kept as raw floats — no rounding, no unit conversion.
        """
        hourly = data.get("hourly", {})
        cw     = data.get("current_weather", {})

        def _first(key: str):
            """Return first element of an hourly list, or None."""
            arr = hourly.get(key, [])
            return arr[0] if arr else None

        return {
            "temperature_2m"       : _first("temperature_2m"),
            "apparent_temperature" : _first("apparent_temperature"),
            "relative_humidity_2m" : _first("relative_humidity_2m"),
            "windspeed_10m"        : cw.get("windspeed"),
            "winddirection_10m"    : cw.get("winddirection"),
            "precipitation"        : _first("precipitation"),
            "weathercode"          : int(cw["weathercode"]) if cw.get("weathercode") is not None else None,
            "cloudcover"           : _first("cloudcover"),
            "visibility"           : _first("visibility"),
            "pressure_msl"         : _first("pressure_msl"),
            "observation_time"     : cw.get("time"),
        }

    # ------------------------------------------------------------------
    @staticmethod
    def _mock_response(
        location_name: str,
        latitude     : float,
        longitude    : float,
    ) -> tuple[str, str, dict]:
        """
        Generate a deterministic mock weather record for offline / CI use.

        The mock is seeded by the location name so values are stable across
        runs — important for testing schema compliance without network access.

        Returns:
            Tuple of (source_system_label, raw_json_string, parsed_dict).
        """
        seed = sum(ord(c) for c in location_name)
        rng  = random.Random(seed)

        mock_data = {
            "temperature_2m"       : round(rng.uniform(-8.0, 18.0), 2),
            "apparent_temperature" : round(rng.uniform(-14.0, 12.0), 2),
            "relative_humidity_2m" : round(rng.uniform(30.0, 95.0), 1),
            "windspeed_10m"        : round(rng.uniform(5.0, 65.0),  1),
            "winddirection_10m"    : round(rng.uniform(0.0, 359.9), 1),
            "precipitation"        : round(rng.uniform(0.0, 12.0),  2),
            "weathercode"          : rng.choice([0, 1, 2, 3, 45, 71, 73, 95]),
            "cloudcover"           : round(rng.uniform(0.0, 100.0), 1),
            "visibility"           : round(rng.uniform(200.0, 24000.0), 0),
            "pressure_msl"         : round(rng.uniform(680.0, 860.0), 1),
            "observation_time"     : datetime.now(timezone.utc).isoformat(),
        }

        raw_json = json.dumps({
            "_mock"      : True,
            "location"   : location_name,
            "latitude"   : latitude,
            "longitude"  : longitude,
            "mock_data"  : mock_data,
        })

        logger.debug(
            "WeatherIngester | Mock generated for %s | temp=%.1f°C",
            location_name, mock_data["temperature_2m"],
        )
        return "open-meteo-mock", raw_json, mock_data

    # ------------------------------------------------------------------
    def fetch_all_locations(
        self,
        locations : list[tuple],
        batch_id  : str,
    ) -> list[dict]:
        """
        Fetch weather for all configured locations in sequence.

        Args:
            locations : List of (name, lat, lon, alt) tuples.
            batch_id  : Current ingestion batch UUID.

        Returns:
            List of raw weather record dicts.
        """
        records = []
        for name, lat, lon, alt in locations:
            record = self.fetch_location(name, lat, lon, alt, batch_id)
            records.append(record)
            time.sleep(0.15)   # Polite rate-limiting toward free API
        return records


# ══════════════════════════════════════════════════════════════════════════════
#  DELTA TABLE WRITER
#  Handles schema-enforced, append-only writes to local Delta Tables.
# ══════════════════════════════════════════════════════════════════════════════

class DeltaWriter:
    """
    Writes raw records to Delta Tables using append-only semantics.

    Design:
      - Validates records against the schema before writing.
      - Always uses 'append' mode — Bronze is immutable history.
      - Creates the table on first write; subsequent writes append.
      - Logs write statistics (rows, path, version after write).
    """

    @staticmethod
    def write(
        records   : list[dict],
        path      : str,
        schema    : pa.Schema,
        source    : str = "unknown",
    ) -> None:
        """
        Persist a list of raw record dicts to a Delta Table.

        Args:
            records : List of raw record dicts.
            path    : Filesystem path to the Delta Table directory.
            schema  : PyArrow schema for type enforcement.
            source  : Label for log messages (e.g. "weather", "gps").

        Raises:
            ValueError  : If records list is empty.
            Exception   : Re-raises any Delta write failure after logging.
        """
        if not records:
            logger.warning("DeltaWriter | %s | No records to write — skipping.", source)
            return

        os.makedirs(path, exist_ok=True)

        try:
            # ── Build PyArrow Table with strict schema ────────────────────
            df  = pd.DataFrame(records)

            # Cast each column to its declared schema type
            # (prevents pandas auto-inferring wrong dtypes)
            arrays = []
            for i, pyarrow_field in enumerate(schema):
                col_name = pyarrow_field.name
                if col_name not in df.columns:
                    # If a column is missing entirely, fill with nulls
                    arrays.append(pa.array(
                        [None] * len(df), type=pyarrow_field.type
                    ))
                    logger.warning(
                        "DeltaWriter | %s | Column '%s' missing — filled with nulls.",
                        source, col_name,
                    )
                else:
                    try:
                        arrays.append(
                            pa.array(df[col_name].tolist(), type=pyarrow_field.type)
                        )
                    except (pa.ArrowInvalid, pa.ArrowTypeError) as cast_err:
                        logger.error(
                            "DeltaWriter | %s | Type cast failed for '%s': %s",
                            source, col_name, cast_err,
                        )
                        raise

            table = pa.Table.from_arrays(arrays, schema=schema)

            # ── Write to Delta Table (append-only) ────────────────────────
            write_deltalake(
                path,
                table,
                mode        = "append",
                schema_mode = "merge",   # Accept schema evolution within bounds
            )

            # ── Log post-write stats ──────────────────────────────────────
            dt      = DeltaTable(path)
            version = dt.version()
            logger.info(
                "DeltaWriter | ✔ %s | %d rows → %s | Delta version=%d",
                source, len(records), path, version,
            )

        except Exception as exc:
            logger.error(
                "DeltaWriter | ✘ %s | Write failed: %s", source, exc, exc_info=True
            )
            raise


# ══════════════════════════════════════════════════════════════════════════════
#  BRONZE INGESTION PIPELINE
#  Orchestrates weather + GPS ingestion in a single, timed batch.
# ══════════════════════════════════════════════════════════════════════════════

class BronzeIngestionPipeline:
    """
    Top-level orchestrator for one Bronze ingestion cycle.

    Each call to `run()` constitutes one 'batch':
      1. Generates a unique batch_id (UUID).
      2. Fetches weather from Open-Meteo (or mock) for all Garhwal locations.
      3. Generates GPS pings from TrekkerSimulator for all groups.
      4. Writes both datasets to their respective Delta Tables.
      5. Returns a summary dict for monitoring / alerting downstream.

    No transformation, enrichment, or joining occurs here.
    """

    def __init__(
        self,
        weather_ingester   : WeatherIngester,
        trekker_simulator  : TrekkerSimulator,
        delta_writer       : DeltaWriter,
        weather_delta_path : str = WEATHER_DELTA_PATH,
        gps_delta_path     : str = GPS_DELTA_PATH,
        locations          : list[tuple] = GARHWAL_LOCATIONS,
    ) -> None:
        self._weather    = weather_ingester
        self._simulator  = trekker_simulator
        self._writer     = delta_writer
        self._weather_p  = weather_delta_path
        self._gps_p      = gps_delta_path
        self._locations  = locations
        logger.info("BronzeIngestionPipeline | Ready.")

    # ------------------------------------------------------------------
    def run(self) -> dict:
        """
        Execute one full ingestion batch.

        Returns:
            Summary dict with counts, batch_id, duration, and any errors.
        """
        batch_id   = str(uuid.uuid4())
        started_at = datetime.now(timezone.utc)
        logger.info(
            "━" * 70
            + f"\nBronzeIngestionPipeline | START | batch_id={batch_id}"
        )

        summary = {
            "batch_id"        : batch_id,
            "started_at"      : started_at.isoformat(),
            "weather_records" : 0,
            "gps_records"     : 0,
            "errors"          : [],
        }

        # ── 1. Weather Ingestion ─────────────────────────────────────────────
        try:
            logger.info("BronzeIngestionPipeline | Phase 1 — Weather Fetch")
            weather_records = self._weather.fetch_all_locations(
                self._locations, batch_id
            )
            self._writer.write(
                records = weather_records,
                path    = self._weather_p,
                schema  = WEATHER_RAW_SCHEMA,
                source  = "weather",
            )
            summary["weather_records"] = len(weather_records)
        except Exception as exc:
            err_msg = f"Weather phase failed: {exc}"
            logger.error("BronzeIngestionPipeline | ✘ %s", err_msg)
            summary["errors"].append(err_msg)

        # ── 2. GPS Ingestion ─────────────────────────────────────────────────
        try:
            logger.info("BronzeIngestionPipeline | Phase 2 — GPS Ping Simulation")
            gps_records = self._simulator.generate_all_pings(batch_id)
            self._writer.write(
                records = gps_records,
                path    = self._gps_p,
                schema  = GPS_RAW_SCHEMA,
                source  = "gps",
            )
            summary["gps_records"] = len(gps_records)
        except Exception as exc:
            err_msg = f"GPS phase failed: {exc}"
            logger.error("BronzeIngestionPipeline | ✘ %s", err_msg)
            summary["errors"].append(err_msg)

        # ── 3. Summary ───────────────────────────────────────────────────────
        ended_at               = datetime.now(timezone.utc)
        duration_s             = (ended_at - started_at).total_seconds()
        summary["ended_at"]    = ended_at.isoformat()
        summary["duration_s"]  = round(duration_s, 3)
        summary["status"]      = "PARTIAL_FAILURE" if summary["errors"] else "SUCCESS"

        logger.info(
            "BronzeIngestionPipeline | %s | weather=%d | gps=%d | %.2fs\n"
            + "━" * 70,
            summary["status"],
            summary["weather_records"],
            summary["gps_records"],
            duration_s,
        )
        return summary


# ══════════════════════════════════════════════════════════════════════════════
#  DELTA TABLE INSPECTOR
#  Utility class for verifying ingested data — not part of the pipeline itself.
# ══════════════════════════════════════════════════════════════════════════════

class BronzeTableInspector:
    """
    Read-only utility to inspect Delta Tables after ingestion.

    Used for validation, debugging, and logging table statistics.
    Not part of the production ingestion flow.
    """

    @staticmethod
    def print_summary(path: str, label: str, n_rows: int = 5) -> None:
        """
        Print table metadata and a data sample to stdout.

        Args:
            path   : Delta Table path.
            label  : Human label for the output header.
            n_rows : Number of sample rows to print.
        """
        try:
            dt      = DeltaTable(path)
            version = dt.version()
            history = dt.history()
            df      = dt.to_pandas()

            print(f"\n{'═'*70}")
            print(f"  Bronze Table : {label}")
            print(f"  Path         : {path}")
            print(f"  Delta Version: {version}")
            print(f"  Total Rows   : {len(df):,}")
            print(f"  Columns      : {list(df.columns)}")
            print(f"  Commits      : {len(history)}")
            print(f"{'─'*70}")
            print(df.head(n_rows).to_string(index=False))
            print(f"{'═'*70}\n")
        except Exception as exc:
            logger.error("BronzeTableInspector | Cannot read %s: %s", path, exc)


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN ENTRY POINT
#  Runs N ingestion cycles to simulate periodic data collection.
# ══════════════════════════════════════════════════════════════════════════════

def main(n_cycles: int = 3, cycle_interval_sec: float = 2.0) -> None:
    """
    Run the Bronze ingestion pipeline for N simulated collection cycles.

    Args:
        n_cycles           : Number of ingestion batches to run.
        cycle_interval_sec : Pause between batches (simulates periodic fetch).
    """
    logger.info("=" * 70)
    logger.info("  HIMALAYAN TREKKING SAFETY MONITOR — BRONZE LAYER STARTUP")
    logger.info("  Cycles: %d | Interval: %.1fs", n_cycles, cycle_interval_sec)
    logger.info("=" * 70)

    # ── Wire up components ───────────────────────────────────────────────────
    weather_ingester  = WeatherIngester(timeout_sec=8)
    trekker_simulator = TrekkerSimulator(groups=TREKKER_GROUPS, random_seed=42)
    delta_writer      = DeltaWriter()

    pipeline = BronzeIngestionPipeline(
        weather_ingester   = weather_ingester,
        trekker_simulator  = trekker_simulator,
        delta_writer       = delta_writer,
        weather_delta_path = WEATHER_DELTA_PATH,
        gps_delta_path     = GPS_DELTA_PATH,
        locations          = GARHWAL_LOCATIONS,
    )

    # ── Run ingestion cycles ─────────────────────────────────────────────────
    all_summaries: list[dict] = []
    for cycle in range(1, n_cycles + 1):
        logger.info("Cycle %d / %d", cycle, n_cycles)
        summary = pipeline.run()
        all_summaries.append(summary)
        if cycle < n_cycles:
            time.sleep(cycle_interval_sec)

    # ── Final statistics ─────────────────────────────────────────────────────
    total_weather = sum(s["weather_records"] for s in all_summaries)
    total_gps     = sum(s["gps_records"]     for s in all_summaries)
    total_errors  = sum(len(s["errors"])     for s in all_summaries)

    logger.info(
        "\nBronze Ingestion Complete | Cycles=%d | Weather=%d | GPS=%d | Errors=%d",
        n_cycles, total_weather, total_gps, total_errors,
    )

    # ── Inspect tables post-ingestion ─────────────────────────────────────────
    inspector = BronzeTableInspector()
    inspector.print_summary(WEATHER_DELTA_PATH, "Weather (Garhwal Himalayas)", n_rows=3)
    inspector.print_summary(GPS_DELTA_PATH,     "GPS Pings (Trekker Groups)",  n_rows=5)

    # ── Dump batch summaries as JSON ─────────────────────────────────────────
    summary_path = "./data/bronze/ingestion_run_summary.json"
    os.makedirs(os.path.dirname(summary_path), exist_ok=True)
    with open(summary_path, "w") as fh:
        json.dump(all_summaries, fh, indent=2)
    logger.info("Batch summaries saved → %s", summary_path)


# ══════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    main(n_cycles=3, cycle_interval_sec=1.5)
