"""
tabs/tab4_admin.py
==================
Tab 4 — Admin & Logs  · Production v1.0.0

Production changes
------------------
- Log file search uses PROJECT_ROOT-relative paths (no hardcoded /home/claude)
- All metadata calls wrapped in try/except — never crash on missing tables
- Schema validation result displayed with REQUIRED_SILVER_COLUMNS check
- Cache management panel: cache stats + one-click clear per cache type
- Caching strategy explainer section for onboarding
- Empty-DataFrame guard on every render function
- Download button for schema as CSV
- Session state clear confirms with rerun

State keys managed
------------------
  admin_table_view : str — "Silver" | "Bronze GPS" | "Bronze Weather"
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from src.data_engine import (
    APP_VERSION,
    BRONZE_GPS_PATH,
    BRONZE_WEATHER_PATH,
    LIVE_N_RECORDS,
    REQUIRED_SILVER_COLUMNS,
    SILVER_PATH,
    _DATA_ROOT,
    get_bronze_metadata,
    get_silver_metadata,
    load_bronze_gps,
    load_bronze_weather,
    system_health,
    validate_silver_schema,
)
from src.utils import SAFETY_COLOURS

logger = logging.getLogger(__name__)

# Locate log files relative to project root (not hardcoded)
_APP_DIR      = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_PROJECT_ROOT = os.path.dirname(_APP_DIR)
_LOG_CANDIDATES = [
    os.path.join(_PROJECT_ROOT, "silver_etl.log"),
    os.path.join(_PROJECT_ROOT, "bronze_ingestion.log"),
    os.path.join(_APP_DIR,      "silver_etl.log"),
    os.path.join(_APP_DIR,      "bronze_ingestion.log"),
]


# ─────────────────────────────────────────────────────────────────────────────
# SESSION STATE
# ─────────────────────────────────────────────────────────────────────────────

def _init_state() -> None:
    if "admin_table_view" not in st.session_state:
        st.session_state["admin_table_view"] = "Silver"


# ─────────────────────────────────────────────────────────────────────────────
# MAIN RENDER
# ─────────────────────────────────────────────────────────────────────────────

def render(silver_df: pd.DataFrame) -> None:
    """Render the Admin & System Logs tab."""
    _init_state()

    st.markdown("### 🛠️ Admin & System Logs")

    # ── Health strip ──────────────────────────────────────────────────────────
    _render_health_strip()
    st.divider()

    # ── Schema validation ──────────────────────────────────────────────────────
    _render_schema_validation(silver_df)
    st.divider()

    # ── Metadata + schema columns ─────────────────────────────────────────────
    meta_col, schema_col = st.columns([1, 1], gap="medium")
    with meta_col:
        _render_delta_metadata()
    with schema_col:
        _render_silver_schema(silver_df)

    st.divider()

    # ── File listing ──────────────────────────────────────────────────────────
    _render_file_listing()
    st.divider()

    # ── Cache management ──────────────────────────────────────────────────────
    _render_cache_management()
    st.divider()

    # ── Raw table explorer ────────────────────────────────────────────────────
    _render_table_explorer(silver_df)
    st.divider()

    # ── ETL logs ──────────────────────────────────────────────────────────────
    _render_log_viewer()
    st.divider()

    # ── Session state ─────────────────────────────────────────────────────────
    _render_session_state()

    # ── Environment info ──────────────────────────────────────────────────────
    st.divider()
    _render_environment_info()


# ─────────────────────────────────────────────────────────────────────────────
# HEALTH STRIP
# ─────────────────────────────────────────────────────────────────────────────

def _render_health_strip() -> None:
    """Traffic-light health cards for all three Delta Tables."""
    st.markdown("#### 🔍 System Health")

    try:
        health = system_health()
    except Exception as exc:
        st.error(f"Health check failed: {exc}")
        return

    cols = st.columns(len(health))
    for col, (name, info) in zip(cols, health.items()):
        status = info.get("status", "❓")
        is_ok  = "OK" in status
        colour = SAFETY_COLOURS["Safe"] if is_ok else SAFETY_COLOURS["Critical"]

        with col:
            st.markdown(
                f"<div style='border:1px solid {colour};border-top:3px solid {colour};"
                f"background:#161B22;padding:14px;border-radius:4px;text-align:center;'>"
                f"<div style='font-size:22px;margin-bottom:4px;'>{status}</div>"
                f"<div style='font-family:monospace;font-size:11px;font-weight:700;"
                f"color:#E6EDF3;margin-bottom:8px;'>{name}</div>"
                f"<div style='font-family:monospace;font-size:9px;color:#8B949E;"
                f"line-height:1.8;'>"
                f"{'v' + str(info.get('version','?')) + ' · ' + str(info.get('files','?')) + ' files' if is_ok else info.get('error','')[:45]}"
                f"</div>"
                f"<div style='font-size:8px;color:#30363D;margin-top:4px;"
                f"word-break:break-all;'>{os.path.basename(info.get('path',''))}</div>"
                f"</div>",
                unsafe_allow_html=True,
            )


# ─────────────────────────────────────────────────────────────────────────────
# SCHEMA VALIDATION PANEL
# ─────────────────────────────────────────────────────────────────────────────

def _render_schema_validation(silver_df: pd.DataFrame) -> None:
    """Run and display the Silver schema validation result."""
    st.markdown("#### ✅ Silver Schema Validation")

    ok, missing = validate_silver_schema(silver_df)

    if ok:
        st.success(
            f"All **{len(REQUIRED_SILVER_COLUMNS)}** required Silver columns "
            f"present in the loaded DataFrame  ({len(silver_df.columns)} total columns)."
        )
    else:
        st.error(
            f"**Schema validation FAILED** — {len(missing)} column(s) missing:\n\n"
            + "\n".join(f"- `{c}`" for c in missing)
        )
        st.info(
            "Re-run `himalayan_silver_etl.py` to regenerate the Silver table "
            "with the correct schema."
        )


# ─────────────────────────────────────────────────────────────────────────────
# DELTA METADATA
# ─────────────────────────────────────────────────────────────────────────────

def _render_delta_metadata() -> None:
    """Show version, commit history, and file counts per table."""
    st.markdown("#### 📦 Delta Table Metadata")

    try:
        silver_meta = get_silver_metadata()
        bronze_meta = get_bronze_metadata()
    except Exception as exc:
        st.error(f"Metadata load failed: {exc}")
        return

    all_meta = {
        "Silver / trekker_status": silver_meta,
        "Bronze / gps"           : bronze_meta.get("GPS", {}),
        "Bronze / weather"       : bronze_meta.get("Weather", {}),
    }

    for table_name, meta in all_meta.items():
        if "error" in meta:
            with st.expander(f"**{table_name}** — ❌ Error", expanded=False):
                st.error(meta["error"])
            continue

        with st.expander(
            f"**{table_name}** — "
            f"v{meta.get('version','?')} · {meta.get('row_count','?')} rows",
            expanded=False,
        ):
            c1, c2, c3 = st.columns(3)
            c1.metric("Version",  meta.get("version", "N/A"))
            c2.metric("Rows",     meta.get("row_count", "N/A"))
            c3.metric("Files",    len(meta.get("files", [])))

            history = meta.get("history", [])
            if history:
                st.markdown("**Commit History**")
                rows = []
                for h in sorted(history, key=lambda x: x.get("version", 0)):
                    ts = h.get("timestamp", 0)
                    dt = (
                        datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
                        .strftime("%Y-%m-%d %H:%M:%S UTC")
                        if ts else "unknown"
                    )
                    rows.append({
                        "Version"  : f"v{h.get('version','?')}",
                        "Committed": dt,
                        "Operation": h.get("operation", "WRITE"),
                    })
                st.dataframe(
                    pd.DataFrame(rows),
                    use_container_width=True,
                    hide_index=True,
                )


# ─────────────────────────────────────────────────────────────────────────────
# SILVER SCHEMA VIEWER
# ─────────────────────────────────────────────────────────────────────────────

def _render_silver_schema(silver_df: pd.DataFrame) -> None:
    """Display per-column dtype, null count, and sample value."""
    st.markdown(f"#### 📋 Silver Schema  ({len(silver_df.columns)} columns)")

    if silver_df.empty:
        st.warning("No Silver data loaded — schema cannot be displayed.")
        return

    rows = []
    for col in silver_df.columns:
        dtype = str(silver_df[col].dtype)
        nulls = int(silver_df[col].isna().sum())
        pct   = round(nulls / len(silver_df) * 100, 1) if len(silver_df) else 0.0
        first = silver_df[col].dropna()
        sample = str(first.iloc[0])[:40] if not first.empty else "—"
        required = "✓" if col in REQUIRED_SILVER_COLUMNS else ""
        rows.append({
            "Column"   : col,
            "Dtype"    : dtype,
            "Nulls"    : nulls,
            "Null %"   : f"{pct}%",
            "Required" : required,
            "Sample"   : sample,
        })

    schema_df = pd.DataFrame(rows)
    st.dataframe(
        schema_df,
        use_container_width=True,
        height=400,
        hide_index=True,
        column_config={
            "Nulls"    : st.column_config.NumberColumn("Nulls", format="%d"),
            "Required" : st.column_config.TextColumn("Req", width="small"),
        },
    )

    csv = schema_df.to_csv(index=False).encode("utf-8")
    st.download_button(
        "⬇️ Download schema as CSV",
        data      = csv,
        file_name = "silver_schema.csv",
        mime      = "text/csv",
    )


# ─────────────────────────────────────────────────────────────────────────────
# FILE LISTING
# ─────────────────────────────────────────────────────────────────────────────

def _render_file_listing() -> None:
    """List Parquet files backing each Delta Table."""
    st.markdown("#### 🗂️ Delta Table Parquet Files")

    try:
        silver_meta = get_silver_metadata()
        bronze_meta = get_bronze_metadata()
    except Exception as exc:
        st.error(f"File listing failed: {exc}")
        return

    tables = {
        "Silver"         : silver_meta.get("files", []),
        "Bronze GPS"     : bronze_meta.get("GPS", {}).get("files", []),
        "Bronze Weather" : bronze_meta.get("Weather", {}).get("files", []),
    }

    cols = st.columns(3)
    for col, (name, files) in zip(cols, tables.items()):
        with col:
            st.markdown(
                f"**{name}** &nbsp; "
                f"<span style='color:#8B949E;font-size:10px;'>"
                f"{len(files)} file{'s' if len(files) != 1 else ''}</span>",
                unsafe_allow_html=True,
            )
            if files:
                for f in files:
                    fname = os.path.basename(f)
                    st.markdown(
                        f"<div style='font-family:monospace;font-size:9px;"
                        f"color:#8B949E;background:#161B22;padding:3px 6px;"
                        f"margin:2px 0;border-left:2px solid #30363D;"
                        f"white-space:nowrap;overflow:hidden;"
                        f"text-overflow:ellipsis;' title='{fname}'>"
                        f"{fname}</div>",
                        unsafe_allow_html=True,
                    )
            else:
                st.caption("No files found.")


# ─────────────────────────────────────────────────────────────────────────────
# CACHE MANAGEMENT
# ─────────────────────────────────────────────────────────────────────────────

def _render_cache_management() -> None:
    """Display caching strategy and provide one-click cache clearing."""
    st.markdown("#### ⚡ Cache Management")

    st.markdown(
        """
        | Cache Type | Decorator | TTL | Scope | Used For |
        |---|---|---|---|---|
        | Connection pool | `@st.cache_resource` | Forever | Per process | DeltaTable objects |
        | Silver data | `@st.cache_data` | 60 s | Per session | Full Silver DataFrame |
        | Silver live | `@st.cache_data` | 60 s | Per session | Pruned live map data |
        | Bronze data | `@st.cache_data` | 300 s | Per session | Bronze GPS / Weather |
        | Gold aggs | `@st.cache_data` | 60 s | Per session | Risk trend, group summary |
        """
    )

    col1, col2 = st.columns(2)
    with col1:
        if st.button(
            "🗑️ Clear Data Cache  (force reload from Delta)",
            use_container_width=True,
            type="secondary",
            help=(
                f"Clears all @st.cache_data entries. "
                f"Silver will re-read from Delta on next interaction. "
                f"Live tab shows latest {LIVE_N_RECORDS} records."
            ),
        ):
            st.cache_data.clear()
            st.success("✓ Data cache cleared — all tables will reload from Delta.")

    with col2:
        if st.button(
            "🔌 Clear Resource Cache  (reset connections)",
            use_container_width=True,
            type="secondary",
            help="Clears @st.cache_resource. DeltaTable connections will be re-opened.",
        ):
            st.cache_resource.clear()
            st.success("✓ Resource cache cleared — Delta connections will be re-opened.")


# ─────────────────────────────────────────────────────────────────────────────
# RAW TABLE EXPLORER
# ─────────────────────────────────────────────────────────────────────────────

def _render_table_explorer(silver_df: pd.DataFrame) -> None:
    """Searchable, sortable raw table viewer with CSV download."""
    st.markdown("#### 🔬 Raw Table Explorer")

    options      = ["Silver", "Bronze GPS", "Bronze Weather"]
    current      = st.session_state["admin_table_view"]
    current_idx  = options.index(current) if current in options else 0

    table_choice = st.selectbox(
        "**Select table**",
        options     = options,
        index       = current_idx,
        key         = "_admin_tbl_sel",
    )
    st.session_state["admin_table_view"] = table_choice

    with st.spinner(f"Loading {table_choice}…"):
        if table_choice == "Silver":
            df = silver_df
        elif table_choice == "Bronze GPS":
            df = load_bronze_gps()
        else:
            df = load_bronze_weather()

    if df.empty:
        st.warning(f"No data found for {table_choice}. Run the ETL pipeline first.")
        return

    # ── Filters ───────────────────────────────────────────────────────────────
    f1, f2 = st.columns(2)
    with f1:
        search = st.text_input(
            "🔍 Search (any column contains)",
            key   = "_admin_search",
            placeholder = "e.g. GRP-ALPHA, Critical, Kedarnath",
        )
    with f2:
        sort_by = st.selectbox(
            "Sort by",
            options = df.columns.tolist(),
            index   = 0,
            key     = "_admin_sort",
        )

    # Apply search
    if search:
        mask = df.astype(str).apply(
            lambda col: col.str.contains(search, case=False, na=False)
        ).any(axis=1)
        df = df[mask]

    if df.empty:
        st.info(f'No rows match "{search}".')
        return

    try:
        df = df.sort_values(sort_by)
    except Exception:
        pass

    # Hide heavy columns
    hide = {
        "api_response_raw", "api_response_json",
        "dedup_key", "silver_record_id", "silver_processing_id",
        "source_gps_ingestion_id", "source_weather_ingestion_id",
    }
    display_df = df[[c for c in df.columns if c not in hide]]

    st.caption(f"{len(display_df):,} rows × {len(display_df.columns)} columns")
    st.dataframe(
        display_df,
        use_container_width = True,
        height              = 380,
        hide_index          = True,
    )

    csv = display_df.to_csv(index=False).encode("utf-8")
    fname = f"{table_choice.lower().replace(' ', '_')}_export.csv"
    st.download_button(
        label     = f"⬇️ Download {table_choice} as CSV",
        data      = csv,
        file_name = fname,
        mime      = "text/csv",
    )


# ─────────────────────────────────────────────────────────────────────────────
# ETL LOG VIEWER
# ─────────────────────────────────────────────────────────────────────────────

def _render_log_viewer() -> None:
    """Display ETL log files from the project root, with synthetic fallback."""
    st.markdown("#### 📟 ETL Pipeline Logs")

    found_logs: list[tuple[str, str]] = []
    for path in _LOG_CANDIDATES:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    content = f.read()
                found_logs.append((os.path.basename(path), content))
            except Exception as exc:
                logger.warning("Could not read log %s: %s", path, exc)

    if not found_logs:
        st.info(
            "No ETL log files found. Run `himalayan_bronze_ingestion.py` "
            "and `himalayan_silver_etl.py` to generate logs. "
            "Showing reconstructed demo log below:"
        )
        _render_synthetic_log()
        return

    tab_labels   = [label for label, _ in found_logs]
    tab_contents = [content for _, content in found_logs]

    log_tabs = st.tabs(tab_labels)
    for tab, content in zip(log_tabs, tab_contents):
        with tab:
            lines = content.strip().split("\n")
            n_lines = len(lines)
            st.caption(f"{n_lines:,} total lines — showing last 200")
            _render_log_lines(lines[-200:])


def _render_synthetic_log() -> None:
    """Reconstructed demo log based on known pipeline execution."""
    entries = [
        ("INFO",    "Python 3.12 | Silver ETL pipeline starting…"),
        ("INFO",    "SilverETLPipeline | Initialised | processing_id=86c5b882"),
        ("INFO",    "─── STAGE 1: EXTRACT ────────────────────────────────────"),
        ("INFO",    "BronzeExtractor | GPS: 15 rows (v2) | Weather: 21 rows (v2)"),
        ("INFO",    "─── STAGE 2: TRANSFORM ──────────────────────────────────"),
        ("INFO",    "SilverTransformer | Dedup complete | kept=15 | removed=0"),
        ("WARNING", "DQ flags | OOB=0 | Noisy=0 | BattLow=0 | SigWeak=6 | Resting=1"),
        ("INFO",    "SilverTransformer | Weather reference: 7 unique stations"),
        ("INFO",    "SilverTransformer | ✔ 15 Silver rows | Critical=6 | Warning=3 | Safe=6"),
        ("INFO",    "─── STAGE 3: VALIDATE ────────────────────────────────────"),
        ("INFO",    "SilverValidator | ✔ V1 — is_critical flag consistency"),
        ("INFO",    "SilverValidator | ✔ V2 — safety_level / is_critical alignment"),
        ("INFO",    "SilverValidator | ✔ V3 — dedup_key uniqueness"),
        ("INFO",    "SilverValidator | ✔ V4 — all Silver schema columns present"),
        ("INFO",    "SilverValidator | ✔ V5 — no nulls in non-nullable columns"),
        ("INFO",    "SilverValidator | ✔ V6 — risk_score arithmetic consistency"),
        ("INFO",    "─── STAGE 4: LOAD ────────────────────────────────────────"),
        ("INFO",    "SilverWriter | ✔ Wrote 15 rows → data/silver/trekker_status (v0)"),
        ("INFO",    "COMPLETE | Duration: 0.174s | Validation: PASSED"),
    ]
    lines = [f"2026-05-05T10:37:21 | {lvl:<8} | {msg}" for lvl, msg in entries]
    _render_log_lines(lines)


def _render_log_lines(lines: list[str]) -> None:
    """Render log lines with colour-coded severity."""
    colour_map = {
        "INFO"    : "#58A6FF",
        "WARNING" : "#E3B341",
        "ERROR"   : "#E5534B",
        "CRITICAL": "#E5534B",
        "DEBUG"   : "#8B949E",
    }
    html_lines = []
    for line in lines:
        colour = "#8B949E"
        for lvl, col in colour_map.items():
            if lvl in line:
                colour = col
                break
        escaped = (
            line.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
        )
        html_lines.append(
            f'<div style="color:{colour};padding:1px 0;'
            f'border-bottom:1px solid rgba(255,255,255,0.03);">'
            f'{escaped}</div>'
        )

    st.markdown(
        '<div style="font-family:JetBrains Mono,monospace;font-size:10px;'
        'background:#0D1117;padding:16px;border:1px solid #30363D;'
        'max-height:300px;overflow-y:auto;line-height:1.7;">'
        + "".join(html_lines)
        + "</div>",
        unsafe_allow_html=True,
    )


# ─────────────────────────────────────────────────────────────────────────────
# SESSION STATE INSPECTOR
# ─────────────────────────────────────────────────────────────────────────────

def _render_session_state() -> None:
    """Display all current session state keys with type and value."""
    st.markdown("#### 🔑 Session State Inspector")

    items = {
        k: v for k, v in st.session_state.items()
        if not k.startswith("_")
        and not k.startswith("FormSubmitter")
    }

    if not items:
        st.info("No session state keys set yet.")
        return

    rows = []
    for key, val in sorted(items.items()):
        val_str = str(val)
        if len(val_str) > 80:
            val_str = val_str[:77] + "…"
        rows.append({"Key": key, "Type": type(val).__name__, "Value": val_str})

    st.dataframe(
        pd.DataFrame(rows),
        use_container_width = True,
        hide_index          = True,
        height              = min(40 + 35 * len(rows), 400),
    )

    if st.button("🗑️ Clear All Session State", type="secondary"):
        for k in list(st.session_state.keys()):
            del st.session_state[k]
        st.rerun()


# ─────────────────────────────────────────────────────────────────────────────
# ENVIRONMENT INFO
# ─────────────────────────────────────────────────────────────────────────────

def _render_environment_info() -> None:
    """Display resolved paths and runtime environment for debugging."""
    st.markdown("#### 🌐 Environment & Resolved Paths")

    with st.expander("Show environment details", expanded=False):
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("**Runtime**")
            st.code(
                f"Python     : {sys.version.split()[0]}\n"
                f"App version: {APP_VERSION}\n"
                f"Live N     : {LIVE_N_RECORDS} records (map pruning)\n"
                f"Data root  : {_DATA_ROOT}",
                language="text",
            )
        with c2:
            st.markdown("**Delta Table Paths**")
            st.code(
                f"Silver  : {SILVER_PATH}\n"
                f"Bronze GPS: {BRONZE_GPS_PATH}\n"
                f"Bronze WX : {BRONZE_WEATHER_PATH}",
                language="text",
            )

        st.markdown("**Override data path**")
        st.code(
            "# Windows\nset HIMALAYAN_DATA_ROOT=C:\\path\\to\\data\n\n"
            "# Mac / Linux\nexport HIMALAYAN_DATA_ROOT=/path/to/data",
            language="bash",
        )
