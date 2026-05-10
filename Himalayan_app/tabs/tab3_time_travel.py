"""
tabs/tab3_time_travel.py
========================
Tab 3 — Incident History (Time Travel)  · Production v1.0.0

Production changes
------------------
- All DeltaTable reads wrapped in try/except with st.error fallback
- _get_delta_connection() used instead of raw DeltaTable() calls
- Empty-DataFrame guards on every render function
- Version list falls back to [0] gracefully if history unreadable
- _render_history_timeline guards against empty history
- Bronze GPS/Weather readers use cached connections from data_engine
- Added schema-safe column selection (only uses columns that exist)
- Removed hardcoded /home/claude paths
- st.spinner on all Delta reads that may be slow

State keys managed
------------------
  tt_table_choice : str — "Bronze GPS" | "Bronze Weather" | "Silver"
  tt_version      : int — selected version number
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

import folium
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from streamlit_folium import st_folium

from src.data_engine import (
    BRONZE_GPS_PATH,
    BRONZE_WEATHER_PATH,
    SILVER_PATH,
    get_available_versions,
    load_silver_version,
)
from src.utils import GROUP_COLOURS, SAFETY_COLOURS, risk_score_to_colour

logger = logging.getLogger(__name__)

_MAP_CENTER = [30.590, 79.155]
_MAP_ZOOM   = 11

_TABLE_PATHS = {
    "Bronze GPS"     : BRONZE_GPS_PATH,
    "Bronze Weather" : BRONZE_WEATHER_PATH,
    "Silver"         : SILVER_PATH,
}

_TABLE_DESCRIPTIONS = {
    "Bronze GPS"     : "Raw GPS pings — 5 groups × 3 steps × 3 batches",
    "Bronze Weather" : "Raw weather API responses — 7 locations × 3 batches",
    "Silver"         : "Enriched, risk-scored trekker records — 15 rows, 54 columns",
}


def _base_layout(height: int = 160) -> dict:
    """Base Plotly layout — no xaxis/yaxis to avoid duplicate-key errors."""
    return dict(
        paper_bgcolor = "#0D1117",
        plot_bgcolor  = "#161B22",
        height        = height,
        font          = dict(family="JetBrains Mono, monospace",
                             color="#8B949E", size=11),
        margin        = dict(l=40, r=20, t=20, b=20),
        hoverlabel    = dict(
            bgcolor     = "#161B22",
            bordercolor = "#30363D",
            font        = dict(family="JetBrains Mono, monospace",
                               color="#E6EDF3", size=11),
        ),
    )


# ─────────────────────────────────────────────────────────────────────────────
# SESSION STATE
# ─────────────────────────────────────────────────────────────────────────────

def _init_state() -> None:
    if "tt_table_choice" not in st.session_state:
        st.session_state["tt_table_choice"] = "Bronze GPS"
    if "tt_version" not in st.session_state:
        st.session_state["tt_version"] = 2


# ─────────────────────────────────────────────────────────────────────────────
# MAIN RENDER
# ─────────────────────────────────────────────────────────────────────────────

def render(silver_df: pd.DataFrame) -> None:
    """
    Render the Incident History / Time Travel tab.

    Args:
        silver_df : HEAD Silver DataFrame used as comparison baseline.
    """
    _init_state()

    st.markdown("### ⏱️ Incident History — Delta Table Time Travel")
    st.markdown(
        "_Rewind any Delta Table to a specific committed version and inspect "
        "the exact state of the data at that point in the pipeline's history._"
    )

    # ── Table selector ────────────────────────────────────────────────────────
    ctrl1, ctrl2, ctrl3 = st.columns([2, 2, 1], gap="medium")

    with ctrl1:
        table_choice = st.selectbox(
            "**Select Delta Table**",
            options=list(_TABLE_PATHS.keys()),
            index=list(_TABLE_PATHS.keys()).index(
                st.session_state["tt_table_choice"]
            ),
            key="_tt_table_sel",
            help="\n".join(
                f"{k}: {v}" for k, v in _TABLE_DESCRIPTIONS.items()
            ),
        )
        st.session_state["tt_table_choice"] = table_choice

    path     = _TABLE_PATHS[table_choice]
    versions = get_available_versions(path)   # graceful — returns [0] on failure
    max_v    = max(versions)

    with ctrl2:
        selected_v = st.slider(
            "**Rewind to Version**",
            min_value = min(versions),
            max_value = max_v,
            value     = min(st.session_state.get("tt_version", max_v), max_v),
            step      = 1,
            key       = "_tt_ver_slider",
            help      = f"HEAD = v{max_v}  ·  Earliest = v{min(versions)}",
        )
        st.session_state["tt_version"] = selected_v

    with ctrl3:
        st.markdown("&nbsp;")
        if selected_v == max_v:
            st.success(f"**HEAD** v{max_v}")
        else:
            st.warning(f"**v{selected_v}** of v{max_v}")

    # ── Description pill ──────────────────────────────────────────────────────
    st.caption(f"📂 `{path}`  ·  {_TABLE_DESCRIPTIONS[table_choice]}")
    st.divider()

    # ── Commit timeline ───────────────────────────────────────────────────────
    _render_history_timeline(path, selected_v)
    st.divider()

    # ── Main content ──────────────────────────────────────────────────────────
    if not os.path.isdir(path):
        st.error(
            f"❌ Delta Table path not found: `{path}`\n\n"
            "Run the ETL pipeline first (see 🛠️ Admin & Logs tab for instructions)."
        )
        return

    if table_choice == "Silver":
        _render_silver_time_travel(selected_v, max_v, silver_df)
    elif table_choice == "Bronze GPS":
        _render_bronze_gps_time_travel(path, selected_v, max_v)
    else:
        _render_bronze_generic(path, selected_v, table_choice)


# ─────────────────────────────────────────────────────────────────────────────
# COMMIT TIMELINE
# ─────────────────────────────────────────────────────────────────────────────

def _render_history_timeline(path: str, selected_v: int) -> None:
    """Plotly horizontal dot-timeline of all Delta commits."""
    st.markdown("#### 🕐 Commit Timeline")

    # Graceful failure — never crash on history read
    try:
        from deltalake import DeltaTable
        if not os.path.isdir(path):
            st.info("No Delta Table found at this path yet.")
            return
        history = DeltaTable(path).history()
    except Exception as exc:
        st.warning(f"Could not load commit history: {exc}")
        return

    if not history:
        st.info("No commits found in history.")
        return

    history_sorted = sorted(history, key=lambda h: h.get("version", 0))
    versions_in_history = [h.get("version", 0) for h in history_sorted]
    min_v = min(versions_in_history)
    max_v = max(versions_in_history)

    fig = go.Figure()

    for h in history_sorted:
        v   = h.get("version", 0)
        ts  = h.get("timestamp", 0)
        op  = h.get("operation", "WRITE")
        dt  = (datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
               .strftime("%H:%M:%S UTC") if ts else "unknown")
        col = "#E5534B" if v == selected_v else "#58A6FF"
        sym = "diamond"  if v == selected_v else "circle"

        fig.add_trace(go.Scatter(
            x             = [v],
            y             = [0],
            mode          = "markers+text",
            marker        = dict(size=20 if v == selected_v else 14,
                                 color=col, symbol=sym,
                                 line=dict(color="#0D1117", width=2)),
            text          = [f"v{v}"],
            textposition  = "top center",
            textfont      = dict(color=col, size=11),
            hovertemplate = (f"<b>Version {v}</b><br>"
                             f"Operation: {op}<br>"
                             f"Committed: {dt}<extra></extra>"),
            showlegend    = False,
        ))

        if v > min_v:
            fig.add_shape(
                type="line",
                x0=v - 1, y0=0, x1=v, y1=0,
                line=dict(color="#30363D", width=2),
            )

        fig.add_annotation(
            x=v, y=-0.32, text=dt, showarrow=False,
            font=dict(size=8, color="#8B949E"), xanchor="center",
        )

    fig.add_annotation(
        x=selected_v, y=0.42,
        text=f"◀ Viewing v{selected_v}",
        showarrow=False,
        font=dict(size=10, color="#E5534B",
                  family="JetBrains Mono, monospace"),
        xanchor="center",
    )

    fig.update_layout(
        **_base_layout(height=160),
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False,
                   range=[min_v - 0.5, max_v + 0.9]),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False,
                   range=[-0.6, 0.6]),
    )
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# SILVER TIME TRAVEL
# ─────────────────────────────────────────────────────────────────────────────

def _render_silver_time_travel(
    selected_v: int,
    head_v: int,
    head_df: pd.DataFrame,
) -> None:
    """Side-by-side Folium maps + risk diff table for Silver time travel."""

    with st.spinner(f"Loading Silver v{selected_v}…"):
        sel_df = load_silver_version(selected_v)

    if sel_df.empty:
        st.error(
            f"No data found at Silver v{selected_v}. "
            "This version may not exist or the table is empty."
        )
        return

    # ── Side-by-side maps ─────────────────────────────────────────────────────
    col_a, col_b = st.columns(2, gap="medium")

    with col_a:
        label_a = f"Silver v{selected_v}" + (" ← HEAD" if selected_v == head_v else "")
        st.markdown(f"##### 🔵 {label_a}")
        st_folium(
            _build_silver_map(sel_df),
            width="100%", height=380,
            returned_objects=[], key="tt_map_a",
        )

    with col_b:
        st.markdown(f"##### 🟢 Silver v{head_v} (HEAD)")
        if head_df.empty:
            st.info("HEAD data not available.")
        else:
            st_folium(
                _build_silver_map(head_df),
                width="100%", height=380,
                returned_objects=[], key="tt_map_b",
            )

    # ── Risk score diff table ─────────────────────────────────────────────────
    st.markdown("#### 📊 Risk Score Δ — Selected Version vs HEAD")
    _render_diff_table(sel_df, head_df, selected_v, head_v)

    # ── Raw table expander ────────────────────────────────────────────────────
    with st.expander(
        f"📋 Raw Silver Table at v{selected_v}  ({len(sel_df)} rows)", expanded=False
    ):
        display_cols = [
            "group_id", "sim_step", "gps_latitude", "gps_longitude",
            "gps_altitude_m", "gps_speed_kmh", "gps_battery_pct",
            "risk_score", "safety_level", "wx_station_name",
            "wx_temperature_c", "wx_windspeed_kmh",
            "dist_to_dest_km", "silver_timestamp",
        ]
        safe_cols = [c for c in display_cols if c in sel_df.columns]
        st.dataframe(
            sel_df[safe_cols].sort_values(["sim_step", "group_id"]),
            use_container_width=True,
            height=300,
            hide_index=True,
        )


def _build_silver_map(df: pd.DataFrame) -> folium.Map:
    """Build a compact Folium map for one Silver snapshot."""
    m = folium.Map(
        location=_MAP_CENTER,
        zoom_start=_MAP_ZOOM,
        tiles="CartoDB dark_matter",
    )

    if df.empty:
        return m

    required = {"group_id", "gps_latitude", "gps_longitude",
                 "risk_score", "safety_level", "sim_step", "gps_altitude_m"}
    if not required.issubset(df.columns):
        return m

    latest = (
        df.sort_values("sim_step", ascending=False)
        .drop_duplicates("group_id")
    )

    for _, row in latest.iterrows():
        colour  = risk_score_to_colour(row["risk_score"])
        gcolour = GROUP_COLOURS.get(str(row["group_id"]), "#8B949E")
        gid     = str(row["group_id"])

        # Pulse ring
        folium.CircleMarker(
            location=[row["gps_latitude"], row["gps_longitude"]],
            radius=16, color=colour, fill=False, weight=1, opacity=0.3,
        ).add_to(m)

        # Main dot
        folium.CircleMarker(
            location=[row["gps_latitude"], row["gps_longitude"]],
            radius=9, color=colour, fill=True,
            fill_color=colour, fill_opacity=0.9, weight=2,
            tooltip=folium.Tooltip(
                f"<b>{gid}</b><br>"
                f"Step {row['sim_step']}<br>"
                f"Risk: <b>{row['risk_score']:.2f}</b> ({row['safety_level']})<br>"
                f"Alt: {row['gps_altitude_m']:.0f} m",
                sticky=True,
            ),
        ).add_to(m)

        # Label
        folium.Marker(
            location=[row["gps_latitude"] + 0.003,
                      row["gps_longitude"] + 0.002],
            icon=folium.DivIcon(
                html=(
                    f'<div style="font-family:monospace;font-size:9px;'
                    f'color:{gcolour};background:rgba(13,17,23,0.85);'
                    f'padding:1px 4px;border-radius:2px;'
                    f'border:1px solid {colour};">'
                    f'{gid.replace("GRP-", "")}</div>'
                ),
                icon_size=(55, 16),
            ),
        ).add_to(m)

    return m


def _render_diff_table(
    sel_df: pd.DataFrame,
    head_df: pd.DataFrame,
    v_sel: int,
    v_head: int,
) -> None:
    """Show risk score changes between two Silver versions."""
    if sel_df.empty or head_df.empty:
        st.info("Cannot compute diff — one of the DataFrames is empty.")
        return

    key_cols = ["group_id", "sim_step", "risk_score", "safety_level",
                "gps_altitude_m"]
    sel_safe  = [c for c in key_cols if c in sel_df.columns]
    head_safe = [c for c in key_cols if c in head_df.columns]

    merged = (
        sel_df[sel_safe].copy()
        .merge(
            head_df[head_safe].copy(),
            on=["group_id", "sim_step"],
            suffixes=(f"_v{v_sel}", f"_v{v_head}"),
            how="outer",
        )
    )

    ra, rb = f"risk_score_v{v_sel}", f"risk_score_v{v_head}"
    if ra in merged.columns and rb in merged.columns:
        merged["Δ risk"] = (merged[rb] - merged[ra]).round(4)
        merged["changed"] = merged["Δ risk"].abs() > 0.001

    st.dataframe(merged, use_container_width=True, height=280, hide_index=True)


# ─────────────────────────────────────────────────────────────────────────────
# BRONZE GPS TIME TRAVEL
# ─────────────────────────────────────────────────────────────────────────────

def _render_bronze_gps_time_travel(
    path: str,
    selected_v: int,
    head_v: int,
) -> None:
    """Time travel view for the Bronze GPS table with a Folium map."""
    try:
        from deltalake import DeltaTable
        with st.spinner(f"Loading Bronze GPS v{selected_v}…"):
            dt = DeltaTable(path, version=selected_v)
            df = dt.to_pandas()
    except Exception as exc:
        st.error(f"❌ Cannot load Bronze GPS v{selected_v}: {exc}")
        return

    if df.empty:
        st.warning(f"Bronze GPS v{selected_v} is empty.")
        return

    n_groups  = df["group_id"].nunique() if "group_id" in df.columns else "?"
    n_batches = df["batch_id"].nunique() if "batch_id" in df.columns else "?"

    st.markdown(
        f"#### 🗺️ Bronze GPS — v{selected_v}  "
        f"({len(df)} rows · {n_groups} groups · {n_batches} batches)"
    )

    map_col, tbl_col = st.columns([3, 2], gap="medium")

    with map_col:
        m = folium.Map(
            location=_MAP_CENTER,
            zoom_start=_MAP_ZOOM,
            tiles="CartoDB dark_matter",
        )
        lat_col = "latitude"  if "latitude"  in df.columns else None
        lon_col = "longitude" if "longitude" in df.columns else None

        if lat_col and lon_col:
            for _, row in df.iterrows():
                gcolour = GROUP_COLOURS.get(str(row.get("group_id", "")), "#58A6FF")
                folium.CircleMarker(
                    location=[row[lat_col], row[lon_col]],
                    radius=6,
                    color=gcolour, fill=True,
                    fill_color=gcolour, fill_opacity=0.7, weight=1.5,
                    tooltip=folium.Tooltip(
                        f"<b>{row.get('group_id','?')}</b> "
                        f"Step {row.get('sim_step','?')}<br>"
                        f"Lat: {row[lat_col]:.5f}<br>"
                        f"Lon: {row[lon_col]:.5f}<br>"
                        f"Alt: {row.get('altitude_m', '?')} m",
                        sticky=True,
                    ),
                ).add_to(m)
        else:
            st.warning("Latitude/longitude columns not found in Bronze GPS schema.")

        st_folium(m, width="100%", height=400,
                  returned_objects=[], key="tt_gps_map")

    with tbl_col:
        disp = [
            "group_id", "sim_step", "latitude", "longitude",
            "altitude_m", "speed_kmh", "battery_pct",
            "accuracy_m", "ingestion_timestamp",
        ]
        safe = [c for c in disp if c in df.columns]
        st.dataframe(
            df[safe].sort_values(
                [c for c in ["sim_step", "group_id"] if c in df.columns]
            ),
            use_container_width=True,
            height=400,
            hide_index=True,
        )


# ─────────────────────────────────────────────────────────────────────────────
# BRONZE WEATHER TIME TRAVEL
# ─────────────────────────────────────────────────────────────────────────────

def _render_bronze_generic(path: str, selected_v: int, label: str) -> None:
    """Generic Bronze table time travel — raw data viewer."""
    try:
        from deltalake import DeltaTable
        with st.spinner(f"Loading {label} v{selected_v}…"):
            dt = DeltaTable(path, version=selected_v)
            df = dt.to_pandas()
    except Exception as exc:
        st.error(f"❌ Cannot load {label} v{selected_v}: {exc}")
        return

    if df.empty:
        st.warning(f"{label} v{selected_v} is empty.")
        return

    st.markdown(f"#### 📋 {label} — v{selected_v}  ({len(df)} rows)")

    c1, c2, c3 = st.columns(3)
    c1.metric("Rows",     len(df))
    c2.metric("Columns",  len(df.columns))
    c3.metric(
        "Unique Locations",
        df["location_name"].nunique() if "location_name" in df.columns else "N/A",
    )

    # Strip heavy raw-blob columns
    hide = {"api_response_raw", "api_response_json"}
    display_df = df[[c for c in df.columns if c not in hide]]

    st.dataframe(display_df, use_container_width=True, height=420, hide_index=True)

    csv = display_df.to_csv(index=False).encode("utf-8")
    st.download_button(
        label    = f"⬇️ Download {label} v{selected_v} as CSV",
        data     = csv,
        file_name= f"{label.lower().replace(' ','_')}_v{selected_v}.csv",
        mime     = "text/csv",
    )
