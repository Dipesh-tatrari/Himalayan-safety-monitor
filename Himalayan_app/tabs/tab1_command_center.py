"""
tabs/tab1_command_center.py
===========================
Tab 1 — Live Command Center  · Production v1.0.1

Bugs fixed vs previous version
-------------------------------
1. Stamen Terrain tiles removed — Stamen was acquired by Stadia in Oct 2023
   and the free tile URLs no longer work, causing a blank grey map.
   Replaced with working free alternatives (OpenTopoMap, CartoDB Positron).

2. LayerControl() removed — when Folium's LayerControl is combined with
   FeatureGroups, clicking the layer toggle can hide all markers. Since we
   already have our own show/hide toggles in the controls panel, the built-in
   Leaflet control is redundant and causes confusion.

3. Markers now added directly to the map (m) instead of to a FeatureGroup —
   FeatureGroup requires explicit .add_to(m) AND LayerControl to be visible.
   Direct addition guarantees markers always render regardless of Leaflet state.

4. Weather station FeatureGroup kept but added to map unconditionally so the
   toggle logic in the controls panel is the single source of truth.

5. Empty selected_groups guard — if the multiselect is cleared to [] the map
   was rendering with no markers and no message. Now shows a friendly warning.

State keys managed
------------------
  cc_selected_groups : list[str] — group filter
  cc_show_stations   : bool      — weather station marker toggle
  cc_show_trails     : bool      — destination trail line toggle
  cc_map_tile        : str       — basemap choice
"""

from __future__ import annotations

import folium
import pandas as pd
import streamlit as st
from streamlit_folium import st_folium

from src.data_engine import build_gold_group_summary
from src.utils import (
    GROUP_COLOURS,
    SAFETY_COLOURS,
    decode_wmo_code,
    format_battery,
    format_speed,
    signal_quality_label,
)

# ── Map defaults ──────────────────────────────────────────────────────────────
_MAP_CENTER = [30.590, 79.155]   # centroid of Garhwal trek corridor
_MAP_ZOOM   = 11

# ── Tile options — all verified working as of 2025 ────────────────────────────
# Stamen Terrain was removed (dead since Oct 2023 — Stadia acquisition).
_TILE_OPTIONS = {
    "Dark (CartoDB)"    : "CartoDB dark_matter",
    "Light (CartoDB)"   : "CartoDB positron",
    "OpenStreetMap"     : "OpenStreetMap",
    "Topographic"       : "https://tile.opentopomap.org/{z}/{x}/{y}.png",
    "Satellite (Esri)"  : (
        "https://server.arcgisonline.com/ArcGIS/rest/services"
        "/World_Imagery/MapServer/tile/{z}/{y}/{x}"
    ),
}

_TILE_ATTRS = {
    "Topographic"      : "Map data © OpenTopoMap contributors",
    "Satellite (Esri)" : "Tiles © Esri",
}

_WX_ICON_MAP = {
    "Clear Sky": "☀️", "Mainly Clear": "🌤️", "Partly Cloudy": "⛅",
    "Overcast": "☁️", "Foggy": "🌫️", "Snow": "❄️", "Heavy Snow": "🌨️",
    "Slight Snow": "🌨️", "Rain": "🌧️", "Thunderstorm": "⛈️",
    "Drizzle": "🌦️",
}


# ─────────────────────────────────────────────────────────────────────────────
# SESSION STATE
# ─────────────────────────────────────────────────────────────────────────────

def _init_state(group_summary: pd.DataFrame) -> None:
    """Set session state defaults on first load."""
    all_groups = sorted(group_summary["group_id"].unique().tolist())
    if "cc_selected_groups" not in st.session_state:
        st.session_state["cc_selected_groups"] = all_groups
    if "cc_show_stations" not in st.session_state:
        st.session_state["cc_show_stations"] = True
    if "cc_show_trails" not in st.session_state:
        st.session_state["cc_show_trails"] = True
    if "cc_map_tile" not in st.session_state:
        st.session_state["cc_map_tile"] = "Dark (CartoDB)"


# ─────────────────────────────────────────────────────────────────────────────
# MAIN RENDER
# ─────────────────────────────────────────────────────────────────────────────

def render(silver_df: pd.DataFrame) -> None:
    """
    Render the Live Command Center tab.

    Args:
        silver_df : Pruned Silver DataFrame from load_silver_live().
    """
    if silver_df.empty:
        st.error(
            "⚠️ No Silver data available.\n\n"
            "Run `himalayan_bronze_ingestion.py` then `himalayan_silver_etl.py` "
            "from your project root, then refresh this page."
        )
        return

    group_summary = build_gold_group_summary(silver_df)

    if group_summary.empty:
        st.warning("Group summary is empty — Silver table may have no valid rows.")
        return

    _init_state(group_summary)

    # ── Two-column layout: controls (narrow) | map (wide) ─────────────────────
    ctrl_col, map_col = st.columns([1, 3], gap="medium")

    with ctrl_col:
        _render_controls(group_summary)
        st.divider()
        _render_critical_alerts(group_summary)

    with map_col:
        _render_map(group_summary, silver_df)
        st.divider()
        _render_group_cards(group_summary)


# ─────────────────────────────────────────────────────────────────────────────
# CONTROLS PANEL
# ─────────────────────────────────────────────────────────────────────────────

def _render_controls(group_summary: pd.DataFrame) -> None:
    """Left-column filter and metric panel."""
    st.markdown("### ⚙️ Display Controls")

    all_groups = sorted(group_summary["group_id"].unique().tolist())

    # Group multi-select
    selected = st.multiselect(
        "**Active Groups**",
        options     = all_groups,
        default     = st.session_state["cc_selected_groups"],
        format_func = lambda g: g.replace("GRP-", ""),
        key         = "_cc_group_ms",
    )
    # Always keep at least one group selected to avoid blank map
    st.session_state["cc_selected_groups"] = selected if selected else all_groups

    # Map tile selector — only working tiles listed
    tile_choice = st.selectbox(
        "**Map Layer**",
        options = list(_TILE_OPTIONS.keys()),
        index   = list(_TILE_OPTIONS.keys()).index(
            st.session_state["cc_map_tile"]
        ),
        key     = "_cc_tile_sel",
    )
    st.session_state["cc_map_tile"] = tile_choice

    # Layer toggles
    st.session_state["cc_show_stations"] = st.toggle(
        "Show Weather Stations",
        value = st.session_state["cc_show_stations"],
        key   = "_cc_stations",
    )
    st.session_state["cc_show_trails"] = st.toggle(
        "Show Destination Trails",
        value = st.session_state["cc_show_trails"],
        key   = "_cc_trails",
    )

    # Live metrics
    st.markdown("---")
    st.markdown("**Live Metrics**")
    n_crit   = int(group_summary["is_critical"].sum())
    n_members = int(group_summary["member_count"].sum())

    st.metric("Active Groups",   len(group_summary))
    st.metric(
        "Critical Alerts", n_crit,
        delta      = f"{n_crit} need attention" if n_crit else None,
        delta_color = "inverse",
    )
    st.metric("Total Trekkers",  n_members)
    st.metric(
        "Live Records",
        len(group_summary),
        help = "Latest 50 records loaded (pruned for map performance)",
    )


# ─────────────────────────────────────────────────────────────────────────────
# CRITICAL ALERTS
# ─────────────────────────────────────────────────────────────────────────────

def _render_critical_alerts(group_summary: pd.DataFrame) -> None:
    """Red/amber alert cards for critical and warning groups."""
    st.markdown("### 🚨 Critical Alerts")

    critical = group_summary[group_summary["safety_level"] == "Critical"]
    warning  = group_summary[group_summary["safety_level"] == "Warning"]

    if critical.empty and warning.empty:
        st.success("✅ All groups within safe parameters.")
        return

    for _, row in critical.iterrows():
        st.error(
            f"🔴 **{row['group_id']}** — {row['group_name']}\n\n"
            f"Risk: **{row['risk_score']:.1f}** | "
            f"Wind: **{row.get('wx_windspeed_kmh', 'N/A')} km/h** | "
            f"Temp: **{row.get('wx_temperature_c', 'N/A')}°C** | "
            f"Alt: **{row['gps_altitude_m']:.0f} m**"
        )

    for _, row in warning.iterrows():
        st.warning(
            f"🟡 **{row['group_id']}** — {row['group_name']}\n\n"
            f"Risk: **{row['risk_score']:.1f}**"
        )


# ─────────────────────────────────────────────────────────────────────────────
# FOLIUM MAP
# ─────────────────────────────────────────────────────────────────────────────

def _render_map(
    group_summary: pd.DataFrame,
    silver_df: pd.DataFrame,
) -> None:
    """Build and render the Folium/Leaflet interactive map."""
    st.markdown("### 🗺️ Live Trekker Positions")

    selected = st.session_state["cc_selected_groups"]
    tile_key = st.session_state["cc_map_tile"]
    tile_val = _TILE_OPTIONS[tile_key]
    tile_attr= _TILE_ATTRS.get(tile_key, "")

    # Guard: empty selection
    if not selected:
        st.warning("No groups selected — use the controls panel to select at least one group.")
        return

    # ── Build Folium map ───────────────────────────────────────────────────────
    # Use attr only when required (custom tile URLs)
    if tile_attr:
        m = folium.Map(
            location   = _MAP_CENTER,
            zoom_start = _MAP_ZOOM,
            tiles      = tile_val,
            attr       = tile_attr,
        )
    else:
        m = folium.Map(
            location   = _MAP_CENTER,
            zoom_start = _MAP_ZOOM,
            tiles      = tile_val,
        )

    # ── Weather station markers ────────────────────────────────────────────────
    # Added directly to map (not FeatureGroup) to avoid LayerControl hiding them
    if st.session_state["cc_show_stations"]:
        req_cols = {"wx_station_name", "wx_station_lat", "wx_station_lon",
                    "wx_station_alt_m", "wx_temperature_c",
                    "wx_windspeed_kmh", "wx_weathercode"}

        if req_cols.issubset(silver_df.columns):
            wx_stations = (
                silver_df
                .drop_duplicates("wx_station_name")
                [list(req_cols)]
                .dropna(subset=["wx_station_lat", "wx_station_lon"])
            )

            for _, s in wx_stations.iterrows():
                wx_label = decode_wmo_code(s["wx_weathercode"])
                wx_icon  = _WX_ICON_MAP.get(wx_label, "⛅")

                folium.CircleMarker(
                    location     = [s["wx_station_lat"], s["wx_station_lon"]],
                    radius       = 6,
                    color        = "#58A6FF",
                    fill         = True,
                    fill_color   = "#21262D",
                    fill_opacity = 0.8,
                    weight       = 1.5,
                    tooltip      = folium.Tooltip(
                        f"<b>📡 {str(s['wx_station_name']).replace('_',' ')}</b><br>"
                        f"Alt: {s['wx_station_alt_m']} m<br>"
                        f"Temp: {s['wx_temperature_c']:.1f}°C<br>"
                        f"Wind: {s['wx_windspeed_kmh']} km/h<br>"
                        f"Wx: {wx_icon} {wx_label}",
                        sticky=True,
                    ),
                ).add_to(m)     # ← directly to map, not FeatureGroup

                # Station name label
                folium.Marker(
                    location = [
                        s["wx_station_lat"] + 0.004,
                        s["wx_station_lon"],
                    ],
                    icon = folium.DivIcon(
                        html=(
                            f'<div style="font-size:9px;color:#58A6FF;'
                            f'background:rgba(13,17,23,0.82);'
                            f'padding:1px 5px;border-radius:2px;'
                            f'white-space:nowrap;border:1px solid #30363D;">'
                            f'{str(s["wx_station_name"]).replace("_"," ")}'
                            f'</div>'
                        ),
                        icon_size   = (140, 16),
                        icon_anchor = (0, 8),
                    ),
                ).add_to(m)

    # ── Trekker group markers ─────────────────────────────────────────────────
    filtered = group_summary[group_summary["group_id"].isin(selected)]

    for _, row in filtered.iterrows():
        colour  = SAFETY_COLOURS.get(str(row["safety_level"]), "#8B949E")
        gcolour = GROUP_COLOURS.get(str(row["group_id"]),    "#8B949E")
        gid     = str(row["group_id"])
        lat     = float(row["gps_latitude"])
        lon     = float(row["gps_longitude"])
        wx_lbl  = decode_wmo_code(row.get("wx_weathercode"))

        # ── Destination trail line ─────────────────────────────────────────
        if st.session_state["cc_show_trails"]:
            d_lat = row.get("dest_latitude")
            d_lon = row.get("dest_longitude")
            if pd.notna(d_lat) and pd.notna(d_lon):
                folium.PolyLine(
                    locations  = [[lat, lon], [float(d_lat), float(d_lon)]],
                    color      = gcolour,
                    weight     = 1.5,
                    opacity    = 0.45,
                    dash_array = "6 4",
                ).add_to(m)

                # Destination marker
                folium.Marker(
                    location = [float(d_lat), float(d_lon)],
                    icon     = folium.DivIcon(
                        html=(
                            f'<div style="font-size:16px;color:{gcolour};'
                            f'text-shadow:0 0 4px #000000;">◎</div>'
                        ),
                        icon_size   = (20, 20),
                        icon_anchor = (10, 10),
                    ),
                ).add_to(m)

        # ── Pulse ring ────────────────────────────────────────────────────
        folium.CircleMarker(
            location = [lat, lon],
            radius   = 20,
            color    = colour,
            fill     = False,
            weight   = 1,
            opacity  = 0.30,
        ).add_to(m)

        # ── Main position dot ─────────────────────────────────────────────
        folium.CircleMarker(
            location     = [lat, lon],
            radius       = 10,
            color        = colour,
            fill         = True,
            fill_color   = colour,
            fill_opacity = 0.90,
            weight       = 2,
            tooltip      = folium.Tooltip(
                f"<b style='color:{colour}'>"
                f"{row.get('safety_icon','●')} {gid}"
                f"</b> — {row['group_name']}<br>"
                f"<hr style='margin:3px 0;border-color:#444'>"
                f"Risk Score: <b>{row['risk_score']:.2f}</b>"
                f" ({row['safety_level']})<br>"
                f"Altitude: <b>{row['gps_altitude_m']:.0f} m</b><br>"
                f"Speed: <b>{format_speed(row.get('gps_speed_kmh'))}</b><br>"
                f"Members: <b>{row['member_count']}</b><br>"
                f"Battery: {format_battery(row.get('gps_battery_pct'))}<br>"
                f"Station: {str(row.get('wx_station_name','')).replace('_',' ')}<br>"
                f"Temp: <b>{row.get('wx_temperature_c','N/A')}°C</b>"
                f" | Wind: <b>{row.get('wx_windspeed_kmh','N/A')} km/h</b><br>"
                f"Weather: {wx_lbl}<br>"
                f"Progress: <b>{row.get('progress_pct', 0):.0f}%</b>",
                sticky    = True,
                max_width = 270,
            ),
            popup = folium.Popup(
                _build_popup_html(row),
                max_width = 300,
            ),
        ).add_to(m)

        # ── Group name label ──────────────────────────────────────────────
        folium.Marker(
            location = [lat + 0.003, lon + 0.002],
            icon     = folium.DivIcon(
                html=(
                    f'<div style="font-family:monospace;font-size:10px;'
                    f'font-weight:700;color:{gcolour};'
                    f'background:rgba(13,17,23,0.88);'
                    f'padding:2px 6px;border-radius:3px;'
                    f'border:1px solid {colour};white-space:nowrap;">'
                    f'{gid.replace("GRP-","")}'
                    f'</div>'
                ),
                icon_size   = (70, 18),
                icon_anchor = (0, 9),
            ),
        ).add_to(m)

    # ── Render map — key prevents re-render on every widget interaction ────────
    st_folium(
        m,
        width          = "100%",
        height         = 540,
        returned_objects = [],
        key            = "live_map",
    )

    # ── Debug helper: shown only when no markers appear ───────────────────────
    if filtered.empty:
        st.warning(
            "⚠️ No groups matched the current filter. "
            "Use the Active Groups selector in the controls panel."
        )


def _build_popup_html(row: pd.Series) -> str:
    """Rich HTML popup for a trekker marker."""
    colour = SAFETY_COLOURS.get(str(row["safety_level"]), "#8B949E")
    icon   = row.get("safety_icon", "●")
    return (
        f'<div style="font-family:monospace;font-size:12px;'
        f'color:#E6EDF3;background:#161B22;padding:12px;'
        f'border-radius:6px;border:1px solid {colour};min-width:240px;">'
        f'<div style="font-size:14px;font-weight:700;color:{colour};'
        f'margin-bottom:8px;">{icon} {row["group_id"]} — {row["group_name"]}</div>'
        f'<table style="width:100%;border-collapse:collapse;">'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Risk Score</td>'
        f'<td style="font-weight:700;color:{colour}">{row["risk_score"]:.3f}</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Level</td>'
        f'<td style="font-weight:700;color:{colour}">{row["safety_level"]}</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Altitude</td>'
        f'<td>{row["gps_altitude_m"]:.0f} m</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Speed</td>'
        f'<td>{format_speed(row.get("gps_speed_kmh"))}</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Members</td>'
        f'<td>{row["member_count"]} persons</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Progress</td>'
        f'<td>{row.get("progress_pct", 0):.0f}%</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Wx Station</td>'
        f'<td>{str(row.get("wx_station_name","")).replace("_"," ")}</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Temperature</td>'
        f'<td>{row.get("wx_temperature_c","N/A")}°C</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Wind</td>'
        f'<td>{row.get("wx_windspeed_kmh","N/A")} km/h</td></tr>'
        f'<tr><td style="color:#8B949E;padding:2px 6px 2px 0">Battery</td>'
        f'<td>{format_battery(row.get("gps_battery_pct"))}</td></tr>'
        f'</table></div>'
    )


# ─────────────────────────────────────────────────────────────────────────────
# GROUP TELEMETRY CARDS
# ─────────────────────────────────────────────────────────────────────────────

def _render_group_cards(group_summary: pd.DataFrame) -> None:
    """Compact telemetry cards for each selected group, below the map."""
    st.markdown("### 📊 Group Telemetry — Latest Ping")

    selected = st.session_state["cc_selected_groups"]
    filtered = group_summary[group_summary["group_id"].isin(selected)]

    if filtered.empty:
        st.info("No groups selected.")
        return

    cols = st.columns(len(filtered))

    for col, (_, row) in zip(cols, filtered.iterrows()):
        colour  = SAFETY_COLOURS.get(str(row["safety_level"]), "#8B949E")
        gcolour = GROUP_COLOURS.get(str(row["group_id"]),      "#8B949E")
        sig_lbl = signal_quality_label(row.get("gps_signal_dbm"))

        with col:
            st.markdown(
                f'<div style="border:1px solid {colour};'
                f'border-top:3px solid {colour};'
                f'background:#161B22;padding:12px;border-radius:4px;">'
                f'<div style="font-family:monospace;font-size:9px;'
                f'color:{gcolour};letter-spacing:2px;margin-bottom:4px;">'
                f'{row["group_id"]}</div>'
                f'<div style="font-size:13px;font-weight:700;color:#E6EDF3;'
                f'margin-bottom:10px;line-height:1.2;">{row["group_name"]}</div>'
                f'<div style="font-family:monospace;font-size:22px;'
                f'font-weight:900;color:{colour};line-height:1;">'
                f'{row["risk_score"]:.1f}</div>'
                f'<div style="font-family:monospace;font-size:9px;'
                f'color:{colour};letter-spacing:1px;margin-bottom:8px;">'
                f'{str(row["safety_level"]).upper()}</div>'
                f'<div style="font-family:monospace;font-size:10px;'
                f'color:#8B949E;line-height:1.8;">'
                f'🏔 {row["gps_altitude_m"]:.0f} m<br>'
                f'💨 {row.get("wx_windspeed_kmh","N/A")} km/h<br>'
                f'🌡 {row.get("wx_temperature_c","N/A")}°C<br>'
                f'{format_battery(row.get("gps_battery_pct"))}<br>'
                f'📶 {sig_lbl}<br>'
                f'🎯 {row.get("progress_pct", 0):.0f}% done'
                f'</div></div>',
                unsafe_allow_html=True,
            )
