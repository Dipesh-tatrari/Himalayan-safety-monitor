"""
tabs/tab2_analytics.py
======================
Tab 2 — Safety Analytics (Gold Layer)

All Plotly charts use _base_layout() + explicit xaxis/yaxis kwargs.
Never spread **dict that already contains a key you also pass explicitly.
"""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from src.data_engine import (
    build_gold_dq_summary,
    build_gold_group_summary,
    build_gold_risk_trend,
    build_gold_weather_summary,
)
from src.utils import GROUP_COLOURS, SAFETY_COLOURS

# ── Risk band colours ─────────────────────────────────────────────────────────
_SAFE_BAND     = "rgba(63,185,80,0.08)"
_WARNING_BAND  = "rgba(227,179,65,0.10)"
_CRITICAL_BAND = "rgba(229,83,75,0.12)"


def _base_layout(height: int = 320, title: str = "") -> dict:
    """
    Return a fresh layout dict each call — no shared mutable state.
    xaxis / yaxis are intentionally absent; pass them as explicit kwargs
    in update_layout() to avoid 'multiple values for keyword argument' errors.
    """
    return dict(
        paper_bgcolor = "#0D1117",
        plot_bgcolor  = "#161B22",
        height        = height,
        font          = dict(family="JetBrains Mono, monospace",
                             color="#8B949E", size=11),
        margin        = dict(l=40, r=20, t=44, b=40),
        legend        = dict(bgcolor="#161B22", bordercolor="#30363D",
                             borderwidth=1,
                             font=dict(color="#E6EDF3", size=10)),
        hoverlabel    = dict(bgcolor="#161B22", bordercolor="#30363D",
                             font=dict(family="JetBrains Mono, monospace",
                                       color="#E6EDF3", size=11)),
        title         = dict(text=title,
                             font=dict(color="#E6EDF3", size=13), x=0),
    )


def _xaxis(title: str = "", **extra) -> dict:
    """Dark-themed X axis. Pass extra keys to override without clash."""
    return dict(gridcolor="#21262D", linecolor="#30363D",
                tickfont=dict(color="#8B949E"),
                title=title, **extra)


def _yaxis(title: str = "", **extra) -> dict:
    """Dark-themed Y axis. Pass extra keys to override without clash."""
    return dict(gridcolor="#21262D", linecolor="#30363D",
                tickfont=dict(color="#8B949E"),
                title=title, **extra)


def _yaxis_light(title: str = "", **extra) -> dict:
    """Y axis with white tick labels — for category axes."""
    return dict(gridcolor="#21262D", linecolor="#30363D",
                tickfont=dict(color="#E6EDF3", size=10),
                title=title, **extra)


# ─────────────────────────────────────────────────────────────────────────────
# RENDER ENTRY
# ─────────────────────────────────────────────────────────────────────────────

def render(silver_df: pd.DataFrame) -> None:
    if silver_df.empty:
        st.error("No Silver data available.")
        return

    risk_trend    = build_gold_risk_trend(silver_df)
    group_summary = build_gold_group_summary(silver_df)
    wx_summary    = build_gold_weather_summary(silver_df)
    dq_summary    = build_gold_dq_summary(silver_df)

    _init_state(risk_trend)
    _render_kpi_strip(group_summary, risk_trend)
    st.divider()

    c1, c2 = st.columns(2, gap="medium")
    with c1:
        _chart_risk_trend(risk_trend)
    with c2:
        _chart_score_decomposition(risk_trend)

    st.divider()

    c3, c4 = st.columns(2, gap="medium")
    with c3:
        _chart_altitude_profile(risk_trend)
    with c4:
        _chart_wind_temp_scatter(silver_df)

    st.divider()

    c5, c6 = st.columns(2, gap="medium")
    with c5:
        _chart_radar_comparison(group_summary)
    with c6:
        _chart_weather_stations(wx_summary)

    st.divider()

    c7, c8 = st.columns(2, gap="medium")
    with c7:
        _chart_dq_flags(dq_summary)
    with c8:
        _chart_progress(group_summary)


# ─────────────────────────────────────────────────────────────────────────────
# SESSION STATE
# ─────────────────────────────────────────────────────────────────────────────

def _init_state(risk_trend: pd.DataFrame) -> None:
    if "sa_chart_group" not in st.session_state:
        groups = sorted(risk_trend["group_id"].unique().tolist())
        st.session_state["sa_chart_group"] = groups[0] if groups else ""


# ─────────────────────────────────────────────────────────────────────────────
# KPI STRIP
# ─────────────────────────────────────────────────────────────────────────────

def _render_kpi_strip(
    group_summary: pd.DataFrame,
    risk_trend: pd.DataFrame,
) -> None:
    st.markdown("### 📈 Safety Analytics — Gold Layer Aggregations")
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Mean Risk Score", f"{risk_trend['risk_score'].mean():.2f}")
    c2.metric("Max Risk Score",  f"{risk_trend['risk_score'].max():.2f}",
              delta="Critical threshold: 70.0", delta_color="inverse")
    c3.metric("Critical Groups", int(group_summary["is_critical"].sum()),
              delta_color="inverse")
    c4.metric("Avg Wind Speed",  f"{risk_trend['wx_windspeed_kmh'].mean():.1f} km/h")
    c5.metric("Avg Temperature", f"{risk_trend['wx_temperature_c'].mean():.1f}°C")
    c6.metric("Avg Altitude",    f"{risk_trend['gps_altitude_m'].mean():.0f} m")


# ─────────────────────────────────────────────────────────────────────────────
# CHART 1 — Risk score trajectory
# ─────────────────────────────────────────────────────────────────────────────

def _chart_risk_trend(risk_trend: pd.DataFrame) -> None:
    st.markdown("#### 📉 Risk Score Trajectory")

    steps = sorted(risk_trend["sim_step"].unique())
    fig   = go.Figure()

    # Coloured bands
    for y0, y1, colour, label in [
        (0,  40,  _SAFE_BAND,     "SAFE"),
        (40, 70,  _WARNING_BAND,  "WARNING"),
        (70, 100, _CRITICAL_BAND, "CRITICAL"),
    ]:
        level = label.capitalize().replace("ing","") if label != "SAFE" else "Safe"
        lc    = SAFETY_COLOURS.get(label.title(), SAFETY_COLOURS.get(level, "#8B949E"))
        fig.add_hrect(y0=y0, y1=y1, fillcolor=colour, line_width=0,
                      annotation_text=label, annotation_position="left",
                      annotation_font=dict(color=lc, size=9))

    # Threshold lines
    fig.add_hline(y=40, line_dash="dash",
                  line_color=SAFETY_COLOURS["Warning"],  line_width=1, opacity=0.6)
    fig.add_hline(y=70, line_dash="dash",
                  line_color=SAFETY_COLOURS["Critical"], line_width=1, opacity=0.6)

    # One trace per group
    for gid, gdf in risk_trend.groupby("group_id"):
        colour = GROUP_COLOURS.get(gid, "#8B949E")
        gdf    = gdf.sort_values("sim_step")
        fig.add_trace(go.Scatter(
            x             = gdf["sim_step"],
            y             = gdf["risk_score"],
            mode          = "lines+markers+text",
            name          = gid.replace("GRP-", ""),
            line          = dict(color=colour, width=2.5),
            marker        = dict(size=9, color=gdf["risk_colour"].tolist(),
                                 line=dict(color=colour, width=2)),
            text          = gdf["risk_score"].round(1).astype(str),
            textposition  = "top center",
            textfont      = dict(size=9, color=colour),
            hovertemplate = (f"<b>{gid}</b><br>Step: %{{x}}<br>"
                             "Risk: <b>%{y:.2f}</b><extra></extra>"),
        ))

    fig.update_layout(
        **_base_layout(320, "Risk Score by Group (All Steps)"),
        xaxis = _xaxis("Simulation Step",
                       tickvals=steps,
                       ticktext=[f"Step {s}" for s in steps]),
        yaxis = _yaxis("Risk Score", range=[0, 100]),
    )
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 2 — Score decomposition
# ─────────────────────────────────────────────────────────────────────────────

def _chart_score_decomposition(risk_trend: pd.DataFrame) -> None:
    st.markdown("#### 🧩 Score Decomposition (Latest Step)")

    latest_step = risk_trend["sim_step"].max()
    df = (risk_trend[risk_trend["sim_step"] == latest_step]
          .sort_values("risk_score", ascending=False))

    fig = go.Figure()
    for comp, label, colour in [
        ("risk_score_alt_component",  "Alt ÷ 100",  "#D2A8FF"),
        ("risk_score_wind_component", "Wind × 1.5", "#E5534B"),
        ("risk_score_temp_component", "Temp × 2",   "#3FB950"),
    ]:
        vals = df[comp] if comp != "risk_score_temp_component" else -df[comp]
        fig.add_trace(go.Bar(
            name          = label,
            x             = df["group_id"].str.replace("GRP-", ""),
            y             = vals,
            marker_color  = colour,
            opacity       = 0.85,
            hovertemplate = f"<b>{label}</b><br>%{{x}}: %{{y:.3f}}<extra></extra>",
        ))

    fig.add_trace(go.Scatter(
        x             = df["group_id"].str.replace("GRP-", ""),
        y             = df["risk_score"],
        mode          = "markers+text",
        name          = "Net Score",
        marker        = dict(color="#E6EDF3", size=8, symbol="diamond",
                             line=dict(color="#0D1117", width=1.5)),
        text          = df["risk_score"].round(1).astype(str),
        textposition  = "top center",
        textfont      = dict(size=9, color="#E6EDF3"),
        hovertemplate = "Net Score: <b>%{y:.2f}</b><extra></extra>",
    ))

    fig.update_layout(
        **_base_layout(320,
                       f"Step {latest_step} — Formula: (alt/100) + (wind×1.5) − (temp×2)"),
        barmode = "relative",
        xaxis   = _xaxis("Group"),
        yaxis   = _yaxis("Score Component"),
    )
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 3 — Altitude profile
# ─────────────────────────────────────────────────────────────────────────────

def _chart_altitude_profile(risk_trend: pd.DataFrame) -> None:
    st.markdown("#### 🏔️ Altitude Profile")

    steps = sorted(risk_trend["sim_step"].unique())
    fig   = go.Figure()

    for gid, gdf in risk_trend.groupby("group_id"):
        colour  = GROUP_COLOURS.get(gid, "#8B949E")
        r, g, b = int(colour[1:3], 16), int(colour[3:5], 16), int(colour[5:7], 16)
        gdf     = gdf.sort_values("sim_step")
        fig.add_trace(go.Scatter(
            x             = gdf["sim_step"],
            y             = gdf["gps_altitude_m"],
            name          = gid.replace("GRP-", ""),
            mode          = "lines+markers",
            line          = dict(color=colour, width=2),
            fill          = "tozeroy",
            fillcolor     = f"rgba({r},{g},{b},0.08)",
            marker        = dict(size=7, color=colour),
            hovertemplate = (f"<b>{gid}</b><br>Step %{{x}}: "
                             "%{y:.0f} m<extra></extra>"),
        ))

    fig.update_layout(
        **_base_layout(300, "GPS Altitude by Group"),
        xaxis = _xaxis("Simulation Step",
                       tickvals=steps,
                       ticktext=[f"Step {s}" for s in steps]),
        yaxis = _yaxis("Altitude (m)"),
    )
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 4 — Wind vs Risk scatter
# ─────────────────────────────────────────────────────────────────────────────

def _chart_wind_temp_scatter(silver_df: pd.DataFrame) -> None:
    st.markdown("#### 💨 Wind Speed vs Risk Score")

    df = silver_df[["group_id", "wx_windspeed_kmh", "risk_score",
                    "gps_altitude_m", "safety_level", "sim_step"]].copy()
    df["group"] = df["group_id"].str.replace("GRP-", "")

    fig = go.Figure()
    for level, colour in SAFETY_COLOURS.items():
        sub = df[df["safety_level"] == level]
        if sub.empty:
            continue
        fig.add_trace(go.Scatter(
            x    = sub["wx_windspeed_kmh"],
            y    = sub["risk_score"],
            mode = "markers",
            name = level,
            marker = dict(
                color   = colour,
                size    = (sub["gps_altitude_m"] / 200).clip(6, 18),
                opacity = 0.85,
                line    = dict(color="#0D1117", width=1),
            ),
            text          = sub["group"],
            hovertemplate = ("<b>%{text}</b><br>"
                             "Wind: %{x:.1f} km/h<br>"
                             "Risk: <b>%{y:.2f}</b><extra></extra>"),
        ))

    fig.add_hline(y=70, line_dash="dash",
                  line_color=SAFETY_COLOURS["Critical"],
                  line_width=1, opacity=0.5,
                  annotation_text="Critical threshold",
                  annotation_font=dict(color=SAFETY_COLOURS["Critical"], size=9))

    fig.update_layout(
        **_base_layout(300, "Wind Speed vs Risk Score (marker size = altitude)"),
        xaxis = _xaxis("Wind Speed (km/h)"),
        yaxis = _yaxis("Risk Score"),
    )
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 5 — Radar comparison
# ─────────────────────────────────────────────────────────────────────────────

def _chart_radar_comparison(group_summary: pd.DataFrame) -> None:
    st.markdown("#### 🕸️ Group Comparison Radar")

    categories = ["Risk Score", "Altitude (÷20)", "Wind Speed (÷2)",
                  "Progress %", "Battery %"]
    fig = go.Figure()

    for _, row in group_summary.iterrows():
        colour  = GROUP_COLOURS.get(row["group_id"], "#8B949E")
        r, g, b = int(colour[1:3], 16), int(colour[3:5], 16), int(colour[5:7], 16)
        values  = [
            min(row["risk_score"], 100),
            min(row["gps_altitude_m"] / 20, 100),
            min(float(row.get("wx_windspeed_kmh", 0)) / 2, 100),
            min(row["progress_pct"], 100),
            min(float(row.get("gps_battery_pct", 0)), 100),
        ]
        fig.add_trace(go.Scatterpolar(
            r         = values + [values[0]],
            theta     = categories + [categories[0]],
            fill      = "toself",
            name      = row["group_id"].replace("GRP-", ""),
            line      = dict(color=colour, width=2),
            fillcolor = f"rgba({r},{g},{b},0.10)",
        ))

    layout = _base_layout(320, "Multi-metric Group Comparison")
    layout["polar"] = dict(
        bgcolor     = "#161B22",
        radialaxis  = dict(visible=True, range=[0, 100],
                           gridcolor="#30363D",
                           tickfont=dict(size=8, color="#8B949E")),
        angularaxis = dict(gridcolor="#30363D",
                           tickfont=dict(size=10, color="#E6EDF3")),
    )
    fig.update_layout(**layout)
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 6 — Weather stations
# ─────────────────────────────────────────────────────────────────────────────

def _chart_weather_stations(wx_summary: pd.DataFrame) -> None:
    st.markdown("#### 📡 Weather Station Conditions")

    colours  = wx_summary["max_risk_score"].apply(
        lambda s: (SAFETY_COLOURS["Critical"] if s >= 70
                   else SAFETY_COLOURS["Warning"] if s >= 40
                   else SAFETY_COLOURS["Safe"])
    )
    stations = wx_summary["wx_station_name"].str.replace("_", " ")

    fig = make_subplots(rows=1, cols=2,
                        subplot_titles=["Wind Speed (km/h)", "Temperature (°C)"],
                        shared_yaxes=True)

    fig.add_trace(go.Bar(
        y            = stations,
        x            = wx_summary["wx_windspeed_kmh"],
        orientation  = "h",
        marker_color = colours,
        name         = "Wind",
        hovertemplate = "%{y}: <b>%{x:.1f} km/h</b><extra></extra>",
    ), row=1, col=1)

    fig.add_trace(go.Bar(
        y            = stations,
        x            = wx_summary["wx_temperature_c"],
        orientation  = "h",
        marker_color = "#58A6FF",
        name         = "Temperature",
        hovertemplate = "%{y}: <b>%{x:.1f}°C</b><extra></extra>",
    ), row=1, col=2)

    fig.update_layout(
        **_base_layout(320, "Conditions by Nearest Weather Station"),
        showlegend = False,
    )
    fig.update_xaxes(gridcolor="#21262D", tickfont=dict(color="#8B949E"))
    fig.update_yaxes(gridcolor="#21262D", tickfont=dict(color="#E6EDF3", size=10))
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 7 — DQ flags
# ─────────────────────────────────────────────────────────────────────────────

def _chart_dq_flags(dq_summary: pd.DataFrame) -> None:
    st.markdown("#### 🚩 Data Quality Flags")

    colours = [
        SAFETY_COLOURS["Safe"] if row["count"] == 0
        else SAFETY_COLOURS["Warning"] if row["pct"] < 50
        else SAFETY_COLOURS["Critical"]
        for _, row in dq_summary.iterrows()
    ]

    fig = go.Figure(go.Bar(
        y             = dq_summary["flag"],
        x             = dq_summary["count"],
        orientation   = "h",
        marker_color  = colours,
        text          = dq_summary.apply(
            lambda r: f"{r['count']}/{r['total']}  ({r['pct']}%)", axis=1
        ),
        textposition  = "outside",
        textfont      = dict(color="#8B949E", size=10),
        hovertemplate = "%{y}: <b>%{x}</b> records<extra></extra>",
    ))

    fig.update_layout(
        **_base_layout(300, "DQ Flag Distribution (non-destructive)"),
        xaxis = _xaxis("Count"),
        yaxis = _yaxis_light(),          # white category tick labels, no title needed
    )
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# CHART 8 — Progress
# ─────────────────────────────────────────────────────────────────────────────

def _chart_progress(group_summary: pd.DataFrame) -> None:
    st.markdown("#### 🎯 Route Progress to Destination")

    df = group_summary.sort_values("progress_pct", ascending=True)

    fig = go.Figure(go.Bar(
        y             = df["group_id"].str.replace("GRP-", ""),
        x             = df["progress_pct"],
        orientation   = "h",
        marker_color  = df["group_id"].map(GROUP_COLOURS),
        text          = df["progress_pct"].apply(lambda v: f"{v:.0f}%"),
        textposition  = "outside",
        textfont      = dict(color="#E6EDF3", size=11),
        hovertemplate = "%{y}: <b>%{x:.1f}%</b> complete<extra></extra>",
    ))

    fig.add_vline(x=100, line_dash="dot", line_color="#E6EDF3",
                  line_width=1, opacity=0.3)

    fig.update_layout(
        **_base_layout(300, "Progress Toward Destination"),
        xaxis = _xaxis("Progress (%)", range=[0, 115]),
        yaxis = _yaxis_light(),          # white group-name labels
    )
    st.plotly_chart(fig, use_container_width=True)
