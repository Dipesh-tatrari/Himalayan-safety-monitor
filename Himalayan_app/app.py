"""
app.py
======
Himalayan Trekking Safety Monitor — Production Entry Point
Streamlit Community Cloud ready · v1.0.0

Changes from Phase 3
--------------------
- is_data_configured() guard: renders setup guide instead of traceback
  when Delta Table paths are missing.
- st.cache_resource connection pooling wired through data_engine.
- Sidebar branding: mountain logo SVG + medallion layer badges + live metrics.
- Enhanced CSS: metric cards with coloured top borders, map viewport fix,
  sidebar polish, improved typography hierarchy.
- Live N-records pruning: Command Center reads load_silver_live() instead
  of the full Silver table.
- st.secrets wiring for API keys (OpenWeather etc.) — zero hardcoded strings.
- Footer dynamically reflects actual Delta Table versions and row counts.

Run
---
    cd himalayan_app
    streamlit run app.py
"""

import logging
import os
import sys

# ── Ensure src/ and tabs/ are importable ─────────────────────────────────────
sys.path.insert(0, os.path.dirname(__file__))

import streamlit as st

# ── Page config — MUST be the very first Streamlit call ──────────────────────
st.set_page_config(
    page_title            = "Himalayan Trekking Safety Monitor",
    page_icon             = "🏔️",
    layout                = "wide",
    initial_sidebar_state = "expanded",
    menu_items            = {
        "Get Help"    : "https://github.com/your-org/himalayan-safety-monitor",
        "Report a bug": "https://github.com/your-org/himalayan-safety-monitor/issues",
        "About"       : (
            "**Himalayan Trekking Safety Monitor** v1.0.0\n\n"
            "Delta Medallion Architecture · Bronze → Silver → Gold\n"
            "Built with Streamlit, Delta Lake, Folium & Plotly"
        ),
    },
)

logging.basicConfig(
    level  = logging.INFO,
    format = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

# ── CSS — injected once before any content renders ────────────────────────────
_CSS = """
<style>
/* ── Google Font import ─────────────────────────────────────────── */
@import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@300;400;500;700&display=swap');

/* ── Global typography ──────────────────────────────────────────── */
html, body, [class*="css"] {
    font-family: 'JetBrains Mono', monospace !important;
}

/* ── App header ─────────────────────────────────────────────────── */
.app-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 16px 0 12px;
    border-bottom: 1px solid #21262D;
    margin-bottom: 18px;
}
.app-title {
    font-size: 19px;
    font-weight: 800;
    letter-spacing: 1px;
    color: #E6EDF3;
    line-height: 1.2;
}
.app-title em  { color: #E5534B; font-style: normal; }
.app-sub {
    font-size: 9px;
    letter-spacing: 2.5px;
    color: #8B949E;
    margin-top: 5px;
    text-transform: uppercase;
}
.app-badges  { display: flex; gap: 6px; align-items: center; flex-wrap: wrap; }
.badge {
    font-size: 8px;
    padding: 3px 10px;
    border: 1px solid;
    letter-spacing: 1.5px;
    border-radius: 2px;
    white-space: nowrap;
}
.badge-delta  { border-color: #D2A8FF; color: #D2A8FF; }
.badge-silver { border-color: #58A6FF; color: #58A6FF; }
.badge-live   { border-color: #3FB950; color: #3FB950; }
.badge-v      { border-color: #8B949E; color: #8B949E; }

/* ── Metric cards ───────────────────────────────────────────────── */
[data-testid="metric-container"] {
    background    : #161B22;
    border        : 1px solid #21262D;
    border-top    : 3px solid #E5534B;
    padding       : 14px 16px 12px;
    border-radius : 4px;
    transition    : border-top-color 0.2s;
}
[data-testid="metric-container"]:hover {
    border-top-color: #58A6FF;
}
[data-testid="stMetricValue"] {
    font-family : 'JetBrains Mono', monospace !important;
    font-size   : 26px !important;
    font-weight : 700 !important;
    color       : #E6EDF3 !important;
    line-height : 1.1 !important;
}
[data-testid="stMetricLabel"] {
    font-family    : 'JetBrains Mono', monospace !important;
    font-size      : 9px !important;
    letter-spacing : 1.5px !important;
    text-transform : uppercase !important;
    color          : #8B949E !important;
}
[data-testid="stMetricDelta"] {
    font-family : 'JetBrains Mono', monospace !important;
    font-size   : 10px !important;
}

/* ── Tab bar ────────────────────────────────────────────────────── */
div[data-testid="stTabs"] button {
    font-family    : 'JetBrains Mono', monospace !important;
    font-size      : 11px !important;
    letter-spacing : 1px !important;
    padding        : 8px 22px !important;
    color          : #8B949E !important;
}
div[data-testid="stTabs"] button[aria-selected="true"] {
    color        : #E6EDF3 !important;
    border-bottom: 2px solid #E5534B !important;
}
div[data-testid="stTabs"] button:hover {
    color      : #E6EDF3 !important;
    background : #161B22 !important;
}

/* ── Folium map — 70 % viewport height ─────────────────────────── */
iframe {
    border        : 1px solid #21262D !important;
    border-radius : 3px !important;
    min-height    : 70vh !important;
}

/* ── Dataframes ─────────────────────────────────────────────────── */
[data-testid="stDataFrame"] { border: 1px solid #21262D !important; }

/* ── Dividers ───────────────────────────────────────────────────── */
hr { border-color: #21262D !important; margin: 18px 0 !important; }

/* ── Expanders ──────────────────────────────────────────────────── */
details summary {
    font-family    : 'JetBrains Mono', monospace !important;
    font-size      : 11px !important;
    color          : #8B949E !important;
    letter-spacing : 0.5px;
}

/* ── Form inputs ────────────────────────────────────────────────── */
.stSelectbox label, .stMultiSelect label,
.stSlider label, .stTextInput label,
.stToggle label {
    font-family    : 'JetBrains Mono', monospace !important;
    font-size      : 10px !important;
    letter-spacing : 1px !important;
    color          : #8B949E !important;
}

/* ── Sidebar ────────────────────────────────────────────────────── */
[data-testid="stSidebar"] {
    background : #0D1117 !important;
    border-right: 1px solid #21262D !important;
}
[data-testid="stSidebar"] .stMarkdown {
    font-family: 'JetBrains Mono', monospace !important;
}

/* ── Scrollbar ──────────────────────────────────────────────────── */
::-webkit-scrollbar       { width: 5px; height: 5px; }
::-webkit-scrollbar-track { background: #0D1117; }
::-webkit-scrollbar-thumb { background: #21262D; border-radius: 3px; }
::-webkit-scrollbar-thumb:hover { background: #30363D; }

/* ── Alert boxes ────────────────────────────────────────────────── */
[data-testid="stAlert"] {
    font-family   : 'JetBrains Mono', monospace !important;
    font-size     : 11px !important;
    border-radius : 3px !important;
}

/* ── Code blocks ────────────────────────────────────────────────── */
.stCode, code {
    font-family : 'JetBrains Mono', monospace !important;
    font-size   : 11px !important;
}

/* ── Download button ────────────────────────────────────────────── */
[data-testid="stDownloadButton"] button {
    font-family  : 'JetBrains Mono', monospace !important;
    font-size    : 10px !important;
    background   : #161B22 !important;
    border       : 1px solid #30363D !important;
    color        : #8B949E !important;
}
[data-testid="stDownloadButton"] button:hover {
    border-color : #58A6FF !important;
    color        : #58A6FF !important;
}

/* ── Sidebar stat pill ──────────────────────────────────────────── */
.sb-stat {
    display         : flex;
    justify-content : space-between;
    align-items     : center;
    padding         : 5px 0;
    border-bottom   : 1px solid #21262D;
    font-size       : 10px;
}
.sb-stat-k { color: #8B949E; letter-spacing: 1px; }
.sb-stat-v { color: #E6EDF3; font-weight: 700; }

/* ── Critical banner pulse ──────────────────────────────────────── */
@keyframes pulse-border {
    0%,100% { border-color: #E5534B; }
    50%      { border-color: #ff8080; }
}
[data-testid="stAlert"][data-type="error"] {
    animation: pulse-border 2s ease-in-out infinite;
    border: 1px solid #E5534B;
}
</style>
"""


# ─────────────────────────────────────────────────────────────────────────────
# SIDEBAR — branding, live metrics, nav info
# ─────────────────────────────────────────────────────────────────────────────

_MOUNTAIN_SVG = """
<svg viewBox="0 0 120 80" xmlns="http://www.w3.org/2000/svg"
     width="120" style="display:block;margin:0 auto 8px;">
  <!-- Background sky -->
  <rect width="120" height="80" fill="#0D1117"/>
  <!-- Far mountains -->
  <polygon points="10,70 40,25 70,70" fill="#1a2535"/>
  <polygon points="50,70 80,20 110,70" fill="#1e2d42"/>
  <!-- Main peak -->
  <polygon points="35,70 60,8 85,70" fill="#2a3f5f"/>
  <!-- Snow cap -->
  <polygon points="52,22 60,8 68,22 60,18" fill="#E6EDF3"/>
  <!-- Ridge lines -->
  <line x1="60" y1="8"  x2="35" y2="70" stroke="#3a5070" stroke-width="0.5"/>
  <line x1="60" y1="8"  x2="85" y2="70" stroke="#3a5070" stroke-width="0.5"/>
  <!-- Stars -->
  <circle cx="20"  cy="12" r="0.8" fill="#58A6FF" opacity="0.8"/>
  <circle cx="95"  cy="8"  r="0.8" fill="#58A6FF" opacity="0.6"/>
  <circle cx="108" cy="18" r="0.6" fill="#E6EDF3"  opacity="0.5"/>
  <circle cx="8"   cy="20" r="0.6" fill="#E6EDF3"  opacity="0.4"/>
  <!-- Ground -->
  <rect x="0" y="68" width="120" height="12" fill="#0a0f18"/>
</svg>
"""


def _render_sidebar(silver_df) -> None:
    """Render the sidebar with mountain branding, live metrics and nav guide."""
    with st.sidebar:
        # ── Logo / branding ───────────────────────────────────────────────────
        st.markdown(_MOUNTAIN_SVG, unsafe_allow_html=True)
        st.markdown(
            "<div style='text-align:center;font-size:13px;font-weight:800;"
            "letter-spacing:2px;color:#E6EDF3;margin-bottom:2px;'>"
            "HIMALAYAN TREKKING</div>"
            "<div style='text-align:center;font-size:10px;letter-spacing:3px;"
            "color:#E5534B;margin-bottom:16px;'>SAFETY MONITOR</div>",
            unsafe_allow_html=True,
        )

        # ── Layer badges ──────────────────────────────────────────────────────
        st.markdown(
            "<div style='display:flex;gap:6px;justify-content:center;"
            "flex-wrap:wrap;margin-bottom:16px;'>"
            "<span style='font-size:8px;padding:2px 8px;border:1px solid #cd7f32;"
            "color:#cd7f32;letter-spacing:1px;'>▲ BRONZE</span>"
            "<span style='font-size:8px;padding:2px 8px;border:1px solid #58A6FF;"
            "color:#58A6FF;letter-spacing:1px;'>◆ SILVER</span>"
            "<span style='font-size:8px;padding:2px 8px;border:1px solid #D2A8FF;"
            "color:#D2A8FF;letter-spacing:1px;'>★ GOLD</span>"
            "</div>",
            unsafe_allow_html=True,
        )

        st.divider()

        # ── Live system metrics ───────────────────────────────────────────────
        st.markdown(
            "<div style='font-size:9px;letter-spacing:2px;color:#8B949E;"
            "text-transform:uppercase;margin-bottom:8px;'>Live Metrics</div>",
            unsafe_allow_html=True,
        )

        if not silver_df.empty:
            n_total    = len(silver_df)
            n_critical = int(silver_df["is_critical"].sum()) if "is_critical" in silver_df.columns else 0
            n_groups   = silver_df["group_id"].nunique() if "group_id" in silver_df.columns else 0
            n_members  = int(
                silver_df.drop_duplicates("group_id")["member_count"].sum()
            ) if "member_count" in silver_df.columns else 0

            stats = [
                ("Records",         str(n_total)),
                ("Trekker Groups",  str(n_groups)),
                ("Total Members",   str(n_members)),
                ("Critical Alerts", f"🔴 {n_critical}" if n_critical else "✅ 0"),
            ]
            html = "".join(
                f"<div class='sb-stat'>"
                f"<span class='sb-stat-k'>{k}</span>"
                f"<span class='sb-stat-v'>{v}</span>"
                f"</div>"
                for k, v in stats
            )
            st.markdown(html, unsafe_allow_html=True)
        else:
            st.markdown(
                "<div style='color:#E3B341;font-size:10px;'>⚠️ No data loaded</div>",
                unsafe_allow_html=True,
            )

        st.divider()

        # ── Tab navigation guide ──────────────────────────────────────────────
        st.markdown(
            "<div style='font-size:9px;letter-spacing:2px;color:#8B949E;"
            "text-transform:uppercase;margin-bottom:8px;'>Navigation</div>",
            unsafe_allow_html=True,
        )
        nav_items = [
            ("🗺️", "Command Center", "Live map + alerts"),
            ("📈", "Analytics",      "Gold layer charts"),
            ("⏱️", "Time Travel",    "Delta versioning"),
            ("🛠️", "Admin & Logs",   "Health + schema"),
        ]
        for icon, name, desc in nav_items:
            st.markdown(
                f"<div style='padding:5px 0;border-bottom:1px solid #21262D;'>"
                f"<span style='color:#E6EDF3;font-size:11px;'>{icon} {name}</span><br>"
                f"<span style='color:#8B949E;font-size:9px;'>{desc}</span>"
                f"</div>",
                unsafe_allow_html=True,
            )

        st.divider()

        # ── Refresh button ────────────────────────────────────────────────────
        if st.button("🔄 Refresh Data", use_container_width=True, type="secondary"):
            st.cache_data.clear()
            st.rerun()

        # ── Version watermark ─────────────────────────────────────────────────
        st.markdown(
            "<div style='font-size:8px;color:#30363D;text-align:center;"
            "margin-top:12px;letter-spacing:1px;'>v1.0.0 · Delta Architecture</div>",
            unsafe_allow_html=True,
        )


# ─────────────────────────────────────────────────────────────────────────────
# SESSION STATE
# ─────────────────────────────────────────────────────────────────────────────

def _init_session_state() -> None:
    """Initialise global session state keys before any tab can race."""
    defaults: dict = {
        "refresh_counter": 0,
    }
    for key, value in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = value


# ─────────────────────────────────────────────────────────────────────────────
# APPLICATION HEADER
# ─────────────────────────────────────────────────────────────────────────────

def _render_header(silver_version: str = "—") -> None:
    """Persistent top header with title, architecture breadcrumb and badges."""
    st.markdown(
        f"""
        <div class="app-header">
          <div>
            <div class="app-title">🏔️ Himalayan Trekking <em>Safety Monitor</em></div>
            <div class="app-sub">
              Delta Architecture · Bronze → Silver → Gold · Garhwal Himalayas, India
            </div>
          </div>
          <div class="app-badges">
            <span class="badge badge-delta">▲ DELTA LAKE</span>
            <span class="badge badge-silver">◆ SILVER v{silver_version}</span>
            <span class="badge badge-live">● LIVE</span>
            <span class="badge badge-v">APP v1.0.0</span>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

def main() -> None:
    """Application entry point — executed on every Streamlit interaction."""

    # Inject CSS first — before any content so styles apply immediately
    st.markdown(_CSS, unsafe_allow_html=True)

    _init_session_state()

    # ── Lazy imports (after sys.path and CSS are set) ─────────────────────────
    from src.data_engine import (
        is_data_configured,
        load_silver,
        load_silver_live,
        render_setup_guide,
        get_silver_metadata,
        APP_VERSION,
    )
    from tabs import (
        tab1_command_center,
        tab2_analytics,
        tab3_time_travel,
        tab4_admin,
    )

    # ── Gate: show setup guide if data folder is missing ─────────────────────
    if not is_data_configured():
        _render_header("—")
        _render_sidebar(pd.DataFrame())
        render_setup_guide()
        return

    import pandas as pd

    # ── Load data ─────────────────────────────────────────────────────────────
    with st.spinner("Loading Silver Delta Table…"):
        silver_df      = load_silver()        # full table — history / analytics
        silver_live_df = load_silver_live()   # pruned — live map

    # ── Get Silver version for header badge ───────────────────────────────────
    silver_version = "0"
    try:
        meta = get_silver_metadata()
        silver_version = str(meta.get("version", "0"))
    except Exception:
        pass

    # ── Render chrome ─────────────────────────────────────────────────────────
    _render_header(silver_version)
    _render_sidebar(silver_df)

    # ── Global critical alert banner (always visible across all tabs) ─────────
    if not silver_df.empty and "is_critical" in silver_df.columns:
        n_critical = int(silver_df["is_critical"].sum())
        if n_critical > 0:
            crit_groups = silver_df[silver_df["is_critical"]]["group_id"].unique()
            st.error(
                f"🚨 **{n_critical} CRITICAL RISK RECORDS** across "
                f"**{len(crit_groups)} group(s)**: "
                + ", ".join(f"**{g}**" for g in crit_groups)
                + "  —  Switch to 🗺️ Command Center for details.",
                icon="🚨",
            )
    elif silver_df.empty:
        st.warning(
            "⚠️ Silver table is empty or failed schema validation. "
            "Re-run the ETL pipeline and refresh."
        )

    # ── Tabs ──────────────────────────────────────────────────────────────────
    tab1, tab2, tab3, tab4 = st.tabs([
        "🗺️  Command Center",
        "📈  Safety Analytics",
        "⏱️  Time Travel",
        "🛠️  Admin & Logs",
    ])

    with tab1:
        # Tab 1 gets pruned live data for Folium map performance
        tab1_command_center.render(silver_live_df)

    with tab2:
        # Tab 2 gets full Silver for complete analytics
        tab2_analytics.render(silver_df)

    with tab3:
        # Tab 3 drives its own Delta reads via version slider
        tab3_time_travel.render(silver_df)

    with tab4:
        # Tab 4 uses full Silver for schema / admin views
        tab4_admin.render(silver_df)

    # ── Footer ────────────────────────────────────────────────────────────────
    rows = len(silver_df) if not silver_df.empty else 0
    st.markdown(
        f"<div style='margin-top:40px;padding-top:14px;"
        f"border-top:1px solid #21262D;"
        f"font-family:monospace;font-size:9px;color:#30363D;"
        f"display:flex;justify-content:space-between;flex-wrap:wrap;gap:6px;'>"
        f"<span>Himalayan Trekking Safety Monitor · Delta Architecture · v{APP_VERSION}</span>"
        f"<span>Python · Streamlit · deltalake · Folium · Plotly · PyArrow · pandas</span>"
        f"<span>Silver v{silver_version} · {rows} records · "
        f"Garhwal Himalayas, Uttarakhand, India</span>"
        f"</div>",
        unsafe_allow_html=True,
    )


if __name__ == "__main__":
    main()
