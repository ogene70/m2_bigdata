"""Dashboard ActivityWatch des usages agreges par dbt dans la couche Gold."""

import os

import pandas as pd
import plotly.express as px
import streamlit as st
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

from gold import load_gold_tables as read_gold_tables

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "s3:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "root")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "root-134")
NESSIE_URI = os.getenv("NESSIE_URI", "http://nessie:19120/iceberg/")
NESSIE_WAREHOUSE = os.getenv("NESSIE_WAREHOUSE", "warehouse")
REGION = "us-east-1"
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))

RANGER_COLORS = ["#e30000", "#1e4fd8", "#ffd400", "#2ea44f", "#e84aa0", "#ff8c00"]

# --------------------------------------------------------------------------- #
# Style skeuomorphique Power Rangers
# --------------------------------------------------------------------------- #
POWER_RANGERS_CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Bangers&family=Orbitron:wght@500;700;900&display=swap');

.stApp {
    background:
        radial-gradient(circle at 20% 10%, rgba(227,0,0,0.18), transparent 40%),
        radial-gradient(circle at 80% 20%, rgba(30,79,216,0.18), transparent 40%),
        radial-gradient(circle at 50% 90%, rgba(255,212,0,0.12), transparent 45%),
        linear-gradient(180deg, #0b0f1a 0%, #151a2e 100%);
    color: #f1f5f9;
    font-family: 'Orbitron', sans-serif;
}

h1, h2, h3 {
    font-family: 'Bangers', cursive !important;
    letter-spacing: 2px;
    text-transform: uppercase;
    text-shadow: 0 0 6px rgba(255,212,0,0.6), 0 2px 0 #000;
}

.ranger-panel {
    background: linear-gradient(145deg, #1f2937, #0f172a);
    border: 3px solid #ffd400;
    border-radius: 18px;
    padding: 18px 20px;
    box-shadow:
        inset 0 2px 0 rgba(255,255,255,0.12),
        inset 0 -3px 0 rgba(0,0,0,0.6),
        0 8px 24px rgba(0,0,0,0.6),
        0 0 18px rgba(255,212,0,0.25);
    margin-bottom: 16px;
}

.ranger-title {
    background: linear-gradient(90deg, #e30000, #ffd400, #1e4fd8, #2ea44f, #e84aa0);
    -webkit-background-clip: text;
    background-clip: text;
    color: transparent;
    font-size: 2.6rem;
    font-family: 'Bangers', cursive;
    text-shadow: 0 0 2px #000;
}

.ranger-btn {
    background: linear-gradient(180deg, #ffd400 0%, #b8860b 100%);
    color: #0f172a;
    border: 2px solid #0f172a;
    border-radius: 12px;
    padding: 8px 18px;
    font-family: 'Bangers', cursive;
    font-size: 1.1rem;
    letter-spacing: 1px;
    box-shadow: inset 0 2px 0 rgba(255,255,255,0.5), 0 4px 0 #000;
    cursor: pointer;
}

.metric-card {
    background: linear-gradient(160deg, #1e293b, #0b1220);
    border: 2px solid #e30000;
    border-radius: 14px;
    padding: 14px;
    text-align: center;
    box-shadow: inset 0 1px 0 rgba(255,255,255,0.1), 0 6px 16px rgba(0,0,0,0.5);
}
.metric-card .label { color: #94a3b8; font-size: 0.8rem; text-transform: uppercase; }
.metric-card .value { color: #ffd400; font-size: 1.9rem; font-family: 'Bangers', cursive; }

.stDataFrame, .stTable { border: 2px solid #ffd400; border-radius: 12px; }

section[data-testid="stSidebar"] {
    background: linear-gradient(180deg, #0f172a, #1e293b);
    border-right: 3px solid #e30000;
}

.stButton > button {
    background: linear-gradient(180deg, #e30000, #8b0000) !important;
    color: #ffd400 !important;
    border: 2px solid #ffd400 !important;
    border-radius: 12px !important;
    font-family: 'Bangers', cursive !important;
    letter-spacing: 1px;
    box-shadow: 0 4px 0 #000 !important;
}
</style>
"""


@st.cache_resource
def iceberg_catalog():
    return load_catalog(
        "nessie",
        **{
            "type": "rest",
            "uri": NESSIE_URI,
            "warehouse": NESSIE_WAREHOUSE,
            "s3.endpoint": f"http://{MINIO_ENDPOINT}",
            "s3.access-key-id": MINIO_ACCESS_KEY,
            "s3.secret-access-key": MINIO_SECRET_KEY,
            "s3.region": REGION,
            "s3.path-style-access": "true",
        },
    )


@st.cache_data(show_spinner=False, ttl=REFRESH_SECONDS)
def load_gold_data():
    return read_gold_tables(iceberg_catalog())


def require_columns(frame, table_name, columns):
    missing = sorted(set(columns) - set(frame.columns))
    if missing:
        raise ValueError(
            f"Gold table analytics.{table_name} is missing columns: {', '.join(missing)}"
        )


st.set_page_config(page_title="Activity Watch - Morpher", page_icon="⚡", layout="wide")
st.markdown(POWER_RANGERS_CSS, unsafe_allow_html=True)

st.markdown('<div class="ranger-title">⚡ ACTIVITY WATCH — MORPHER ⚡</div>', unsafe_allow_html=True)
st.caption("Tableau de bord skeuomorphique — Power Rangers edition")

# Chargement des tables Gold uniquement
with st.spinner("Chargement des tables Gold depuis Iceberg..."):
    try:
        gold_tables = load_gold_data()
    except NoSuchTableError as error:
        st.error("Les tables Gold sont absentes. Lance `docker compose run --rm dbt dbt build`.")
        st.exception(error)
        st.stop()

app_usage = gold_tables["daily_app_usage"].copy()
window_usage = gold_tables["window_usage"].copy()
afk_summary = gold_tables["daily_afk_summary"].copy()

require_columns(
    app_usage,
    "daily_app_usage",
    ("activity_date", "hostname", "app", "event_count", "total_duration_seconds"),
)
require_columns(
    window_usage,
    "window_usage",
    ("hostname", "app", "title_preview", "event_count", "total_duration_seconds"),
)
require_columns(
    afk_summary,
    "daily_afk_summary",
    ("activity_date", "hostname", "afk_status", "event_count", "total_duration_seconds"),
)

app_usage["activity_date"] = pd.to_datetime(
    app_usage["activity_date"], errors="coerce"
).dt.date
afk_summary["activity_date"] = pd.to_datetime(
    afk_summary["activity_date"], errors="coerce"
).dt.date

if app_usage.empty and window_usage.empty and afk_summary.empty:
    st.warning("Les tables Gold existent, mais ne contiennent pas encore de donnees.")
    st.info("Verifie que l'ingestion Spark est active et que `dbt build` a termine.")
    st.stop()

# Sidebar
st.sidebar.markdown("### 🛰️ Controle du Morpher")
hosts = set()
for frame in (app_usage, window_usage, afk_summary):
    hosts.update(frame["hostname"].dropna().astype(str))
hostnames = sorted(hosts)
selected_host = st.sidebar.selectbox("Hote", ["Tous"] + hostnames)

available_dates = sorted(
    {
        date
        for frame in (app_usage, afk_summary)
        for date in frame["activity_date"].dropna()
    },
    reverse=True,
)
selected_date = st.sidebar.selectbox("Jour", ["Toutes"] + available_dates)

filtered_apps = app_usage
filtered_windows = window_usage
filtered_afk = afk_summary
if selected_host != "Tous":
    filtered_apps = filtered_apps[filtered_apps["hostname"].astype(str) == selected_host]
    filtered_windows = filtered_windows[filtered_windows["hostname"].astype(str) == selected_host]
    filtered_afk = filtered_afk[filtered_afk["hostname"].astype(str) == selected_host]
if selected_date != "Toutes":
    filtered_apps = filtered_apps[filtered_apps["activity_date"] == selected_date]
    filtered_afk = filtered_afk[filtered_afk["activity_date"] == selected_date]

# Metriques issues des agrégats Gold
n_events = int(filtered_apps["event_count"].sum())
total_duration_hours = filtered_apps["total_duration_seconds"].sum() / 3600
n_apps = filtered_apps["app"].dropna().nunique()
n_hosts = len(
    set(filtered_apps["hostname"].dropna().astype(str))
    | set(filtered_windows["hostname"].dropna().astype(str))
    | set(filtered_afk["hostname"].dropna().astype(str))
)

cols = st.columns(4)
for col, (label, value) in zip(
    cols,
    [
        ("Evenements fenetre", f"{n_events:,}"),
        ("Usage logiciel (h)", f"{total_duration_hours:,.1f}"),
        ("Logiciels", f"{n_apps}"),
        ("Hotes", f"{n_hosts}"),
    ],
):
    col.markdown(
        f'<div class="metric-card"><div class="label">{label}</div>'
        f'<div class="value">{value}</div></div>',
        unsafe_allow_html=True,
    )

st.caption(
    "Couche Gold : `analytics.daily_app_usage`, `analytics.window_usage` et "
    "`analytics.daily_afk_summary`."
)

# Top 5 logiciels
st.markdown('<div class="ranger-panel">', unsafe_allow_html=True)
st.subheader("🏆 Top 5 des logiciels (usage)")
if filtered_apps.empty:
    st.info("Aucune donnee Gold pour les filtres selectionnes.")
else:
    top_apps = (
        filtered_apps.groupby("app", dropna=True)["total_duration_seconds"]
        .sum()
        .sort_values(ascending=False)
        .head(5)
        .reset_index()
    )
    top_apps.columns = ["Logiciel", "Duree (s)"]
    fig = px.bar(
        top_apps,
        x="Duree (s)",
        y="Logiciel",
        orientation="h",
        color="Logiciel",
        color_discrete_sequence=RANGER_COLORS,
    )
    fig.update_layout(
        showlegend=False,
        height=360,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#f1f5f9"),
    )
    st.plotly_chart(fig, use_container_width=True)
st.markdown("</div>", unsafe_allow_html=True)

# Top 5 fenetres
st.markdown('<div class="ranger-panel">', unsafe_allow_html=True)
st.subheader("🪟 Top 5 des fenetres (usage)")
st.caption("Agregation sur toute la periode disponible dans la table Gold.")
if filtered_windows.empty:
    st.info("Aucune donnee Gold pour les filtres selectionnes.")
else:
    top_windows = filtered_windows.copy()
    top_windows["Fenetre"] = (
        top_windows["app"].fillna("(inconnu)").astype(str)
        + " — "
        + top_windows["title_preview"].fillna("").astype(str)
    )
    top_windows = top_windows.sort_values(
        "total_duration_seconds", ascending=False
    ).head(5)
    fig = px.bar(
        top_windows,
        x="total_duration_seconds",
        y="Fenetre",
        orientation="h",
        color="Fenetre",
        color_discrete_sequence=RANGER_COLORS,
    )
    fig.update_layout(
        showlegend=False,
        height=360,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#f1f5f9"),
    )
    st.plotly_chart(fig, use_container_width=True)
st.markdown("</div>", unsafe_allow_html=True)

# Syntheses Silver->Gold disponibles dans le tableau de bord
st.markdown('<div class="ranger-panel">', unsafe_allow_html=True)
st.subheader("📋 Usage quotidien par logiciel")
st.dataframe(
    filtered_apps.sort_values(
        ["activity_date", "total_duration_seconds"], ascending=[False, False]
    ),
    use_container_width=True,
    hide_index=True,
)
st.subheader("Statuts AFK par jour")
if filtered_afk.empty:
    st.info("Aucune synthese AFK pour les filtres selectionnes.")
else:
    afk_by_status = (
        filtered_afk.groupby("afk_status", dropna=False)["total_duration_seconds"]
        .sum()
        .reset_index()
    )
    afk_by_status["afk_status"] = afk_by_status["afk_status"].fillna("inconnu")
    st.plotly_chart(
        px.bar(
            afk_by_status,
            x="afk_status",
            y="total_duration_seconds",
            color="afk_status",
            color_discrete_sequence=RANGER_COLORS,
        ),
        use_container_width=True,
    )
    st.dataframe(
        filtered_afk.sort_values(
            ["activity_date", "total_duration_seconds"], ascending=[False, False]
        ),
        use_container_width=True,
        hide_index=True,
    )
st.markdown("</div>", unsafe_allow_html=True)
