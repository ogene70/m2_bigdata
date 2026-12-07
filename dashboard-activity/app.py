"""Dashboard ActivityWatch - style skeuomorphique inspire Power Rangers.

Affiche :
- la liste des donnees disponibles dans le lakehouse (bucket ``activity`` / table Iceberg ``analytics.activity``)
- le top 5 des logiciels en termes d'usage
- le top 5 des fenetres en termes d'usage
"""

import io
import os
from datetime import datetime

import pandas as pd
import plotly.express as px
import s3fs
import streamlit as st
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "s3:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "root")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "root-134")
NESSIE_URI = os.getenv("NESSIE_URI", "http://nessie:19120/iceberg/")
NESSIE_WAREHOUSE = os.getenv("NESSIE_WAREHOUSE", "warehouse")
REGION = "us-east-1"
BUCKET = "activity"
ICEBERG_TABLE = "analytics.activity"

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


def get_fs():
    return s3fs.S3FileSystem(
        key=MINIO_ACCESS_KEY,
        secret=MINIO_SECRET_KEY,
        client_kwargs={"endpoint_url": f"http://{MINIO_ENDPOINT}"},
        config_kwargs={"signature_version": "s3v4"},
    )


@st.cache_resource
def get_s3_filesystem():
    return get_fs()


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


@st.cache_data(show_spinner=False, ttl=2)
def load_iceberg_activity():
    try:
        cat = iceberg_catalog()
        table = cat.load_table(ICEBERG_TABLE)
        df = table.scan().to_arrow().to_pandas()
        return sanitize_timestamps(df)
    except (NoSuchTableError, FileNotFoundError, RuntimeError, ValueError, OSError):
        return pd.DataFrame()
    except Exception:
        return pd.DataFrame()


def sanitize_timestamps(df):
    if df.empty or "timestamp" not in df.columns:
        return df
    ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df = df.copy()
    df["timestamp"] = ts
    return df


def load_parquet_activity():
    fs = get_s3_filesystem()
    try:
        entries = fs.find(f"{BUCKET}/")
    except Exception:
        return pd.DataFrame()
    parquets = [p for p in entries if p.endswith(".parquet")]
    frames = []
    for path in parquets:
        try:
            with fs.open(path, "rb") as handle:
                frames.append(pd.read_parquet(io.BytesIO(handle.read())))
        except Exception:
            continue
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True)
    return sanitize_timestamps(df)


def list_parquet_objects(fs):
    result = []
    try:
        found = fs.find(f"{BUCKET}/")
    except Exception:
        return result
    for path in found:
        if path.endswith(".parquet"):
            result.append(path)
    return sorted(result)


st.set_page_config(page_title="Activity Watch - Morpher", page_icon="⚡", layout="wide")
st.markdown(POWER_RANGERS_CSS, unsafe_allow_html=True)

st.markdown('<div class="ranger-title">⚡ ACTIVITY WATCH — MORPHER ⚡</div>', unsafe_allow_html=True)
st.caption("Tableau de bord skeuomorphique — Power Rangers edition")

# Chargement des donnees
with st.spinner("Chargement du lakehouse activity..."):
    df = load_iceberg_activity()
    source_label = "Iceberg (Nessie)"
    if df.empty:
        df = load_parquet_activity()
        source_label = "Parquet (MinIO)"

if df.empty:
    st.warning("Aucune donnee d'activite trouvee dans le lakehouse.")
    st.info(
        "Verifie que le producer tourne, que Redpanda Connect ecrit dans le bucket "
        "`activity` et que le job Spark `iceberg-ingest-activity` est actif."
    )
    st.stop()

# Normalisation minimale
for column in ("app", "title_hash", "title_preview", "afk_status", "hostname", "source"):
    if column not in df.columns:
        df[column] = None
df["duration"] = pd.to_numeric(df["duration"], errors="coerce").fillna(0.0)

# Sidebar
st.sidebar.markdown("### 🛰️ Controle du Morpher")
hostnames = sorted([h for h in df["hostname"].dropna().unique() if h])
selected_host = st.sidebar.selectbox("Hote", ["Tous"] + hostnames)
sources = sorted([s for s in df["source"].dropna().unique() if s])
selected_source = st.sidebar.multiselect("Source", sources, default=sources)

filtered = df.copy()
if selected_host != "Tous":
    filtered = filtered[filtered["hostname"] == selected_host]
if selected_source:
    filtered = filtered[filtered["source"].isin(selected_source)]

# Metriques
window_df = filtered[filtered["source"].astype(str).str.startswith("aw-watcher-window")]
total_duration = filtered["duration"].sum()
n_events = len(filtered)
n_apps = window_df["app"].dropna().nunique() if not window_df.empty else 0
n_hosts = filtered["hostname"].nunique()

cols = st.columns(4)
for col, (label, value) in zip(
    cols,
    [
        ("Evenements", f"{n_events:,}"),
        ("Duree totale (s)", f"{int(total_duration):,}"),
        ("Logiciels", f"{n_apps}"),
        ("Hotes", f"{n_hosts}"),
    ],
):
    col.markdown(
        f'<div class="metric-card"><div class="label">{label}</div>'
        f'<div class="value">{value}</div></div>',
        unsafe_allow_html=True,
    )

st.caption(f"Source : **{source_label}** — bucket `{BUCKET}`")

# Top 5 logiciels
st.markdown('<div class="ranger-panel">', unsafe_allow_html=True)
st.subheader("🏆 Top 5 des logiciels (usage)")
if window_df.empty:
    st.info("Aucun evenement de fenetre.")
else:
    top_apps = (
        window_df.groupby("app", dropna=True)["duration"]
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
if window_df.empty:
    st.info("Aucun evenement de fenetre.")
else:
    window_df = window_df.copy()
    window_df["fenetre"] = window_df.apply(
        lambda row: f"{row.get('app') or '(inconnu)'} — {row.get('title_preview') or ''}".strip(" —"),
        axis=1,
    )
    top_windows = (
        window_df.groupby("fenetre", dropna=True)["duration"]
        .sum()
        .sort_values(ascending=False)
        .head(5)
        .reset_index()
    )
    top_windows.columns = ["Fenetre", "Duree (s)"]
    fig = px.bar(
        top_windows,
        x="Duree (s)",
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

# Liste des donnees disponibles dans le lakehouse
st.markdown('<div class="ranger-panel">', unsafe_allow_html=True)
st.subheader("📋 Donnees disponibles dans le lakehouse")
display_cols = [
    c for c in ("timestamp", "hostname", "source", "app", "title_preview", "afk_status", "duration")
    if c in filtered.columns
]
st.dataframe(
    filtered[display_cols].sort_values("timestamp", ascending=False) if "timestamp" in filtered.columns else filtered[display_cols],
    use_container_width=True,
    hide_index=True,
)
fs = get_s3_filesystem()
parquet_objects = list_parquet_objects(fs)
st.caption(f"Objets Parquet dans le bucket `{BUCKET}` : {len(parquet_objects)}")
with st.expander("Voir les objets Parquet"):
    for obj in parquet_objects:
        st.code(obj)
st.markdown("</div>", unsafe_allow_html=True)
