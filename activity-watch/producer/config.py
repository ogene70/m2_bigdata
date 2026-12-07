"""Configuration du producer ActivityWatch.

Toutes les valeurs sont lues depuis l'environnement pour rester dockerisable.
"""

import os


def _split(value, default):
    raw = os.getenv(value, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


AW_BASE_URL = os.getenv("AW_BASE_URL", "http://host.docker.internal:5600")
REDPANDA_BROKERS = _split("REDPANDA_BROKERS", "localhost:9093")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "root")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "root-134")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "30"))
STATE_FILE = os.getenv("STATE_FILE", "/data/state.json")
ACTIVITY_TOPIC = os.getenv("ACTIVITY_TOPIC", "activity")

# Buckets ActivityWatch source (memes noms que l'application installee).
WINDOW_BUCKET = "aw-watcher-window_NenouX"
AFK_BUCKET = "aw-watcher-afk_NenouX"
SOURCE_BUCKETS = (WINDOW_BUCKET, AFK_BUCKET)
