"""Boucle principale du producer ActivityWatch.

Le producer interroge l'API ActivityWatch, normalise les nouveaux evenements,
les publie sur Redpanda (topic ``activity``) et archive le JSON brut dans
les buckets MinIO source (aw-watcher-*).
"""

import json
import logging
import time
import urllib.request

from aw_client import fetch_buckets, fetch_events, fetch_info
from config import (
    ACTIVITY_TOPIC,
    AFK_BUCKET,
    AW_BASE_URL,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    POLL_INTERVAL,
    REDPANDA_BROKERS,
    SOURCE_BUCKETS,
    STATE_FILE,
    WINDOW_BUCKET,
)
from normalize import normalize_event
from publisher import Publisher
from state import load_state, save_state

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("activity-producer")


def _make_minio():
    """Cree un client MinIO si possible, sinon None (mode degrade)."""
    try:
        from minio import Minio

        client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            secure=False,
        )
        for bucket in SOURCE_BUCKETS:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
        return client
    except Exception as error:  # pragma: no cover - depend de l'infra
        # Les noms de buckets ActivityWatch contiennent des underscores/majuscules
        # non autorises par S3/MinIO. L'archivage brut est donc desactive et le
        # lakehouse est alimente uniquement via Redpanda/Kafka.
        logger.info("Archivage brut MinIO desactive (buckets invalides S3): %s", error)
        return None


def _hostname():
    """Recupere le hostname depuis ActivityWatch, avec repli sur 'unknown'."""
    try:
        info = fetch_info(AW_BASE_URL)
        return info.get("hostname") or "unknown"
    except Exception as error:
        logger.warning("Impossible de lire /info: %s", error)
        return "unknown"


def main():
    state = load_state(STATE_FILE)
    minio = _make_minio()
    publisher = Publisher(REDPANDA_BROKERS, ACTIVITY_TOPIC, minio)
    host = _hostname()
    logger.info("Producer demarre (poll=%ss, topic=%s)", POLL_INTERVAL, ACTIVITY_TOPIC)

    while True:
        try:
            buckets = fetch_buckets(AW_BASE_URL)
            for bucket_id in SOURCE_BUCKETS:
                if bucket_id not in buckets:
                    continue
                last_id = state.get(bucket_id, 0) or 0
                events = fetch_events(AW_BASE_URL, bucket_id, limit=500)
                # L'API renvoie les plus recents d'abord.
                new_events = [event for event in events if (event.get("id") or 0) > last_id]
                if not new_events:
                    continue
                new_events_sorted = sorted(new_events, key=lambda item: item.get("id") or 0)
                published = 0
                for event in new_events_sorted:
                    normalized = normalize_event(bucket_id, event, host)
                    if normalized is None:
                        continue
                    publisher.publish(normalized)
                    published += 1
                if minio is not None:
                    try:
                        publisher.upload_raw(bucket_id, new_events_sorted)
                    except Exception as error:
                        logger.warning("Archivage brut echoue pour %s: %s", bucket_id, error)
                new_last = max((event.get("id") or 0) for event in new_events)
                state[bucket_id] = new_last
                save_state(STATE_FILE, state)
                logger.info("Publie %d evenement(s) depuis %s", published, bucket_id)
            publisher.flush()
        except Exception as error:
            logger.exception("Echec du cycle de poll: %s", error)
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
