"""Publication des evenements vers Redpanda et archivage brut vers MinIO."""

import json
import uuid
from datetime import datetime
from io import BytesIO


class Publisher:
    """Encapsule un producteur Kafka et un client MinIO optionnel."""

    def __init__(self, brokers, topic, minio_client=None):
        from kafka import KafkaProducer

        self.producer = KafkaProducer(
            bootstrap_servers=brokers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            key_serializer=lambda value: value.encode("utf-8") if value else None,
            acks="all",
            retries=3,
        )
        self.topic = topic
        self.minio = minio_client

    def publish(self, event):
        """Envoie un evenement normalise sur le topic activity."""
        self.producer.send(self.topic, key=event.get("hostname"), value=event)

    def flush(self):
        """Force l'envoi de tous les messages en attente."""
        self.producer.flush()

    def upload_raw(self, bucket, events):
        """Archive un lot d'evenements bruts dans le bucket MinIO source."""
        if not self.minio or not events:
            return
        now = datetime.utcnow()
        object_key = "{date}/{time}-{uid}.json".format(
            date=now.strftime("%Y/%m/%d"),
            time=now.strftime("%H%M%S"),
            uid=uuid.uuid4().hex[:8],
        )
        payload = json.dumps(events).encode("utf-8")
        self.minio.put_object(
            bucket,
            object_key,
            BytesIO(payload),
            len(payload),
            content_type="application/json",
        )
        return object_key
