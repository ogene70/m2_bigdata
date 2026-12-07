"""Normalisation des evenements ActivityWatch vers le schema du topic ``activity``.

Le titre de fenetre est un champ potentiellement sensible (PII). On ne le
transmet donc jamais tel quel : on calcule un hash SHA-256 (pour regrouper
les fenetres identiques) et un apercu tronque (pour l'affichage). Le titre
complet reste uniquement dans le bucket source (raw).
"""

import hashlib


def _title_hash(title):
    """Retourne le hash SHA-256 du titre, ou une chaine vide si absent."""
    if not title:
        return ""
    return hashlib.sha256(title.encode("utf-8")).hexdigest()


def _title_preview(title, size=40):
    """Retourne un apercu tronque du titre (jamais le titre complet)."""
    if not title:
        return ""
    title = title.strip()
    if len(title) <= size:
        return title
    return title[:size] + "..."


def normalize_event(bucket_id, event, hostname):
    """Transforme un evenement ActivityWatch en dictionnaire normalise.

    Retourne ``None`` si le bucket n'est pas gere.
    """
    data = event.get("data") or {}
    base = {
        "source": bucket_id,
        "hostname": hostname or "unknown",
        "event_id": event.get("id"),
        "timestamp": event.get("timestamp"),
        "duration": event.get("duration"),
    }

    if bucket_id.startswith("aw-watcher-window"):
        title = data.get("title")
        base.update(
            {
                "app": data.get("app"),
                "title": title,
                "title_hash": _title_hash(title),
                "title_preview": _title_preview(title),
                "afk_status": None,
            }
        )
        return base

    if bucket_id.startswith("aw-watcher-afk"):
        base.update(
            {
                "app": None,
                "title": None,
                "title_hash": "",
                "title_preview": "",
                "afk_status": data.get("status"),
            }
        )
        return base

    return None
