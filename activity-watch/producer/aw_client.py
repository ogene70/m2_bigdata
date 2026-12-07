"""Client HTTP minimaliste pour l'API ActivityWatch (v0.14+).

On utilise uniquement la bibliotheque standard pour limiter les dependances.
"""

import json
import urllib.request

API_PREFIX = "/api/0"


def _get(url):
    """Effectue une requete GET et renvoie le JSON parse.

    ActivityWatch refuse les requetes dont l'en-tete ``Host`` ne correspond pas a
    localhost (protection CSRF). On force donc cet en-tete pour permettre
    l'acces depuis un conteneur Docker.
    """
    request = urllib.request.Request(url, headers={"Host": "localhost"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_info(base_url):
    """Recupere les informations de l'instance ActivityWatch (hostname, version)."""
    url = base_url.rstrip("/") + API_PREFIX + "/info"
    return _get(url)


def fetch_buckets(base_url):
    """Liste les buckets disponibles sur l'instance ActivityWatch."""
    url = base_url.rstrip("/") + API_PREFIX + "/buckets/"
    return _get(url)


def fetch_events(base_url, bucket_id, limit=500):
    """Recupere les derniers evenements d'un bucket (les plus recents d'abord)."""
    url = "{base}{prefix}/buckets/{bucket}/events?limit={limit}".format(
        base=base_url.rstrip("/"),
        prefix=API_PREFIX,
        bucket=bucket_id,
        limit=limit,
    )
    return _get(url)
