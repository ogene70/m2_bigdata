"""Persistance de l'etat du producer (dernier event_id traite par bucket).

L'etat est stocke dans un fichier JSON monte en volume pour survivre aux
redemarrages du conteneur.
"""

import json
import os


def load_state(path):
    """Charge l'etat depuis le fichier JSON. Retourne {} si absent/corrompu."""
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}


def save_state(path, state):
    """Sauvegarde l'etat de maniere atomique (ecriture temporaire + rename)."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(state, handle)
    os.replace(temporary, path)
