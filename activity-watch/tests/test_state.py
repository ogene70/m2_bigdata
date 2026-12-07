import json
import os
import tempfile

from producer.state import load_state, save_state


def test_load_missing_returns_empty():
    path = os.path.join(tempfile.gettempdir(), "missing-state.json")
    if os.path.exists(path):
        os.remove(path)
    assert load_state(path) == {}


def test_save_and_load_roundtrip():
    fd, path = tempfile.mkstemp(suffix=".json")
    os.close(fd)
    os.remove(path)
    state = {"aw-watcher-window_NenouX": 42}
    save_state(path, state)
    assert load_state(path) == state
    os.remove(path)


def test_load_corrupted_returns_empty():
    fd, path = tempfile.mkstemp(suffix=".json")
    os.close(fd)
    with open(path, "w") as handle:
        handle.write("{not valid json")
    assert load_state(path) == {}
    os.remove(path)
