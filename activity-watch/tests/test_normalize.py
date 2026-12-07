import hashlib

from producer.normalize import normalize_event, _title_hash, _title_preview


def test_title_hash_sha256():
    title = "Hello World"
    assert _title_hash(title) == hashlib.sha256(title.encode()).hexdigest()
    assert _title_hash(None) == ""
    assert _title_hash("") == ""


def test_title_preview_truncation():
    long_title = "a" * 100
    preview = _title_preview(long_title, size=10)
    assert preview == "a" * 10 + "..."
    assert _title_preview("short") == "short"


def test_normalize_window_event():
    event = {
        "id": 42,
        "timestamp": "2026-11-20T10:00:00+00:00",
        "duration": 12.5,
        "data": {"app": "Code.exe", "title": "secret.txt - VS Code"},
    }
    result = normalize_event("aw-watcher-window_NenouX", event, "NenouX")
    assert result is not None
    assert result["source"] == "aw-watcher-window_NenouX"
    assert result["hostname"] == "NenouX"
    assert result["event_id"] == 42
    assert result["app"] == "Code.exe"
    assert result["title"] == "secret.txt - VS Code"
    assert result["title_hash"] == hashlib.sha256(b"secret.txt - VS Code").hexdigest()
    assert result["afk_status"] is None


def test_normalize_afk_event():
    event = {
        "id": 7,
        "timestamp": "2026-11-20T10:00:00+00:00",
        "duration": 3.0,
        "data": {"status": "not-afk"},
    }
    result = normalize_event("aw-watcher-afk_NenouX", event, "NenouX")
    assert result is not None
    assert result["afk_status"] == "not-afk"
    assert result["app"] is None
    assert result["title_hash"] == ""


def test_normalize_unknown_bucket_returns_none():
    event = {"id": 1, "data": {}}
    assert normalize_event("other-bucket", event, "host") is None
