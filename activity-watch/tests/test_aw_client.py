import json
from unittest.mock import patch, MagicMock

from producer import aw_client


def _mock_response(payload):
    response = MagicMock()
    response.read.return_value = json.dumps(payload).encode("utf-8")
    response.__enter__.return_value = response
    response.__exit__.return_value = False
    return response


def test_fetch_info():
    with patch("urllib.request.urlopen", return_value=_mock_response({"hostname": "NenouX", "version": "v0.14.3"})):
        info = aw_client.fetch_info("http://localhost:5600")
    assert info["hostname"] == "NenouX"


def test_fetch_buckets():
    payload = {"aw-watcher-window_NenouX": {"type": "currentwindow"}}
    with patch("urllib.request.urlopen", return_value=_mock_response(payload)):
        buckets = aw_client.fetch_buckets("http://localhost:5600")
    assert "aw-watcher-window_NenouX" in buckets


def test_fetch_events():
    payload = [{"id": 1, "timestamp": "t", "duration": 1.0, "data": {"app": "x"}}]
    with patch("urllib.request.urlopen", return_value=_mock_response(payload)):
        events = aw_client.fetch_events("http://localhost:5600", "aw-watcher-window_NenouX", limit=5)
    assert events[0]["id"] == 1
