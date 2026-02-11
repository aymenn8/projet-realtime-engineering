from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.pipeline_utils import is_anomaly, normalize_event, parse_raw_event


def test_parse_raw_event_valid_json():
    payload = '{"user_id": 12, "event": "click", "product_id": 42, "timestamp": 1700000000.123}'
    event = parse_raw_event(payload)

    assert event is not None
    assert event["user_id"] == 12
    assert event["event"] == "click"


def test_parse_raw_event_invalid_json_returns_none():
    payload = '{"user_id": 12, "event": "click"'
    assert parse_raw_event(payload) is None


def test_normalize_event_converts_timestamp_to_milliseconds():
    event = {
        "user_id": 7,
        "event": "Click",
        "product_id": 9,
        "timestamp": 1700000000.125,
    }

    normalized = normalize_event(event)

    assert normalized is not None
    assert normalized["timestamp_ms"] == 1700000000125
    assert normalized["event"] == "click"


def test_normalize_event_rejects_missing_fields():
    event = {"user_id": 1, "event": "click", "timestamp": 1700000000.5}
    assert normalize_event(event) is None


def test_is_anomaly_is_strictly_greater_than_threshold():
    assert is_anomaly(50, threshold=50) is False
    assert is_anomaly(51, threshold=50) is True
