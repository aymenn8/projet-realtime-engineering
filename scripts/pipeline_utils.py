"""Utility helpers for the ecommerce streaming pipeline."""

from __future__ import annotations

import json
from typing import Any, Dict, Optional


def parse_raw_event(raw_message: str) -> Optional[Dict[str, Any]]:
    """Parse a raw JSON string into a dict. Return None on malformed payloads."""
    try:
        event = json.loads(raw_message)
    except (TypeError, ValueError):
        return None

    if not isinstance(event, dict):
        return None

    return event


def normalize_event(event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Validate required fields and normalize timestamp to epoch milliseconds."""
    required_fields = {"user_id", "event", "timestamp", "product_id"}
    if not required_fields.issubset(set(event.keys())):
        return None

    try:
        user_id = int(event["user_id"])
        event_name = str(event["event"]).strip().lower()
        product_id = int(event["product_id"])
        timestamp_seconds = float(event["timestamp"])
    except (TypeError, ValueError):
        return None

    if user_id <= 0 or product_id < 0 or timestamp_seconds <= 0:
        return None

    timestamp_ms = int(timestamp_seconds * 1000)

    return {
        "user_id": user_id,
        "event": event_name,
        "product_id": product_id,
        "timestamp_ms": timestamp_ms,
    }


def is_anomaly(click_count: int, threshold: int = 50) -> bool:
    """Current anomaly rule: strict threshold breach within window."""
    return click_count > threshold
