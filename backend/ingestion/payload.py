# backend/ingestion/payload.py
"""
Parses raw MQTT bytes into a list of TagReading domain objects.
Stateless — no DB or Redis dependencies.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Optional

from shared.schemas import TagReading

logger = logging.getLogger(__name__)


def parse_payload(
    raw: bytes, mqtt_topic: str
) -> Optional[tuple[list[TagReading], Optional[datetime]]]:
    """
    Returns (readings, ts_sensor) or None if payload is fundamentally invalid.
    Individual malformed entries inside d[] are silently skipped.

    Expected JSON format:
      {"d": [{"tag": "Node1:kWh", "value": 1234.5}], "ts": "2026-01-01T00:00:00Z"}
    """
    try:
        text = raw.decode("utf-8", errors="replace").strip()
    except Exception:
        logger.warning("Cannot decode payload bytes | topic=%s", mqtt_topic)
        return None

    try:
        obj = json.loads(text)
    except json.JSONDecodeError:
        logger.warning("Non-JSON payload | topic=%s | preview=%r", mqtt_topic, text[:80])
        return None

    if not isinstance(obj, dict):
        logger.warning("Payload root is not an object | topic=%s", mqtt_topic)
        return None

    # Parse optional global timestamp
    ts_sensor: Optional[datetime] = None
    ts_raw = obj.get("ts") or obj.get("timestamp")
    if ts_raw:
        try:
            ts_sensor = datetime.fromisoformat(str(ts_raw).replace("Z", "+00:00"))
        except ValueError:
            logger.debug("Unparseable timestamp %r — ignoring", ts_raw)

    d_array = obj.get("d")
    if not isinstance(d_array, list):
        logger.warning("Missing 'd' array | topic=%s", mqtt_topic)
        return None

    readings: list[TagReading] = []
    for entry in d_array:
        if not isinstance(entry, dict):
            continue
        tag     = entry.get("tag")
        raw_val = entry.get("value")
        if not tag or raw_val is None:
            continue
        try:
            value = float(raw_val)
        except (TypeError, ValueError):
            logger.debug("Non-numeric value for tag %r: %r", tag, raw_val)
            continue
        readings.append(TagReading(payload_tag=str(tag), value=value, ts_sensor=ts_sensor))

    return readings, ts_sensor