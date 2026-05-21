# backend/worker/telemetry_calculator.py
"""
Telemetry path calculations for the Worker service.

For non-energy tags (Voltage, Current, Power Factor, etc.) we compute
rolling statistics (avg, max, min) per 5-minute bucket and upsert into
analytics_telemetry_5m.

Uses upsert with incremental avg/max/min so multiple readings in the same
5m bucket accumulate correctly without reading existing data first.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)


def floor_to_5m(ts: datetime) -> datetime:
    """Truncate a UTC timestamp to the nearest 5-minute boundary."""
    return ts.replace(minute=(ts.minute // 5) * 5, second=0, microsecond=0)


def insert_telemetry_analytics(
    conn, device_id: str, payload_tag: str, ts_bucket: datetime, value: float,
    unit: Optional[str], display_name: Optional[str]
) -> None:
    """
    Upsert telemetry stats into analytics_telemetry_5m.

    On conflict, we incrementally update avg/max/min/count using the
    running-average formula: new_avg = (old_avg * n + new_val) / (n + 1)
    """
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO analytics_telemetry_5m
            (device_id, payload_tag, ts_bucket, avg_value, max_value, min_value, data_count, unit, display_name)
        VALUES (%s, %s, %s, %s, %s, %s, 1, %s, %s)
        ON CONFLICT (device_id, payload_tag, ts_bucket) DO UPDATE SET
            avg_value  = (analytics_telemetry_5m.avg_value * analytics_telemetry_5m.data_count
                          + EXCLUDED.avg_value)
                         / (analytics_telemetry_5m.data_count + 1),
            max_value  = GREATEST(analytics_telemetry_5m.max_value, EXCLUDED.max_value),
            min_value  = LEAST(analytics_telemetry_5m.min_value, EXCLUDED.min_value),
            data_count = analytics_telemetry_5m.data_count + 1,
            unit       = EXCLUDED.unit,
            display_name = EXCLUDED.display_name
    """, (device_id, payload_tag, ts_bucket, value, value, value, unit, display_name))


def process_telemetry_reading(
    conn, device_id: str, payload_tag: str, value: float, ts: datetime,
    unit: Optional[str], display_name: Optional[str]
) -> None:
    """Full telemetry pipeline for one non-energy reading."""
    ts_bucket = floor_to_5m(ts)
    insert_telemetry_analytics(conn, device_id, payload_tag, ts_bucket, value, unit, display_name)