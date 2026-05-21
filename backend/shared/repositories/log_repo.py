# backend/shared/repositories/log_repo.py
"""
Log repository — shared between the REST API service and worker service.
Ingestion service does NOT write logs directly; the worker does.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Optional

import psycopg2.extras

from shared.db import get_conn, release_conn
from shared.utils.time_utils import to_wib_string

logger = logging.getLogger(__name__)

@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


def batch_insert_logs(rows: list[tuple]) -> None:
    """Bulk-insert raw sensor readings into the logs table."""
    # Menambahkan unit dan display_name ke dalam query insert
    sql = "INSERT INTO logs (device_id, payload_tag, value, status, ts_sensor, unit, display_name) VALUES %s"
    with _conn() as c:
        psycopg2.extras.execute_values(c.cursor(), sql, rows)
        c.commit()


def insert_mqtt_message(device_id: str, tag_count: int, saved_count: int) -> None:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "INSERT INTO mqtt_messages (device_id, tag_count, saved_count) VALUES (%s, %s, %s)",
            (device_id, tag_count, saved_count),
        )
        c.commit()


def insert_raw_message(mqtt_topic: str, payload: Optional[str], reason: str) -> None:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "INSERT INTO raw_messages (mqtt_topic, payload, reason) VALUES (%s, %s, %s)",
            (mqtt_topic, payload, reason),
        )
        c.commit()


def get_kpi_stats_24h() -> dict:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            SELECT COUNT(*), SUM(tag_count), SUM(saved_count)
            FROM mqtt_messages
            WHERE received_at >= NOW() - INTERVAL '24 hours'
        """)
        row = cur.fetchone()
    return {
        "messages_24h":      int(row[0] or 0),
        "tags_received_24h": int(row[1] or 0),
        "tags_saved_24h":    int(row[2] or 0),
    }


def get_kpi_stats(hours: int = 24) -> dict:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            SELECT COUNT(*), SUM(tag_count), SUM(saved_count)
            FROM mqtt_messages
            WHERE received_at >= NOW() - (%s * INTERVAL '1 hour')
        """, (hours,))
        row = cur.fetchone()
    return {
        "messages_24h":      int(row[0] or 0),
        "tags_received_24h": int(row[1] or 0),
        "tags_saved_24h":    int(row[2] or 0),
    }


def query_logs(
    device_id:   Optional[str] = None,
    payload_tag: Optional[str] = None,
    status:      Optional[str] = None,
    limit:       int = 100,
    offset:      int = 0,
    hours:       Optional[int] = None,
    ts_from:     Optional[str] = None,
    ts_to:       Optional[str] = None,
) -> tuple[list[dict], int]:
    where  = "WHERE 1=1"
    params: list = []
    if device_id:
        where += " AND device_id = %s";   params.append(device_id)
    if payload_tag:
        where += " AND payload_tag = %s"; params.append(payload_tag)
    if status:
        where += " AND status = %s";      params.append(status.upper())
    if hours is not None:
        where += " AND ts_saved >= NOW() - (%s * INTERVAL '1 hour')"; params.append(hours)
    elif ts_from:
        where += " AND ts_saved >= %s";   params.append(ts_from)
    if ts_to:
        where += " AND ts_saved <= %s";   params.append(ts_to)

    # Menambahkan unit dan display_name ke hasil query
    cols = ["id", "device_id", "payload_tag", "value", "status", "ts_sensor", "ts_saved", "unit", "display_name"]
    with _conn() as c:
        cur = c.cursor()
        cur.execute(f"SELECT COUNT(*) FROM logs {where}", params)
        total = cur.fetchone()[0]
        cur.execute(
            f"SELECT {', '.join(cols)} FROM logs {where} ORDER BY ts_saved DESC LIMIT %s OFFSET %s",
            params + [limit, offset],
        )
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        for k in ("ts_sensor", "ts_saved", "last_update"): 
            if k in r:
                r[k] = to_wib_string(r[k])
    return rows, total


def get_device_status() -> list[dict]:
    sql = """
        SELECT d.device_id, d.display_name, d.location, d.dashboard_collapsed,
               tc.payload_tag, tc.display_name, tc.unit,
               tc.warn_threshold, tc.crit_threshold, tc.dashboard_visible, tc.save_to_db,
               latest.value, latest.status, latest.ts_sensor, latest.ts_saved,
               stat.total_readings, stat.avg_value, stat.max_value, stat.total_warn, stat.total_crit
        FROM devices d
        JOIN tag_configs tc ON tc.device_id = d.device_id AND tc.active = TRUE
        LEFT JOIN LATERAL (
            SELECT value, status, ts_sensor, ts_saved
            FROM logs WHERE device_id = d.device_id AND payload_tag = tc.payload_tag
            ORDER BY ts_saved DESC LIMIT 1
        ) latest ON TRUE
        LEFT JOIN (
            SELECT device_id, payload_tag,
                   COUNT(*) AS total_readings,
                   ROUND(AVG(value)::NUMERIC, 4) AS avg_value,
                   ROUND(MAX(value)::NUMERIC, 4) AS max_value,
                   COUNT(*) FILTER (WHERE status = 'WARNING')  AS total_warn,
                   COUNT(*) FILTER (WHERE status = 'CRITICAL') AS total_crit
            FROM logs WHERE ts_saved >= NOW() - INTERVAL '24 hours'
            GROUP BY device_id, payload_tag
        ) stat ON stat.device_id = d.device_id AND stat.payload_tag = tc.payload_tag
        WHERE d.active = TRUE
        ORDER BY d.device_id, tc.payload_tag
    """
    cols = [
        "device_id", "device_display", "location", "dashboard_collapsed",
        "payload_tag", "tag_display", "unit", "warn_threshold", "crit_threshold",
        "dashboard_visible", "save_to_db", "value", "status", "ts_sensor", "last_update",
        "total_readings", "avg_value", "max_value", "total_warn", "total_crit",
    ]
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql)
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        for k in ("ts_sensor", "ts_saved", "last_update"): 
            if k in r:
                r[k] = to_wib_string(r[k])
    return rows


def get_stats_24h() -> list[dict]:
    sql = """
        SELECT device_id, payload_tag,
               COUNT(*) AS total_readings,
               ROUND(AVG(value)::NUMERIC, 4) AS avg_value,
               ROUND(MAX(value)::NUMERIC, 4) AS max_value,
               ROUND(MIN(value)::NUMERIC, 4) AS min_value,
               COUNT(*) FILTER (WHERE status = 'WARNING')  AS total_warn,
               COUNT(*) FILTER (WHERE status = 'CRITICAL') AS total_crit,
               MAX(ts_saved) AS last_update,
               MAX(unit) AS unit,
               MAX(display_name) AS display_name
        FROM logs
        WHERE ts_saved >= NOW() - INTERVAL '24 hours'
        GROUP BY device_id, payload_tag
        ORDER BY device_id, payload_tag
    """
    cols = ["device_id", "payload_tag", "total_readings", "avg_value",
            "max_value", "min_value", "total_warn", "total_crit", "last_update", "unit", "display_name"]
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql)
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        r["last_update"] = to_wib_string(r.get("last_update"))
    return rows


def get_latest_tag_readings_for_devices(device_ids: list[str]) -> dict[tuple[str, str], dict]:
    if not device_ids:
        return {}
    sql = """
        SELECT DISTINCT ON (device_id, payload_tag)
               device_id, payload_tag, value, ts_saved
        FROM logs WHERE device_id = ANY(%s)
        ORDER BY device_id, payload_tag, ts_saved DESC
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (device_ids,))
        rows = cur.fetchall()
    return {
        (str(r[0]), str(r[1])): {"latest_value": r[2], "last_timestamp": to_wib_string(r[3])}
        for r in rows
    }


def query_raw_messages(limit: int = 50) -> list[dict]:
    sql = "SELECT id, mqtt_topic, payload, reason, received_at FROM raw_messages ORDER BY received_at DESC LIMIT %s"
    cols = ["id", "mqtt_topic", "payload", "reason", "received_at"]
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (limit,))
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        r["received_at"] = to_wib_string(r.get("received_at"))
    return rows


def get_mqtt_message_stats(hours: int = 24) -> list[dict]:
    sql = """
        SELECT device_id, COUNT(*), SUM(tag_count), SUM(saved_count), MAX(received_at)
        FROM mqtt_messages
        WHERE received_at >= NOW() - (%s * INTERVAL '1 hour')
        GROUP BY device_id ORDER BY device_id
    """
    cols = ["device_id", "messages", "tags_received", "tags_saved", "last_seen"]
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (hours,))
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        r["last_seen"] = to_wib_string(r.get("last_seen"))
    return rows