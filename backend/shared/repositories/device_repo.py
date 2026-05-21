# backend/shared/repositories/device_repo.py
"""
Device repository — shared between all three services.
All DB I/O goes through the pool in shared/db.py.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Optional

from shared.db import get_conn, release_conn

logger = logging.getLogger(__name__)

_BASE_COLS = [
    "device_id", "mqtt_topic", "display_name", "location", "description",
    "active", "dashboard_collapsed", "config_status", "created_at", "updated_at",
    "unit_number", "device_type", "heartbeat_frequency",
    "username", "password", "ip_address", "port_number", "primary_device_address",
    "connection_status",
]


@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


def device_has_logs(device_id: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("SELECT 1 FROM logs WHERE device_id = %s LIMIT 1", (device_id,))
        return cur.fetchone() is not None


def list_devices(active_only: bool = False) -> list[dict]:
    sql = f"SELECT {', '.join(_BASE_COLS)} FROM devices WHERE 1=1"
    params: list = []
    if active_only:
        sql += " AND active = TRUE"
    sql += " ORDER BY device_id"
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, params)
        return [dict(zip(_BASE_COLS, r)) for r in cur.fetchall()]


def list_devices_active_config() -> list[dict]:
    sql = f"""SELECT {', '.join(_BASE_COLS)} FROM devices
              WHERE active = TRUE AND config_status = 'ACTIVE'
              ORDER BY device_id"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql)
        return [dict(zip(_BASE_COLS, r)) for r in cur.fetchall()]


def get_device(device_id: str) -> Optional[dict]:
    sql = f"SELECT {', '.join(_BASE_COLS)} FROM devices WHERE device_id = %s"
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (device_id,))
        row = cur.fetchone()
        return dict(zip(_BASE_COLS, row)) if row else None


def get_device_by_topic(mqtt_topic: str) -> Optional[dict]:
    cols = ["device_id", "mqtt_topic", "display_name", "location", "active"]
    sql  = f"SELECT {', '.join(cols)} FROM devices WHERE mqtt_topic = %s AND active = TRUE"
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (mqtt_topic,))
        row = cur.fetchone()
        return dict(zip(cols, row)) if row else None


def get_all_active_topics() -> set[str]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("SELECT mqtt_topic FROM devices WHERE active = TRUE AND config_status = 'ACTIVE'")
        return {r[0] for r in cur.fetchall()}


def create_device(data: dict) -> str:
    sql = """INSERT INTO devices
                (device_id, mqtt_topic, display_name, location, description, active, config_status)
             VALUES (%s, %s, %s, %s, %s, %s, 'DRAFT')
             RETURNING device_id"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (
            data["device_id"], data["mqtt_topic"],
            data.get("display_name"), data.get("location"),
            data.get("description"), data.get("active", True),
        ))
        new_id = cur.fetchone()[0]
        c.commit()
        return new_id


def create_device_full(data: dict) -> str:
    sql = """INSERT INTO devices
                (device_id, mqtt_topic, display_name, description, active, config_status,
                 unit_number, device_type, heartbeat_frequency, connection_status,
                 username, password, ip_address, port_number, primary_device_address)
             VALUES (%s,%s,%s,%s,%s,'DRAFT',%s,%s,%s,%s,%s,%s,%s,%s,%s)
             RETURNING device_id"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (
            data["device_id"], data["mqtt_topic"],
            data.get("display_name"), data.get("description"),
            data.get("active", True),
            data.get("unit_number", "0"),
            data.get("device_type", "MQTT"),
            data.get("heartbeat_frequency", 60),
            data.get("connection_status", "unknown"),
            data.get("username"), data.get("password"),
            data.get("ip_address"), data.get("port_number"),
            data.get("primary_device_address"),
        ))
        new_id = cur.fetchone()[0]
        c.commit()
        return new_id


def update_device(device_id: str, data: dict) -> bool:
    fields = ["config_status = 'DRAFT'", "connection_status = 'unknown'", "updated_at = NOW()"]
    values: list = []
    for col in ("display_name", "location", "description", "active", "mqtt_topic"):
        if col in data and data[col] is not None:
            fields.append(f"{col} = %s")
            values.append(data[col])
    values.append(device_id)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(f"UPDATE devices SET {', '.join(fields)} WHERE device_id = %s", values)
        c.commit()
        return cur.rowcount > 0


def update_device_full(device_id: str, data: dict) -> bool:
    fields = ["config_status = 'DRAFT'", "connection_status = 'unknown'", "updated_at = NOW()"]
    values: list = []
    updatable = (
        "mqtt_topic", "display_name", "description", "active",
        "unit_number", "device_type", "heartbeat_frequency",
        "username", "password", "ip_address", "port_number", "primary_device_address",
    )
    for col in updatable:
        if col in data:
            fields.append(f"{col} = %s")
            values.append(data[col])
    new_did = data.get("device_id")
    if new_did and new_did != device_id:
        fields.append("device_id = %s")
        values.append(new_did)
    values.append(device_id)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(f"UPDATE devices SET {', '.join(fields)} WHERE device_id = %s", values)
        c.commit()
        return cur.rowcount > 0


def rename_device(old_id: str, new_id: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE devices SET device_id = %s, config_status = 'DRAFT', updated_at = NOW() WHERE device_id = %s",
            (new_id, old_id),
        )
        c.commit()
        return cur.rowcount > 0


def deploy_device(device_id: str, cur) -> None:
    cur.execute(
        "UPDATE devices SET config_status = 'ACTIVE', connection_status = 'idle', updated_at = NOW() WHERE device_id = %s",
        (device_id,),
    )


def set_collapsed(device_id: str, collapsed: bool) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE devices SET dashboard_collapsed = %s, updated_at = NOW() WHERE device_id = %s",
            (collapsed, device_id),
        )
        c.commit()
        return cur.rowcount > 0


def delete_device(device_id: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("DELETE FROM devices WHERE device_id = %s", (device_id,))
        c.commit()
        return cur.rowcount > 0


def list_heartbeat_runtime() -> list[dict]:
    cols = ["device_id", "heartbeat_frequency", "connection_status", "updated_at", "last_seen"]
    sql = """
        SELECT d.device_id, d.heartbeat_frequency, d.connection_status, d.updated_at,
               MAX(mm.received_at) AS last_seen
        FROM devices d
        LEFT JOIN mqtt_messages mm ON mm.device_id = d.device_id
        WHERE d.active = TRUE AND d.config_status = 'ACTIVE'
        GROUP BY d.device_id, d.heartbeat_frequency, d.connection_status, d.updated_at
        ORDER BY d.device_id
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql)
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def set_connection_status(device_id: str, status: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE devices SET connection_status = %s WHERE device_id = %s",
            (status, device_id),
        )
        c.commit()
        return cur.rowcount > 0