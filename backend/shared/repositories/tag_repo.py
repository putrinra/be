# backend/shared/repositories/tag_repo.py
"""
Tag configuration repository — shared between all three services.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Optional

from shared.db import get_conn, release_conn

logger = logging.getLogger(__name__)

_COLS = [
    "id", "device_id", "payload_tag", "display_name", "description", "unit",
    "warn_threshold", "crit_threshold", "scale_factor",
    "active", "dashboard_visible", "config_status", "save_to_db",
    "tag_type", "source_address",
]


@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


def get_tag_configs_for_device(device_id: str) -> dict[str, dict]:
    sql = f"""SELECT {', '.join(_COLS)} FROM tag_configs
              WHERE device_id = %s AND active = TRUE AND config_status = 'ACTIVE'"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (device_id,))
        return {r[2]: dict(zip(_COLS, r)) for r in cur.fetchall()}


def list_tag_configs(device_id: Optional[str] = None) -> list[dict]:
    sql = f"SELECT {', '.join(_COLS)} FROM tag_configs WHERE 1=1"
    params: list = []
    if device_id:
        sql += " AND device_id = %s"
        params.append(device_id)
    sql += " ORDER BY device_id, payload_tag"
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, params)
        return [dict(zip(_COLS, r)) for r in cur.fetchall()]


def list_tag_configs_active() -> list[dict]:
    sql = f"""SELECT {', '.join(_COLS)} FROM tag_configs
              WHERE active = TRUE AND config_status = 'ACTIVE'
              ORDER BY device_id, payload_tag"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql)
        return [dict(zip(_COLS, r)) for r in cur.fetchall()]


def list_tag_configs_grouped(device_ids: Optional[list[str]] = None) -> dict[str, list[dict]]:
    sql = f"SELECT {', '.join(_COLS)} FROM tag_configs WHERE 1=1"
    params: list = []
    if device_ids:
        sql += " AND device_id = ANY(%s)"
        params.append(device_ids)
    sql += " ORDER BY device_id, payload_tag"
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, params)
        rows = [dict(zip(_COLS, r)) for r in cur.fetchall()]
    grouped: dict[str, list[dict]] = {}
    for row in rows:
        grouped.setdefault(str(row["device_id"]), []).append(row)
    return grouped


def tag_has_logs(device_id: str, payload_tag: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "SELECT 1 FROM logs WHERE device_id = %s AND payload_tag = %s LIMIT 1",
            (device_id, payload_tag),
        )
        return cur.fetchone() is not None


def create_tag_config(device_id: str, data: dict) -> int:
    sql = """INSERT INTO tag_configs
                (device_id, payload_tag, display_name, description, unit,
                 warn_threshold, crit_threshold, scale_factor, active, config_status, save_to_db)
             VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'DRAFT', %s)
             RETURNING id"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (
            device_id, data["payload_tag"],
            data.get("display_name"), data.get("description"), data.get("unit"),
            data.get("warn_threshold"), data.get("crit_threshold"),
            data.get("scale_factor", 1.0), data.get("active", True),
            data.get("save_to_db", True),
        ))
        new_id = cur.fetchone()[0]
        c.commit()
        return new_id


def create_tag_config_full(device_id: str, data: dict) -> int:
    sql = """INSERT INTO tag_configs
                (device_id, payload_tag, display_name, description, unit,
                 warn_threshold, crit_threshold, scale_factor, active, config_status,
                 save_to_db, tag_type, source_address)
             VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'DRAFT',%s,%s,%s)
             RETURNING id"""
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (
            device_id, data["payload_tag"],
            data.get("display_name"), data.get("description"), data.get("unit"),
            data.get("warn_threshold"), data.get("crit_threshold"),
            data.get("scale_factor", 1.0), data.get("active", True),
            data.get("save_to_db", True),
            data.get("tag_type", "analog"),
            data.get("source_address") or data.get("payload_tag"),
        ))
        new_id = cur.fetchone()[0]
        c.commit()
        return new_id


def update_tag_config(device_id: str, payload_tag: str, data: dict) -> bool:
    fields = ["config_status = 'DRAFT'"]
    values: list = []
    for col in ("display_name", "description", "unit", "warn_threshold", "crit_threshold", "scale_factor", "active"):
        if col in data and data[col] is not None:
            fields.append(f"{col} = %s")
            values.append(data[col])
    if len(fields) == 1:
        return False
    values.extend([device_id, payload_tag])
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            f"UPDATE tag_configs SET {', '.join(fields)} WHERE device_id = %s AND payload_tag = %s",
            values,
        )
        c.commit()
        return cur.rowcount > 0


def update_tag_config_full(device_id: str, payload_tag: str, data: dict) -> bool:
    fields = ["config_status = 'DRAFT'"]
    values: list = []
    for col in ("display_name", "description", "unit", "warn_threshold", "crit_threshold",
                "scale_factor", "active", "save_to_db", "tag_type", "source_address"):
        if col in data:
            fields.append(f"{col} = %s")
            values.append(data[col])
    if len(fields) == 1:
        return False
    values.extend([device_id, payload_tag])
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            f"UPDATE tag_configs SET {', '.join(fields)} WHERE device_id = %s AND payload_tag = %s",
            values,
        )
        c.commit()
        return cur.rowcount > 0


def rename_tag(device_id: str, old_tag: str, new_tag: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE tag_configs SET payload_tag = %s, config_status = 'DRAFT' WHERE device_id = %s AND payload_tag = %s",
            (new_tag, device_id, old_tag),
        )
        c.commit()
        return cur.rowcount > 0


def set_save_to_db(device_id: str, payload_tag: str, save: bool) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE tag_configs SET save_to_db = %s, config_status = 'DRAFT' WHERE device_id = %s AND payload_tag = %s",
            (save, device_id, payload_tag),
        )
        c.commit()
        return cur.rowcount > 0


def deploy_tags(device_id: str, cur) -> int:
    cur.execute(
        "UPDATE tag_configs SET config_status = 'ACTIVE' WHERE device_id = %s AND config_status = 'DRAFT'",
        (device_id,),
    )
    return cur.rowcount


def set_dashboard_visible(device_id: str, payload_tag: str, visible: bool) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE tag_configs SET dashboard_visible = %s WHERE device_id = %s AND payload_tag = %s",
            (visible, device_id, payload_tag),
        )
        c.commit()
        return cur.rowcount > 0


def delete_tag_config(device_id: str, payload_tag: str) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "DELETE FROM tag_configs WHERE device_id = %s AND payload_tag = %s",
            (device_id, payload_tag),
        )
        c.commit()
        return cur.rowcount > 0