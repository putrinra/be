# backend/shared/repositories/area_config_repo.py
"""
Area configuration repository — shared between REST API service and worker.
Manages area_nodes, area_tag_assignments, tou_config, usage_targets.
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from typing import Optional
from shared.utils.time_utils import to_wib_string
from shared.db import get_conn, release_conn

logger = logging.getLogger(__name__)


@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


def _log(cur, action: str, target_type: str, target_id: Optional[int], payload: dict, changed_by: str = "system"):
    cur.execute(
        """INSERT INTO area_config_logs (action, target_type, target_id, payload, changed_by)
           VALUES (%s, %s, %s, %s, %s)""",
        (action, target_type, target_id, json.dumps(payload), changed_by),
    )


# ── Area Nodes ────────────────────────────────────────────────────────────

def list_nodes() -> list[dict]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            SELECT n.id, n.name, n.level, n.parent_id, n.sort_order, n.created_at, n.updated_at,
                   a.id, a.device_id, a.payload_tag, a.value_mode,
                   tc.display_name, tc.unit, d.display_name
            FROM area_nodes n
            LEFT JOIN area_tag_assignments a ON a.area_node_id = n.id
            LEFT JOIN tag_configs tc ON tc.device_id = a.device_id AND tc.payload_tag = a.payload_tag
            LEFT JOIN devices d ON d.device_id = a.device_id
            ORDER BY n.level, n.parent_id NULLS FIRST, n.sort_order, n.id
        """)
        cols = [
            "id", "name", "level", "parent_id", "sort_order", "created_at", "updated_at",
            "assignment_id", "device_id", "payload_tag", "value_mode",
            "tag_display_name", "unit", "device_display_name",
        ]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        for k in ("created_at", "updated_at", "effective_from"): 
            if k in r:
                r[k] = to_wib_string(r[k])
    return rows


def get_node(node_id: int) -> Optional[dict]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            """SELECT n.id, n.name, n.level, n.parent_id, n.sort_order, n.created_at, n.updated_at,
                      a.id, a.device_id, a.payload_tag, a.value_mode,
                      tc.display_name, tc.unit, d.display_name
               FROM area_nodes n
               LEFT JOIN area_tag_assignments a ON a.area_node_id = n.id
               LEFT JOIN tag_configs tc ON tc.device_id = a.device_id AND tc.payload_tag = a.payload_tag
               LEFT JOIN devices d ON d.device_id = a.device_id
               WHERE n.id = %s""",
            (node_id,),
        )
        row = cur.fetchone()
    if not row:
        return None
    cols = [
        "id", "name", "level", "parent_id", "sort_order", "created_at", "updated_at",
        "assignment_id", "device_id", "payload_tag", "value_mode",
        "tag_display_name", "unit", "device_display_name",
    ]
    d = dict(zip(cols, row))
    for k in ("created_at", "updated_at"):
        d[k] = to_wib_string(d.get(k))
    return d


def create_node(name: str, level: int, parent_id: Optional[int], sort_order: int = 0,
                device_id: Optional[str] = None, payload_tag: Optional[str] = None,
                value_mode: str = "delta", changed_by: str = "system") -> int:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "INSERT INTO area_nodes (name, level, parent_id, sort_order) VALUES (%s, %s, %s, %s) RETURNING id",
            (name, level, parent_id, sort_order),
        )
        new_id = cur.fetchone()[0]
        _log(cur, "create_node", "node", new_id, {"name": name, "level": level, "parent_id": parent_id}, changed_by)
        if device_id and payload_tag:
            cur.execute(
                "INSERT INTO area_tag_assignments (area_node_id, device_id, payload_tag, value_mode) VALUES (%s,%s,%s,%s)",
                (new_id, device_id, payload_tag, value_mode),
            )
            _log(cur, "assign_tag", "assignment", new_id,
                 {"device_id": device_id, "payload_tag": payload_tag, "value_mode": value_mode}, changed_by)
        c.commit()
    return new_id


def update_node(node_id: int, data: dict, changed_by: str = "system") -> bool:
    node_fields = ["updated_at = NOW()"]
    node_values: list = []
    for col in ("name", "level", "parent_id", "sort_order"):
        if col in data:
            node_fields.append(f"{col} = %s")
            node_values.append(data[col])
    node_values.append(node_id)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(f"UPDATE area_nodes SET {', '.join(node_fields)} WHERE id = %s", node_values)
        if cur.rowcount == 0:
            return False
        _log(cur, "update_node", "node", node_id,
             {k: data[k] for k in data if k in ("name", "level", "parent_id", "sort_order")}, changed_by)
        if "device_id" in data or "payload_tag" in data or "value_mode" in data:
            did = data.get("device_id")
            pt  = data.get("payload_tag")
            vm  = data.get("value_mode", "delta")
            if did and pt:
                cur.execute(
                    """INSERT INTO area_tag_assignments (area_node_id, device_id, payload_tag, value_mode)
                       VALUES (%s,%s,%s,%s)
                       ON CONFLICT (area_node_id) DO UPDATE
                           SET device_id = EXCLUDED.device_id, payload_tag = EXCLUDED.payload_tag,
                               value_mode = EXCLUDED.value_mode""",
                    (node_id, did, pt, vm),
                )
                _log(cur, "assign_tag", "assignment", node_id,
                     {"device_id": did, "payload_tag": pt, "value_mode": vm}, changed_by)
            elif data.get("clear_tag"):
                cur.execute("DELETE FROM area_tag_assignments WHERE area_node_id = %s", (node_id,))
                _log(cur, "unassign_tag", "assignment", node_id, {}, changed_by)
            elif "value_mode" in data and did is None:
                cur.execute(
                    "UPDATE area_tag_assignments SET value_mode = %s WHERE area_node_id = %s",
                    (vm, node_id),
                )
        c.commit()
    return True


def delete_node(node_id: int, changed_by: str = "system") -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("DELETE FROM area_nodes WHERE id = %s", (node_id,))
        if cur.rowcount == 0:
            return False
        _log(cur, "delete_node", "node", node_id, {}, changed_by)
        c.commit()
    return True


# ── Tag Assignments ───────────────────────────────────────────────────────

def set_node_tag(node_id: int, device_id: str, payload_tag: str,
                 value_mode: str = "delta", changed_by: str = "system") -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            """INSERT INTO area_tag_assignments (area_node_id, device_id, payload_tag, value_mode)
               VALUES (%s,%s,%s,%s)
               ON CONFLICT (area_node_id) DO UPDATE
                   SET device_id = EXCLUDED.device_id, payload_tag = EXCLUDED.payload_tag,
                       value_mode = EXCLUDED.value_mode""",
            (node_id, device_id, payload_tag, value_mode),
        )
        _log(cur, "assign_tag", "assignment", node_id,
             {"device_id": device_id, "payload_tag": payload_tag, "value_mode": value_mode}, changed_by)
        c.commit()
    return True


def update_assignment_mode(node_id: int, value_mode: str, changed_by: str = "system") -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute(
            "UPDATE area_tag_assignments SET value_mode = %s WHERE area_node_id = %s",
            (value_mode, node_id),
        )
        if cur.rowcount == 0:
            return False
        _log(cur, "update_assignment", "assignment", node_id, {"value_mode": value_mode}, changed_by)
        c.commit()
    return True


def clear_node_tag(node_id: int, changed_by: str = "system") -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("DELETE FROM area_tag_assignments WHERE area_node_id = %s", (node_id,))
        if cur.rowcount == 0:
            return False
        _log(cur, "unassign_tag", "assignment", node_id, {}, changed_by)
        c.commit()
    return True


def get_assigned_tags() -> set[tuple[str, str]]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("SELECT device_id, payload_tag FROM area_tag_assignments")
        return {(r[0], r[1]) for r in cur.fetchall()}


def get_last_config_update() -> Optional[str]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("SELECT MAX(changed_at) FROM area_config_logs")
        row = cur.fetchone()
    return to_wib_string(row[0]) if row and row[0] else None


# ── TOU Config ────────────────────────────────────────────────────────────

def get_tou_config() -> Optional[dict]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            SELECT id, peak_start_hour, peak_end_hour, mid_start_hour, mid_end_hour,
                   tariff_peak, tariff_mid, tariff_offpeak, timezone_offset,
                   notes, updated_by, updated_at
            FROM tou_config ORDER BY updated_at DESC LIMIT 1
        """)
        row = cur.fetchone()
    if not row:
        return None
    cols = ["id", "peak_start_hour", "peak_end_hour", "mid_start_hour", "mid_end_hour",
            "tariff_peak", "tariff_mid", "tariff_offpeak", "timezone_offset",
            "notes", "updated_by", "updated_at"]
    d = dict(zip(cols, row))
    d["updated_at"] = to_wib_string(d.get("updated_at"))
    
    for k in ("tariff_peak", "tariff_mid", "tariff_offpeak"):
        if d[k] is not None:
            d[k] = float(d[k])
    return d


def upsert_tou_config(data: dict, updated_by: str = "system") -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("SELECT id FROM tou_config ORDER BY updated_at DESC LIMIT 1")
        row = cur.fetchone()
        if row:
            cur.execute("""
                UPDATE tou_config SET
                    peak_start_hour=%s, peak_end_hour=%s, mid_start_hour=%s, mid_end_hour=%s,
                    tariff_peak=%s, tariff_mid=%s, tariff_offpeak=%s,
                    timezone_offset=%s, notes=%s, updated_by=%s, updated_at=NOW()
                WHERE id=%s
            """, (
                data["peak_start_hour"], data["peak_end_hour"],
                data["mid_start_hour"],  data["mid_end_hour"],
                data["tariff_peak"],     data["tariff_mid"],   data["tariff_offpeak"],
                data["timezone_offset"], data.get("notes"), updated_by, row[0],
            ))
        else:
            cur.execute("""
                INSERT INTO tou_config
                    (peak_start_hour, peak_end_hour, mid_start_hour, mid_end_hour,
                     tariff_peak, tariff_mid, tariff_offpeak, timezone_offset, notes, updated_by)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                data["peak_start_hour"], data["peak_end_hour"],
                data["mid_start_hour"],  data["mid_end_hour"],
                data["tariff_peak"],     data["tariff_mid"],   data["tariff_offpeak"],
                data["timezone_offset"], data.get("notes"), updated_by,
            ))
        c.commit()
    return True


# ── Usage Targets ─────────────────────────────────────────────────────────

def list_targets(node_id: Optional[int] = None) -> list[dict]:
    sql = """
        SELECT t.id, t.area_node_id, t.period, t.target_kwh, t.effective_from,
               t.notes, t.created_by, t.created_at, t.updated_at, n.name
        FROM usage_targets t
        LEFT JOIN area_nodes n ON n.id = t.area_node_id
    """
    params: list = []
    if node_id is not None:
        sql += " WHERE t.area_node_id = %s"
        params.append(node_id)
    sql += " ORDER BY t.area_node_id NULLS FIRST, t.period, t.effective_from DESC"
    cols = ["id", "area_node_id", "period", "target_kwh", "effective_from",
            "notes", "created_by", "created_at", "updated_at", "node_name"]
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, params)
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    for r in rows:
        for k in ("created_at", "updated_at", "effective_from"): 
            if k in r:
                r[k] = to_wib_string(r[k])
                
        if r.get("target_kwh") is not None:
            r["target_kwh"] = float(r["target_kwh"])
    return rows


def create_target(data: dict, created_by: str = "system") -> int:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            INSERT INTO usage_targets (area_node_id, period, target_kwh, effective_from, notes, created_by)
            VALUES (%s, %s, %s, %s, %s, %s) RETURNING id
        """, (
            data.get("area_node_id"), data["period"], data["target_kwh"],
            data.get("effective_from", "today"), data.get("notes"), created_by,
        ))
        new_id = cur.fetchone()[0]
        c.commit()
    return new_id


def update_target(target_id: int, data: dict) -> bool:
    fields = ["updated_at = NOW()"]
    values: list = []
    for col in ("period", "target_kwh", "effective_from", "notes", "area_node_id"):
        if col in data:
            fields.append(f"{col} = %s")
            values.append(data[col])
    values.append(target_id)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(f"UPDATE usage_targets SET {', '.join(fields)} WHERE id = %s", values)
        ok = cur.rowcount > 0
        c.commit()
    return ok


def delete_target(target_id: int) -> bool:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("DELETE FROM usage_targets WHERE id = %s", (target_id,))
        ok = cur.rowcount > 0
        c.commit()
    return ok


# ── Conversion Factors ────────────────────────────────────────────────────

def get_conversion_factors() -> list[dict]:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            SELECT id, energy_type, tce_factor, effective_from, notes, updated_by, created_at
            FROM conversion_factors
            ORDER BY effective_from DESC
        """)
        cols = ["id", "energy_type", "tce_factor", "effective_from", "notes", "updated_by", "created_at"]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    
    for r in rows:
        r["tce_factor"] = float(r["tce_factor"])
        r["effective_from"] = r["effective_from"].isoformat() if r["effective_from"] else None
        r["created_at"] = to_wib_string(r.get("created_at"))
    return rows

def create_conversion_factor(data: dict, created_by: str = "system") -> int:
    with _conn() as c:
        cur = c.cursor()
        cur.execute("""
            INSERT INTO conversion_factors (energy_type, tce_factor, effective_from, notes, updated_by)
            VALUES (%s, %s, %s, %s, %s) RETURNING id
        """, (
            data.get("energy_type", "electricity"),
            data["tce_factor"],
            data["effective_from"],
            data.get("notes"),
            created_by
        ))
        new_id = cur.fetchone()[0]
        c.commit()
    return new_id