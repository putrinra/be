# backend/service/api/routes/energy.py
"""
Energy and Demand query endpoints — consumed by the EMS frontend (ECOWatch pages).

Smart Router:
  - If units="kWh" -> Reads from analytics_energy_* (SUM of delta_value)
  - If units="kW" or mode="raw" -> Reads from analytics_telemetry_* (avg_value or max_value)
"""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import APIRouter, Query
from shared.db import get_conn, release_conn
from shared.state_cache import get_latest_tag_reading

logger = logging.getLogger(__name__)
router = APIRouter(tags=["energy"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _pick_table(interval: str) -> str:
    """Map frontend interval string to the correct ENERGY analytics table."""
    n = interval.strip().lower()
    if n in ("year", "month", "week", "day"):
        return "analytics_energy_1d"
    if n == "hour":
        return "analytics_energy_1h"
    return "analytics_energy_5m"

def _pick_telemetry_table(interval: str) -> str:
    """Map frontend interval string to the correct TELEMETRY analytics table."""
    n = interval.strip().lower()
    if n in ("year", "month", "week", "day"):
        return "analytics_telemetry_1d"
    if n == "hour":
        return "analytics_telemetry_1h"
    return "analytics_telemetry_5m"

def _fmt_bucket(bucket: datetime, interval: str) -> str:
    if bucket.tzinfo:
        bucket = bucket.astimezone(timezone(timedelta(hours=7)))
    else:
        bucket = bucket + timedelta(hours=7)

    n = interval.strip().lower()
    if n == "year":
        return bucket.strftime("%Y")
    if n == "month":
        return bucket.strftime("%Y-%m")
    if n in ("week", "day"):
        return bucket.strftime("%Y-%m-%d")
    if n == "hour":
        return bucket.strftime("%Y-%m-%d %H:00")
    return bucket.strftime("%Y-%m-%d %H:%M")

def _parse_bound(value: Optional[str], is_end: bool) -> datetime:
    """Parse string WIB from query param, with fallback to start/end of current day."""
    wib = timezone(timedelta(hours=7))
    
    if not value:
        now_wib = datetime.now(timezone.utc).astimezone(wib).replace(tzinfo=None)
        if is_end:
            parsed = now_wib.replace(hour=23, minute=59, second=59, microsecond=0)
        else:
            parsed = now_wib.replace(hour=0, minute=0, second=0, microsecond=0)
        return parsed - timedelta(hours=7)

    text = value.strip()
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        try:
            parsed = datetime.fromisoformat(f"{text} 00:00:00")
        except ValueError:
            return _parse_bound(None, is_end)
            
    if parsed.tzinfo:
        parsed = parsed.astimezone(wib).replace(tzinfo=None)

    has_time = "T" in text or (" " in text and ":" in text)
    if is_end and not has_time:
        parsed = parsed.replace(hour=23, minute=59, second=59, microsecond=0)
    elif is_end and has_time:
        parsed = parsed.replace(minute=59, second=59, microsecond=0)

    return parsed - timedelta(hours=7)

def _get_active_tags(conn, unit_filter: Optional[str] = None) -> list[dict]:
    """Fetch ACTIVE tag configs joined with device info."""
    sql = """
        SELECT tc.device_id, tc.payload_tag, tc.display_name, tc.unit
        FROM tag_configs tc
        JOIN devices d ON d.device_id = tc.device_id
        WHERE tc.active = TRUE AND tc.config_status = 'ACTIVE' AND d.active = TRUE
    """
    params: list = []
    if unit_filter:
        sql += " AND LOWER(tc.unit) = %s"
        params.append(unit_filter.lower())
    sql += " ORDER BY tc.device_id, tc.payload_tag"
    cur = conn.cursor()
    cur.execute(sql, params)
    rows = []
    for device_id, payload_tag, display_name, unit in cur.fetchall():
        node = payload_tag.split(":")[0] if ":" in payload_tag else device_id
        rows.append({
            "device_id":    device_id,
            "payload_tag":  payload_tag,
            "display_name": display_name or payload_tag,
            "unit":         unit,
            "node":         node,
        })
    return rows


def _get_area_nodes(conn) -> list[dict]:
    cur = conn.cursor()
    cur.execute("""
        SELECT n.id, n.name, n.level, n.parent_id, n.sort_order,
               a.device_id, a.payload_tag, a.value_mode,
               tc.display_name, tc.unit
        FROM area_nodes n
        LEFT JOIN area_tag_assignments a ON a.area_node_id = n.id
        LEFT JOIN tag_configs tc
               ON tc.device_id = a.device_id AND tc.payload_tag = a.payload_tag
        ORDER BY n.level, n.parent_id NULLS FIRST, n.sort_order, n.id
    """)
    cols = ["id", "name", "level", "parent_id", "sort_order",
            "device_id", "payload_tag", "value_mode", "tag_display_name", "unit"]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _fetch_energy_from_analytics(
    conn, table: str, pairs: list[tuple], start: datetime, end: datetime
) -> dict[tuple, float]:
    """Fetch cumulative energy (SUM of delta_value)."""
    if not pairs:
        return {}
    placeholders = ",".join("(%s,%s)" for _ in pairs)
    flat = [v for p in pairs for v in p]
    sql = f"""
        SELECT device_id, payload_tag, ts_bucket, SUM(delta_value)
        FROM {table}
        WHERE ts_bucket >= %s AND ts_bucket <= %s
          AND (device_id, payload_tag) IN ({placeholders})
        GROUP BY device_id, payload_tag, ts_bucket
        ORDER BY ts_bucket
    """
    cur = conn.cursor()
    cur.execute(sql, [start, end] + flat)
    return {(r[0], r[1], r[2]): float(r[3] or 0) for r in cur.fetchall()}


def _fetch_telemetry_from_analytics(
    conn, table: str, pairs: list[tuple], start: datetime, end: datetime, use_max: bool = False
) -> dict[tuple, float]:
    """Fetch telemetry/demand data (avg_value or max_value)."""
    if not pairs:
        return {}
    placeholders = ",".join("(%s,%s)" for _ in pairs)
    flat = [v for p in pairs for v in p]
    val_col = "max_value" if use_max else "avg_value"
    sql = f"""
        SELECT device_id, payload_tag, ts_bucket, {val_col}
        FROM {table}
        WHERE ts_bucket >= %s AND ts_bucket <= %s
          AND (device_id, payload_tag) IN ({placeholders})
        ORDER BY ts_bucket
    """
    cur = conn.cursor()
    cur.execute(sql, [start, end] + flat)
    return {(r[0], r[1], r[2]): float(r[3] or 0) for r in cur.fetchall()}


# ---------------------------------------------------------------------------
# GET /energy  — per-tag time series
# ---------------------------------------------------------------------------

@router.get("/energy")
def energy(
    start:     Optional[str] = Query(default=None),
    end:       Optional[str] = Query(default=None),
    interval:  str           = Query(default="Hour"),
    units:     Optional[str] = Query(default="kWh"),
    device_id: Optional[str] = Query(default=None),
    node:      Optional[str] = Query(default=None),
    mode:      Optional[str] = Query(default=None),
    payload_tag: Optional[str] = Query(default=None),
):
    start_dt = _parse_bound(start, False)
    end_dt   = _parse_bound(end,   True)
    conn     = get_conn()
    try:
        all_tags = _get_active_tags(conn, unit_filter=units)
        if device_id:
            all_tags = [t for t in all_tags if t["device_id"] == device_id]
        if node:
            all_tags = [t for t in all_tags if t["node"] == node]
        if payload_tag:
            all_tags = [t for t in all_tags if t["payload_tag"] == payload_tag]
        if not all_tags:
            return []

        pairs = [(t["device_id"], t["payload_tag"]) for t in all_tags]
        
        # SMART ROUTING: Determine if frontend is asking for Telemetry (kW) or raw Cumulative (mode=raw)
        is_telemetry = (units and units.lower() != "kwh") or (mode == "raw")
        use_max = (mode == "raw") # For cumulative raw readings, grab the max reached in that bucket

        if is_telemetry:
            table = _pick_telemetry_table(interval)
            raw = _fetch_telemetry_from_analytics(conn, table, pairs, start_dt, end_dt, use_max)
        else:
            table = _pick_table(interval)
            raw = _fetch_energy_from_analytics(conn, table, pairs, start_dt, end_dt)

        tag_index = {(t["device_id"], t["payload_tag"]): t for t in all_tags}

        response = []
        for (dev, tag, bucket), value in raw.items():
            info = tag_index.get((dev, tag), {})
            # Frontend mapping quirks mitigation: supply the value in all 3 possible keys
            response.append({
                "tag_name":    info.get("display_name", tag),
                "value_kwh":   round(value, 4), 
                "value_kw":    round(value, 4),
                "value":       round(value, 4),
                "timestamp":   _fmt_bucket(bucket, interval),
                "device_id":   dev,
                "node":        info.get("node", dev),
                "payload_tag": tag,
                "unit":        info.get("unit"),
                "parent_name": info.get("node"),
                "children_names": [],
            })

        response.sort(key=lambda r: (r["timestamp"], r["device_id"], r["payload_tag"]))
        return response
    except Exception as exc:
        logger.error("Energy query error: %s", exc)
        return []
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/by-node — aggregated by tag-prefix node
# ---------------------------------------------------------------------------

@router.get("/energy/by-node")
def energy_by_node(
    start:     Optional[str] = Query(default=None),
    end:       Optional[str] = Query(default=None),
    interval:  str           = Query(default="Hour"),
    units:     Optional[str] = Query(default="kWh"),
    device_id: Optional[str] = Query(default=None),
):
    start_dt = _parse_bound(start, False)
    end_dt   = _parse_bound(end,   True)
    conn     = get_conn()
    try:
        all_tags = _get_active_tags(conn, unit_filter=units)
        if device_id:
            all_tags = [t for t in all_tags if t["device_id"] == device_id]
        if not all_tags:
            return []

        pairs = [(t["device_id"], t["payload_tag"]) for t in all_tags]
        
        is_telemetry = (units and units.lower() != "kwh")
        if is_telemetry:
            table = _pick_telemetry_table(interval)
            raw = _fetch_telemetry_from_analytics(conn, table, pairs, start_dt, end_dt)
        else:
            table = _pick_table(interval)
            raw = _fetch_energy_from_analytics(conn, table, pairs, start_dt, end_dt)

        tag_index    = {(t["device_id"], t["payload_tag"]): t for t in all_tags}
        node_buckets: dict[tuple, float] = defaultdict(float)
        node_children: dict[tuple, list] = defaultdict(list)

        for t in all_tags:
            node_children[(t["device_id"], t["node"])].append(t["display_name"])

        for (dev, tag, bucket), value in raw.items():
            info = tag_index.get((dev, tag), {})
            node = info.get("node", dev)
            node_buckets[(dev, node, bucket)] += value

        response = []
        for (dev, node, bucket), value in node_buckets.items():
            response.append({
                "tag_name":       node,
                "value_kwh":      round(value, 4),
                "timestamp":      _fmt_bucket(bucket, interval),
                "device_id":      dev,
                "node":           node,
                "unit":           units,
                "parent_name":    dev,
                "children_names": node_children.get((dev, node), []),
            })

        response.sort(key=lambda r: (r["timestamp"], r["device_id"], r["tag_name"]))
        return response
    except Exception as exc:
        logger.error("Energy by-node error: %s", exc)
        return []
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/by-device — aggregated by device
# ---------------------------------------------------------------------------

@router.get("/energy/by-device")
def energy_by_device(
    start:    Optional[str] = Query(default=None),
    end:      Optional[str] = Query(default=None),
    interval: str           = Query(default="Month"),
    units:    Optional[str] = Query(default="kWh"),
):
    start_dt = _parse_bound(start, False)
    end_dt   = _parse_bound(end,   True)
    conn     = get_conn()
    try:
        all_tags = _get_active_tags(conn, unit_filter=units)
        if not all_tags:
            return []

        cur = conn.cursor()
        cur.execute("SELECT device_id, display_name FROM devices WHERE active = TRUE")
        devices = {r[0]: r[1] or r[0] for r in cur.fetchall()}

        pairs = [(t["device_id"], t["payload_tag"]) for t in all_tags]
        
        is_telemetry = (units and units.lower() != "kwh")
        if is_telemetry:
            table = _pick_telemetry_table(interval)
            raw = _fetch_telemetry_from_analytics(conn, table, pairs, start_dt, end_dt)
        else:
            table = _pick_table(interval)
            raw = _fetch_energy_from_analytics(conn, table, pairs, start_dt, end_dt)

        dev_buckets: dict[tuple, float] = defaultdict(float)
        for (dev, _tag, bucket), value in raw.items():
            dev_buckets[(dev, bucket)] += value

        response = []
        for (dev, bucket), value in dev_buckets.items():
            response.append({
                "tag_name":       devices.get(dev, dev),
                "device_id":      dev,
                "value_kwh":      round(value, 4),
                "timestamp":      _fmt_bucket(bucket, interval),
                "unit":           units,
                "parent_name":    None,
                "children_names": [],
            })

        response.sort(key=lambda r: (r["timestamp"], r["device_id"]))
        return response
    except Exception as exc:
        logger.error("Energy by-device error: %s", exc)
        return []
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/by-area — aggregated by configured area node (level-aware)
# ---------------------------------------------------------------------------

@router.get("/energy/by-area")
def energy_by_area(
    start:     Optional[str] = Query(default=None),
    end:       Optional[str] = Query(default=None),
    interval:  str           = Query(default="Month"),
    units:     Optional[str] = Query(default="kWh"),
    level:     Optional[int] = Query(default=None),
    parent_id: Optional[int] = Query(default=None),
    node_id:   Optional[int] = Query(default=None),
):
    start_dt = _parse_bound(start, False)
    end_dt   = _parse_bound(end,   True)
    conn     = get_conn()
    try:
        area_nodes = _get_area_nodes(conn)
        if not area_nodes:
            return []

        node_map     = {n["id"]: n for n in area_nodes}
        children_map: dict[int, list] = defaultdict(list)
        for n in area_nodes:
            if n["parent_id"] is not None:
                children_map[n["parent_id"]].append(n)

        # Select target nodes
        if node_id is not None:
            target_nodes = [n for n in area_nodes if n["id"] == node_id]
        elif level is not None:
            target_nodes = [n for n in area_nodes if n["level"] == level]
            if parent_id is not None:
                target_nodes = [n for n in target_nodes if n["parent_id"] == parent_id]
        else:
            target_nodes = area_nodes

        if not target_nodes:
            return []

        def _descendant_tags(nid: int) -> list[tuple[str, str]]:
            n = node_map.get(nid)
            if not n:
                return []
            tags = []
            if n.get("device_id") and n.get("payload_tag"):
                tags.append((n["device_id"], n["payload_tag"]))
            for child in children_map.get(nid, []):
                tags.extend(_descendant_tags(child["id"]))
            return tags

        unit_pairs: Optional[set] = None
        if units:
            unit_tags  = _get_active_tags(conn, unit_filter=units)
            unit_pairs = {(t["device_id"], t["payload_tag"]) for t in unit_tags}

        all_pairs: set[tuple] = set()
        for tn in target_nodes:
            for pair in _descendant_tags(tn["id"]):
                if unit_pairs is None or pair in unit_pairs:
                    all_pairs.add(pair)

        if not all_pairs:
            return []

        is_telemetry = (units and units.lower() != "kwh")
        if is_telemetry:
            table = _pick_telemetry_table(interval)
            raw = _fetch_telemetry_from_analytics(conn, table, list(all_pairs), start_dt, end_dt)
        else:
            table = _pick_table(interval)
            raw = _fetch_energy_from_analytics(conn, table, list(all_pairs), start_dt, end_dt)

        node_buckets: dict[tuple, float] = defaultdict(float)
        for tn in target_nodes:
            desc = {p for p in _descendant_tags(tn["id"])
                    if unit_pairs is None or p in unit_pairs}
            for (dev, tag, bucket), value in raw.items():
                if (dev, tag) in desc:
                    node_buckets[(tn["id"], tn["name"], tn["level"], bucket)] += value

        response = []
        for (nid, nname, nlevel, bucket), value in node_buckets.items():
            parent = node_map.get(node_map.get(nid, {}).get("parent_id"))
            response.append({
                "area_id":     nid,
                "area_name":   nname,
                "level":       nlevel,
                "tag_name":    nname,
                "value_kwh":   round(value, 4),
                "timestamp":   _fmt_bucket(bucket, interval),
                "unit":        units,
                "parent_name": parent["name"] if parent else None,
            })

        response.sort(key=lambda r: (r["timestamp"], r["level"], r["area_name"]))
        return response
    except Exception as exc:
        logger.error("Energy by-area error: %s", exc)
        return []
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/realtime — latest kW reading (from energy_latest_state)
# ---------------------------------------------------------------------------

@router.get("/energy/realtime")
def energy_realtime(units: Optional[str] = Query(default="kW")):
    conn = get_conn()
    try:
        tags = _get_active_tags(conn, unit_filter=units)
        if not tags:
            return {"total_kw": 0, "data": []}

        pairs = [(t["device_id"], t["payload_tag"]) for t in tags]
        state_map = {}
        for dev, tag in pairs:
            redis_data = get_latest_tag_reading(dev, tag)
            if redis_data and "value" in redis_data:
                state_map[(dev, tag)] = float(redis_data["value"])

        tag_index = {(t["device_id"], t["payload_tag"]): t for t in tags}
        result = []
        total  = 0.0
        for (dev, tag), val in state_map.items():
            info = tag_index.get((dev, tag), {})
            total += val
            result.append({
                "device_id":   dev,
                "payload_tag": tag,
                "tag_name":    info.get("display_name", tag),
                "node":        info.get("node", dev),
                "value_kw":    round(val, 4),
            })

        return {"total_kw": round(total, 4), "data": result}
    except Exception as exc:
        logger.error("Realtime energy error: %s", exc)
        return {"total_kw": 0, "data": []}
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/devices — devices that have energy tags
# ---------------------------------------------------------------------------

@router.get("/energy/devices")
def energy_devices():
    conn = get_conn()
    try:
        all_tags = _get_active_tags(conn)
        cur = conn.cursor()
        cur.execute(
            "SELECT device_id, display_name, location FROM devices WHERE active = TRUE ORDER BY device_id"
        )
        devices = {r[0]: {"display_name": r[1] or r[0], "location": r[2]} for r in cur.fetchall()}

        dev_nodes: dict[str, set] = defaultdict(set)
        for t in all_tags:
            dev_nodes[t["device_id"]].add(t["node"])

        result = [
            {
                "device_id":    did,
                "display_name": devices.get(did, {}).get("display_name", did),
                "location":     devices.get(did, {}).get("location"),
                "nodes":        sorted(nodes),
            }
            for did, nodes in dev_nodes.items()
        ]
        result.sort(key=lambda d: d["device_id"])
        return {"total": len(result), "data": result}
    except Exception as exc:
        logger.error("Energy devices error: %s", exc)
        return {"total": 0, "data": []}
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/tree — fallback hierarchy tree (tag-prefix based)
# ---------------------------------------------------------------------------

@router.get("/energy/tree")
def energy_tree():
    conn = get_conn()
    try:
        all_tags = _get_active_tags(conn)
        cur = conn.cursor()
        cur.execute(
            "SELECT device_id, display_name FROM devices WHERE active = TRUE ORDER BY device_id"
        )
        devices = {r[0]: r[1] or r[0] for r in cur.fetchall()}

        dev_nodes: dict[str, set] = defaultdict(set)
        for t in all_tags:
            dev_nodes[t["device_id"]].add(t["node"])

        children = []
        for dev_id in sorted(dev_nodes.keys()):
            nodes = sorted(dev_nodes[dev_id])
            children.append({
                "title":     devices.get(dev_id, dev_id),
                "key":       f"device:{dev_id}",
                "device_id": dev_id,
                "children": [
                    {"title": n, "key": f"node:{dev_id}:{n}", "device_id": dev_id, "node": n}
                    for n in nodes
                ],
            })

        return {"tree": [{"title": "Site", "key": "site:root", "children": children}]}
    except Exception as exc:
        logger.error("Energy tree error: %s", exc)
        return {"tree": []}
    finally:
        release_conn(conn)


# ---------------------------------------------------------------------------
# GET /energy/tou — TOU period breakdown from analytics_energy_*
# ---------------------------------------------------------------------------

_DEFAULT_TARIFF_PEAK    = 1699.53
_DEFAULT_TARIFF_MID     = 1444.70
_DEFAULT_TARIFF_OFFPEAK = 1039.00


def _get_tou_config(conn) -> dict:
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT peak_start_hour, peak_end_hour, mid_start_hour, mid_end_hour,
                   tariff_peak, tariff_mid, tariff_offpeak, timezone_offset
            FROM tou_config ORDER BY updated_at DESC LIMIT 1
        """)
        row = cur.fetchone()
        if row:
            return {
                "peak_start_hour": row[0], "peak_end_hour":   row[1],
                "mid_start_hour":  row[2], "mid_end_hour":    row[3],
                "tariff_peak":     float(row[4]),
                "tariff_mid":      float(row[5]),
                "tariff_offpeak":  float(row[6]),
                "timezone_offset": row[7],
            }
    except Exception:
        pass
    return {
        "peak_start_hour": 17, "peak_end_hour": 22,
        "mid_start_hour": 6,   "mid_end_hour":  17,
        "tariff_peak":    _DEFAULT_TARIFF_PEAK,
        "tariff_mid":     _DEFAULT_TARIFF_MID,
        "tariff_offpeak": _DEFAULT_TARIFF_OFFPEAK,
        "timezone_offset": 7,
    }


@router.get("/energy/tou")
def energy_tou(
    start:     Optional[str] = Query(default=None),
    end:       Optional[str] = Query(default=None),
    interval:  str           = Query(default="Day"),
    device_id: Optional[str] = Query(default=None),
    node:      Optional[str] = Query(default=None),
):
    start_dt = _parse_bound(start, False)
    end_dt   = _parse_bound(end,   True)
    conn     = get_conn()
    try:
        tou      = _get_tou_config(conn)
        all_tags = _get_active_tags(conn, unit_filter="kWh")
        if device_id:
            all_tags = [t for t in all_tags if t["device_id"] == device_id]
        if node:
            all_tags = [t for t in all_tags if t["node"] == node]
        if not all_tags:
            empty = {"peak_kwh": 0, "mid_kwh": 0, "offpeak_kwh": 0,
                     "peak_cost": 0, "mid_cost": 0, "offpeak_cost": 0}
            return {"summary": empty, "trend": [], "by_tag": []}

        pairs = [(t["device_id"], t["payload_tag"]) for t in all_tags]
        placeholders = ",".join("(%s,%s)" for _ in pairs)
        flat = [v for p in pairs for v in p]

        table = _pick_table(interval)

        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT device_id, payload_tag, ts_bucket, tou_category,
                   SUM(delta_value), SUM(cost)
            FROM {table}
            WHERE ts_bucket >= %s AND ts_bucket <= %s
              AND (device_id, payload_tag) IN ({placeholders})
            GROUP BY device_id, payload_tag, ts_bucket, tou_category
            ORDER BY ts_bucket
            """,
            [start_dt, end_dt] + flat,
        )
        rows = cur.fetchall()

        peak_kwh = mid_kwh = offpeak_kwh = 0.0
        peak_cost = mid_cost = offpeak_cost = 0.0
        
        # Inisialisasi map dengan properti kwh dan cost yang eksplisit
        def new_metric_dict():
            return {
                "peak_kwh": 0.0, "mid_kwh": 0.0, "offpeak_kwh": 0.0,
                "peak_cost": 0.0, "mid_cost": 0.0, "offpeak_cost": 0.0
            }
            
        trend_map: dict[str, dict] = defaultdict(new_metric_dict)
        tag_index = {(t["device_id"], t["payload_tag"]): t for t in all_tags}
        tag_tou: dict[str, dict] = defaultdict(new_metric_dict)

        for dev, tag, bucket, zone, kwh_val, cost_val in rows:
            kwh  = float(kwh_val  or 0)
            cost = float(cost_val or 0)
            zone = (zone or "offpeak").lower()

            if zone == "peak":
                peak_kwh  += kwh; peak_cost  += cost
                trend_map[_fmt_bucket(bucket, interval)]["peak_kwh"] += kwh
                trend_map[_fmt_bucket(bucket, interval)]["peak_cost"] += cost
                label = tag_index.get((dev, tag), {}).get("display_name", tag)
                tag_tou[label]["peak_kwh"] += kwh
                tag_tou[label]["peak_cost"] += cost
            elif zone == "mid":
                mid_kwh   += kwh; mid_cost   += cost
                trend_map[_fmt_bucket(bucket, interval)]["mid_kwh"] += kwh
                trend_map[_fmt_bucket(bucket, interval)]["mid_cost"] += cost
                label = tag_index.get((dev, tag), {}).get("display_name", tag)
                tag_tou[label]["mid_kwh"] += kwh
                tag_tou[label]["mid_cost"] += cost
            else:
                offpeak_kwh += kwh; offpeak_cost += cost
                trend_map[_fmt_bucket(bucket, interval)]["offpeak_kwh"] += kwh
                trend_map[_fmt_bucket(bucket, interval)]["offpeak_cost"] += cost
                label = tag_index.get((dev, tag), {}).get("display_name", tag)
                tag_tou[label]["offpeak_kwh"] += kwh
                tag_tou[label]["offpeak_cost"] += cost

        trend = [
            {
                "timestamp": ts, 
                "peak_kwh": round(v["peak_kwh"], 4), "mid_kwh": round(v["mid_kwh"], 4), "offpeak_kwh": round(v["offpeak_kwh"], 4),
                "peak_cost": round(v["peak_cost"], 2), "mid_cost": round(v["mid_cost"], 2), "offpeak_cost": round(v["offpeak_cost"], 2)
            }
            for ts, v in sorted(trend_map.items())
        ]

        by_tag = [
            {
                "tag_name":    lb,
                "peak_kwh":    round(v["peak_kwh"], 4),
                "mid_kwh":     round(v["mid_kwh"], 4),
                "offpeak_kwh": round(v["offpeak_kwh"], 4),
                "total_kwh":   round(v["peak_kwh"] + v["mid_kwh"] + v["offpeak_kwh"], 4),
                "peak_cost":   round(v["peak_cost"], 2),
                "mid_cost":    round(v["mid_cost"], 2),
                "offpeak_cost":round(v["offpeak_cost"], 2),
                "total_cost":  round(v["peak_cost"] + v["mid_cost"] + v["offpeak_cost"], 2),
            }
            for lb, v in sorted(tag_tou.items(), key=lambda x: -(x[1]["peak_kwh"] + x[1]["mid_kwh"] + x[1]["offpeak_kwh"]))
        ]

        return {
            "summary": {
                "peak_kwh":     round(peak_kwh, 4),
                "mid_kwh":      round(mid_kwh, 4),
                "offpeak_kwh":  round(offpeak_kwh, 4),
                "peak_cost":    round(peak_cost, 2),
                "mid_cost":     round(mid_cost, 2),
                "offpeak_cost": round(offpeak_cost, 2),
            },
            "trend":      trend,
            "by_tag":     by_tag,
            "tou_config": tou,
        }
    except Exception as exc:
        logger.error("TOU query error: %s", exc)
        return {"summary": {}, "trend": [], "by_tag": []}
    finally:
        release_conn(conn)