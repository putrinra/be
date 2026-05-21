# backend/worker/energy_calculator.py
"""
Energy path calculations for the Worker service.

Handles:
  - Delta computation from cumulative meter readings (kWh)
  - TOU (Time-of-Use) period classification
  - Cost calculation per bucket
  - State management via energy_latest_state table
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
from typing import Optional

from shared.db import get_conn, release_conn

logger = logging.getLogger(__name__)

# Default TOU tariffs (overridden by DB config)
_DEFAULT_TARIFF_PEAK    = 1699.53
_DEFAULT_TARIFF_MID     = 1444.70
_DEFAULT_TARIFF_OFFPEAK = 1039.00


@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


# ── TOU classification ────────────────────────────────────────────────────

def classify_tou(ts: datetime, tou_cfg: dict) -> str:
    """
    Return 'peak' | 'mid' | 'offpeak' based on local hour derived from UTC ts.
    tou_cfg keys: peak_start_hour, peak_end_hour, mid_start_hour, mid_end_hour, timezone_offset
    """
    tz_offset  = int(tou_cfg.get("timezone_offset", 7))
    hour_local = (ts.hour + tz_offset) % 24

    peak_start = int(tou_cfg.get("peak_start_hour", 17))
    peak_end   = int(tou_cfg.get("peak_end_hour",   22))
    mid_start  = int(tou_cfg.get("mid_start_hour",   6))
    mid_end    = int(tou_cfg.get("mid_end_hour",    17))

    if peak_start <= hour_local < peak_end:
        return "peak"
    if mid_start <= hour_local < mid_end:
        return "mid"
    return "offpeak"


def compute_cost(delta_kwh: float, tou_zone: str, tou_cfg: dict) -> float:
    tariffs = {
        "peak":    float(tou_cfg.get("tariff_peak",    _DEFAULT_TARIFF_PEAK)),
        "mid":     float(tou_cfg.get("tariff_mid",     _DEFAULT_TARIFF_MID)),
        "offpeak": float(tou_cfg.get("tariff_offpeak", _DEFAULT_TARIFF_OFFPEAK)),
    }
    return round(delta_kwh * tariffs.get(tou_zone, _DEFAULT_TARIFF_OFFPEAK), 2)


# ── TOU config loader (cached per worker process) ─────────────────────────

_tou_cache: dict = {}
_tou_loaded_at: float = 0.0
_TOU_TTL_SECONDS = 300   # re-read from DB every 5 minutes


def get_tou_config() -> dict:
    """Load TOU config from DB with a simple time-based cache."""
    import time
    global _tou_cache, _tou_loaded_at

    if _tou_cache and (time.time() - _tou_loaded_at) < _TOU_TTL_SECONDS:
        return _tou_cache

    try:
        with _conn() as c:
            cur = c.cursor()
            cur.execute("""
                SELECT peak_start_hour, peak_end_hour, mid_start_hour, mid_end_hour,
                       tariff_peak, tariff_mid, tariff_offpeak, timezone_offset
                FROM tou_config ORDER BY updated_at DESC LIMIT 1
            """)
            row = cur.fetchone()
        if row:
            _tou_cache = {
                "peak_start_hour": row[0], "peak_end_hour":   row[1],
                "mid_start_hour":  row[2], "mid_end_hour":    row[3],
                "tariff_peak":     float(row[4]),
                "tariff_mid":      float(row[5]),
                "tariff_offpeak":  float(row[6]),
                "timezone_offset": row[7],
            }
    except Exception as exc:
        logger.warning("Could not load TOU config from DB: %s — using defaults", exc)
        _tou_cache = {
            "peak_start_hour": 17, "peak_end_hour": 22,
            "mid_start_hour":   6, "mid_end_hour":  17,
            "tariff_peak":    _DEFAULT_TARIFF_PEAK,
            "tariff_mid":     _DEFAULT_TARIFF_MID,
            "tariff_offpeak": _DEFAULT_TARIFF_OFFPEAK,
            "timezone_offset": 7,
        }

    _tou_loaded_at = __import__("time").time()
    return _tou_cache


# ── energy_latest_state CRUD ──────────────────────────────────────────────

def get_latest_state(conn, device_id: str, payload_tag: str) -> Optional[dict]:
    """Fetch the last known cumulative value and timestamp for delta calculation."""
    cur = conn.cursor()
    cur.execute(
        "SELECT last_value, last_ts FROM energy_latest_state WHERE device_id = %s AND payload_tag = %s",
        (device_id, payload_tag),
    )
    row = cur.fetchone()
    if not row:
        return None
    return {"last_value": float(row[0]) if row[0] is not None else None, "last_ts": row[1]}


def upsert_latest_state(
    conn, device_id: str, payload_tag: str, value: float, ts: datetime, 
    unit: Optional[str], display_name: Optional[str]
) -> None:
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO energy_latest_state (device_id, payload_tag, last_value, last_ts, unit, display_name)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (device_id, payload_tag) DO UPDATE
            SET last_value   = EXCLUDED.last_value,
                last_ts      = EXCLUDED.last_ts,
                unit         = EXCLUDED.unit,
                display_name = EXCLUDED.display_name
    """, (device_id, payload_tag, value, ts, unit, display_name))


# ── 5-minute bucket helper ────────────────────────────────────────────────

def floor_to_5m(ts: datetime) -> datetime:
    """Truncate a timestamp to the nearest 5-minute boundary (UTC)."""
    minute = (ts.minute // 5) * 5
    return ts.replace(minute=minute, second=0, microsecond=0)


# ── Energy analytics insert ───────────────────────────────────────────────

def insert_energy_analytics(
    conn, device_id: str, payload_tag: str, ts_bucket: datetime, 
    delta_kwh: float, tou_zone: str, cost: float,
    unit: Optional[str], display_name: Optional[str]
) -> None:
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO analytics_energy_5m (device_id, payload_tag, ts_bucket, delta_value, cost, tou_category, unit, display_name)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        -- UPDATE BARIS INI: Tambahkan tou_category
        ON CONFLICT (device_id, payload_tag, ts_bucket, tou_category) DO UPDATE
            SET delta_value  = analytics_energy_5m.delta_value + EXCLUDED.delta_value,
                cost         = analytics_energy_5m.cost + EXCLUDED.cost,
                unit         = EXCLUDED.unit,
                display_name = EXCLUDED.display_name
    """, (device_id, payload_tag, ts_bucket, delta_kwh, cost, tou_zone, unit, display_name))


# ── High-level energy processing ──────────────────────────────────────────

_ENERGY_UNITS = {"kwh"}   # tags whose unit matches these get energy treatment

_INVALID_VALUE_RULES: dict[str, callable] = {
    "WISE4051:E": lambda v: v == 0,
}


def is_valid_reading(payload_tag: str, value: float) -> bool:
    rule = _INVALID_VALUE_RULES.get(payload_tag)
    return True if rule is None else not rule(value)


def process_energy_reading(
    conn, device_id: str, payload_tag: str, value: float, ts: datetime, tou_cfg: dict,
    unit: Optional[str], display_name: Optional[str]
) -> None:
    """
    Full energy pipeline for one cumulative-meter reading:
      get_latest_state → compute delta → classify TOU → upsert analytics → update state
    """
    if not is_valid_reading(payload_tag, value):
        return

    prev = get_latest_state(conn, device_id, payload_tag)

    delta = 0.0
    if prev and prev["last_value"] is not None:
        raw_delta = value - prev["last_value"]
        # Ignore negative deltas (meter reset guard) and unrealistically large spikes
        if 0 < raw_delta < 10_000:
            delta = raw_delta

    ts_bucket = floor_to_5m(ts)
    tou_zone  = classify_tou(ts, tou_cfg)
    cost      = compute_cost(delta, tou_zone, tou_cfg)

    insert_energy_analytics(conn, device_id, payload_tag, ts_bucket, delta, tou_zone, cost, unit, display_name)
    upsert_latest_state(conn, device_id, payload_tag, value, ts, unit, display_name)