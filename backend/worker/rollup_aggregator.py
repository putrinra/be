# backend/worker/rollup_aggregator.py
"""
Rollup Aggregator — runs inside the Worker Service as a background thread.

Schedule:
  - Hourly rollup  : every 5 minutes (catches buckets completed in the last hour)
  - Daily rollup   : every 15 minutes (catches buckets completed today)

Design notes:
  - Executes a deep "catch-up" on startup to recover missed data during downtime.
  - Uses INSERT ... ON CONFLICT DO UPDATE for idempotency.
  - Truncates source ts_bucket to the target grain (hour / day) in Asia/Jakarta tz.
"""

from __future__ import annotations

import logging
import threading
import time
from contextlib import contextmanager

from shared.db import get_conn, release_conn

logger = logging.getLogger("worker.rollup")

_HOURLY_INTERVAL_SEC = 300    # run every 5 minutes
_DAILY_INTERVAL_SEC  = 900    # run every 15 minutes
_LOOKBACK_HOURS      = 3      # default re-aggregate last N hours
_LOOKBACK_DAYS       = 2      # default re-aggregate last N days

_stop_event = threading.Event()


@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


def _sleep_until_next(interval_sec: int):
    now = time.time()
    next_tick = ((now // interval_sec) + 1) * interval_sec
    time.sleep(max(0, next_tick - now))


# ── Energy rollups ────────────────────────────────────────────────────────────

def rollup_energy_to_1h(custom_lookback: int = None) -> int:
    sql = """
        WITH bucketed AS (
            SELECT
                device_id,
                payload_tag,
                unit,
                display_name,
                (date_trunc('hour', ts_bucket AT TIME ZONE 'Asia/Jakarta')) AT TIME ZONE 'Asia/Jakarta' AS ts_hour,
                delta_value,
                cost,
                tou_category
            FROM analytics_energy_5m
            WHERE ts_bucket >= NOW() - (%s * INTERVAL '1 hour')
        )
        INSERT INTO analytics_energy_1h (device_id, payload_tag, ts_bucket, delta_value, cost, tou_category, unit, display_name)
        SELECT
            b.device_id,
            b.payload_tag,
            b.ts_hour,
            SUM(b.delta_value),
            SUM(b.cost),
            b.tou_category, 
            MAX(b.unit),
            MAX(b.display_name)
        FROM bucketed b
        GROUP BY b.device_id, b.payload_tag, b.ts_hour, b.tou_category
        ON CONFLICT (device_id, payload_tag, ts_bucket, tou_category) DO UPDATE SET
            delta_value  = EXCLUDED.delta_value,
            cost         = EXCLUDED.cost,
            unit         = EXCLUDED.unit,
            display_name = EXCLUDED.display_name
    """
    lookback = custom_lookback if custom_lookback is not None else (_LOOKBACK_HOURS + 1)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (lookback,))
        count = cur.rowcount
        c.commit()
    return count

def rollup_energy_to_1d(custom_lookback: int = None) -> int:
    sql = """
        WITH bucketed AS (
            SELECT
                device_id,
                payload_tag,
                unit,
                display_name,
                date_trunc('day', ts_bucket AT TIME ZONE 'Asia/Jakarta') AT TIME ZONE 'Asia/Jakarta' AS ts_day,
                delta_value,
                cost,
                tou_category
            FROM analytics_energy_5m
            WHERE ts_bucket >= NOW() - (%s * INTERVAL '1 day')
        )
        INSERT INTO analytics_energy_1d (device_id, payload_tag, ts_bucket, delta_value, cost, tou_category, unit, display_name)
        SELECT
            b.device_id,
            b.payload_tag,
            b.ts_day,
            SUM(b.delta_value),
            SUM(b.cost),
            b.tou_category,
            MAX(b.unit),
            MAX(b.display_name)
        FROM bucketed b
        GROUP BY b.device_id, b.payload_tag, b.ts_day, b.tou_category
        ON CONFLICT (device_id, payload_tag, ts_bucket, tou_category) DO UPDATE SET
            delta_value  = EXCLUDED.delta_value,
            cost         = EXCLUDED.cost,
            unit         = EXCLUDED.unit,
            display_name = EXCLUDED.display_name
    """
    lookback = custom_lookback if custom_lookback is not None else (_LOOKBACK_DAYS + 1)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (lookback,))
        count = cur.rowcount
        c.commit()
    return count


# ── Telemetry rollups ─────────────────────────────────────────────────────────

def rollup_telemetry_to_1h(custom_lookback: int = None) -> int:
    sql = """
        INSERT INTO analytics_telemetry_1h
            (device_id, payload_tag, ts_bucket, avg_value, max_value, min_value, data_count, unit, display_name)
        SELECT
            device_id,
            payload_tag,
            (date_trunc('hour', ts_bucket AT TIME ZONE 'Asia/Jakarta')) AT TIME ZONE 'Asia/Jakarta' AS ts_bucket,
            SUM(avg_value * data_count) / NULLIF(SUM(data_count), 0) AS avg_value,
            MAX(max_value)              AS max_value,
            MIN(min_value)              AS min_value,
            SUM(data_count)             AS data_count,
            MAX(unit)                   AS unit,
            MAX(display_name)           AS display_name
        FROM analytics_telemetry_5m
        WHERE ts_bucket >= NOW() - (%s * INTERVAL '1 hour')
        GROUP BY device_id, payload_tag,
                 date_trunc('hour', ts_bucket AT TIME ZONE 'Asia/Jakarta')
        ON CONFLICT (device_id, payload_tag, ts_bucket) DO UPDATE SET
            avg_value    = EXCLUDED.avg_value,
            max_value    = EXCLUDED.max_value,
            min_value    = EXCLUDED.min_value,
            data_count   = EXCLUDED.data_count,
            unit         = EXCLUDED.unit,
            display_name = EXCLUDED.display_name
    """
    lookback = custom_lookback if custom_lookback is not None else (_LOOKBACK_HOURS + 1)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (lookback,))
        count = cur.rowcount
        c.commit()
    return count


def rollup_telemetry_to_1d(custom_lookback: int = None) -> int:
    sql = """
        INSERT INTO analytics_telemetry_1d
            (device_id, payload_tag, ts_bucket, avg_value, max_value, min_value, data_count, unit, display_name)
        SELECT
            device_id,
            payload_tag,
            date_trunc('day', ts_bucket AT TIME ZONE 'Asia/Jakarta') AT TIME ZONE 'Asia/Jakarta' AS ts_bucket,
            SUM(avg_value * data_count) / NULLIF(SUM(data_count), 0) AS avg_value,
            MAX(max_value)  AS max_value,
            MIN(min_value)  AS min_value,
            SUM(data_count) AS data_count,
            MAX(unit)       AS unit,
            MAX(display_name) AS display_name
        FROM analytics_telemetry_5m
        WHERE ts_bucket >= NOW() - (%s * INTERVAL '1 day')
        GROUP BY device_id, payload_tag,
                 date_trunc('day', ts_bucket AT TIME ZONE 'Asia/Jakarta')
        ON CONFLICT (device_id, payload_tag, ts_bucket) DO UPDATE SET
            avg_value    = EXCLUDED.avg_value,
            max_value    = EXCLUDED.max_value,
            min_value    = EXCLUDED.min_value,
            data_count   = EXCLUDED.data_count,
            unit         = EXCLUDED.unit,
            display_name = EXCLUDED.display_name
    """
    lookback = custom_lookback if custom_lookback is not None else (_LOOKBACK_DAYS + 1)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (lookback,))
        count = cur.rowcount
        c.commit()
    return count


# ── Background thread loops ───────────────────────────────────────────────────

def _hourly_loop() -> None:
    logger.info("Hourly rollup thread started (interval=%ds)", _HOURLY_INTERVAL_SEC)

    # Initial catch-up execution (72 hours back)
    if not _stop_event.is_set():
        try:
            logger.info("Executing initial hourly catch-up rollup (72h lookback)...")
            n_energy_catch = rollup_energy_to_1h(custom_lookback=72)
            n_telemetry_catch = rollup_telemetry_to_1h(custom_lookback=72)
            logger.info("Hourly catch-up complete - energy: %d, telemetry: %d", n_energy_catch, n_telemetry_catch)
        except Exception as exc:
            logger.error("Hourly catch-up failed: %s", exc, exc_info=True)

    # Standard loop
    while not _stop_event.is_set():
        _sleep_until_next(_HOURLY_INTERVAL_SEC)
        try:
            n_energy    = rollup_energy_to_1h()
            n_telemetry = rollup_telemetry_to_1h()
            logger.info(
                "Hourly rollup complete - energy: %d rows, telemetry: %d rows",
                n_energy, n_telemetry,
            )
        except Exception as exc:
            logger.error("Hourly rollup failed: %s", exc, exc_info=True)


def _daily_loop() -> None:
    logger.info("Daily rollup thread started (interval=%ds)", _DAILY_INTERVAL_SEC)

    # Initial catch-up execution (7 days back)
    if not _stop_event.is_set():
        try:
            logger.info("Executing initial daily catch-up rollup (7d lookback)...")
            n_energy_catch = rollup_energy_to_1d(custom_lookback=7)
            n_telemetry_catch = rollup_telemetry_to_1d(custom_lookback=7)
            logger.info("Daily catch-up complete - energy: %d, telemetry: %d", n_energy_catch, n_telemetry_catch)
        except Exception as exc:
            logger.error("Daily catch-up failed: %s", exc, exc_info=True)

    # Standard loop
    while not _stop_event.is_set():
        _sleep_until_next(_DAILY_INTERVAL_SEC)
        try:
            n_energy    = rollup_energy_to_1d()
            n_telemetry = rollup_telemetry_to_1d()
            logger.info(
                "Daily rollup complete - energy: %d rows, telemetry: %d rows",
                n_energy, n_telemetry,
            )
        except Exception as exc:
            logger.error("Daily rollup failed: %s", exc, exc_info=True)


def start() -> None:
    _stop_event.clear()

    t_hourly = threading.Thread(target=_hourly_loop, name="rollup-1h", daemon=True)
    t_daily  = threading.Thread(target=_daily_loop,  name="rollup-1d", daemon=True)

    t_hourly.start()
    t_daily.start()

    logger.info("Rollup aggregator started (hourly + daily threads)")


def stop() -> None:
    _stop_event.set()