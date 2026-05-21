# backend/worker/worker_process.py
"""
Worker process — runs inside a multiprocessing.Process (spawned by supervisor).

Each worker:
  1. Initialises its own DB pool and Redis connection (no cross-process sharing)
  2. BLPOPs jobs from Redis ingest queue (blocks until a job arrives)
  3. Routes each tag reading: Energy path OR Telemetry path
  4. Batch-inserts raw readings into the logs table
  5. Records a per-message counter in mqtt_messages
  6. On failure: retries up to MAX_RETRIES, then moves job to DLQ

Logging strategy:
  - INFO  : every processed message (device, tag count, saved count, timing)
  - DEBUG : individual tag routing decisions
  - WARNING: skipped tags, retry events
  - ERROR : DB failures, DLQ push events
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Optional

import redis as redis_lib

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dotenv import load_dotenv
load_dotenv()

from shared import db
from shared.redis_client import build_client, queue_key, dlq_key
from shared.state_cache import set_latest_tag_reading, get_all_latest_for_device
from worker.router import is_energy_tag
from worker.energy_calculator import get_tou_config, process_energy_reading
from worker.telemetry_calculator import process_telemetry_reading

_QUEUE_PREFIX  = os.getenv("REDIS_QUEUE_PREFIX", "ems")
_QUEUE_KEY     = queue_key(_QUEUE_PREFIX)
_DLQ_KEY       = dlq_key(_QUEUE_PREFIX)
_BLPOP_TIMEOUT = 2
_MAX_RETRIES   = int(os.getenv("WORKER_MAX_RETRIES", "3"))

_tag_cache: dict[tuple[str, str], dict] = {}
_tag_cache_loaded_at: float = 0.0
_TAG_CACHE_TTL = 120

@contextmanager
def _conn():
    c = db.get_conn()
    try:
        yield c
    finally:
        db.release_conn(c)

def _ensure_tag_cache(logger: logging.Logger) -> None:
    global _tag_cache_loaded_at
    age = time.time() - _tag_cache_loaded_at
    if age < _TAG_CACHE_TTL:
        return
    try:
        with _conn() as c:
            cur = c.cursor()
            # JOIN tag_alarm_configs to load alarm logic parameters into memory
            cur.execute("""
                SELECT t.device_id, t.payload_tag, t.unit, t.display_name, t.save_to_db,
                       t.scale_factor, a.crit_high, a.warn_high, a.warn_low, a.crit_low,
                       a.deadband, a.is_enabled
                FROM tag_configs t
                LEFT JOIN tag_alarm_configs a ON t.device_id = a.device_id AND t.payload_tag = a.payload_tag
                WHERE t.active = TRUE AND t.config_status = 'ACTIVE'
            """)
            old_count = len(_tag_cache)
            _tag_cache.clear()
            for row in cur.fetchall():
                _tag_cache[(row[0], row[1])] = {
                    "device_id":      row[0],
                    "payload_tag":    row[1],
                    "unit":           row[2],
                    "display_name":   row[3],
                    "save_to_db":     row[4],
                    "scale_factor":   float(row[5]) if row[5] is not None else 1.0,
                    # Alarm fields
                    "crit_high":      float(row[6]) if row[6] is not None else None,
                    "warn_high":      float(row[7]) if row[7] is not None else None,
                    "warn_low":       float(row[8]) if row[8] is not None else None,
                    "crit_low":       float(row[9]) if row[9] is not None else None,
                    "deadband":       float(row[10]) if row[10] is not None else 0.0,
                    "is_enabled":     bool(row[11]) if row[11] is not None else False,
                }
        new_count = len(_tag_cache)
        _tag_cache_loaded_at = time.time()
        if old_count != new_count:
            logger.info("Tag config cache refreshed — %d tags loaded", new_count)
    except Exception as exc:
        logger.error("Failed to refresh tag config cache: %s", exc)

def _evaluate_alarm(value: float, cfg: dict, prev_status: str) -> str:
    """Evaluates the new alarm status considering thresholds and deadband."""
    if not cfg.get("is_enabled", False):
        return "NORMAL"

    ch = cfg.get("crit_high")
    wh = cfg.get("warn_high")
    wl = cfg.get("warn_low")
    cl = cfg.get("crit_low")
    db = cfg.get("deadband", 0.0)

    # 1. Critical High
    if ch is not None and value >= ch:
        return "CRITICAL_HIGH"
    if prev_status == "CRITICAL_HIGH" and ch is not None and value >= (ch - db):
        return "CRITICAL_HIGH"

    # 2. Warning High
    if wh is not None and value >= wh:
        return "WARNING_HIGH"
    if prev_status == "WARNING_HIGH" and wh is not None and value >= (wh - db):
        return "WARNING_HIGH"

    # 3. Critical Low
    if cl is not None and value <= cl:
        return "CRITICAL_LOW"
    if prev_status == "CRITICAL_LOW" and cl is not None and value <= (cl + db):
        return "CRITICAL_LOW"

    # 4. Warning Low
    if wl is not None and value <= wl:
        return "WARNING_LOW"
    if prev_status == "WARNING_LOW" and wl is not None and value <= (wl + db):
        return "WARNING_LOW"

    return "NORMAL"

def _process_job(job: dict, conn, logger: logging.Logger) -> tuple[int, int]:
    _ensure_tag_cache(logger)

    device_id  = str(job.get("device_id", ""))
    mqtt_topic = str(job.get("mqtt_topic", ""))
    ts_raw     = job.get("ts_sensor")
    readings   = job.get("readings", [])
    enqueued   = job.get("enqueued_at", 0.0)
    queue_lag  = round(time.time() - float(enqueued), 3) if enqueued else None

    # Fetch latest redis states once per device
    device_latest = get_all_latest_for_device(device_id)

    ts: datetime
    if ts_raw:
        try:
            ts = datetime.fromisoformat(str(ts_raw))
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
        except ValueError:
            ts = datetime.now(timezone.utc)
    else:
        ts = datetime.now(timezone.utc)

    tou_cfg    = get_tou_config()
    log_batch: list[tuple] = []
    alarm_batch: list[tuple] = []
    
    tag_count  = len(readings)
    saved      = 0
    skipped    = 0
    energy_ok  = 0
    telemetry_ok = 0

    cur = conn.cursor()

    for reading in readings:
        payload_tag = str(reading.get("payload_tag", ""))
        raw_value   = reading.get("value")
        if raw_value is None:
            skipped += 1
            continue

        cfg = _tag_cache.get((device_id, payload_tag))
        if cfg is None:
            skipped += 1
            continue

        scale = float(cfg.get("scale_factor") or 1.0)
        value = float(raw_value) * scale
        
        # Determine Alarm State
        prev_data = device_latest.get(payload_tag, {})
        prev_status = prev_data.get("alarm_status", "NORMAL")
        new_status = _evaluate_alarm(value, cfg, prev_status)
        
        # Save to Redis (Cache)
        set_latest_tag_reading(
            device_id=device_id,
            payload_tag=payload_tag,
            value=value,
            ts_sensor=ts.isoformat(),
            alarm_status=new_status
        )

        # Log transition to DB if state changed
        if new_status != prev_status:
            alarm_batch.append((device_id, payload_tag, prev_status, new_status, value, ts))

        display_name = cfg.get("display_name") or payload_tag
        unit = cfg.get("unit")

        # Route: Energy (kWh) or Telemetry
        if is_energy_tag(unit):
            try:
                process_energy_reading(conn, device_id, payload_tag, value, ts, tou_cfg, unit, display_name)
                energy_ok += 1
            except Exception as exc:
                logger.error("Energy error — %s: %s", payload_tag, exc)
        else:
            try:
                process_telemetry_reading(conn, device_id, payload_tag, value, ts, unit, display_name)
                telemetry_ok += 1
            except Exception as exc:
                logger.error("Telemetry error — %s: %s", payload_tag, exc)

        # Save Raw Log
        if cfg.get("save_to_db", True):
            # Using new_status as the status column for backward compatibility in logs
            log_batch.append((device_id, payload_tag, value, new_status, ts, unit, display_name))
            saved += 1

    import psycopg2.extras

    # 1. Batch insert raw logs
    if log_batch:
        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO logs (device_id, payload_tag, value, status, ts_sensor, unit, display_name) VALUES %s",
            log_batch,
        )
        
    # 2. Batch insert alarm transitions
    if alarm_batch:
        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO alarm_logs (device_id, payload_tag, previous_status, new_status, value, created_at) VALUES %s",
            alarm_batch,
        )

    # Record message count
    cur.execute(
        "INSERT INTO mqtt_messages (device_id, tag_count, saved_count) VALUES (%s, %s, %s)",
        (device_id, tag_count, saved),
    )

    conn.commit()

    lag_str = f"lag={queue_lag}s " if queue_lag is not None else ""
    logger.info(
        "Processed | device=%-15s topic=%-25s tags=%d saved=%d "
        "energy=%d telemetry=%d skipped=%d alarms=%d %sts=%s",
        device_id, mqtt_topic, tag_count, saved,
        energy_ok, telemetry_ok, skipped, len(alarm_batch),
        lag_str, ts.strftime("%H:%M:%S"),
    )

    return tag_count, saved


def _handle_raw_dlq(job: dict, conn, logger: logging.Logger) -> None:
    """Persist an unparseable raw MQTT message (from DLQ) into raw_messages table."""
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO raw_messages (mqtt_topic, payload, reason) VALUES (%s, %s, %s)",
            (job.get("mqtt_topic", ""), job.get("payload"), job.get("reason", "")),
        )
        conn.commit()
        logger.info("Raw DLQ message persisted — topic=%s reason=%s",
                    job.get("mqtt_topic"), job.get("reason"))
    except Exception as exc:
        logger.error("Failed to persist raw DLQ message: %s", exc)
        conn.rollback()


def run_worker(worker_id: int, stop_flag) -> None:
    """
    Main loop for a single worker process.
    stop_flag is a multiprocessing.Event signalled by the supervisor on shutdown.
    """
    # Each process gets its own named logger
    logger = logging.getLogger(f"worker.{worker_id}")
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [%(levelname)s] worker.{worker_id} — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Workers must not handle SIGINT — the supervisor controls shutdown
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    logger.info(
        "Worker process starting — id=%d queue=%s dlq=%s",
        worker_id, _QUEUE_KEY, _DLQ_KEY,
    )

    db.init_pool(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "iot_monitor"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "password"),
        minconn=1,
        maxconn=5,
    )

    r = build_client()
    logger.info("Worker %d started — listening on %s", worker_id, _QUEUE_KEY)

    processed = 0
    errors    = 0

    while not stop_flag.is_set():
        try:
            item = r.blpop([_QUEUE_KEY, _DLQ_KEY], timeout=_BLPOP_TIMEOUT)
        except redis_lib.RedisError as exc:
            logger.error("Redis connection error: %s — sleeping 2s before retry", exc)
            time.sleep(2)
            continue

        if item is None:
            continue   # timeout — re-check stop_flag

        key, raw_job = item
        key_str = key.decode("utf-8") if isinstance(key, bytes) else key

        try:
            job = json.loads(raw_job.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error("Cannot deserialise job from queue: %s", exc)
            errors += 1
            continue

        # DLQ entries are raw unparseable MQTT messages, not device readings
        if key_str == _DLQ_KEY:
            with _conn() as conn:
                _handle_raw_dlq(job, conn, logger)
            continue

        attempt = int(job.get("_attempt", 0))
        t_start = time.monotonic()

        try:
            with _conn() as conn:
                _process_job(job, conn, logger)
            processed += 1

            # Periodic stats log every 100 jobs
            if processed % 100 == 0:
                logger.info(
                    "Worker %d stats — processed=%d errors=%d",
                    worker_id, processed, errors,
                )

        except Exception as exc:
            errors += 1
            elapsed = round(time.monotonic() - t_start, 3)
            attempt += 1
            logger.error(
                "Job processing failed (attempt %d/%d, elapsed=%.3fs): %s",
                attempt, _MAX_RETRIES, elapsed, exc,
                exc_info=True,
            )

            if attempt < _MAX_RETRIES:
                job["_attempt"] = attempt
                try:
                    r.rpush(_QUEUE_KEY, json.dumps(job, default=str))
                    logger.warning(
                        "Job re-queued for retry (attempt %d/%d) — device=%s",
                        attempt, _MAX_RETRIES, job.get("device_id", "?"),
                    )
                except redis_lib.RedisError as re:
                    logger.error("Failed to re-enqueue job for retry: %s", re)
            else:
                try:
                    r.rpush(_DLQ_KEY, json.dumps(job, default=str))
                    logger.error(
                        "Job moved to DLQ after %d attempts — device=%s",
                        attempt, job.get("device_id", "?"),
                    )
                except redis_lib.RedisError as re:
                    logger.error("Failed to push job to DLQ: %s", re)

    logger.info(
        "Worker %d stopping — processed=%d errors=%d",
        worker_id, processed, errors,
    )
    db.close_pool()