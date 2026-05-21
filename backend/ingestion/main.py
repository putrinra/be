# backend/ingestion/main.py
"""
Ingestion Service entry point.

Responsibilities:
  1. Connect to PostgreSQL (read-only: config cache load only)
  2. Load ACTIVE device+tag configs into in-memory cache
  3. Connect to MQTT broker and start consuming messages
  4. Push parsed readings to Redis queue for Worker to process
  5. Listen on Redis pub/sub channel for post-deploy config reload signals

This service has ZERO FastAPI, ZERO REST endpoints, ZERO DB writes.
All data flows: MQTT → parse → Redis queue → (Worker picks up)
"""

import logging
import os
import signal
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dotenv import load_dotenv
load_dotenv()

import redis as redis_lib

from shared import db, config_cache
from shared.redis_client import build_client
from ingestion import mqtt_consumer, subscription_manager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ingestion.main")

DB_HOST        = os.getenv("DB_HOST",        "localhost")
DB_PORT        = int(os.getenv("DB_PORT",    "5432"))
DB_NAME        = os.getenv("DB_NAME",        "iot_monitor")
DB_USER        = os.getenv("DB_USER",        "postgres")
DB_PASSWORD    = os.getenv("DB_PASSWORD",    "password")
MQTT_BROKER    = os.getenv("MQTT_BROKER",    "localhost")
MQTT_PORT      = int(os.getenv("MQTT_PORT",  "1883"))
MQTT_CLIENT_ID = os.getenv("MQTT_CLIENT_ID", "ems-ingestion")
REDIS_RELOAD_CHANNEL = os.getenv("REDIS_RELOAD_CHANNEL", "ems:config_reload")
REDIS_QUEUE_PREFIX   = os.getenv("REDIS_QUEUE_PREFIX",   "ems")

_stop_event = threading.Event()


def _handle_signal(signum, frame):
    logger.info("Signal %d received — initiating graceful shutdown", signum)
    _stop_event.set()


def _listen_for_reload(r: redis_lib.Redis) -> None:
    """
    Background thread: subscribes to Redis pub/sub reload channel.
    REST API publishes here after every successful deploy. We reload
    the in-memory cache and re-sync MQTT subscriptions with zero downtime.
    """
    pubsub = r.pubsub()
    pubsub.subscribe(REDIS_RELOAD_CHANNEL)
    logger.info("Config reload listener active — channel='%s'", REDIS_RELOAD_CHANNEL)

    for message in pubsub.listen():
        if _stop_event.is_set():
            break
        if message.get("type") != "message":
            continue

        logger.info("Config reload signal received — reloading cache and resyncing MQTT subscriptions")
        try:
            old_snap = config_cache.snapshot()
            old_devices = set(old_snap.get("devices", []))

            config_cache.reload()
            new_snap    = config_cache.snapshot()
            new_devices = set(new_snap.get("devices", []))

            added   = new_devices - old_devices
            removed = old_devices - new_devices
            if added:
                logger.info("New ACTIVE devices detected after reload: %s", sorted(added))
            if removed:
                logger.info("Devices removed from ACTIVE config: %s", sorted(removed))

            sync_result = subscription_manager.sync()
            logger.info(
                "Post-reload MQTT sync complete — +%d subscribed / -%d unsubscribed / %d total active topics",
                len(sync_result.get("subscribed", [])),
                len(sync_result.get("unsubscribed", [])),
                len(subscription_manager.get_subscribed()),
            )
        except Exception as exc:
            logger.error("Config reload error: %s", exc, exc_info=True)


def _log_queue_depth(r: redis_lib.Redis) -> None:
    """Background thread: logs Redis queue depth every 60s to detect backpressure."""
    queue_key = f"{REDIS_QUEUE_PREFIX}:ingest_queue"
    dlq_key   = f"{REDIS_QUEUE_PREFIX}:ingest_dlq"
    while not _stop_event.wait(60):
        try:
            depth     = int(r.llen(queue_key))
            dlq_depth = int(r.llen(dlq_key))
            level = logging.WARNING if depth > 1000 else logging.INFO
            logger.log(level,
                "Queue status — ingest_queue=%d%s ingest_dlq=%d",
                depth,
                " ⚠ HIGH" if depth > 1000 else "",
                dlq_depth,
            )
        except redis_lib.RedisError as exc:
            logger.warning("Could not read queue depth from Redis: %s", exc)


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT,  _handle_signal)

    logger.info(
        "EMS Ingestion Service starting — broker=%s:%d client_id=%s prefix=%s",
        MQTT_BROKER, MQTT_PORT, MQTT_CLIENT_ID, REDIS_QUEUE_PREFIX,
    )

    db.init_pool(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASSWORD,
        minconn=1, maxconn=3,
    )
    logger.info("PostgreSQL pool ready (min=1 max=3) — used for config cache only, no writes")

    config_cache.load_active_configs()
    snap = config_cache.snapshot()
    logger.info(
        "Initial config cache loaded — %d device(s), %d topic(s), tag counts: %s",
        len(snap["devices"]),
        len(snap["topics"]),
        snap["tag_counts"],
    )

    r_reload  = build_client()
    r_monitor = build_client()

    threading.Thread(
        target=_listen_for_reload, args=(r_reload,),
        name="config-reload-listener", daemon=True,
    ).start()

    threading.Thread(
        target=_log_queue_depth, args=(r_monitor,),
        name="queue-depth-monitor", daemon=True,
    ).start()

    subscription_manager.start(MQTT_CLIENT_ID)
    logger.info("Subscription Manager started — spawning MQTT clients per device IP")

    while not _stop_event.is_set():
        time.sleep(1)

    logger.info("EMS Ingestion Service stopped")
    db.close_pool()


if __name__ == "__main__":
    main()