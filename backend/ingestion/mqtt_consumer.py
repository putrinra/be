# backend/ingestion/mqtt_consumer.py
"""
MQTT consumer for the Ingestion Service.

Message flow:
  MQTT broker → on_message → parse_payload → enqueue to Redis

Intentionally thin — no business logic, no DB writes, no analytics.
Validate → Parse → Enqueue. 

Logging:
  INFO  : connection events, subscription syncs, queue-full warnings
  DEBUG : each message received (high volume — use DEBUG only when debugging)
  WARNING: unknown topics, parse failures, queue full
  ERROR : Redis connectivity issues
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime
from typing import Optional

import paho.mqtt.client as mqtt
import redis

from shared import config_cache
from ingestion.payload import parse_payload
from shared.redis_client import build_client, queue_key, dlq_key

logger = logging.getLogger("ingestion.mqtt")

_QUEUE_PREFIX   = os.getenv("REDIS_QUEUE_PREFIX", "ems")
_MAX_QUEUE_SIZE = int(os.getenv("REDIS_QUEUE_MAXSIZE", "10000"))
_QUEUE_KEY      = queue_key(_QUEUE_PREFIX)
_DLQ_KEY        = dlq_key(_QUEUE_PREFIX)

# Per-module message counters for periodic stats logging
_msg_received  = 0
_msg_enqueued  = 0
_msg_unknown   = 0
_msg_parse_err = 0
_msg_dropped   = 0   # backpressure drops
_last_stats_at = time.time()
_STATS_INTERVAL = 300   # log throughput summary every 5 minutes

_redis: redis.Redis | None = None


def _get_redis() -> redis.Redis:
    global _redis
    if _redis is None:
        _redis = build_client()
    return _redis


def _maybe_log_stats() -> None:
    """Log ingestion throughput summary every STATS_INTERVAL seconds."""
    global _last_stats_at
    now = time.time()
    if now - _last_stats_at < _STATS_INTERVAL:
        return
    elapsed = round(now - _last_stats_at, 1)
    rate    = round(_msg_enqueued / elapsed, 2) if elapsed > 0 else 0
    logger.info(
        "Ingestion stats (last %.0fs) — received=%d enqueued=%d "
        "unknown_topic=%d parse_err=%d dropped=%d rate=%.2f msg/s",
        elapsed, _msg_received, _msg_enqueued,
        _msg_unknown, _msg_parse_err, _msg_dropped, rate,
    )
    _last_stats_at = now


def _enqueue(
    device_id: str,
    mqtt_topic: str,
    readings: list,
    ts_sensor: Optional[datetime],
) -> bool:
    """
    Serialize parsed readings and RPUSH to Redis ingest queue.
    Returns False if queue is full (backpressure — message is dropped).
    """
    global _msg_enqueued, _msg_dropped
    r = _get_redis()
    try:
        depth = int(r.llen(_QUEUE_KEY))
        if depth >= _MAX_QUEUE_SIZE:
            _msg_dropped += 1
            logger.warning(
                "Ingest queue full (%d/%d) — dropping message | device=%s topic=%s",
                depth, _MAX_QUEUE_SIZE, device_id, mqtt_topic,
            )
            return False

        job = {
            "device_id":   device_id,
            "mqtt_topic":  mqtt_topic,
            "ts_sensor":   ts_sensor.isoformat() if ts_sensor else None,
            "readings":    [
                {"payload_tag": rd.payload_tag, "value": rd.value}
                for rd in readings
            ],
            "enqueued_at": time.time(),
        }
        r.rpush(_QUEUE_KEY, json.dumps(job, default=str))
        _msg_enqueued += 1
        logger.debug(
            "Enqueued | device=%s topic=%s readings=%d queue_depth=%d",
            device_id, mqtt_topic, len(readings), depth + 1,
        )
        return True
    except redis.RedisError as exc:
        logger.error(
            "Redis enqueue failed — device=%s topic=%s: %s",
            device_id, mqtt_topic, exc,
        )
        return False


def _enqueue_raw(topic: str, payload: bytes, reason: str) -> None:
    """Push unparseable / unknown-device messages to DLQ for later inspection."""
    r = _get_redis()
    try:
        job = {
            "type":        "raw_message",
            "mqtt_topic":  topic,
            "payload":     payload.decode("utf-8", errors="replace")[:2000],
            "reason":      reason,
            "enqueued_at": time.time(),
        }
        r.rpush(_DLQ_KEY, json.dumps(job))
        logger.debug("Raw message pushed to DLQ — topic=%s reason=%s", topic, reason)
    except redis.RedisError as exc:
        logger.error("Failed to push raw message to DLQ — topic=%s: %s", topic, exc)


# ── MQTT callbacks ────────────────────────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    host = userdata.get("host", "?")
    port = userdata.get("port", "?")
    bkey = userdata.get("broker_key", "")
    
    if rc == 0:
        logger.info("MQTT connected — broker=%s:%s client_id=%s", host, port, client._client_id.decode())
        
        # Subscribe only to topics relevant to this broker session (based on in-memory config cache)
        from ingestion import subscription_manager
        topics = subscription_manager.get_topics_for_broker(bkey)
        
        for topic in topics:
            client.subscribe(topic, qos=1)
            
        logger.info("Subscribed to %d topics on broker %s", len(topics), bkey)
    else:
        codes = {
            1: "unacceptable protocol version",
            2: "identifier rejected",
            3: "server unavailable",
            4: "bad username or password",
            5: "not authorised",
        }
        logger.error(
            "MQTT broker rejected connection — broker=%s:%s rc=%d reason='%s'",
            host, port, rc, codes.get(rc, "unknown"),
        )

def on_disconnect(client, userdata, rc):
    bkey = userdata.get("broker_key", "?")
    if rc == 0:
        logger.info("MQTT disconnected cleanly — broker=%s", bkey)
    else:
        logger.warning(
            "MQTT disconnected unexpectedly (rc=%d) — broker=%s (will auto-reconnect)",
            rc, bkey
        )

def on_message(client, userdata, msg):
    global _msg_received, _msg_unknown, _msg_parse_err
    _msg_received += 1
    _maybe_log_stats()

    topic   = msg.topic
    payload = msg.payload

    logger.debug("Message received — topic=%s size=%d bytes", topic, len(payload))

    # Identify device from in-memory cache (zero DB queries on hot path)
    device = config_cache.get_device_by_topic(topic)
    if device is None:
        _msg_unknown += 1
        logger.warning("Unknown topic — not in ACTIVE config: %s", topic)
        _enqueue_raw(topic, payload, "device not in active config")
        return

    result = parse_payload(payload, topic)
    if result is None:
        _msg_parse_err += 1
        logger.warning(
            "Payload parse failed — topic=%s device=%s size=%d bytes",
            topic, device["device_id"], len(payload),
        )
        _enqueue_raw(topic, payload, "payload parse error")
        return

    readings, ts_sensor = result
    if not readings:
        logger.warning(
            "Empty readings after parse — topic=%s device=%s",
            topic, device["device_id"],
        )
        return

    _enqueue(device["device_id"], topic, readings, ts_sensor)