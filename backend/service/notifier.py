# backend/service/notifier.py
"""
Publishes a Redis pub/sub message to signal the Ingestion Service
to reload its in-memory config cache after a deploy.

Fire-and-forget — if Redis is temporarily unavailable, we log a warning
but do not fail the deploy endpoint.
"""

import logging
import os

from shared.redis_client import build_client

logger = logging.getLogger(__name__)

RELOAD_CHANNEL = os.getenv("REDIS_RELOAD_CHANNEL", "ems:config_reload")

# Lazy singleton — the service process keeps one connection for publishing
_publisher = None


def _get_publisher():
    global _publisher
    if _publisher is None:
        _publisher = build_client()
    return _publisher


def notify_reload() -> None:
    """Publish a reload signal to the ingestion service."""
    try:
        pub = _get_publisher()
        pub.publish(RELOAD_CHANNEL, "reload")
        logger.info("Published config reload signal to '%s'", RELOAD_CHANNEL)
    except Exception as exc:
        # Non-fatal — ingestion will pick up changes on next MQTT message
        logger.warning("Failed to publish reload signal: %s", exc)