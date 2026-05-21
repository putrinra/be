# backend/shared/config_cache.py
"""
In-memory config cache for ACTIVE device + tag configurations.

Used exclusively by the Ingestion Service on the MQTT hot path.
Zero DB queries per message — the cache is loaded once at startup
and reloaded after every deploy (triggered via Redis pub/sub signal).

Thread safety: writes use a lock; CPython GIL makes dict reads atomic.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Optional

logger = logging.getLogger(__name__)

# broker_key = f"{host}:{port}:{username}"
_topics:  dict[tuple[str, str], str]     = {}   # (broker_key, topic) → device_id
_devices: dict[str, dict]                = {}   # device_id → device dict
_tags:    dict[str, dict[str, dict]]     = {}   # device_id → {payload_tag → tag cfg}
_lock = threading.Lock()

_DEFAULT_BROKER = os.getenv("MQTT_BROKER", "localhost")
_DEFAULT_PORT   = int(os.getenv("MQTT_PORT", "1883"))


# ── Helpers ───────────────────────────────────────────────────────────────

def _broker_key(device: dict) -> str:
    host     = str(device.get("ip_address") or _DEFAULT_BROKER).strip() or _DEFAULT_BROKER
    port     = _DEFAULT_PORT
    try:
        port = max(int(device.get("port_number") or _DEFAULT_PORT), 1)
    except (TypeError, ValueError):
        pass
    username = str(device.get("username") or "").strip()
    return f"{host}:{port}:{username}"


# ── Public read API ───────────────────────────────────────────────────────

def get_device_by_topic(mqtt_topic: str) -> Optional[dict]:
    matched = [did for (_, topic), did in _topics.items() if topic == mqtt_topic]
    return _devices.get(matched[0]) if len(matched) == 1 else None


def get_tag_configs(device_id: str) -> dict[str, dict]:
    return _tags.get(device_id, {})


def get_all_active_topics() -> set[str]:
    return {topic for (_, topic) in _topics}


def snapshot() -> dict:
    return {
        "devices":    list(_devices.keys()),
        "topics":     [f"{b}:{t}" for (b, t) in _topics],
        "tag_counts": {did: len(tags) for did, tags in _tags.items()},
    }


# ── Load / reload ─────────────────────────────────────────────────────────

def load_active_configs() -> None:
    """
    Pull ACTIVE devices + tags from DB and atomically replace the cache.
    Import repositories here to avoid circular imports at module level.
    """
    from shared.repositories.device_repo import list_devices_active_config
    from shared.repositories.tag_repo import list_tag_configs_active

    new_topics:  dict[tuple[str, str], str]  = {}
    new_devices: dict[str, dict]             = {}
    new_tags:    dict[str, dict[str, dict]]  = {}

    for dev in list_devices_active_config():
        did   = dev["device_id"]
        bkey  = _broker_key(dev)
        topic = str(dev.get("mqtt_topic") or "").strip()
        new_devices[did] = dev
        if topic:
            new_topics[(bkey, topic)] = did
        new_tags[did] = {}

    for tag in list_tag_configs_active():
        did = tag["device_id"]
        if did in new_tags:
            new_tags[did][tag["payload_tag"]] = tag

    with _lock:
        global _topics, _devices, _tags
        _topics  = new_topics
        _devices = new_devices
        _tags    = new_tags

    logger.info(
        "Config cache loaded — %d device(s), %d tag(s)",
        len(new_devices),
        sum(len(v) for v in new_tags.values()),
    )


def reload() -> None:
    """Alias called after a deploy event."""
    load_active_configs()