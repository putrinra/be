# backend/ingestion/subscription_manager.py
"""
Manages dynamic MQTT client subscriptions based on ACTIVE device configurations.
Supports MULTIPLE broker connections (one per distinct IP/Port/Username) dynamically.
"""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from typing import Any

import paho.mqtt.client as mqtt

from shared import config_cache
from shared.repositories import device_repo
from ingestion import mqtt_consumer

logger = logging.getLogger(__name__)

# _sessions store dictionary from: broker_key -> {"client": mqtt.Client, "topics": set()}
_sessions: dict[str, dict] = {}
_lock = threading.Lock()
_client_id_prefix = "ems-ingest"

def _get_broker_settings(device: dict) -> dict:
    """Extract broker connection details from device configuration."""
    default_host = os.getenv("MQTT_BROKER", "localhost")
    default_port = int(os.getenv("MQTT_PORT", "1883"))
    
    host = str(device.get("ip_address") or default_host).strip() or default_host
    try:
        port = max(int(device.get("port_number") or default_port), 1)
    except (TypeError, ValueError):
        port = default_port
        
    username = str(device.get("username") or "").strip()
    password = str(device.get("password") or "")
    topic = str(device.get("mqtt_topic") or "").strip()
    
    return {"host": host, "port": port, "username": username, "password": password, "topic": topic}

def _broker_key(settings: dict) -> str:
    """Generate a unique key for grouping devices connected to the same broker/IP."""
    return f"{settings['host']}:{settings['port']}:{settings['username']}"

def sync() -> dict[str, Any]:
    """
    Reload config cache, calculate which brokers need to be added/removed,
    and update the topics subscribed to.
    """
    global _sessions
    config_cache.reload()
    
    devices = device_repo.list_devices_active_config()
    desired_sessions: dict[str, dict] = {}
    
    # 1. Group devices by broker settings 
    for dev in devices:
        settings = _get_broker_settings(dev)
        topic = settings["topic"]
        if not topic:
            continue
            
        bkey = _broker_key(settings)
        if bkey not in desired_sessions:
            desired_sessions[bkey] = {
                "host": settings["host"],
                "port": settings["port"],
                "username": settings["username"],
                "password": settings["password"],
                "topics": set()
            }
        desired_sessions[bkey]["topics"].add(topic)

    with _lock:
        existing_keys = set(_sessions.keys())
        desired_keys = set(desired_sessions.keys())
        
    removed = existing_keys - desired_keys
    added = desired_keys - existing_keys
    retained = existing_keys & desired_keys
    
    # 2. Delete sessions for brokers that are no longer needed (IP/Port/Username changed or all devices removed)
    for bkey in removed:
        _remove_session(bkey)
        
    # 3. Open sessions for new brokers and subscribe to their topics
    for bkey in added:
        _create_session(bkey, desired_sessions[bkey])
        
    # 4. Update subscriptions for retained brokers if topics have changed
    for bkey in retained:
        _refresh_session(bkey, desired_sessions[bkey])
        
    all_subbed = [t for s in _sessions.values() for t in s["topics"]]
    logger.info(f"MQTT sync complete — active brokers: {len(_sessions)}, total topics: {len(all_subbed)}")
    return {"active_brokers": len(_sessions), "total_topics": len(all_subbed)}

def _create_session(bkey: str, spec: dict):
    client_id = f"{_client_id_prefix}-{uuid.uuid4().hex[:8]}"
    client = mqtt.Client(client_id=client_id, userdata={"broker_key": bkey, "host": spec["host"], "port": spec["port"]})
    
    if spec["username"]:
        client.username_pw_set(spec["username"], spec["password"] or None)
        
    # Set callback routing to mqtt_consumer
    client.on_connect = mqtt_consumer.on_connect
    client.on_disconnect = mqtt_consumer.on_disconnect
    client.on_message = mqtt_consumer.on_message
    client.reconnect_delay_set(min_delay=1, max_delay=60)
    
    with _lock:
        _sessions[bkey] = {
            "client": client,
            "topics": spec["topics"]
        }
        
    try:
        logger.info(f"Connecting to new broker {bkey} ...")
        client.connect_async(spec["host"], spec["port"], keepalive=60)
        client.loop_start()
    except Exception as exc:
        logger.error(f"Failed to start broker session {bkey}: {exc}")

def _remove_session(bkey: str):
    with _lock:
        session = _sessions.pop(bkey, None)
    if session:
        logger.info(f"Disconnecting broker {bkey}")
        try:
            session["client"].loop_stop()
            session["client"].disconnect()
        except Exception:
            pass

def _refresh_session(bkey: str, spec: dict):
    with _lock:
        session = _sessions.get(bkey)
        if not session:
            return
            
        current_topics = session["topics"]
        desired_topics = spec["topics"]
        client = session["client"]
        
        to_add = desired_topics - current_topics
        to_remove = current_topics - desired_topics
        session["topics"] = desired_topics

    for topic in to_remove:
        client.unsubscribe(topic)
    for topic in to_add:
        client.subscribe(topic, qos=1)

def get_topics_for_broker(bkey: str) -> set[str]:
    """Helper for mqtt_consumer when (re)connecting."""
    with _lock:
        session = _sessions.get(bkey)
        return set(session["topics"]) if session else set()

def get_subscribed() -> set[str]:
    with _lock:
        return {f"{bkey} -> {t}" for bkey, s in _sessions.items() for t in s["topics"]}

def start(client_id_prefix: str) -> None:
    global _client_id_prefix
    _client_id_prefix = client_id_prefix
    
    def _delayed_sync():
        time.sleep(2)
        sync()

    threading.Thread(target=_delayed_sync, daemon=True, name="initial-sync").start()

def stop() -> None:
    with _lock:
        keys = list(_sessions.keys())
    for bkey in keys:
        _remove_session(bkey)