# backend/shared/state_cache.py
import json
import logging
from typing import Optional, Dict, Any
from shared.redis_client import build_client

logger = logging.getLogger(__name__)

# Use connection pooling for Redis client
_redis = None

def get_redis():
    global _redis
    if _redis is None:
        _redis = build_client()
    return _redis

def set_latest_tag_reading(device_id: str, payload_tag: str, value: float, ts_sensor: str, alarm_status: str = "NORMAL"):
    """
    Save the latest reading for a given device_id and payload_tag in Redis.
    Key: ems:latest_state:{device_id}
    Field: {payload_tag}
    Value: JSON string
    """
    try:
        r = get_redis()
        key = f"ems:latest_state:{device_id}"
        data = json.dumps({
            "value": value,
            "ts_sensor": ts_sensor,
            "alarm_status": alarm_status 
        })
        r.hset(key, payload_tag, data)
    except Exception as e:
        logger.error("Redis Error (set_latest_tag_reading): %s", e)

def get_latest_tag_reading(device_id: str, payload_tag: str) -> Optional[Dict[str, Any]]:
    """Get the latest reading for a given device_id and payload_tag from Redis."""
    try:
        r = get_redis()
        key = f"ems:latest_state:{device_id}"
        raw = r.hget(key, payload_tag)
        if raw:
            return json.loads(raw)
        return None
    except Exception as e:
        logger.error("Redis Error (get_latest_tag_reading): %s", e)
        return None

def get_all_latest_for_device(device_id: str) -> Dict[str, dict]:
    """Get all tag from Redis for a given device_id."""
    try:
        r = get_redis()
        key = f"ems:latest_state:{device_id}"
        raw_dict = r.hgetall(key)
        return {k.decode('utf-8'): json.loads(v) for k, v in raw_dict.items()}
    except Exception as e:
        logger.error("Redis Error (get_all_latest): %s", e)
        return {}