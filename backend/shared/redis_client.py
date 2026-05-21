# backend/shared/redis_client.py
"""
Shared Redis client factory.
Both the ingestion service (producer) and worker service (consumer) use this.
Each process/thread that needs Redis calls build_client() to get its own connection.
"""

import os

import redis


def build_client(
    host: str | None = None,
    port: int | None = None,
    db: int | None = None,
    password: str | None = None,
) -> redis.Redis:
    """Return a new Redis connection. Caller owns the lifecycle."""
    return redis.Redis(
        host=host         or os.getenv("REDIS_HOST",     "redis"),
        port=port         or int(os.getenv("REDIS_PORT", "6379")),
        db=db             if db is not None else int(os.getenv("REDIS_DB", "0")),
        password=password or os.getenv("REDIS_PASSWORD") or None,
        decode_responses=False,         # raw bytes — worker decodes explicitly
        socket_connect_timeout=2,
        socket_timeout=5,
        retry_on_timeout=True,
    )


# Queue / key naming helpers — single source of truth
def queue_key(prefix: str | None = None) -> str:
    p = prefix or os.getenv("REDIS_QUEUE_PREFIX", "ems")
    return f"{p}:ingest_queue"


def dlq_key(prefix: str | None = None) -> str:
    p = prefix or os.getenv("REDIS_QUEUE_PREFIX", "ems")
    return f"{p}:ingest_dlq"


def config_cache_key() -> str:
    """Redis hash that holds the serialised device+tag config snapshot."""
    prefix = os.getenv("REDIS_QUEUE_PREFIX", "ems")
    return f"{prefix}:config_cache"