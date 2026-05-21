# backend/shared/db.py
"""
Shared PostgreSQL connection pool.
All three services import this module to get/release connections.
Uses psycopg2 ThreadedConnectionPool — safe for multi-threaded service and
multiprocessing worker (each process initializes its own pool).
"""

import logging
import os

import psycopg2
import psycopg2.pool

logger = logging.getLogger(__name__)

_pool: psycopg2.pool.ThreadedConnectionPool | None = None


def init_pool(
    host: str | None = None,
    port: int | None = None,
    dbname: str | None = None,
    user: str | None = None,
    password: str | None = None,
    minconn: int = 2,
    maxconn: int = 10,
) -> None:
    """Initialize the connection pool. Call once per process at startup."""
    global _pool
    host     = host     or os.getenv("DB_HOST",     "localhost")
    port     = port     or int(os.getenv("DB_PORT", "5432"))
    dbname   = dbname   or os.getenv("DB_NAME",     "iot_monitor")
    user     = user     or os.getenv("DB_USER",     "postgres")
    password = password or os.getenv("DB_PASSWORD", "password")

    _pool = psycopg2.pool.ThreadedConnectionPool(
        minconn, maxconn,
        host=host, port=port, dbname=dbname, user=user, password=password,
        connect_timeout=10,
    )
    logger.info("DB pool ready → %s:%s/%s (min=%d max=%d)", host, port, dbname, minconn, maxconn)


def close_pool() -> None:
    global _pool
    if _pool:
        _pool.closeall()
        _pool = None


def get_conn():
    if _pool is None:
        raise RuntimeError("DB pool not initialized — call init_pool() first")
    return _pool.getconn()


def release_conn(conn) -> None:
    if _pool and conn:
        _pool.putconn(conn)