# backend/worker/main.py
"""
Worker Service entry point — Supervisor Pattern.

Responsibilities:
  1. Spawn N worker processes (default 3) to consume from Redis ingest queue
  2. Monitor worker health and auto-respawn on crash
  3. Start rollup aggregator threads (5m → 1h → 1d) in the supervisor process
  4. Handle SIGTERM / SIGINT for graceful shutdown

Why multiprocessing instead of threading:
  - True CPU parallelism around DB I/O on this ARM hardware
  - Process isolation: one bad job cannot corrupt shared state
  - Each process owns its own DB pool and Redis connection

The rollup aggregator runs as daemon threads in the supervisor process
(not in the worker processes) so it has its own stable DB connection
and does not compete with the per-message processing.
"""

from __future__ import annotations

import logging
import multiprocessing
import os
import signal
import sys
import time
import threading

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dotenv import load_dotenv
load_dotenv()

from worker.rollup_aggregator import start as start_rollup, stop as stop_rollup
from worker.worker_process import run_worker
from worker.heartbeat import run_heartbeat_monitor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("worker.supervisor")

WORKER_COUNT    = int(os.getenv("WORKER_COUNT", "3"))
HEALTH_INTERVAL = float(os.getenv("WORKER_HEALTH_INTERVAL", "5.0"))

_stop_event = multiprocessing.Event()


def _handle_signal(signum, frame):
    logger.info("Signal %d received — initiating graceful shutdown", signum)
    _stop_event.set()


def _spawn_worker(worker_id: int) -> multiprocessing.Process:
    p = multiprocessing.Process(
        target=run_worker,
        args=(worker_id, _stop_event),
        name=f"ems-worker-{worker_id}",
        daemon=False,
    )
    p.start()
    logger.info("Spawned worker process id=%d (pid=%d)", worker_id, p.pid)
    return p


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT,  _handle_signal)

    threading.Thread(
        target=run_heartbeat_monitor,
        args=(15,), 
        name="heartbeat-monitor",
        daemon=True
    ).start()

    logger.info(
        "EMS Worker Supervisor starting — %d worker process(es), health check every %.1fs",
        WORKER_COUNT, HEALTH_INTERVAL,
    )

    # Supervisor needs its own DB pool for rollup aggregator threads.
    # Worker processes each initialise their own pool inside run_worker().
    from shared import db
    db.init_pool(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "iot_monitor"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "password"),
        minconn=1,
        maxconn=3,
    )

    # Start rollup background threads (5m → 1h and 5m → 1d)
    start_rollup()

    # Spawn worker processes
    workers: dict[int, multiprocessing.Process] = {}
    for wid in range(WORKER_COUNT):
        workers[wid] = _spawn_worker(wid)

    logger.info("All %d worker(s) spawned — supervisor entering health loop", WORKER_COUNT)

    while not _stop_event.is_set():
        time.sleep(HEALTH_INTERVAL)
        for wid, proc in list(workers.items()):
            if not proc.is_alive():
                logger.warning(
                    "Worker %d (pid=%d) exited with code %s — respawning",
                    wid, proc.pid, proc.exitcode,
                )
                try:
                    proc.close()
                except Exception:
                    pass
                workers[wid] = _spawn_worker(wid)

    # Graceful shutdown
    logger.info("Stopping rollup aggregator and waiting for workers (timeout=15s each)")
    stop_rollup()

    for wid, proc in workers.items():
        proc.join(timeout=15)
        if proc.is_alive():
            logger.warning("Worker %d did not stop in time — terminating", wid)
            proc.terminate()
            proc.join(timeout=3)
        logger.info("Worker %d shut down cleanly (exit=%s)", wid, proc.exitcode)

    db.close_pool()
    logger.info("EMS Worker Supervisor exited cleanly")


if __name__ == "__main__":
    multiprocessing.set_start_method("fork", force=True)
    main()