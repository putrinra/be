# backend/service/main.py
"""
REST API Service entry point.
Pure FastAPI — zero MQTT connections, zero worker logic.
Publishes Redis reload signals after deploy actions.
"""

import logging
import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dotenv import load_dotenv
load_dotenv()

from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request as StarletteRequest
from starlette.responses import Response as StarletteResponse

from shared import db
from service.api.routes import (
    auth, tags, logs, deploy,
    visibility, ecowatch_config, energy,
    user_management, project, alarms, alarm_logs,
)
# vite router covers devices + tags + logs + mqtt + deploy for frontend-vite
from service.api.routes import vite as vite_routes

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

DB_HOST     = os.getenv("DB_HOST",     "localhost")
DB_PORT     = int(os.getenv("DB_PORT", "5432"))
DB_NAME     = os.getenv("DB_NAME",     "iot_monitor")
DB_USER     = os.getenv("DB_USER",     "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")
API_HOST    = os.getenv("API_HOST",    "0.0.0.0")
API_PORT    = int(os.getenv("API_PORT","8000"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting EMS REST API Service v3.3")
    db.init_pool(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASSWORD,
        minconn=4, maxconn=20,
    )
    yield
    logger.info("Shutting down REST API Service")
    db.close_pool()


app = FastAPI(
    title="EMS REST API Service",
    version="3.3.0",
    lifespan=lifespan,
)

# ── CORS middleware ────────────────────────────────────────────────────────

STATIC_ORIGINS = os.getenv("ALLOWED_ORIGINS", "").split(",")
LAN_PATTERN    = re.compile(r"^https?://192\.168\.10\.\d{1,3}(:\d+)?$")


class DynamicCORSMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: StarletteRequest, call_next):
        origin  = request.headers.get("origin", "")
        allowed = origin in STATIC_ORIGINS or bool(LAN_PATTERN.match(origin))
        if request.method == "OPTIONS":
            resp = StarletteResponse()
            if allowed:
                resp.headers["Access-Control-Allow-Origin"]      = origin
                resp.headers["Access-Control-Allow-Credentials"] = "true"
                resp.headers["Access-Control-Allow-Methods"]     = "*"
                resp.headers["Access-Control-Allow-Headers"]     = "*"
            return resp
        resp = await call_next(request)
        if allowed and origin:
            resp.headers["Access-Control-Allow-Origin"]      = origin
            resp.headers["Access-Control-Allow-Credentials"] = "true"
        return resp


app.add_middleware(DynamicCORSMiddleware)

# ── Routers ────────────────────────────────────────────────────────────────

# Auth (shared by both frontends)
app.include_router(auth.router)

# frontend-ems specific routes
app.include_router(tags.router)
app.include_router(logs.router)
app.include_router(deploy.router)
app.include_router(visibility.router)
app.include_router(ecowatch_config.router)
app.include_router(energy.router)
app.include_router(user_management.router)
app.include_router(project.router)
app.include_router(alarms.router)
app.include_router(alarm_logs.router)

# frontend-vite routes (devices/tags/logs/mqtt/deploy under /api prefix)
# Note: vite router intentionally re-exposes some device/tag/deploy endpoints
# because frontend-vite calls them directly without the /ems/ prefix used by
# frontend-ems.  No logic is duplicated — they share the same repo functions.
app.include_router(vite_routes.router)


@app.get("/", tags=["health"])
def health():
    return {"status": "ok", "service": "ems-api", "version": "3.3.0"}


@app.get("/status", tags=["health"])
def system_status():
    from shared.db import get_conn, release_conn
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM devices WHERE active = TRUE")
        device_count = cur.fetchone()[0]
    finally:
        release_conn(conn)
    return {"database": f"{DB_HOST}:{DB_PORT}/{DB_NAME}", "active_devices": device_count}


if __name__ == "__main__":
    uvicorn.run("main:app", host=API_HOST, port=API_PORT, reload=False, log_level="info")