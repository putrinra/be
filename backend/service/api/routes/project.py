"""
Adapter layer for the EMS frontend /project page.
No MQTT logic here — this service is pure REST + CRUD.
SSE stream pushes DB snapshots on connect and after mutations.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, AsyncIterator, Optional

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse

from service.api.routes.auth import require_role_or_403, require_session_or_401
from service.notifier import notify_reload
from shared.repositories import device_repo, tag_repo
from shared.db import get_conn, release_conn
from shared.state_cache import get_all_latest_for_device

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/project", tags=["project"])

_PASSWORD_MASK = "********"
_listeners: list[asyncio.Queue] = []
_snapshot_cache: dict[str, Any] = {"payload": None, "built_at": 0.0}
_SNAPSHOT_TTL = 2.0


def _broadcast(payload: str) -> None:
    for q in list(_listeners):
        try:
            q.put_nowait(payload)
        except asyncio.QueueFull:
            pass


def _snapshot_payload() -> str:
    now = time.monotonic()
    if _snapshot_cache["payload"] and (now - _snapshot_cache["built_at"]) < _SNAPSHOT_TTL:
        return _snapshot_cache["payload"]
    devices = _build_device_list()
    data    = {"source": "db", "devices": devices, "status": _build_status(devices)}
    payload = json.dumps(jsonable_encoder(data))
    _snapshot_cache.update({"payload": payload, "built_at": now})
    return payload


def _notify() -> None:
    _snapshot_cache["payload"] = None
    _broadcast(_snapshot_payload())
    notify_reload()


# ── Property helpers ──────────────────────────────────────────────────────

def _props_to_map(properties: list[dict]) -> dict[str, str]:
    return {str(p.get("label", "")).strip(): str(p.get("value", "")).strip() for p in (properties or [])}


def _map_to_db(prop_map: dict[str, str]) -> dict[str, Any]:
    device_type = prop_map.get("Device Type", "MQTT")
    name        = prop_map.get("Device Name", "").strip()
    if not name:
        raise ValueError("Device Name is required.")
    mqtt_topic  = prop_map.get("MQTT Topic", "").strip() or f"devices/{name}"
    password    = prop_map.get("Password", "").strip()
    return {
        "device_id": name, "mqtt_topic": mqtt_topic, "display_name": name,
        "description": prop_map.get("Description", ""), "unit_number": prop_map.get("Unit Number", "0"),
        "device_type": device_type,
        "heartbeat_frequency": int(prop_map.get("Heartbeat Frequency (second)", "60") or 60),
        "username": prop_map.get("Username", "") or prop_map.get("Device ID", ""),
        "password": password if password and password != _PASSWORD_MASK else None,
        "ip_address": prop_map.get("IP Address") or prop_map.get("Primary IP Address", ""),
        "port_number": _safe_int(prop_map.get("Port Number") or prop_map.get("Primary Port Number")),
        "primary_device_address": prop_map.get("Primary Device Address", ""),
    }


def _safe_int(v: Any) -> Optional[int]:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _safe_float(v: Any) -> Optional[float]:
    try:
        s = str(v).strip()
        return float(s) if s else None
    except (TypeError, ValueError):
        return None


def _db_to_properties(device: dict) -> list[dict[str, str]]:
    dt   = device.get("device_type") or "MQTT"
    name = device.get("device_id", "")
    if dt == "MQTT":
        return [
            {"label": "Device Name",                  "value": name},
            {"label": "Description",                  "value": device.get("description") or ""},
            {"label": "Unit Number",                  "value": device.get("unit_number") or "0"},
            {"label": "Device Type",                  "value": dt},
            {"label": "MQTT Topic",                   "value": device.get("mqtt_topic") or ""},
            {"label": "Heartbeat Frequency (second)", "value": str(device.get("heartbeat_frequency") or "60")},
            {"label": "Username",                     "value": device.get("username") or ""},
            {"label": "Password",                     "value": _PASSWORD_MASK},
            {"label": "IP Address",                   "value": device.get("ip_address") or ""},
            {"label": "Port Number",                  "value": str(device.get("port_number") or "")},
        ]
    return [
        {"label": "Device Name",            "value": name},
        {"label": "Description",            "value": device.get("description") or ""},
        {"label": "Unit Number",            "value": device.get("unit_number") or "0"},
        {"label": "Device Type",            "value": dt},
        {"label": "MQTT Topic",             "value": device.get("mqtt_topic") or ""},
        {"label": "Primary IP Address",     "value": device.get("ip_address") or ""},
        {"label": "Primary Port Number",    "value": str(device.get("port_number") or "")},
        {"label": "Primary Device Address", "value": device.get("primary_device_address") or ""},
    ]


def _tag_db_to_ems(tag: dict, device_id: str, latest_data: dict | None = None) -> dict[str, Any]:
    address = tag.get("source_address") or tag.get("payload_tag", "")
    latest = latest_data or {}
    return {
        "id": f"{device_id}:{address}", "name": tag.get("display_name") or tag.get("payload_tag", ""),
        "type": tag.get("tag_type") or "analog", "description": tag.get("description") or "",
        "sourceAddress": address, "address": address,
        "logData": "yes" if tag.get("save_to_db", True) else "no",
        "latestValue": latest.get("value"), 
        "lastTimestamp": latest.get("timestamp"), 
        "topic": tag.get("mqtt_topic", ""),
        "unit": tag.get("unit") or "", "warnThreshold": tag.get("warn_threshold"),
        "critThreshold": tag.get("crit_threshold"),
        "matchStatus": "waiting" if tag.get("config_status") == "DRAFT" else "matched",
        "matchMessage": "Deploy to start data stream." if tag.get("config_status") == "DRAFT"
                        else "Payload matches available tag fields.",
    }


def _ems_tag_to_db(tag_data: dict) -> dict[str, Any]:
    name    = str(tag_data.get("name", "")).strip()
    address = str(tag_data.get("address", "")).strip()
    src     = str(tag_data.get("sourceAddress") or tag_data.get("source_address") or address).strip()
    addr    = address or src
    if not name:
        raise ValueError("Tag name is required.")
    if not addr:
        raise ValueError("Tag address is required.")
    return {
        "payload_tag": addr, "display_name": name,
        "tag_type": str(tag_data.get("type", "analog")).strip() or "analog",
        "source_address": addr, "save_to_db": str(tag_data.get("logData", "yes")).lower() != "no",
        "description": str(tag_data.get("description") or "").strip(),
        "unit": str(tag_data.get("unit") or "").strip() or None,
        "warn_threshold": _safe_float(tag_data.get("warnThreshold")),
        "crit_threshold": _safe_float(tag_data.get("critThreshold")),
    }


def _build_device_list() -> list[dict]:
    devices        = device_repo.list_devices()
    device_ids     = [str(d["device_id"]) for d in devices]
    tags_by_device = tag_repo.list_tag_configs_grouped(device_ids)

    latest_logs = {}
    for did in device_ids:
        latest_logs[did] = get_all_latest_for_device(did)

    result = []
    for dev in devices:
        did           = str(dev["device_id"])
        tags_raw      = tags_by_device.get(did, [])
        device_latest = latest_logs.get(did, {})
        
        tags = []
        for t in tags_raw:
            ptag = str(t.get("payload_tag", ""))
            redis_data = device_latest.get(ptag)
            latest_data = None
            if redis_data:
                latest_data = {
                    "value": redis_data.get("value"),
                    "timestamp": redis_data.get("ts_sensor")
                }
            
            tags.append(_tag_db_to_ems(t, did, latest_data))
            
        props    = _db_to_properties(dev)
        deployed = dev.get("config_status") == "ACTIVE"
        result.append({
            "id": did, "name": did, "properties": props, "configuredProperties": props,
            "deployed": deployed, "connectionStatus": dev.get("connection_status") or "unknown",
            "tags": tags,
            "items": [{"id": f"{did}:tag", "kind": "tag", "label": f"Tag({len(tags)})", "tagGroupId": f"{did}-tags"}],
            "matchStatus": "waiting" if not deployed else "matched",
            "matchMessage": "Deploy device to start data stream." if not deployed else "",
        })
    return result


def _build_status(devices: list[dict] | None = None) -> dict[str, Any]:
    configured = len(devices) if devices is not None else len(device_repo.list_devices())
    return {
        "mqttEnabled": True, "connected": False, "available": configured > 0,
        "message": f"{configured} device(s) configured.", "brokerSessionCount": 0,
        "connectedBrokerSessionCount": 0, "subscribedTopicCount": 0,
    }


def _reset_draft(device_name: str) -> None:
    device_repo.update_device(device_name, {"config_status": "DRAFT"})


# ── Endpoints ─────────────────────────────────────────────────────────────

@router.get("/status")
def project_status(request: Request):
    require_session_or_401(request)
    return _build_status()


@router.get("/devices")
def project_devices(request: Request):
    require_session_or_401(request)
    devices = _build_device_list()
    return {"source": "db", "devices": devices, "status": _build_status(devices)}


@router.get("/stream")
async def project_stream(request: Request):
    require_session_or_401(request)
    queue: asyncio.Queue = asyncio.Queue(maxsize=16)
    _listeners.append(queue)

    async def event_generator() -> AsyncIterator[str]:
        try:
            yield f"data: {_snapshot_payload()}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    snap = await asyncio.wait_for(queue.get(), timeout=15)
                    yield f"data: {snap}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            if queue in _listeners:
                _listeners.remove(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@router.post("/devices/subscribe")
def subscribe_device(request: Request, payload: dict = Body(default={})):
    require_role_or_403(request, "admin", "editor")
    prop_map = _props_to_map(payload.get("properties") or [])
    try:
        db_data = _map_to_db(prop_map)
    except ValueError as exc:
        raise HTTPException(400, detail=str(exc))
    if device_repo.get_device(db_data["device_id"]):
        raise HTTPException(409, detail=f"Device '{db_data['device_id']}' already exists.")
    try:
        device_repo.create_device_full(db_data)
    except Exception as exc:
        logger.error("subscribe_device error: %s", exc)
        raise HTTPException(500, detail="Database error")
    _notify()
    return {"ok": True, "deviceName": db_data["device_id"], "topic": db_data["mqtt_topic"]}


@router.post("/devices/update")
def update_device(request: Request, payload: dict = Body(default={})):
    require_role_or_403(request, "admin", "editor")
    current_name = str(payload.get("currentDeviceName", "")).strip()
    if not current_name:
        raise HTTPException(400, detail="currentDeviceName is required.")
    prop_map = _props_to_map(payload.get("properties") or [])
    try:
        db_data = _map_to_db(prop_map)
    except ValueError as exc:
        raise HTTPException(400, detail=str(exc))
    if not device_repo.get_device(current_name):
        raise HTTPException(404, detail=f"Device '{current_name}' not found.")
    if db_data.get("password") is None:
        db_data.pop("password", None)
    try:
        device_repo.update_device_full(current_name, db_data)
    except Exception as exc:
        logger.error("update_device error: %s", exc)
        raise HTTPException(500, detail="Database error")
    _notify()
    return {"ok": True, "deviceName": db_data["device_id"], "previousDeviceName": current_name}


@router.post("/devices/{device_name}/deploy")
def deploy_device(device_name: str, request: Request):
    require_role_or_403(request, "admin", "editor")
    if not device_repo.get_device(device_name):
        raise HTTPException(404, detail=f"Device '{device_name}' not found.")
    conn = get_conn()
    try:
        cur = conn.cursor()
        device_repo.deploy_device(device_name, cur)
        tag_repo.deploy_tags(device_name, cur)
        cur.execute(
            "INSERT INTO deployments (deployed_by, device_ids, notes, status) VALUES (%s,%s,%s,%s)",
            ("project", [device_name], None, "SUCCESS"),
        )
        conn.commit()
    except Exception as exc:
        conn.rollback()
        raise HTTPException(500, detail=f"Deploy failed: {exc}")
    finally:
        release_conn(conn)
    _notify()
    return {"ok": True, "deviceName": device_name}


@router.delete("/devices/{device_name}")
def unsubscribe_device(device_name: str, request: Request):
    require_role_or_403(request, "admin", "editor")
    if not device_repo.get_device(device_name):
        raise HTTPException(404, detail=f"Device '{device_name}' not found.")
    if not device_repo.delete_device(device_name):
        raise HTTPException(500, detail="Failed to delete device.")
    _notify()
    return {"ok": True, "deviceName": device_name}


@router.post("/devices/{device_name}/tags")
def upsert_tag(device_name: str, request: Request, payload: dict = Body(default={})):
    require_role_or_403(request, "admin", "editor")
    tag_data         = payload.get("tag") or {}
    current_tag_name = str(payload.get("currentTagName") or "").strip()
    if not device_repo.get_device(device_name):
        raise HTTPException(404, detail=f"Device '{device_name}' not found.")
    try:
        db_tag = _ems_tag_to_db(tag_data)
    except ValueError as exc:
        raise HTTPException(400, detail=str(exc))
    existing         = {t["payload_tag"] for t in tag_repo.list_tag_configs(device_id=device_name)}
    if current_tag_name and current_tag_name in existing and current_tag_name != db_tag["payload_tag"]:
        tag_repo.delete_tag_config(device_name, current_tag_name)
    if db_tag["payload_tag"] in existing and db_tag["payload_tag"] != current_tag_name:
        tag_repo.update_tag_config_full(device_name, db_tag["payload_tag"], db_tag)
    else:
        try:
            tag_repo.create_tag_config_full(device_name, db_tag)
        except Exception:
            tag_repo.update_tag_config_full(device_name, db_tag["payload_tag"], db_tag)
    _reset_draft(device_name)
    _notify()
    return {"ok": True, "deviceName": device_name, "tagAddress": db_tag["payload_tag"],
            "tagName": db_tag["display_name"]}


@router.delete("/devices/{device_name}/tags/{tag_address:path}")
def delete_tag(device_name: str, tag_address: str, request: Request):
    require_role_or_403(request, "admin", "editor")
    if not device_repo.get_device(device_name):
        raise HTTPException(404, detail=f"Device '{device_name}' not found.")
    if not tag_repo.delete_tag_config(device_name, tag_address):
        raise HTTPException(404, detail=f"Tag '{tag_address}' not found.")
    _reset_draft(device_name)
    _notify()
    return {"ok": True, "deviceName": device_name, "tagAddress": tag_address}