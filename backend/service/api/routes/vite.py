# backend/service/api/routes/vite.py
"""
Endpoints used exclusively by frontend-vite (Dashboard, Devices, Logs, MQTT pages).
Consolidated into one file since they are not consumed by frontend-ems.

Endpoints:
  GET  /devices                          list devices
  GET  /devices/status                   device+tag latest status (from v_latest_readings view)
  GET  /devices/{device_id}              single device
  POST /devices                          create device
  PUT  /devices/{device_id}              update device
  POST /devices/{device_id}/rename       rename device
  DELETE /devices/{device_id}            delete device
  PATCH /devices/{device_id}/collapsed   toggle dashboard_collapsed
  GET  /tags                             all tag configs (optional ?device_id=)
  GET  /devices/{device_id}/tags         tags for one device
  POST /devices/{device_id}/tags         create tag
  PUT  /devices/{device_id}/tags/{tag}   update tag
  PATCH /devices/{device_id}/tags/{tag}/save-to-db
  POST  /devices/{device_id}/tags/{tag}/rename
  DELETE /devices/{device_id}/tags/{tag}
  PATCH /devices/{device_id}/tags/{tag}/visible   (visibility toggle)
  GET  /logs                             paginated log query
  GET  /stats                            24h stats per tag
  GET  /kpi                              24h KPI counters
  GET  /raw-messages                     unrecognized MQTT messages
  GET  /mqtt/info                        subscription info
  GET  /mqtt/stats                       per-device throughput
  POST /mqtt/sync                        force subscription sync (no-op stub)
  GET  /deploy/status                    pending deploy summary
  GET  /deploy/history                   deployment audit log
  POST /deploy                           deploy devices
"""

from __future__ import annotations

import logging
from typing import Optional

import psycopg2

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from shared.schemas import DeviceCreate, DeviceUpdate, TagConfigCreate, TagConfigUpdate
from shared.repositories import device_repo, tag_repo, log_repo

logger = logging.getLogger(__name__)
router = APIRouter(tags=["vite"])


# ---------------------------------------------------------------------------
# Pydantic helpers
# ---------------------------------------------------------------------------

class DeviceRenameRequest(BaseModel):
    new_device_id: str

class TagSaveToDbUpdate(BaseModel):
    save_to_db: bool

class TagRenameRequest(BaseModel):
    new_payload_tag: str

class TagVisibilityUpdate(BaseModel):
    dashboard_visible: bool

class DeviceVisibilityUpdate(BaseModel):
    dashboard_collapsed: bool

class DeployRequest(BaseModel):
    device_ids:  list[str]
    notes:       Optional[str] = None
    deployed_by: str = "user"


# ---------------------------------------------------------------------------
# Devices
# ---------------------------------------------------------------------------

@router.get("/devices")
def list_devices(active_only: bool = False):
    data = device_repo.list_devices(active_only=active_only)
    return {"total": len(data), "data": data}

@router.get("/devices/status")
def device_status():
    data = log_repo.get_device_status()
    return {"total": len(data), "data": data}

@router.get("/devices/{device_id}")
def get_device(device_id: str):
    if device_id == "status":
        return device_status()
        
    d = device_repo.get_device(device_id)
    if d is None:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    return d


@router.post("/devices", status_code=201)
def create_device(body: DeviceCreate):
    try:
        new_id = device_repo.create_device(body.model_dump())
        return {"success": True, "device_id": new_id}
    except psycopg2.errors.UniqueViolation:
        raise HTTPException(409, detail=f"Device '{body.device_id}' or topic already exists")
    except Exception as e:
        logger.error("create_device error: %s", e)
        raise HTTPException(500, detail="Database error")


@router.put("/devices/{device_id}")
def update_device(device_id: str, body: DeviceUpdate):
    data = {k: v for k, v in body.model_dump().items() if v is not None}
    if not data:
        raise HTTPException(400, detail="No fields to update")
    ok = device_repo.update_device(device_id, data)
    if not ok:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    return {"success": True, "device_id": device_id}


@router.post("/devices/{device_id}/rename")
def rename_device(device_id: str, body: DeviceRenameRequest):
    if device_repo.device_has_logs(device_id):
        raise HTTPException(409, detail="Cannot rename device — log data already exists")
    ok = device_repo.rename_device(device_id, body.new_device_id)
    if not ok:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    return {"success": True, "new_device_id": body.new_device_id}


@router.delete("/devices/{device_id}")
def delete_device(device_id: str):
    ok = device_repo.delete_device(device_id)
    if not ok:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    return {"success": True, "deleted": device_id}


@router.patch("/devices/{device_id}/collapsed")
def set_device_collapsed(device_id: str, body: DeviceVisibilityUpdate):
    ok = device_repo.set_collapsed(device_id, body.dashboard_collapsed)
    if not ok:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    return {"success": True}


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

@router.get("/tags")
def list_all_tags(device_id: Optional[str] = None):
    data = tag_repo.list_tag_configs(device_id=device_id)
    return {"total": len(data), "data": data}


@router.get("/devices/{device_id}/tags")
def list_device_tags(device_id: str):
    data = tag_repo.list_tag_configs(device_id=device_id)
    return {"device_id": device_id, "total": len(data), "data": data}


@router.post("/devices/{device_id}/tags", status_code=201)
def create_tag(device_id: str, body: TagConfigCreate):
    try:
        new_id = tag_repo.create_tag_config(device_id, body.model_dump())
        return {"success": True, "id": new_id}
    except psycopg2.errors.UniqueViolation:
        raise HTTPException(409, detail=f"Tag '{body.payload_tag}' already exists on device '{device_id}'")
    except psycopg2.errors.ForeignKeyViolation:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    except Exception as e:
        logger.error("create_tag error: %s", e)
        raise HTTPException(500, detail="Database error")


@router.put("/devices/{device_id}/tags/{payload_tag:path}")
def update_tag(device_id: str, payload_tag: str, body: TagConfigUpdate):
    data = {k: v for k, v in body.model_dump().items() if v is not None}
    if not data:
        raise HTTPException(400, detail="No fields to update")
    ok = tag_repo.update_tag_config(device_id, payload_tag, data)
    if not ok:
        raise HTTPException(404, detail=f"Tag '{payload_tag}' not found on device '{device_id}'")
    return {"success": True}


@router.patch("/devices/{device_id}/tags/{payload_tag:path}/save-to-db")
def set_tag_save_to_db(device_id: str, payload_tag: str, body: TagSaveToDbUpdate):
    ok = tag_repo.set_save_to_db(device_id, payload_tag, body.save_to_db)
    if not ok:
        raise HTTPException(404, detail=f"Tag '{payload_tag}' not found on device '{device_id}'")
    return {"success": True}


@router.post("/devices/{device_id}/tags/{payload_tag:path}/rename")
def rename_tag(device_id: str, payload_tag: str, body: TagRenameRequest):
    if tag_repo.tag_has_logs(device_id, payload_tag):
        raise HTTPException(409, detail="Cannot rename tag — log data already exists")
    ok = tag_repo.rename_tag(device_id, payload_tag, body.new_payload_tag)
    if not ok:
        raise HTTPException(404, detail=f"Tag '{payload_tag}' not found on device '{device_id}'")
    return {"success": True, "new_payload_tag": body.new_payload_tag}


@router.delete("/devices/{device_id}/tags/{payload_tag:path}")
def delete_tag(device_id: str, payload_tag: str):
    ok = tag_repo.delete_tag_config(device_id, payload_tag)
    if not ok:
        raise HTTPException(404, detail=f"Tag '{payload_tag}' not found on device '{device_id}'")
    return {"success": True, "deleted": f"{device_id}/{payload_tag}"}


@router.patch("/devices/{device_id}/tags/{payload_tag:path}/visible")
def set_tag_visible(device_id: str, payload_tag: str, body: TagVisibilityUpdate):
    ok = tag_repo.set_dashboard_visible(device_id, payload_tag, body.dashboard_visible)
    if not ok:
        raise HTTPException(404, detail=f"Tag '{payload_tag}' not found on device '{device_id}'")
    return {"success": True}


# ---------------------------------------------------------------------------
# Logs
# ---------------------------------------------------------------------------

@router.get("/logs")
def get_logs(
    device_id:   Optional[str] = Query(default=None),
    payload_tag: Optional[str] = Query(default=None),
    status:      Optional[str] = Query(default=None),
    limit:       int           = Query(default=100, ge=1, le=1000),
    offset:      int           = Query(default=0,   ge=0),
    hours:       Optional[int] = Query(default=None, ge=1, le=8760),
    ts_from:     Optional[str] = Query(default=None),
    ts_to:       Optional[str] = Query(default=None),
):
    data, total = log_repo.query_logs(
        device_id=device_id, payload_tag=payload_tag, status=status,
        limit=limit, offset=offset, hours=hours, ts_from=ts_from, ts_to=ts_to,
    )
    return {"total": total, "limit": limit, "offset": offset, "data": data}


@router.get("/stats")
def get_stats():
    return {"period": "24h", "data": log_repo.get_stats_24h()}


@router.get("/kpi")
def get_kpi():
    return log_repo.get_kpi_stats_24h()


@router.get("/raw-messages")
def get_raw_messages(limit: int = Query(default=50, ge=1, le=200)):
    data = log_repo.query_raw_messages(limit=limit)
    return {"total": len(data), "data": data}


# ---------------------------------------------------------------------------
# MQTT  (info is read from DB; no live broker connection in API service)
# ---------------------------------------------------------------------------

@router.get("/mqtt/info")
def mqtt_info():
    """
    Returns subscribed topics derived from ACTIVE device configs.
    The API service has no direct broker connection — real subscription state
    lives in the Ingestion service.  This gives a consistent DB-backed view.
    """
    from shared.db import get_conn, release_conn
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT mqtt_topic FROM devices WHERE active = TRUE AND config_status = 'ACTIVE' ORDER BY mqtt_topic"
        )
        topics = [r[0] for r in cur.fetchall()]
    finally:
        release_conn(conn)

    return {
        "subscribed_topics": topics,
        "total":             len(topics),
        "sessions":          [],          # live session state not available here
        "runtime":           {
            "topicWorkerCount":  0,
            "ingestQueueDepth":  0,
            "topicQueueDepth":   0,
            "ingestRejectedCount": 0,
            "topicRejectedCount":  0,
        },
        "queue": {
            "queueDepth": 0, "pendingCount": 0, "dlqDepth": 0,
            "processedCount": 0, "retriedCount": 0,
            "deadLetterCount": 0, "failedCount": 0,
            "backpressureRejectedCount": 0,
        },
    }


@router.get("/mqtt/stats")
def mqtt_stats(hours: int = Query(default=24, ge=1, le=168)):
    data = log_repo.get_mqtt_message_stats(hours=hours)
    kpi  = log_repo.get_kpi_stats(hours=hours)
    return {"period_hours": hours, "kpi": kpi, "per_device": data}


@router.post("/mqtt/sync")
def force_sync():
    """
    Stub — actual sync happens inside the Ingestion service via Redis pub/sub.
    Publishes a reload signal so Ingestion re-syncs MQTT subscriptions.
    """
    from service.notifier import notify_reload
    notify_reload()
    return {
        "success": True,
        "message": "Reload signal published to Ingestion service.",
        "runtime": {},
        "queue":   {},
    }


# ---------------------------------------------------------------------------
# Deploy  (same logic as service/api/routes/deploy.py but without SSE notify)
# ---------------------------------------------------------------------------

@router.get("/deploy/status")
def deploy_status():
    devices    = device_repo.list_devices()
    all_tags   = tag_repo.list_tag_configs()
    draft_counts: dict[str, int] = {}
    for t in all_tags:
        if t["config_status"] == "DRAFT":
            draft_counts[t["device_id"]] = draft_counts.get(t["device_id"], 0) + 1
    result = []
    for d in devices:
        did = d["device_id"]
        result.append({
            "device_id":       did,
            "display_name":    d.get("display_name"),
            "config_status":   d["config_status"],
            "has_draft":       d["config_status"] == "DRAFT" or draft_counts.get(did, 0) > 0,
            "draft_tag_count": draft_counts.get(did, 0),
        })
    return {"pending_devices": sum(1 for r in result if r["has_draft"]), "data": result}


@router.get("/deploy/history")
def deploy_history(limit: int = 20):
    from shared.db import get_conn, release_conn
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            """SELECT id, deployed_at, deployed_by, device_ids, notes, status, error_detail
               FROM deployments ORDER BY deployed_at DESC LIMIT %s""",
            (limit,),
        )
        cols = ["id", "deployed_at", "deployed_by", "device_ids", "notes", "status", "error_detail"]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        for r in rows:
            if r["deployed_at"]:
                r["deployed_at"] = r["deployed_at"].isoformat()
        return {"total": len(rows), "data": rows}
    finally:
        release_conn(conn)


@router.post("/deploy")
def deploy(body: DeployRequest):
    if not body.device_ids:
        raise HTTPException(400, detail="device_ids must not be empty")

    all_devices = {d["device_id"]: d for d in device_repo.list_devices()}

    # Validate
    validation_errors: dict[str, list[str]] = {}
    for did in body.device_ids:
        errs: list[str] = []
        dev = all_devices.get(did)
        if dev is None:
            errs.append(f"Device '{did}' not found")
        elif not dev.get("mqtt_topic"):
            errs.append(f"Device '{did}' has no MQTT topic")
        if not tag_repo.list_tag_configs(device_id=did):
            errs.append(f"Device '{did}' has no tags configured")
        if errs:
            validation_errors[did] = errs

    if validation_errors:
        raise HTTPException(422, detail={
            "message": "Validation failed — no changes deployed",
            "errors":  validation_errors,
        })

    succeeded: list[str] = []
    failed: dict[str, str] = {}

    from shared.db import get_conn, release_conn
    conn = get_conn()
    try:
        cur = conn.cursor()
        for did in body.device_ids:
            try:
                device_repo.deploy_device(did, cur)
                tag_repo.deploy_tags(did, cur)
                succeeded.append(did)
            except Exception as exc:
                failed[did] = str(exc)
                logger.error("Deploy failed for device=%s: %s", did, exc)

        status = "SUCCESS" if not failed else ("PARTIAL" if succeeded else "FAILED")
        cur.execute(
            "INSERT INTO deployments (deployed_by, device_ids, notes, status, error_detail) VALUES (%s,%s,%s,%s,%s)",
            (body.deployed_by, succeeded, body.notes, status, str(failed) if failed else None),
        )
        conn.commit()
    except Exception as exc:
        conn.rollback()
        release_conn(conn)
        raise HTTPException(500, detail=f"Deploy transaction failed: {exc}")
    finally:
        release_conn(conn)

    if succeeded:
        from service.notifier import notify_reload
        notify_reload()

    return {"status": status, "succeeded": succeeded, "failed": failed}