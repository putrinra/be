# backend/service/api/routes/deploy.py
"""
Deployment endpoints.
After a successful deploy, publishes a reload signal to Redis so the
Ingestion Service reloads its in-memory config cache without restarting.
"""

from __future__ import annotations

import logging
from typing import Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from shared.db import get_conn, release_conn
from shared.repositories import device_repo, tag_repo
from service.notifier import notify_reload

from shared.utils.time_utils import to_wib_string

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/deploy", tags=["deploy"])


class DeployRequest(BaseModel):
    device_ids:  list[str]
    notes:       Optional[str] = None
    deployed_by: str = "user"


def _validate_device(device_id: str, devices_map: dict) -> list[str]:
    errors: list[str] = []
    dev = devices_map.get(device_id)
    if dev is None:
        return [f"Device '{device_id}' not found"]
    if not dev.get("mqtt_topic"):
        errors.append(f"Device '{device_id}' has no MQTT topic")
    if not tag_repo.list_tag_configs(device_id=device_id):
        errors.append(f"Device '{device_id}' has no tags configured")
    return errors


@router.post("")
def deploy(body: DeployRequest):
    if not body.device_ids:
        raise HTTPException(400, detail="device_ids must not be empty")

    all_devices = {d["device_id"]: d for d in device_repo.list_devices()}

    validation_errors: dict[str, list[str]] = {}
    for did in body.device_ids:
        errs = _validate_device(did, all_devices)
        if errs:
            validation_errors[did] = errs

    if validation_errors:
        raise HTTPException(422, detail={"message": "Validation failed — no changes deployed",
                                         "errors": validation_errors})

    succeeded: list[str] = []
    failed: dict[str, str] = {}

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

    # Signal ingestion service to reload its config cache
    if succeeded:
        notify_reload()

    return {"status": status, "succeeded": succeeded, "failed": failed}


@router.get("/status")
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


@router.get("/history")
def deploy_history(limit: int = 20):
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id, deployed_at, deployed_by, device_ids, notes, status, error_detail FROM deployments ORDER BY deployed_at DESC LIMIT %s",
            (limit,),
        )
        cols = ["id", "deployed_at", "deployed_by", "device_ids", "notes", "status", "error_detail"]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        for r in rows:
            r["deployed_at"] = to_wib_string(r.get("deployed_at"))
        return {"total": len(rows), "data": rows}
    finally:
        release_conn(conn)