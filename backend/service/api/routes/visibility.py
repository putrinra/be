# backend/service/api/routes/visibility.py
"""Dashboard visibility toggle endpoints."""

import logging
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from shared.repositories import device_repo, tag_repo

logger = logging.getLogger(__name__)
router  = APIRouter(tags=["visibility"])


class DeviceVisibilityUpdate(BaseModel):
    dashboard_collapsed: bool


class TagVisibilityUpdate(BaseModel):
    dashboard_visible: bool


@router.patch("/devices/{device_id}/collapsed")
def set_device_collapsed(device_id: str, body: DeviceVisibilityUpdate):
    ok = device_repo.set_collapsed(device_id, body.dashboard_collapsed)
    if not ok:
        raise HTTPException(404, detail=f"Device '{device_id}' not found")
    return {"success": True}


@router.patch("/devices/{device_id}/tags/{payload_tag:path}/visible")
def set_tag_visible(device_id: str, payload_tag: str, body: TagVisibilityUpdate):
    ok = tag_repo.set_dashboard_visible(device_id, payload_tag, body.dashboard_visible)
    if not ok:
        raise HTTPException(404, detail=f"Tag '{payload_tag}' not found on device '{device_id}'")
    return {"success": True}