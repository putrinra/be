# backend/service/api/routes/tags.py
"""Tag configuration CRUD endpoints."""

import logging
import psycopg2

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from shared.schemas import TagConfigCreate, TagConfigUpdate
from shared.repositories import tag_repo

logger = logging.getLogger(__name__)
router = APIRouter(tags=["tags"])


class TagSaveToDbUpdate(BaseModel):
    save_to_db: bool


class TagRenameRequest(BaseModel):
    new_payload_tag: str


@router.get("/tags")
def list_all_tags(device_id: str | None = None):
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