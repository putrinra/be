# backend/service/api/routes/alarm_logs.py
import logging
from fastapi import APIRouter, HTTPException, Request
from shared.repositories import alarm_repo
from service.api.routes.auth import require_session_or_401, require_role_or_403

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/alarm-logs", tags=["alarm-logs"])


@router.get("/notifications")
def get_notifications(
    request: Request,
    limit: int = 50,
    offset: int = 0,
    date_from: str = None,
    date_to: str = None,
    device_ids: str = None,
    payload_tags: str = None,
):
    require_session_or_401(request)
    device_id_list = [d.strip() for d in device_ids.split(",")] if device_ids else None
    payload_tag_list = [t.strip() for t in payload_tags.split(",")] if payload_tags else None

    data, total = alarm_repo.get_active_notifications(
        limit=limit,
        offset=offset,
        date_from=date_from,
        date_to=date_to,
        device_ids=device_id_list,
        payload_tags=payload_tag_list,
    )
    unread_count = sum(1 for d in data if not d["is_read"])
    return {"total": total, "unread_count": unread_count, "data": data}


@router.get("/filter-options")
def get_filter_options(request: Request):
    """Return distinct device_ids and their associated payload_tags for filter dropdowns."""
    require_session_or_401(request)
    return alarm_repo.get_notification_filter_options()


@router.patch("/{alarm_id}/read")
def mark_read(request: Request, alarm_id: int):
    session_data = require_role_or_403(request, "admin", "editor")
    username = str(session_data.get("user"))
    ok = alarm_repo.mark_alarm_as_read(alarm_id, username)
    if not ok:
        raise HTTPException(status_code=404, detail="Alarm not found or already read")
    return {"success": True, "message": "Alarm marked as read"}


@router.patch("/{alarm_id}/clear")
def clear_notification(request: Request, alarm_id: int):
    session_data = require_role_or_403(request, "admin", "editor")
    username = str(session_data.get("user"))
    ok = alarm_repo.clear_alarm(alarm_id, username)
    if not ok:
        raise HTTPException(status_code=404, detail="Alarm not found or already cleared")
    return {"success": True, "message": "Alarm removed from notifications"}


@router.patch("/read-all")
def mark_all_read(request: Request):
    session_data = require_role_or_403(request, "admin", "editor")
    username = str(session_data.get("user"))
    updated_count = alarm_repo.mark_all_as_read(username)
    return {"success": True, "updated_count": updated_count, "message": "All alarms marked as read"}