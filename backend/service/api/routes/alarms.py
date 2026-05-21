# backend\service\api\routes\alarm.py
from fastapi import APIRouter, HTTPException, Query
from typing import Optional
from shared.schemas import AlarmConfigUpdate
from shared.repositories import alarm_repo

router = APIRouter(prefix="/alarms", tags=["alarms"])

@router.get("")
def list_alarms(device_id: Optional[str] = Query(default=None)):
    data = alarm_repo.get_all_alarms(device_id)
    return {"total": len(data), "data": data}

@router.get("/{device_id}/{payload_tag:path}")
def get_alarm(device_id: str, payload_tag: str):
    data = alarm_repo.get_alarm(device_id, payload_tag)
    if not data:
        raise HTTPException(status_code=404, detail="Alarm config not found")
    return {"success": True, "data": data}

@router.put("/{device_id}/{payload_tag:path}")
def update_alarm(device_id: str, payload_tag: str, body: AlarmConfigUpdate):
    try:
        alarm_repo.upsert_alarm_config(device_id, payload_tag, body.model_dump())
        return {"success": True, "message": "Alarm updated"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
@router.delete("/{device_id}/{payload_tag:path}")
def delete_alarm(device_id: str, payload_tag: str):
    try:
        is_deleted = alarm_repo.delete_alarm_config(device_id, payload_tag)
        if not is_deleted:
            raise HTTPException(status_code=404, detail="Alarm config not found")
        return {"success": True, "message": "Alarm deleted successfully"}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))