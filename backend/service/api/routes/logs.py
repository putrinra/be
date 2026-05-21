# backend/service/api/routes/logs.py
"""Log query endpoints."""

from typing import Optional

from fastapi import APIRouter, Query

from shared.repositories import log_repo

router = APIRouter(tags=["logs"])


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