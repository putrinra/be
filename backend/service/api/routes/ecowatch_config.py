# backend/service/api/routes/ecowatch_config.py
"""ECOWatch area/TOU/target configuration endpoints."""

from __future__ import annotations
import logging
from typing import Optional

from fastapi import APIRouter, HTTPException, Query
import psycopg2
from pydantic import BaseModel

from shared.repositories import area_config_repo, tag_repo

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/ecowatch-config", tags=["ecowatch-config"])


# ── Schemas ───────────────────────────────────────────────────────────────

class NodeCreate(BaseModel):
    name:        str
    level:       int
    parent_id:   Optional[int] = None
    sort_order:  int = 0
    device_id:   Optional[str] = None
    payload_tag: Optional[str] = None
    value_mode:  str = "delta"

class NodeUpdate(BaseModel):
    name:        Optional[str]  = None
    level:       Optional[int]  = None
    parent_id:   Optional[int]  = None
    sort_order:  Optional[int]  = None
    device_id:   Optional[str]  = None
    payload_tag: Optional[str]  = None
    value_mode:  Optional[str]  = None
    clear_tag:   Optional[bool] = None

class SetTagBody(BaseModel):
    device_id:   str
    payload_tag: str
    value_mode:  str = "delta"

class UpdateValueModeBody(BaseModel):
    value_mode: str

class TOUConfigBody(BaseModel):
    peak_start_hour: int   = 17
    peak_end_hour:   int   = 22
    mid_start_hour:  int   = 6
    mid_end_hour:    int   = 17
    tariff_peak:     float = 1699.53
    tariff_mid:      float = 1444.70
    tariff_offpeak:  float = 1039.00
    timezone_offset: int   = 7
    notes:           Optional[str] = None

class TargetCreate(BaseModel):
    area_node_id:   Optional[int] = None
    period:         str
    target_kwh:     float
    effective_from: Optional[str] = None
    notes:          Optional[str] = None

class TargetUpdate(BaseModel):
    period:         Optional[str]   = None
    target_kwh:     Optional[float] = None
    effective_from: Optional[str]   = None
    notes:          Optional[str]   = None
    area_node_id:   Optional[int]   = None

class ConversionFactorCreate(BaseModel):
    tce_factor: float
    effective_from: str
    notes: Optional[str] = None
    energy_type: str = "electricity"


# ── Area Tree ─────────────────────────────────────────────────────────────

@router.get("/area-tree")
def get_area_tree():
    nodes = area_config_repo.list_nodes()
    if not nodes:
        return {"tree": [], "configured": False}

    def _build(parent_id):
        children = []
        for n in nodes:
            if n["parent_id"] != parent_id:
                continue
            entry = {"title": n["name"], "key": f"area:{n['id']}", "area_id": n["id"],
                     "level": n["level"], "children": _build(n["id"])}
            if n.get("device_id") and n.get("payload_tag"):
                entry.update({"device_id": n["device_id"], "payload_tag": n["payload_tag"],
                               "value_mode": n.get("value_mode", "delta"),
                               "tag_display_name": n.get("tag_display_name"), "unit": n.get("unit")})
            children.append(entry)
        return children

    return {"tree": _build(None), "configured": True,
            "last_updated": area_config_repo.get_last_config_update()}


# ── Area Nodes ────────────────────────────────────────────────────────────

@router.get("/area-nodes")
def list_nodes(unit: Optional[str] = Query(default=None)):
    nodes = area_config_repo.list_nodes()
    
    if unit:
        unit_lower = unit.lower()
        node_map = {n["id"]: n for n in nodes}
        memo = {}

        def has_target_unit(nid: int) -> bool:
            if nid in memo:
                return memo[nid]
            
            n = node_map.get(nid)
            if not n:
                return False
            
            # Match directly if it has the targeted unit
            if n.get("unit") and n["unit"].lower() == unit_lower:
                memo[nid] = True
                return True
                
            # Check recursively if any of its children matches the targeted unit
            for child in nodes:
                if child["parent_id"] == nid:
                    if has_target_unit(child["id"]):
                        memo[nid] = True
                        return True
                        
            memo[nid] = False
            return False

        nodes = [n for n in nodes if has_target_unit(n["id"])]

    return {
        "total": len(nodes), 
        "data": nodes, 
        "last_updated": area_config_repo.get_last_config_update()
    }

@router.post("/area-nodes", status_code=201)
def create_node(body: NodeCreate):
    if body.parent_id is not None:
        parent = area_config_repo.get_node(body.parent_id)
        if parent is None:
            raise HTTPException(404, detail="Parent node not found")
        if body.level != parent["level"] + 1:
            raise HTTPException(400, detail=f"Child level must be {parent['level']+1}")
    elif body.level != 1:
        raise HTTPException(400, detail="Root nodes must be level 1")
        
    if body.device_id and body.payload_tag:
        if body.value_mode not in ("raw", "delta"):
            raise HTTPException(400, detail="value_mode must be 'raw' or 'delta'")
        if (body.device_id, body.payload_tag) in area_config_repo.get_assigned_tags():
            raise HTTPException(409, detail="Tag already assigned to another node")
            
    try:
        new_id = area_config_repo.create_node(
            name=body.name, level=body.level, parent_id=body.parent_id,
            sort_order=body.sort_order, device_id=body.device_id,
            payload_tag=body.payload_tag, value_mode=body.value_mode,
        )
        return {"success": True, "id": new_id}
    except psycopg2.errors.CheckViolation as e:
        if "area_nodes_level_check" in str(e):
            raise HTTPException(400, detail="Save Failed: Maximum area node level achieved")
        raise HTTPException(400, detail="Save Failed: Database constraint violation")
    except Exception as e:
        logger.error(f"Error creating node: {e}")
        raise HTTPException(500, detail="Save Failed: Internal Server Error")


@router.put("/area-nodes/{node_id}")
def update_node(node_id: int, body: NodeUpdate):
    data = {k: v for k, v in body.model_dump().items() if v is not None}
    if data.get("device_id") and data.get("payload_tag"):
        if data.get("value_mode") and data["value_mode"] not in ("raw", "delta"):
            raise HTTPException(400, detail="value_mode must be 'raw' or 'delta'")
        assigned = area_config_repo.get_assigned_tags()
        node = area_config_repo.get_node(node_id)
        current = (node.get("device_id"), node.get("payload_tag")) if node else (None, None)
        if (data["device_id"], data["payload_tag"]) != current and \
           (data["device_id"], data["payload_tag"]) in assigned:
            raise HTTPException(409, detail="Tag already assigned to another node")            
    try:
        ok = area_config_repo.update_node(node_id, data)
        if not ok:
            raise HTTPException(404, detail="Node not found")
        return {"success": True}
    except psycopg2.errors.CheckViolation as e:
        if "area_nodes_level_check" in str(e):
            raise HTTPException(400, detail="Save Failed: Maximum area node level achieved")
        raise HTTPException(400, detail="Save Failed: Database constraint violation")
    except Exception as e:
        logger.error(f"Error updating node: {e}")
        raise HTTPException(500, detail="Save Failed: Internal Server Error")
    

@router.delete("/area-nodes/{node_id}")
def delete_node(node_id: int):
    if any(n["parent_id"] == node_id for n in area_config_repo.list_nodes()):
        raise HTTPException(400, detail="Cannot delete node with children")
    ok = area_config_repo.delete_node(node_id)
    if not ok:
        raise HTTPException(404, detail="Node not found")
    return {"success": True}


@router.put("/area-nodes/{node_id}/tag")
def set_node_tag(node_id: int, body: SetTagBody):
    if body.value_mode not in ("raw", "delta"):
        raise HTTPException(400, detail="value_mode must be 'raw' or 'delta'")
    if area_config_repo.get_node(node_id) is None:
        raise HTTPException(404, detail="Node not found")
    tags = tag_repo.list_tag_configs(device_id=body.device_id)
    if not any(t["payload_tag"] == body.payload_tag for t in tags):
        raise HTTPException(404, detail=f"Tag '{body.payload_tag}' not found on device '{body.device_id}'")
    assigned = area_config_repo.get_assigned_tags()
    node     = area_config_repo.get_node(node_id)
    current  = (node.get("device_id"), node.get("payload_tag"))
    if (body.device_id, body.payload_tag) != current and (body.device_id, body.payload_tag) in assigned:
        raise HTTPException(409, detail="Tag already assigned to another node")
    area_config_repo.set_node_tag(node_id, body.device_id, body.payload_tag, body.value_mode)
    return {"success": True}


@router.patch("/area-nodes/{node_id}/tag")
def update_node_tag_mode(node_id: int, body: UpdateValueModeBody):
    if body.value_mode not in ("raw", "delta"):
        raise HTTPException(400, detail="value_mode must be 'raw' or 'delta'")
    ok = area_config_repo.update_assignment_mode(node_id, body.value_mode)
    if not ok:
        raise HTTPException(404, detail="No tag assigned to this node")
    return {"success": True}


@router.delete("/area-nodes/{node_id}/tag")
def remove_node_tag(node_id: int):
    ok = area_config_repo.clear_node_tag(node_id)
    if not ok:
        raise HTTPException(404, detail="No tag assigned to this node")
    return {"success": True}


@router.get("/available-tags")
def available_tags(device_id: Optional[str] = Query(default=None)):
    all_tags = tag_repo.list_tag_configs(device_id=device_id)
    assigned = area_config_repo.get_assigned_tags()
    available = [
        t for t in all_tags
        if (t["device_id"], t["payload_tag"]) not in assigned
        and t["active"] and t["config_status"] == "ACTIVE"
    ]
    return {"total": len(available), "data": available}


# ── TOU ───────────────────────────────────────────────────────────────────

@router.get("/tou")
def get_tou():
    cfg = area_config_repo.get_tou_config()
    if cfg is None:
        raise HTTPException(404, detail="TOU config not found")
    return cfg


@router.put("/tou")
def update_tou(body: TOUConfigBody):
    area_config_repo.upsert_tou_config(body.model_dump())
    return {"success": True}


# ── Targets ───────────────────────────────────────────────────────────────

@router.get("/targets")
def list_targets(node_id: Optional[int] = Query(default=None)):
    data = area_config_repo.list_targets(node_id=node_id)
    return {"total": len(data), "data": data}


@router.post("/targets", status_code=201)
def create_target(body: TargetCreate):
    if body.period not in ("daily", "monthly", "yearly"):
        raise HTTPException(400, detail="period must be daily, monthly, or yearly")
    if body.area_node_id is not None and area_config_repo.get_node(body.area_node_id) is None:
        raise HTTPException(404, detail="Area node not found")
    new_id = area_config_repo.create_target(body.model_dump())
    return {"success": True, "id": new_id}


@router.put("/targets/{target_id}")
def update_target(target_id: int, body: TargetUpdate):
    data = {k: v for k, v in body.model_dump().items() if v is not None}
    ok   = area_config_repo.update_target(target_id, data)
    if not ok:
        raise HTTPException(404, detail="Target not found")
    return {"success": True}


@router.delete("/targets/{target_id}")
def delete_target(target_id: int):
    ok = area_config_repo.delete_target(target_id)
    if not ok:
        raise HTTPException(404, detail="Target not found")
    return {"success": True}

# ── Conversion Factors ────────────────────────────────────────────────────

@router.get("/conversions")
def list_conversions():
    data = area_config_repo.get_conversion_factors()
    return {"total": len(data), "data": data}

@router.post("/conversions", status_code=201)
def create_conversion(body: ConversionFactorCreate):
    new_id = area_config_repo.create_conversion_factor(body.model_dump())
    return {"success": True, "id": new_id}