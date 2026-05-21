# backend/shared/schemas.py
"""
Domain objects and Pydantic schemas shared across all three services.
Keep this file free of service-specific imports.
"""

from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional

from pydantic import BaseModel, Field

ConfigStatus = Literal["DRAFT", "ACTIVE"]


# ── Internal domain objects (no Pydantic overhead on hot path) ────────────


class TagReading:
    """Single numeric reading extracted from a device MQTT payload."""
    __slots__ = ("payload_tag", "value", "ts_sensor")

    def __init__(self, payload_tag: str, value: float, ts_sensor: Optional[datetime] = None):
        self.payload_tag = payload_tag
        self.value       = value
        self.ts_sensor   = ts_sensor

    def __repr__(self) -> str:
        return f"TagReading({self.payload_tag!r}, {self.value})"


class DeviceMessage:
    """Fully parsed MQTT message: one device, many readings."""
    __slots__ = ("mqtt_topic", "device_id", "readings")

    def __init__(self, mqtt_topic: str, device_id: str, readings: List[TagReading]):
        self.mqtt_topic = mqtt_topic
        self.device_id  = device_id
        self.readings   = readings


# ── REST API request / response schemas ───────────────────────────────────


class DeviceCreate(BaseModel):
    device_id:              str = Field(..., min_length=1, max_length=100)
    mqtt_topic:             str = Field(..., min_length=1, max_length=255)
    display_name:           Optional[str] = None
    location:               Optional[str] = None
    description:            Optional[str] = None
    active:                 bool = True
    unit_number:            Optional[str] = "0"
    device_type:            Optional[str] = "MQTT"
    heartbeat_frequency:    Optional[int] = 60
    username:               Optional[str] = None
    password:               Optional[str] = None
    ip_address:             Optional[str] = None
    port_number:            Optional[int] = None
    primary_device_address: Optional[str] = None


class DeviceUpdate(BaseModel):
    mqtt_topic:             Optional[str] = None
    display_name:           Optional[str] = None
    location:               Optional[str] = None
    description:            Optional[str] = None
    active:                 Optional[bool] = None
    unit_number:            Optional[str] = None
    device_type:            Optional[str] = None
    heartbeat_frequency:    Optional[int] = None
    username:               Optional[str] = None
    password:               Optional[str] = None
    ip_address:             Optional[str] = None
    port_number:            Optional[int] = None
    primary_device_address: Optional[str] = None


class DeviceResponse(BaseModel):
    device_id:              str
    mqtt_topic:             str
    display_name:           Optional[str]
    location:               Optional[str]
    description:            Optional[str]
    active:                 bool
    dashboard_collapsed:    bool
    config_status:          ConfigStatus
    unit_number:            Optional[str]
    device_type:            Optional[str]
    heartbeat_frequency:    Optional[int]
    username:               Optional[str]
    password:               Optional[str]
    ip_address:             Optional[str]
    port_number:            Optional[int]
    primary_device_address: Optional[str]
    connection_status:      Optional[str]
    created_at:             datetime
    updated_at:             Optional[datetime] = None


class TagConfigCreate(BaseModel):
    payload_tag:       str   = Field(..., min_length=1, max_length=150)
    display_name:      Optional[str]   = None
    description:       Optional[str]   = None
    unit:              Optional[str]   = None
    warn_threshold:    Optional[float] = None
    crit_threshold:    Optional[float] = None
    scale_factor:      float = 1.0
    active:            bool  = True
    dashboard_visible: bool  = True
    save_to_db:        bool  = True
    tag_type:          Optional[str]   = "analog"
    source_address:    Optional[str]   = None


class TagConfigUpdate(BaseModel):
    display_name:      Optional[str]   = None
    description:       Optional[str]   = None
    unit:              Optional[str]   = None
    warn_threshold:    Optional[float] = None
    crit_threshold:    Optional[float] = None
    scale_factor:      Optional[float] = None
    active:            Optional[bool]  = None
    dashboard_visible: Optional[bool]  = None
    save_to_db:        Optional[bool]  = None
    tag_type:          Optional[str]   = None
    source_address:    Optional[str]   = None


class TagConfigResponse(BaseModel):
    id:                int
    device_id:         str
    payload_tag:       str
    display_name:      Optional[str]
    description:       Optional[str]
    unit:              Optional[str]
    warn_threshold:    Optional[float]
    crit_threshold:    Optional[float]
    scale_factor:      float
    active:            bool
    dashboard_visible: bool
    config_status:     ConfigStatus
    save_to_db:        bool
    tag_type:          Optional[str]
    source_address:    Optional[str]


class LogResponse(BaseModel):
    id:                int
    device_id:         str
    payload_tag:       str
    value:             float
    status:            str
    ts_sensor:         Optional[datetime]
    ts_saved:          datetime
    unit:              Optional[str] = None
    display_name:      Optional[str] = None

class AlarmConfigUpdate(BaseModel):
    crit_high: Optional[float] = None
    warn_high: Optional[float] = None
    warn_low: Optional[float] = None
    crit_low: Optional[float] = None
    deadband: float = 0.0
    delay_seconds: int = 0
    is_enabled: bool = True
    display_name: Optional[str] = None