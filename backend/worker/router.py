# backend/worker/router.py
"""
Routing logic: decides which processing path applies to each tag reading.

Rules (checked in order):
  1. If the tag's unit (lowercased) is in ENERGY_UNITS → Energy path
  2. Otherwise → Telemetry path

Tag unit is read from the tag_config loaded from DB.
Unknown units default to the telemetry path (safe fallback).
"""

from __future__ import annotations

ENERGY_UNITS = frozenset({"kwh"})


def is_energy_tag(unit: str | None) -> bool:
    """Return True if this tag should follow the energy processing path."""
    return str(unit or "").strip().lower() in ENERGY_UNITS