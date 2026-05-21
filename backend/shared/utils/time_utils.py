# backend/shared/utils/time_utils.py
from datetime import datetime, timezone, timedelta

WIB = timezone(timedelta(hours=7))

def to_wib_string(val):
    """Convert datetime to WIB timezone string, or return val as-is if not datetime."""
    if not val:
        return val
    
    # If val is a datetime, convert to WIB timezone and format as string
    if isinstance(val, datetime):
        if val.tzinfo:
            return val.astimezone(WIB).strftime("%Y-%m-%d %H:%M:%S")
        else: # If naive datetime, assume it's in UTC and convert to WIB
            return (val + timedelta(hours=7)).strftime("%Y-%m-%d %H:%M:%S")
            
    # If val has isoformat method (e.g. date or time), convert to ISO string
    if hasattr(val, 'isoformat'):
        return val.isoformat()
        
    return val