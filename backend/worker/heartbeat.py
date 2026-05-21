# backend/worker/heartbeat.py
import logging
import time
from datetime import datetime, timezone

from shared.repositories import device_repo

logger = logging.getLogger(__name__)

def run_heartbeat_monitor(check_interval: int = 15):
    """
    Background loop to monitor device connection status.
    Compares current time with 'last_seen' from the database.
    """
    logger.info(f"Heartbeat monitor started, checking every {check_interval}s")
    
    while True:
        try:
            # Get data from runtime (device_id, heartbeat_frequency, connection_status, last_seen)
            devices = device_repo.list_heartbeat_runtime()
            now = datetime.now(timezone.utc)
            
            for dev in devices:
                dev_id = dev["device_id"]
                freq = dev["heartbeat_frequency"] or 60
                last_seen = dev["last_seen"]
                current_status = dev["connection_status"]
                
                new_status = "idle"
                
                if last_seen:
                    # Ensure last_seen has timezone (UTC) for comparison
                    if last_seen.tzinfo is None:
                        last_seen = last_seen.replace(tzinfo=timezone.utc)
                        
                    diff_seconds = (now - last_seen).total_seconds()
                    
                    # Add a small grace period (e.g., 5 seconds) to account for minor delays in processing
                    if diff_seconds <= (freq + 5):
                        new_status = "connected"
                    else:
                        new_status = "disconnected"
                
                # Update DB only if status has changed to minimize writes
                if new_status != current_status:
                    device_repo.set_connection_status(dev_id, new_status)
                    logger.info(f"Device '{dev_id}' status changed: {current_status} -> {new_status}")
                    
        except Exception as exc:
            logger.error(f"Error in heartbeat monitor: {exc}")
            
        time.sleep(check_interval)