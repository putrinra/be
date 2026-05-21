# backend\shared\repositories\alarm_repo.py
from shared.db import get_conn, release_conn
from contextlib import contextmanager

@contextmanager
def _conn():
    c = get_conn()
    try:
        yield c
    finally:
        release_conn(c)


def get_all_alarms(device_id: str = None) -> list[dict]:
    sql = """
        SELECT a.*, t.display_name, t.unit
        FROM tag_alarm_configs a
        JOIN tag_configs t ON a.device_id = t.device_id AND a.payload_tag = t.payload_tag
        WHERE 1=1
    """
    params = []
    if device_id:
        sql += " AND a.device_id = %s"
        params.append(device_id)
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, params)
        cols = [desc[0] for desc in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def upsert_alarm_config(device_id: str, payload_tag: str, data: dict) -> bool:
    sql = """
        INSERT INTO tag_alarm_configs 
            (device_id, display_name, payload_tag, crit_high, warn_high, warn_low, crit_low, deadband, delay_seconds, is_enabled)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (device_id, payload_tag) DO UPDATE SET
            display_name = EXCLUDED.display_name,
            crit_high = EXCLUDED.crit_high,
            warn_high = EXCLUDED.warn_high,
            warn_low = EXCLUDED.warn_low,
            crit_low = EXCLUDED.crit_low,
            deadband = EXCLUDED.deadband,
            delay_seconds = EXCLUDED.delay_seconds,
            is_enabled = EXCLUDED.is_enabled,
            updated_at = NOW()
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (
            device_id, data.get('display_name'), payload_tag,
            data.get('crit_high'), data.get('warn_high'), data.get('warn_low'), data.get('crit_low'),
            data.get('deadband', 0), data.get('delay_seconds', 0), data.get('is_enabled', True)
        ))
        c.commit()
        return True


def get_alarm(device_id: str, payload_tag: str) -> dict:
    sql = """
        SELECT a.*, t.display_name, t.unit
        FROM tag_alarm_configs a
        JOIN tag_configs t ON a.device_id = t.device_id AND a.payload_tag = t.payload_tag
        WHERE a.device_id = %s AND a.payload_tag = %s
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (device_id, payload_tag))
        row = cur.fetchone()
        if not row:
            return None
        cols = [desc[0] for desc in cur.description]
        return dict(zip(cols, row))


def delete_alarm_config(device_id: str, payload_tag: str) -> bool:
    sql = "DELETE FROM tag_alarm_configs WHERE device_id = %s AND payload_tag = %s"
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (device_id, payload_tag))
        deleted_count = cur.rowcount
        c.commit()
        return deleted_count > 0


def get_active_notifications(
    limit: int = 50,
    offset: int = 0,
    date_from: str = None,
    date_to: str = None,
    device_ids: list[str] = None,
    payload_tags: list[str] = None,
) -> tuple[list[dict], int]:
    from shared.utils.time_utils import to_wib_string

    conditions = []
    params = []

    if date_from:
        conditions.append("al.created_at >= %s")
        params.append(date_from)
    if date_to:
        conditions.append("al.created_at <= %s")
        params.append(date_to)
    if device_ids:
        placeholders = ", ".join(["%s"] * len(device_ids))
        conditions.append(f"al.device_id IN ({placeholders})")
        params.extend(device_ids)
    if payload_tags:
        placeholders = ", ".join(["%s"] * len(payload_tags))
        conditions.append(f"al.payload_tag IN ({placeholders})")
        params.extend(payload_tags)

    where_clause = ("WHERE " + " AND ".join(conditions)) if conditions else ""

    count_sql = f"""
        SELECT COUNT(*)
        FROM alarm_logs al
        LEFT JOIN tag_configs t ON al.device_id = t.device_id AND al.payload_tag = t.payload_tag
        {where_clause}
    """

    data_sql = f"""
        SELECT al.id, al.device_id, al.payload_tag, al.previous_status, al.new_status,
               al.value, al.created_at, al.is_read, al.read_by, al.read_at, al.is_cleared,
               al.cleared_by, al.cleared_at, t.display_name, t.unit
        FROM alarm_logs al
        LEFT JOIN tag_configs t ON al.device_id = t.device_id AND al.payload_tag = t.payload_tag
        {where_clause}
        ORDER BY al.created_at DESC
        LIMIT %s OFFSET %s
    """

    with _conn() as c:
        cur = c.cursor()
        cur.execute(count_sql, params)
        total = cur.fetchone()[0]

        cur.execute(data_sql, params + [limit, offset])
        cols = [desc[0] for desc in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]

        for r in rows:
            r["created_at"] = to_wib_string(r.get("created_at"))
            r["read_at"] = to_wib_string(r.get("read_at"))
            r["cleared_at"] = to_wib_string(r.get("cleared_at"))

        return rows, total


def get_notification_filter_options() -> dict:
    """Return distinct devices and their tags that appear in alarm_logs."""
    sql = """
        SELECT DISTINCT al.device_id, al.payload_tag, t.display_name
        FROM alarm_logs al
        LEFT JOIN tag_configs t ON al.device_id = t.device_id AND al.payload_tag = t.payload_tag
        ORDER BY al.device_id, al.payload_tag
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql)
        rows = cur.fetchall()

    device_map: dict[str, list] = {}
    for device_id, payload_tag, display_name in rows:
        if device_id not in device_map:
            device_map[device_id] = []
        device_map[device_id].append({"payload_tag": payload_tag, "display_name": display_name or payload_tag})

    return {
        "devices": list(device_map.keys()),
        "tags_by_device": device_map,
    }


def mark_alarm_as_read(alarm_id: int, username: str) -> bool:
    sql = """
        UPDATE alarm_logs 
        SET is_read = TRUE, read_by = %s, read_at = NOW() 
        WHERE id = %s AND is_read = FALSE
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (username, alarm_id))
        c.commit()
        return cur.rowcount > 0


def clear_alarm(alarm_id: int, username: str) -> bool:
    sql = """
        UPDATE alarm_logs 
        SET is_cleared = TRUE, cleared_by = %s, cleared_at = NOW(),
            is_read = TRUE, read_by = COALESCE(read_by, %s), read_at = COALESCE(read_at, NOW())
        WHERE id = %s AND is_cleared = FALSE
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (username, username, alarm_id))
        c.commit()
        return cur.rowcount > 0


def mark_all_as_read(username: str) -> int:
    sql = """
        UPDATE alarm_logs 
        SET is_read = TRUE, read_by = %s, read_at = NOW() 
        WHERE is_read = FALSE AND is_cleared = FALSE
    """
    with _conn() as c:
        cur = c.cursor()
        cur.execute(sql, (username,))
        c.commit()
        return cur.rowcount