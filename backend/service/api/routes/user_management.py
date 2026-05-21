# backend/service/api/routes/user_management.py
"""User management endpoints — Local PostgreSQL as Primary Source of Truth, syncs to Grafana."""

import io
import os
import secrets
from typing import Any, Literal

import httpx
import openpyxl
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from passlib.context import CryptContext
from pydantic import BaseModel, Field, field_validator

from service.api.routes.auth import require_role_or_403
from shared import db

router = APIRouter(tags=["user_management"])

GRAFANA_TARGET         = os.getenv("GRAFANA_TARGET", "http://grafana:3000").rstrip("/")
GRAFANA_ADMIN_USER     = os.getenv("GRAFANA_ADMIN_USER", os.getenv("EMS_AUTH_USERNAME", "")).strip()
GRAFANA_ADMIN_PASSWORD = os.getenv("GRAFANA_ADMIN_PASSWORD", os.getenv("EMS_AUTH_PASSWORD", ""))

_pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


def _hash_password(plain: str) -> str:
    return _pwd_context.hash(plain)


def _normalize_role(value: Any) -> str:
    role = str(value or "").strip().lower()
    if role == "grafanaadmin":
        return "admin"
    if role not in {"viewer", "editor", "admin"}:
        return "viewer"
    return role


def _grafana_role(value: str) -> str:
    return {"viewer": "Viewer", "editor": "Editor", "admin": "Admin"}.get(_normalize_role(value), "Viewer")


def _require_creds():
    if GRAFANA_ADMIN_USER and GRAFANA_ADMIN_PASSWORD:
        return GRAFANA_ADMIN_USER, GRAFANA_ADMIN_PASSWORD
    raise HTTPException(status_code=500, detail="Grafana admin credentials not configured.")


def _extract_error(response: httpx.Response) -> str:
    try:
        payload = response.json()
        for key in ("message", "error", "title"):
            v = payload.get(key)
            if isinstance(v, str) and v.strip():
                return v.strip()
    except Exception:
        pass
    return response.text.strip() or f"Grafana error {response.status_code}"


async def _gf(method: str, path: str, **kwargs):
    user, pw = _require_creds()
    api_path = path if path.startswith("/api/") else f"/api{path}"
    async with httpx.AsyncClient(timeout=15.0, auth=(user, pw)) as client:
        resp = await client.request(method, f"{GRAFANA_TARGET}{api_path}", **kwargs)
    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail=_extract_error(resp))
    return resp


# ── Excel builder ─────────────────────────────────────────────────────────
def _build_user_excel(rows: list[dict]) -> bytes:
    """Build a styled Excel workbook from user rows and return raw bytes."""
    wb  = openpyxl.Workbook()
    ws  = wb.active
    ws.title = "Users"

    headers    = ["Username", "Email", "Password", "Role", "Status"]
    col_widths = [24, 36, 20, 12, 14]

    header_fill  = PatternFill("solid", fgColor="1677FF")
    header_font  = Font(color="FFFFFF", bold=True)
    header_align = Alignment(horizontal="center", vertical="center")
    thin         = Side(style="thin")
    border       = Border(left=thin, right=thin, top=thin, bottom=thin)

    for col_idx, (header, width) in enumerate(zip(headers, col_widths), start=1):
        cell           = ws.cell(row=1, column=col_idx, value=header)
        cell.fill      = header_fill
        cell.font      = header_font
        cell.alignment = header_align
        cell.border    = border
        ws.column_dimensions[cell.column_letter].width = width

    ws.row_dimensions[1].height = 20

    for row_idx, user in enumerate(rows, start=2):
        values = [
            user.get("username"),
            user.get("email"),
            "********",  
            user.get("role"),
            "Non-Active" if user.get("is_disabled") else "Active",
        ]
        for col_idx, value in enumerate(values, start=1):
            cell           = ws.cell(row=row_idx, column=col_idx, value=value)
            cell.border    = border
            cell.alignment = Alignment(vertical="center")

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


# ── Pydantic schemas ──────────────────────────────────────────────────────


class UserCreate(BaseModel):
    username: str = Field(..., min_length=1, max_length=190)
    email:    str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=5, max_length=255)
    role: Literal["viewer", "editor", "admin"] = "viewer"

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str) -> str:
        v = v.strip()
        if "@" not in v or v.startswith("@") or v.endswith("@"):
            raise ValueError("Invalid email address.")
        return v


class UserUpdate(BaseModel):
    username: str = Field(..., min_length=1, max_length=190)
    email:    str = Field(..., min_length=3, max_length=255)
    password: str | None = Field(default=None, max_length=255)
    role: Literal["viewer", "editor", "admin"] = "viewer"

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str) -> str:
        v = v.strip()
        if "@" not in v or v.startswith("@") or v.endswith("@"):
            raise ValueError("Invalid email address.")
        return v

    @field_validator("password")
    @classmethod
    def validate_password(cls, v: str | None) -> str | None:
        if v and len(v) < 5:
            raise ValueError("Password must be at least 5 characters.")
        return v


class UserExportRequest(BaseModel):
    user_ids: list[int] = Field(..., min_length=1)


# ── Endpoints ─────────────────────────────────────────────────────────────


@router.get("/admin/users")
def list_users(request: Request):
    require_role_or_403(request, "admin")

    conn = db.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id, username, email, role, is_disabled, grafana_user_id, last_active, updated_at
                FROM users
                ORDER BY username ASC
            """)
            cols = ["id", "username", "email", "role", "is_disabled", "grafana_user_id", "last_active", "updated_at"]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]

            users = []
            for r in rows:
                users.append({
                    "id": r["id"],
                    "username": r["username"],
                    "email": r["email"] or "",
                    "role": r["role"],
                    "status": "non-active" if r["is_disabled"] else "active",
                    "lastActive": r["last_active"].isoformat() if r["last_active"] else "-",
                    "lastUpdated": r["updated_at"].isoformat() if r["updated_at"] else "-",
                    "grafana_user_id": r["grafana_user_id"],
                })
            return {"users": users}
    finally:
        db.release_conn(conn)


@router.post("/admin/users/export")
def export_users(request: Request, body: UserExportRequest):
    """
    Export selected users to Excel (.xlsx). Admin-only.
    The password column contains the stored bcrypt hash — handle the file securely.
    """
    require_role_or_403(request, "admin")

    conn = db.get_conn()
    try:
        with conn.cursor() as cur:
            placeholders = ", ".join(["%s"] * len(body.user_ids))
            cur.execute(
                f"""
                SELECT id, username, email, password, role, is_disabled, last_active, updated_at
                FROM users
                WHERE id IN ({placeholders})
                ORDER BY username ASC
                """,
                body.user_ids,
            )
            cols = ["id", "username", "email", "plain_password", "role", "is_disabled", "last_active", "updated_at"]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        db.release_conn(conn)

    if not rows:
        raise HTTPException(404, detail="No users found for the given IDs.")

    for row in rows:
        if row.get("last_active"):
            row["last_active"] = row["last_active"].strftime("%Y-%m-%d %H:%M:%S")
        if row.get("updated_at"):
            row["updated_at"] = row["updated_at"].strftime("%Y-%m-%d %H:%M:%S")

    from datetime import datetime
    filename = f"users_export_{datetime.now().strftime('%Y%m%d_%H%M')}.xlsx"

    return StreamingResponse(
        io.BytesIO(_build_user_excel(rows)),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.post("/admin/users")
async def create_user(request: Request, body: UserCreate):
    require_role_or_403(request, "admin")

    hashed_password = _hash_password(body.password)

    conn     = db.get_conn()
    local_id = None
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM users WHERE username = %s OR email = %s",
                (body.username.strip(), body.email.strip()),
            )
            if cur.fetchone():
                raise HTTPException(409, detail="Username or Email already exists.")

            cur.execute(
                "INSERT INTO users (username, email, password, role, is_disabled) VALUES (%s, %s, %s, %s, FALSE) RETURNING id",
                (body.username.strip(), body.email.strip(), hashed_password, body.role),
            )
            local_id = cur.fetchone()[0]
            conn.commit()
    except HTTPException:
        raise
    except Exception as e:
        conn.rollback()
        raise HTTPException(500, detail=f"Database error: {e}")
    finally:
        db.release_conn(conn)

    # Sync to Grafana — failure here is non-fatal; user is still created locally
    try:
        resp = await _gf(
            "POST", "/admin/users",
            json={
                "login": body.username.strip(), "name": body.username.strip(),
                "email": body.email.strip(), "password": body.password,  # Grafana needs plaintext
            },
        )
        created = resp.json() if resp.content else {}
        uid     = int(created.get("id") or 0)

        if uid > 0:
            await _gf("PATCH", f"/org/users/{uid}", json={"role": _grafana_role(body.role)})

            conn = db.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute("UPDATE users SET grafana_user_id = %s WHERE id = %s", (uid, local_id))
                    conn.commit()
            finally:
                db.release_conn(conn)
    except Exception as e:
        import logging
        logging.getLogger(__name__).warning("User saved locally but failed to sync to Grafana: %s", e)

    return {
        "ok": True,
        "user": {
            "id": local_id,
            "username": body.username.strip(),
            "email": body.email.strip(),
            "role": body.role,
            "status": "active",
        },
    }


@router.put("/admin/users/{user_id}")
async def update_user(request: Request, user_id: int, body: UserUpdate):
    require_role_or_403(request, "admin")

    conn        = db.get_conn()
    grafana_uid = None
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT grafana_user_id FROM users WHERE id = %s", (user_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(404, detail="User not found.")
            grafana_uid = row[0]

            cur.execute(
                "SELECT id FROM users WHERE (username = %s OR email = %s) AND id != %s",
                (body.username.strip(), body.email.strip(), user_id),
            )
            if cur.fetchone():
                raise HTTPException(409, detail="Username or Email already exists.")

            if body.password and body.password.strip():
                hashed = _hash_password(body.password)
                cur.execute(
                    "UPDATE users SET username = %s, email = %s, role = %s, password = %s, updated_at = NOW() WHERE id = %s",
                    (body.username.strip(), body.email.strip(), body.role, hashed, user_id),
                )
            else:
                cur.execute(
                    "UPDATE users SET username = %s, email = %s, role = %s, updated_at = NOW() WHERE id = %s",
                    (body.username.strip(), body.email.strip(), body.role, user_id),
                )
            conn.commit()
    except HTTPException:
        raise
    except Exception as e:
        conn.rollback()
        raise HTTPException(500, detail=f"Database error: {e}")
    finally:
        db.release_conn(conn)

    if grafana_uid:
        try:
            await _gf(
                "PUT", f"/users/{grafana_uid}",
                json={"login": body.username.strip(), "name": body.username.strip(), "email": body.email.strip()},
            )
            await _gf("PATCH", f"/org/users/{grafana_uid}", json={"role": _grafana_role(body.role)})
            if body.password and body.password.strip():
                await _gf("PUT", f"/admin/users/{grafana_uid}/password", json={"password": body.password})
        except Exception as e:
            import logging
            logging.getLogger(__name__).warning("User updated locally but failed to sync to Grafana: %s", e)

    return {
        "ok": True,
        "user": {
            "id": user_id,
            "username": body.username.strip(),
            "email": body.email.strip(),
            "role": body.role,
            "status": "active",
        },
    }


@router.delete("/admin/users/{user_id}")
async def delete_user(request: Request, user_id: int):
    require_role_or_403(request, "admin")

    conn        = db.get_conn()
    grafana_uid = None
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT grafana_user_id FROM users WHERE id = %s", (user_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(404, detail="User not found.")
            grafana_uid = row[0]

            cur.execute("DELETE FROM users WHERE id = %s", (user_id,))
            conn.commit()
    except HTTPException:
        raise
    except Exception as e:
        conn.rollback()
        raise HTTPException(500, detail=f"Database error: {e}")
    finally:
        db.release_conn(conn)

    if grafana_uid:
        try:
            await _gf("DELETE", f"/admin/users/{grafana_uid}")
        except Exception as e:
            import logging
            logging.getLogger(__name__).warning("User deleted locally but failed to delete from Grafana: %s", e)

    return {"ok": True}


@router.post("/admin/users/sync")
async def sync_users_to_grafana(request: Request):
    """
    Sync local DB users to Grafana.
    - User in DB but not in Grafana → create in Grafana
    - User in DB and Grafana → update info & role
    - Users only in Grafana are left untouched
    """
    require_role_or_403(request, "admin")

    conn    = db.get_conn()
    results = {"created": 0, "updated": 0, "failed": 0, "errors": []}

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id, username, email, role, grafana_user_id FROM users")
            local_users = cur.fetchall()

        for (local_id, username, email, role, grafana_uid) in local_users:
            try:
                if not grafana_uid:
                    try:
                        lookup_resp = await _gf("GET", f"/users/lookup?loginOrEmail={email}")
                        grafana_uid = lookup_resp.json().get("id")
                        if grafana_uid:
                            with conn.cursor() as cur:
                                cur.execute(
                                    "UPDATE users SET grafana_user_id = %s WHERE id = %s",
                                    (grafana_uid, local_id),
                                )
                            conn.commit()
                    except HTTPException as e:
                        if e.status_code != 404:
                            raise e

                if not grafana_uid:
                    # User doesn't exist in Grafana — create with a placeholder password.
                    # The real password hash stored locally cannot be sent to Grafana (it's a bcrypt hash).
                    # Admin must reset the Grafana password manually after sync if needed.
                    placeholder_password = secrets.token_urlsafe(16)
                    resp = await _gf(
                        "POST", "/admin/users",
                        json={
                            "login": username, "name": username,
                            "email": email, "password": placeholder_password,
                        },
                    )
                    created     = resp.json() if resp.content else {}
                    grafana_uid = int(created.get("id") or 0)

                    if grafana_uid > 0:
                        with conn.cursor() as cur:
                            cur.execute(
                                "UPDATE users SET grafana_user_id = %s WHERE id = %s",
                                (grafana_uid, local_id),
                            )
                        conn.commit()
                        await _gf("PATCH", f"/org/users/{grafana_uid}", json={"role": _grafana_role(role)})
                        results["created"] += 1
                else:
                    await _gf(
                        "PUT", f"/users/{grafana_uid}",
                        json={"login": username, "name": username, "email": email},
                    )
                    await _gf("PATCH", f"/org/users/{grafana_uid}", json={"role": _grafana_role(role)})
                    results["updated"] += 1

            except Exception as e:
                results["failed"] += 1
                results["errors"].append(f"Failed to sync user '{username}': {str(e)}")

    finally:
        db.release_conn(conn)

    return {"ok": True, "results": results}