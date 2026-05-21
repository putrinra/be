# backend/service/api/routes/auth.py
"""
Authentication endpoints.
Supports three modes (AUTH_MODE env var):
  grafana — validate against Grafana API only
  local   — validate against users table only
  hybrid  — try Grafana first, fall back to local DB (default)
"""

import os
import secrets
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse, Response
from passlib.context import CryptContext

from shared import db
from shared.redis_client import build_client

router = APIRouter(tags=["auth"])

SESSION_COOKIE  = os.getenv("SESSION_COOKIE_NAME",  "ef_session")
SESSION_MAX_AGE = int(os.getenv("SESSION_MAX_AGE_SECONDS", str(7 * 24 * 60 * 60)))
AUTH_MODE       = (os.getenv("AUTH_MODE", "hybrid").strip().lower() or "hybrid")
GRAFANA_TARGET  = os.getenv("GRAFANA_TARGET", "http://grafana-local:3000").rstrip("/")
GRAFANA_DEFAULT_PATH = os.getenv("GRAFANA_DEFAULT_PATH", "/?orgId=1&from=now-6h&to=now&timezone=browser")
LOGIN_APP_URL   = os.getenv("LOGIN_APP_URL", "/login").strip() or "/login"

_SESSION_PREFIX = "ems:session:"
_pwd_context    = CryptContext(schemes=["bcrypt"], deprecated="auto")

# Lazy Redis client for session storage
_redis = None


def _get_redis():
    global _redis
    if _redis is None:
        _redis = build_client()
    return _redis


def _session_key(sid: str) -> str:
    return f"{_SESSION_PREFIX}{sid}"


def _normalize_role(value: Any) -> str:
    role = str(value or "").strip().lower()
    if role == "grafanaadmin":
        return "admin"
    if role not in {"viewer", "editor", "admin"}:
        return "viewer"
    return role


def _with_auth_reason(url: str) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query["reason"] = "auth"
    return urlunsplit(parts._replace(query=urlencode(query)))


def _create_session(user: str, role: str, remember: bool, is_grafana_admin: bool = False) -> tuple[str, dict]:
    import json
    sid = secrets.token_urlsafe(32)
    exp = (datetime.now() + timedelta(seconds=SESSION_MAX_AGE)).isoformat() if remember else None
    data = {
        "user": user,
        "role": _normalize_role(role),
        "expires": exp,
        "is_grafana_admin": bool(is_grafana_admin),
    }
    r   = _get_redis()
    ttl = SESSION_MAX_AGE if remember else 86400  # 24h default for non-remember sessions
    r.setex(_session_key(sid), ttl, json.dumps(data))
    return sid, data


def _get_session(request: Request) -> tuple[str | None, dict | None]:
    import json
    sid = request.cookies.get(SESSION_COOKIE)
    if not sid:
        return None, None
    try:
        raw = _get_redis().get(_session_key(sid))
    except Exception:
        return sid, None
    if not raw:
        return sid, None
    try:
        data = json.loads(raw)
    except Exception:
        return sid, None
    exp = data.get("expires")
    if exp:
        try:
            if datetime.now() > datetime.fromisoformat(exp):
                _get_redis().delete(_session_key(sid))
                return sid, None
        except Exception:
            pass
    return sid, data


def _clear_session_by_sid(sid: str | None):
    if sid:
        try:
            _get_redis().delete(_session_key(sid))
        except Exception:
            pass


def _update_last_active(username: str):
    conn = db.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("UPDATE users SET last_active = NOW() WHERE username = %s", (username,))
        conn.commit()
    except Exception:
        pass
    finally:
        db.release_conn(conn)


def _clear_session(request: Request, response: Response):
    sid = request.cookies.get(SESSION_COOKIE)
    _clear_session_by_sid(sid)
    response.delete_cookie(SESSION_COOKIE, path="/")


def _set_cookie(response: Response, sid: str, remember: bool):
    kwargs = dict(key=SESSION_COOKIE, value=sid, httponly=True, samesite="lax", secure=False, path="/")
    if remember:
        kwargs["max_age"] = SESSION_MAX_AGE
    response.set_cookie(**kwargs)


# ── Public helpers used by other routes ───────────────────────────────────


def require_session_or_401(request: Request) -> dict[str, Any]:
    sid, data = _get_session(request)
    if data:
        return data
    if sid:
        _clear_session_by_sid(sid)
    raise HTTPException(status_code=401, detail="Unauthorized. Please sign in first.")


def require_role_or_403(request: Request, *allowed_roles: str) -> dict[str, Any]:
    data = require_session_or_401(request)
    if _normalize_role(data.get("role")) not in {_normalize_role(r) for r in allowed_roles}:
        raise HTTPException(status_code=403, detail="Forbidden.")
    return data


# ── Internal helpers ──────────────────────────────────────────────────────


async def _fetch_grafana_identity(account: str, password: str) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(f"{GRAFANA_TARGET}/api/user", auth=(account, password), follow_redirects=False)
        if resp.status_code != 200:
            raise ValueError("Invalid account or password.")
        profile     = resp.json() if resp.content else {}
        org_id      = int(profile.get("orgId") or 0)
        is_gf_admin = bool(profile.get("isGrafanaAdmin"))
        role        = "admin" if is_gf_admin else "viewer"
        try:
            orgs_resp = await client.get(f"{GRAFANA_TARGET}/api/user/orgs", auth=(account, password), follow_redirects=False)
            if orgs_resp.status_code == 200:
                for item in (orgs_resp.json() or []):
                    if isinstance(item, dict) and int(item.get("orgId") or 0) == org_id:
                        role = _normalize_role(item.get("role"))
                        break
        except Exception:
            pass
    return {
        "user": str(profile.get("login") or account).strip() or account,
        "role": _normalize_role(role),
        "is_grafana_admin": is_gf_admin,
    }


def _login_via_local_db(account: str, password: str) -> tuple[str, str] | None:
    """Fetch the stored bcrypt hash and verify the supplied password against it."""
    conn = None
    try:
        conn = db.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT username, role, password FROM users WHERE username = %s AND is_disabled = FALSE",
                (account,),
            )
            row = cur.fetchone()
    finally:
        if conn:
            db.release_conn(conn)
    if not row:
        return None
    username, role, stored_hash = row
    if not _pwd_context.verify(password, stored_hash):
        return None
    return str(username), _normalize_role(role)


def _json_signout(request: Request) -> Response:
    resp = JSONResponse({"ok": True})
    _clear_session(request, resp)
    return resp


def _redirect_signout(request: Request) -> Response:
    _clear_session_by_sid(request.cookies.get(SESSION_COOKIE))
    resp = RedirectResponse(_with_auth_reason(LOGIN_APP_URL), status_code=302)
    resp.delete_cookie(SESSION_COOKIE, path="/")
    return resp


# ── Endpoints ─────────────────────────────────────────────────────────────


@router.get("/session")
def api_session(request: Request):
    sid, data = _get_session(request)
    if not data:
        resp = JSONResponse({"authenticated": False}, status_code=401)
        if sid:
            _clear_session_by_sid(sid)
            resp.delete_cookie(SESSION_COOKIE, path="/")
        return resp
    return {
        "authenticated": True,
        "user": str(data["user"]),
        "role": _normalize_role(data.get("role")),
        "isGrafanaAdmin": bool(data.get("is_grafana_admin")),
    }


@router.get("/internal/grafana-auth")
def api_internal_grafana_auth(request: Request):
    sid, data = _get_session(request)
    user = str(data.get("user")) if data else ""
    if not user:
        resp = JSONResponse({"message": "Unauthorized."}, status_code=401)
        if sid:
            _clear_session_by_sid(sid)
            resp.delete_cookie(SESSION_COOKIE, path="/")
        return resp
    resp = Response(status_code=204)
    resp.headers["X-WEBAUTH-USER"] = user
    resp.headers["Cache-Control"]  = "no-store"
    return resp


@router.post("/login")
async def api_login(request: Request):
    body     = await request.json()
    account  = str(body.get("account", "")).strip()
    password = str(body.get("password", ""))
    remember = bool(body.get("remember", False))
    if not account:
        return JSONResponse({"message": "Account is required."}, status_code=400)
    if not password:
        return JSONResponse({"message": "Password is required."}, status_code=400)

    mode = AUTH_MODE if AUTH_MODE in {"grafana", "hybrid", "local"} else "hybrid"

    if mode != "local":
        try:
            identity = await _fetch_grafana_identity(account, password)
            sid, sd  = _create_session(identity["user"], identity["role"], remember, identity["is_grafana_admin"])
            resp = JSONResponse({
                "ok": True, "user": sd["user"], "role": sd["role"],
                "isGrafanaAdmin": bool(sd["is_grafana_admin"]), "auth_mode": "grafana",
            })
            _set_cookie(resp, sid, remember)
            _update_last_active(identity["user"])
            return resp
        except ValueError:
            if mode == "grafana":
                return JSONResponse({"message": "Invalid account or password."}, status_code=401)
        except Exception:
            if mode == "grafana":
                return JSONResponse({"message": "Failed to connect to Grafana."}, status_code=502)

    try:
        local_user = _login_via_local_db(account, password)
    except Exception:
        return JSONResponse({"message": "Database Error"}, status_code=500)

    if not local_user:
        return JSONResponse({"message": "Invalid account or password."}, status_code=401)

    db_username, db_role = local_user
    sid, sd = _create_session(db_username, db_role, remember, is_grafana_admin=(db_role == "admin"))
    resp = JSONResponse({
        "ok": True, "user": sd["user"], "role": sd["role"],
        "isGrafanaAdmin": bool(sd["is_grafana_admin"]), "auth_mode": "local",
    })
    _set_cookie(resp, sid, remember)
    _update_last_active(db_username)
    return resp


@router.post("/sign-out")
@router.post("/logout")
def api_sign_out(request: Request):
    return _json_signout(request)


@router.api_route("/sign-out",         methods=["GET"])
@router.api_route("/logout",           methods=["GET"])
@router.api_route("/grafana/sign-out", methods=["GET", "POST"])
@router.api_route("/grafana/logout",   methods=["GET", "POST"])
def sign_out_redirect(request: Request):
    return _redirect_signout(request)


@router.get("/auth/grafana-login")
def auth_grafana_login(request: Request):
    account = str(request.query_params.get("account", "")).strip()
    if not account:
        return Response("Account is required.", status_code=400)
    sid, _ = _create_session(account, "viewer", remember=False)
    resp   = RedirectResponse(f"/grafana{GRAFANA_DEFAULT_PATH}", status_code=302)
    _set_cookie(resp, sid, remember=False)
    return resp