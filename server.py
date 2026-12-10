"""
Local web server for the digit bot UI.

    python server.py              # demo account (real needs the typed confirmation in the UI)
    python server.py --sim        # offline simulator, no account needed
    python server.py --port 8000

Binds to 127.0.0.1 by default (--host 0.0.0.0 inside a container). The browser sends commands;
it never sees a Deriv token and never talks to Deriv. Every page and the websocket need a login
(email + code, or Google): see auth.py. Each user gets their own Engine and Deriv account.
"""
import argparse
import asyncio
import base64
import datetime as dt
import hashlib
import secrets
import json
import os
import time
from contextlib import asynccontextmanager
from urllib.parse import urlencode, urlparse

import requests
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response

from auth import ID_RE, PAT_RE, create_routes
from engine import DEFAULT_CONFIG, Engine, SYMBOLS, get_ws_url

HERE = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(HERE, ".env"))
DATA_DIR = os.environ.get("DATA_DIR") or HERE     # users.db, keys and per-user data; a mounted volume when deployed
os.makedirs(DATA_DIR, exist_ok=True)

CRYPTO = [("bitcoin", "BTC/USD"), ("ethereum", "ETH/USD"), ("litecoin", "LTC/USD"),
          ("ripple", "XRP/USD"), ("solana", "SOL/USD"), ("dogecoin", "DOGE/USD")]
# (code, label, invert): Frankfurter quotes 1 USD in CODE; EUR/USD style pairs need 1/x
FOREX = [("EUR", "EUR/USD", True), ("GBP", "GBP/USD", True), ("JPY", "USD/JPY", False),
         ("CHF", "USD/CHF", False), ("AUD", "AUD/USD", True), ("CAD", "USD/CAD", False),
         ("NZD", "NZD/USD", True)]
_ticker_cache = {"at": 0, "data": None}


def fetch_ticker():
    """Display-only prices from free public feeds. Never used for trade signals."""
    items = []
    try:
        r = requests.get("https://api.coingecko.com/api/v3/coins/markets", timeout=10, params={
            "vs_currency": "usd", "ids": ",".join(c[0] for c in CRYPTO),
            "sparkline": "true", "price_change_percentage": "24h"})
        r.raise_for_status()
        by_id = {c["id"]: c for c in r.json()}
        for cid, label in CRYPTO:
            c = by_id.get(cid)
            if c:
                items.append({"sym": label, "group": "crypto", "price": c["current_price"],
                              "change": c.get("price_change_percentage_24h") or 0,
                              "spark": (c.get("sparkline_in_7d") or {}).get("price", [])[-96:],
                              "span": "7 days, hourly"})
    except Exception:
        pass
    try:
        start = (dt.date.today() - dt.timedelta(days=14)).isoformat()
        codes = ",".join(f[0] for f in FOREX)
        r = requests.get(f"https://api.frankfurter.dev/v1/{start}..", timeout=10,
                         params={"base": "USD", "symbols": codes})
        r.raise_for_status()
        rates = r.json()["rates"]
        days = sorted(rates)
        for code, label, inv in FOREX:
            series = [(1 / rates[d][code] if inv else rates[d][code]) for d in days if code in rates[d]]
            if len(series) >= 2:
                items.append({"sym": label, "group": "forex", "price": series[-1],
                              "change": (series[-1] / series[-2] - 1) * 100,
                              "spark": series, "span": "daily close"})
    except Exception:
        pass
    return items


class Hub:
    """One user's bot: its own Engine (own Deriv account, settings, trades), the browser tabs
    watching it, and its supervisor task."""

    def __init__(self, uid, sim, speed, creds):
        self.uid, self.creds = uid, creds
        self.clients = {}                      # websocket -> queue
        self.idle_since = None
        self.engine = Engine(self.broadcast, sim=sim, sim_speed=speed, creds=creds,
                             data_dir=os.path.join(DATA_DIR, "data", str(uid)))
        self.task = asyncio.create_task(self.engine.supervisor())

    def broadcast(self, ev):
        data = json.dumps(ev)
        for ws, q in list(self.clients.items()):
            try:
                q.put_nowait(data)
            except asyncio.QueueFull:
                self.clients.pop(ws, None)
                asyncio.create_task(ws.close())

    async def stop(self):
        self.engine.shutdown()
        try:
            await asyncio.wait_for(self.task, timeout=5)
        except Exception:
            self.task.cancel()


MAX_ENGINES = int(os.environ.get("MAX_ENGINES", "25"))     # bots running at once on this server
IDLE_SECONDS = 900                                          # an idle, stopped bot is shut down


def create_app(sim, speed):
    hubs = {}         # user id -> Hub

    @asynccontextmanager
    async def lifespan(app):
        async def reaper():
            while True:
                await asyncio.sleep(60)
                for uid, hub in list(hubs.items()):
                    e = hub.engine
                    if hub.clients or e.running or e.busy:
                        hub.idle_since = None
                    elif hub.idle_since is None:
                        hub.idle_since = time.time()
                    elif time.time() - hub.idle_since > IDLE_SECONDS:
                        hubs.pop(uid, None)
                        await hub.stop()
        task = asyncio.create_task(reaper())
        yield
        task.cancel()
        for hub in list(hubs.values()):
            await hub.stop()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    auth = create_routes(app, HERE, DATA_DIR)

    def creds_for(user):
        """(creds, source): the user's own saved details; an owner with none saved falls back to
        the server's .env. Nobody else can ever reach the .env credentials."""
        c = auth.load_creds(user["id"])
        if c:
            return c, "account"
        if auth.is_owner(user["email"]):
            env = {"app_id": os.environ.get("DERIV_APP_ID"), "pat": os.environ.get("DERIV_PAT"),
                   "account_demo": os.environ.get("DERIV_ACCOUNT_ID_DEMO"),
                   "account_real": os.environ.get("DERIV_ACCOUNT_ID_REAL") or os.environ.get("DERIV_ACCOUNT_ID")}
            if env["app_id"] and env["pat"] and (env["account_demo"] or env["account_real"]):
                return env, "server"
        return None, None

    def hub_for(user):
        """The user's running bot, started on first use. None when they have no Deriv details."""
        hub = hubs.get(user["id"])
        if hub:
            return hub, None
        creds, _ = creds_for(user)
        if len(hubs) >= MAX_ENGINES:
            return None, "busy"
        hub = hubs[user["id"]] = Hub(user["id"], sim, speed, creds or {})
        return hub, None

    async def drop_hub(uid):
        hub = hubs.pop(uid, None)
        if hub:
            hub.broadcast({"type": "settings_changed"})
            await hub.stop()

    def same_origin(request):
        origin = request.headers.get("origin")
        return not origin or urlparse(origin).netloc == request.headers.get("host")

    @app.middleware("http")
    async def guard(request: Request, call_next):
        p = request.url.path
        if p == "/login" or p.startswith("/api/auth/") or p.startswith("/auth/google"):
            return await call_next(request)
        if p == "/admin" or p.startswith("/api/admin/"):      # admin has its own login (see below)
            return await call_next(request)
        user = auth.user_from_cookies(request.cookies)
        if user:
            request.state.user = user
            return await call_next(request)
        if p.startswith("/api/"):
            return JSONResponse({"error": "login required"}, status_code=401)
        return RedirectResponse("/login")

    @app.get("/")
    async def index():
        return FileResponse(os.path.join(HERE, "ui", "index.html"),
                            headers={"Cache-Control": "no-store"})

    # ---------------------------------------------------------------- admin
    def admin_only(request):
        return auth.is_admin(request.cookies)

    @app.get("/admin")
    async def admin_page():
        return FileResponse(os.path.join(HERE, "ui", "admin.html"), headers={"Cache-Control": "no-store"})

    @app.post("/api/admin/login")
    async def admin_login(request: Request):
        if "application/json" not in request.headers.get("content-type", "") or not same_origin(request):
            return JSONResponse({"ok": False, "error": "bad request"}, status_code=400)
        ip = request.client.host if request.client else "?"
        if auth.limited(f"admin:{ip}", 8, 600):
            return JSONResponse({"ok": False, "error": "Too many attempts. Try again later."}, status_code=429)
        if not auth.admin_configured():
            return JSONResponse({"ok": False, "error": "Admin is not configured. Set ADMIN_USER and ADMIN_PASSWORD in .env."}, status_code=403)
        try:
            d = await request.json()
            ok = auth.check_admin(str(d.get("username", "")), str(d.get("password", "")))
        except Exception:
            ok = False
        if not ok:
            auth.audit("admin-login-failed", "", ip)
            return JSONResponse({"ok": False, "error": "Wrong admin username or password."}, status_code=401)
        auth.audit("admin-login", "", ip)
        resp = JSONResponse({"ok": True})
        resp.set_cookie("admin_session", auth.make_admin_session(), max_age=8 * 3600, httponly=True,
                        samesite="strict", secure=request.url.scheme == "https", path="/")
        return resp

    @app.post("/api/admin/logout")
    async def admin_logout():
        resp = JSONResponse({"ok": True})
        resp.delete_cookie("admin_session", path="/")
        return resp

    def admin_guard(request, post=False):
        if not admin_only(request):
            return JSONResponse({"error": "admin login required"}, status_code=401)
        if post and not same_origin(request):
            return JSONResponse({"ok": False, "error": "bad request"}, status_code=400)
        return None

    def mask(v):
        return (v[:3] + "…" + v[-2:]) if v and len(v) > 6 else ("set" if v else "")

    def engine_brief(hub):
        if not hub:
            return {"bot": "off", "mode": "", "connected": False, "balance": None, "currency": "",
                    "pnl": 0, "trades": 0, "viewers": 0}
        e = hub.engine
        return {"bot": e.status(), "mode": e.mode, "connected": e.connected, "balance": e.balance,
                "currency": e.currency, "pnl": round(e.pnl, 2), "trades": e.n_trades,
                "viewers": len(hub.clients)}

    def fmt_ts(t):
        return time.strftime("%Y-%m-%d %H:%M", time.localtime(t)) if t else ""

    def read_trade_files(uid, limit=200):
        import csv
        rows = []
        d = os.path.join(DATA_DIR, "data", str(uid))
        for mode in ("demo", "real", "sim"):
            f = os.path.join(d, f"trades_{mode}.csv")
            if os.path.exists(f):
                try:
                    with open(f, newline="") as fh:
                        for r in csv.DictReader(fh):
                            r["account"] = mode
                            rows.append(r)
                except OSError:
                    pass
        rows.sort(key=lambda r: r.get("time", ""))
        return rows[-limit:]

    @app.get("/api/admin/overview")
    async def admin_overview(request: Request):
        if (bad := admin_guard(request)):
            return bad
        users = auth.list_users()
        engines = [engine_brief(h) for h in hubs.values()]
        bal = {}
        for h in hubs.values():
            e = h.engine
            if e.connected and e.balance is not None and e.mode == "real":
                bal[e.currency] = round(bal.get(e.currency, 0) + e.balance, 2)
        return {"ok": True, "users": len(users), "verified": sum(1 for u in users if u["verified"]),
                "suspended": sum(1 for u in users if u["suspended"]),
                "with_details": sum(1 for u in users if u["has_creds"]),
                "bots": len(hubs), "max_bots": MAX_ENGINES,
                "trading_now": sum(1 for e in engines if e["bot"] == "RUNNING"),
                "connected": sum(1 for e in engines if e["connected"]),
                "viewers": sum(e["viewers"] for e in engines),
                "session_pnl": round(sum(e["pnl"] for e in engines), 2),
                "session_trades": sum(e["trades"] for e in engines),
                "real_balances": bal, "sim": sim}

    @app.get("/api/admin/users")
    async def admin_users(request: Request):
        if (bad := admin_guard(request)):
            return bad
        out = []
        for u in auth.list_users():
            out.append({**u, "owner": auth.is_owner(u["email"]), **engine_brief(hubs.get(u["id"])),
                        "created": fmt_ts(u["created"]), "last_login": fmt_ts(u["last_login"])})
        return {"ok": True, "users": out, "engines": len(hubs), "max_engines": MAX_ENGINES}

    @app.get("/api/admin/user/{uid}")
    async def admin_user_detail(uid: int, request: Request):
        if (bad := admin_guard(request)):
            return bad
        u = auth.get_user(uid)
        if not u:
            return JSONResponse({"error": "not found"}, status_code=404)
        creds = auth.load_creds(uid) or {}
        hub = hubs.get(uid)
        e = hub.engine if hub else None
        cfg = e.cfg if e else None
        return {"ok": True, "id": uid, "email": u["email"], "verified": bool(u["verified"]),
                "suspended": bool(u["suspended"]), "created": fmt_ts(u["created"]),
                "last_login": fmt_ts(u["last_login"]), "owner": auth.is_owner(u["email"]),
                "login": {"password": bool(u["pw_hash"]), "google": bool(u["google_sub"])},
                "deriv": {"saved": bool(creds), "app_id": creds.get("app_id", ""),
                          "token": ("OAuth login" if creds.get("auth") == "oauth" else "saved (hidden)") if creds.get("pat") else "",
                          "account_demo": mask(creds.get("account_demo", "")),
                          "account_real": mask(creds.get("account_real", "")),
                          "uses_server_env": (not creds) and auth.is_owner(u["email"])},
                "bot": engine_brief(hub),
                "strategy": {"live": bool(e), "config": cfg if cfg else json.loads(json.dumps(DEFAULT_CONFIG)),
                             "stats": e.stats() if e else None, "halted": e.halted if e else ""},
                "position": e.position if e else None,
                "recent_trades": list(e.trades)[-30:] if e else [],
                "history": read_trade_files(uid, 200),
                "log": [f"{time.strftime('%H:%M:%S', time.localtime(x['t']))} {x['tag']:<7} {x['text']}"
                        for x in list(e.logbuf)[-60:]] if e else []}

    @app.get("/api/admin/strategies")
    async def admin_strategies(request: Request):
        if (bad := admin_guard(request)):
            return bad
        rows = []
        for u in auth.list_users():
            hub = hubs.get(u["id"])
            if not hub:
                continue
            e = hub.engine
            c = e.cfg
            rows.append({"id": u["id"], "email": u["email"], "bot": e.status(), "mode": e.mode,
                         "stake": c["stake"], "rec_mult": c["rec_mult"], "rec_rounds": c["rec_rounds"],
                         "cooldown": c["cooldown"], "loss_pause": c["loss_pause"],
                         "max_trades": c["max_trades"], "loss_limit": c["loss_limit"],
                         "rules": {k: (f"{'on' if v['on'] else 'off'} n={v['n']}") for k, v in c["rules"].items()},
                         "markets_on": sum(1 for v in c["markets"].values() if v), "markets": len(c["markets"]),
                         "stats": e.stats()})
        return {"ok": True, "default": DEFAULT_CONFIG, "rows": rows}

    @app.get("/api/admin/user/{uid}/trades.csv")
    async def admin_user_trades(uid: int, request: Request):
        if (bad := admin_guard(request)):
            return bad
        rows = read_trade_files(uid, 100000)
        import csv, io
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["account", "time", "symbol", "rule", "barrier", "contract", "stake", "profit", "latency_ms", "ticks_late"])
        for r in rows:
            w.writerow([r.get("account"), r.get("time"), r.get("symbol"), r.get("rule"), r.get("barrier"),
                        r.get("contract"), r.get("stake"), r.get("profit"), r.get("latency_ms"), r.get("ticks_late")])
        auth.audit("export-trades", str(uid))
        return PlainTextResponse(buf.getvalue(), media_type="text/csv", headers={
            "Content-Disposition": f'attachment; filename="user{uid}_trades.csv"'})

    @app.get("/api/admin/audit")
    async def admin_audit(request: Request):
        if (bad := admin_guard(request)):
            return bad
        return {"ok": True, "rows": [{**r, "ts": fmt_ts(r["ts"])} for r in auth.audit_rows(150)]}

    @app.post("/api/admin/announce")
    async def admin_announce(request: Request):
        if (bad := admin_guard(request, True)):
            return bad
        try:
            text = str((await request.json()).get("text", "")).strip()[:200]
        except Exception:
            text = ""
        if not text:
            return JSONResponse({"ok": False, "error": "Write a message first."}, status_code=400)
        n = 0
        for h in hubs.values():
            if h.clients:
                h.broadcast({"type": "alert", "level": "conn", "text": "Admin: " + text})
                n += 1
        auth.audit("announce", "", f"{text} (to {n} online users)")
        return {"ok": True, "sent": n}

    @app.post("/api/admin/user/{uid}/{action}")
    async def admin_action(uid: int, action: str, request: Request):
        if (bad := admin_guard(request, True)):
            return bad
        u = auth.get_user(uid)
        if not u:
            return JSONResponse({"ok": False, "error": "User not found."}, status_code=404)
        hub = hubs.get(uid)
        busy = bool(hub and hub.engine.busy)
        label = u["email"]

        def err(msg, code=409):
            return JSONResponse({"ok": False, "error": msg}, status_code=code)
        if action == "stop-bot":
            if hub:
                hub.engine.cmd_stop()
            auth.audit(action, label)
            return {"ok": True}
        if action == "kill-bot":
            if hub:
                hub.engine.cmd_kill()
            auth.audit(action, label)
            return {"ok": True}
        if action == "connect":      # starts their bot WITHOUT trading, so the balance can be read
            h, problem = hub_for(u)
            if h is None:
                return err("This server is full." if problem == "busy" else "Could not start.")
            auth.audit(action, label)
            return {"ok": True}
        if action == "clear-details":
            if busy:
                return err("A trade is open for this user. Stop the bot first.")
            auth.clear_creds(uid)
            await drop_hub(uid)
            auth.audit(action, label)
            return {"ok": True}
        if action in ("suspend", "unsuspend"):
            if action == "suspend":
                if busy:
                    return err("A trade is open for this user. Stop the bot first.")
                auth.update_user(uid, suspended=1)
                auth.bump_epoch(uid)
                await drop_hub(uid)
            else:
                auth.update_user(uid, suspended=0)
            auth.audit(action, label)
            return {"ok": True}
        if action == "logout-everywhere":
            auth.bump_epoch(uid)
            auth.audit(action, label)
            return {"ok": True}
        if action == "verify":
            auth.update_user(uid, verified=1)
            auth.audit(action, label)
            return {"ok": True}
        if action == "reset-password":
            import secrets as _s
            temp = _s.token_urlsafe(9)
            auth.update_user(uid, pw_hash=await asyncio.to_thread(auth.hash_password, temp))
            auth.bump_epoch(uid)
            auth.audit(action, label)
            return {"ok": True, "temp_password": temp}
        if action == "delete":
            if busy:
                return err("A trade is open for this user. Stop the bot first.")
            await drop_hub(uid)
            auth.audit(action, label)
            return {"ok": auth.delete_user(uid)}
        return err("unknown action", 404)

    @app.get("/settings")
    async def settings_page():
        return FileResponse(os.path.join(HERE, "ui", "settings.html"),
                            headers={"Cache-Control": "no-store"})

    # ---------------------------------------------------------------- Deriv details
    @app.get("/api/settings")
    async def get_settings(request: Request):
        user = request.state.user
        mine = auth.load_creds(user["id"])
        creds, src = creds_for(user)
        shown = mine or {}
        oauth = bool(mine and mine.get("auth") == "oauth")
        return {"ok": True, "source": src, "pat_set": bool(mine and mine.get("pat") and not oauth),
                "auth": "oauth" if oauth else ("token" if mine else ""),
                "expires_at": shown.get("expires_at") if oauth else None,
                "deriv_oauth": bool(os.environ.get("DERIV_OAUTH_CLIENT_ID")),
                "app_id": "" if oauth else shown.get("app_id", ""), "account_demo": shown.get("account_demo", ""),
                "account_real": shown.get("account_real", ""), "owner": auth.is_owner(user["email"]),
                "email": user["email"]}

    # ---------------------------------------------------------------- Login with Deriv (OAuth 2.0 + PKCE)
    OAUTH_AUTH = "https://auth.deriv.com/oauth2/auth"
    OAUTH_TOKEN = "https://auth.deriv.com/oauth2/token"
    pending = {}          # state -> (user id, code_verifier, expires): one short-lived entry per login attempt

    def oauth_redirect_uri(request):
        return os.environ.get("DERIV_OAUTH_REDIRECT_URI") or f"{request.url.scheme}://{request.headers.get('host')}/auth/deriv/callback"

    @app.get("/auth/deriv")
    async def deriv_start(request: Request):
        cid = os.environ.get("DERIV_OAUTH_CLIENT_ID")
        if not cid:
            return RedirectResponse("/settings?deriv=not_configured")
        now = time.time()
        for k in [k for k, v in pending.items() if v[2] < now]:
            pending.pop(k, None)
        state = secrets.token_urlsafe(24)
        verifier = secrets.token_urlsafe(64)[:96]                    # 43-128 characters
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        pending[state] = (request.state.user["id"], verifier, now + 600)
        return RedirectResponse(OAUTH_AUTH + "?" + urlencode({
            "response_type": "code", "client_id": cid, "redirect_uri": oauth_redirect_uri(request),
            "scope": "trade", "state": state, "code_challenge": challenge, "code_challenge_method": "S256"}))

    def deriv_exchange(code, verifier, redirect_uri):
        """Code -> token -> the user's accounts -> proof that the token can open a websocket."""
        cid = os.environ["DERIV_OAUTH_CLIENT_ID"]
        form = {"grant_type": "authorization_code", "client_id": cid, "code": code,
                "code_verifier": verifier, "redirect_uri": redirect_uri}
        if os.environ.get("DERIV_OAUTH_CLIENT_SECRET"):
            form["client_secret"] = os.environ["DERIV_OAUTH_CLIENT_SECRET"]
        r = requests.post(OAUTH_TOKEN, data=form, timeout=15)
        r.raise_for_status()
        tok = r.json()
        token = tok["access_token"]
        expires_at = time.time() + int(tok.get("expires_in") or 0) if tok.get("expires_in") else None
        h = {"Authorization": f"Bearer {token}"}
        acc = requests.get("https://api.derivws.com/trading/v1/options/accounts", headers=h, timeout=15)
        if acc.status_code in (400, 403):
            acc = requests.get("https://api.derivws.com/trading/v1/options/accounts",
                               headers={**h, "Deriv-App-ID": cid}, timeout=15)
        acc.raise_for_status()
        items = acc.json().get("data") or []
        pick = lambda kind: next((a["account_id"] for a in items
                                  if a.get("account_type") == kind and a.get("status", "active") == "active"), "")
        creds = {"auth": "oauth", "app_id": cid, "pat": token, "account_demo": pick("demo"),
                 "account_real": pick("real"), "expires_at": expires_at}
        if not (creds["account_demo"] or creds["account_real"]):
            raise RuntimeError("no trading account found")
        for mode in ("demo", "real"):
            if creds["account_" + mode]:
                get_ws_url(mode, creds)
        return creds

    @app.get("/auth/deriv/callback")
    async def deriv_callback(request: Request):
        q = request.query_params
        entry = pending.pop(q.get("state", ""), None)
        user = request.state.user
        if q.get("error"):
            return RedirectResponse("/settings?deriv=denied")
        if not entry or entry[2] < time.time() or entry[0] != user["id"] or not q.get("code"):
            return RedirectResponse("/settings?deriv=failed")
        hub = hubs.get(user["id"])
        if hub and (hub.engine.busy or hub.engine.running):
            return RedirectResponse("/settings?deriv=busy")
        try:
            creds = await asyncio.to_thread(deriv_exchange, q["code"], entry[1], oauth_redirect_uri(request))
        except Exception as e:
            print(f"[deriv-oauth] login failed: {type(e).__name__}: {str(e)[:200]}", flush=True)
            return RedirectResponse("/settings?deriv=failed")
        auth.save_creds(user["id"], creds)
        await drop_hub(user["id"])
        return RedirectResponse("/")

    @app.post("/api/settings")
    async def save_settings(request: Request):
        user = request.state.user
        if "application/json" not in request.headers.get("content-type", "") or not same_origin(request):
            return JSONResponse({"ok": False, "error": "bad request"}, status_code=400)
        try:
            d = await request.json()
        except Exception:
            return JSONResponse({"ok": False, "error": "bad request"}, status_code=400)

        def bad(msg, code=400):
            return JSONResponse({"ok": False, "error": msg}, status_code=code)
        old = auth.load_creds(user["id"]) or {}
        app_id = str(d.get("app_id", "")).strip()
        pat = str(d.get("pat", "")).strip() or (old.get("pat", "") if old.get("auth") != "oauth" else "")
        demo = str(d.get("account_demo", "")).strip()
        real = str(d.get("account_real", "")).strip()
        if not ID_RE.match(app_id):
            return bad("App ID: letters, digits, - and _ only.")
        if not PAT_RE.match(pat):
            return bad("Enter your Deriv API token (it is stored encrypted and never shown again).")
        if not (demo or real):
            return bad("Enter at least your DEMO account ID.")
        for label, v in (("Demo account ID", demo), ("Real account ID", real)):
            if v and not ID_RE.match(v):
                return bad(f"{label}: letters, digits, - and _ only.")
        hub = hubs.get(user["id"])
        if hub and (hub.engine.busy or hub.engine.running):
            return bad("Stop the bot first (and wait for any open trade to settle), then save.", 409)
        creds = {"app_id": app_id, "pat": pat, "account_demo": demo, "account_real": real}
        for mode, acct in (("demo", demo), ("real", real)):          # prove the details work first
            if not acct:
                continue
            try:
                await asyncio.to_thread(get_ws_url, mode, creds)
            except requests.HTTPError as e:
                code = e.response.status_code if e.response is not None else "?"
                return bad(f"Deriv rejected the {mode.upper()} details (HTTP {code}). "
                           "Check the App ID, token and account ID.")
            except requests.RequestException:
                return bad("Could not reach Deriv to check the details. Try again.", 502)
            except RuntimeError as e:
                return bad(str(e))
        auth.save_creds(user["id"], creds)
        await drop_hub(user["id"])
        return {"ok": True}

    @app.post("/api/settings/clear")
    async def clear_settings(request: Request):
        user = request.state.user
        if not same_origin(request):
            return JSONResponse({"ok": False, "error": "bad request"}, status_code=400)
        hub = hubs.get(user["id"])
        if hub and (hub.engine.busy or hub.engine.running):
            return JSONResponse({"ok": False, "error": "Stop the bot first."}, status_code=409)
        auth.clear_creds(user["id"])
        await drop_hub(user["id"])
        return {"ok": True}

    @app.get("/api/ticker")
    async def ticker():
        if time.time() - _ticker_cache["at"] > 60 or _ticker_cache["data"] is None:
            items = await asyncio.to_thread(fetch_ticker)
            if items or _ticker_cache["data"] is None:
                _ticker_cache["data"] = items
            _ticker_cache["at"] = time.time() if items else time.time() - 45
        return JSONResponse({"items": _ticker_cache["data"], "display_only": True})

    @app.get("/api/export/log")
    async def export_log(request: Request):
        hub = hubs.get(request.state.user["id"])
        lines = []
        for e in (hub.engine.logbuf if hub else []):
            t = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e["t"]))
            lines.append(f"{t} {e['tag']:<7} {e['text']}")
        return PlainTextResponse("\n".join(lines) + "\n", headers={
            "Content-Disposition": 'attachment; filename="digitbot_log.txt"'})

    @app.get("/api/ticks/{name}")
    async def get_ticks(name: str, request: Request):
        import re
        hub = hubs.get(request.state.user["id"])
        if not hub or not re.fullmatch(r"ticks_[A-Za-z0-9_]+_\d{8}_\d{6}\.csv", name):
            return PlainTextResponse("not found", status_code=404)
        f = os.path.join(hub.engine.data_dir, name)          # only this user's own folder
        if not os.path.exists(f):
            return PlainTextResponse("not found", status_code=404)
        return FileResponse(f, media_type="text/csv", filename=name)

    @app.get("/api/export/trades")
    async def export_trades(request: Request):
        hub = hubs.get(request.state.user["id"])
        f = hub.engine.log_file() if hub else ""
        body = open(f).read() if f and os.path.exists(f) else "time,symbol,rule,barrier,contract,stake,profit,latency_ms,ticks_late\n"
        return PlainTextResponse(body, media_type="text/csv", headers={
            "Content-Disposition": 'attachment; filename="digitbot_trades.csv"'})

    def run_text_command(engine, text):
        parts = text.strip().split()
        if not parts:
            return
        cmd, args = parts[0].lower(), parts[1:]
        engine.log("INFO", f"> {text.strip()}")
        if cmd == "start":
            engine.cmd_start()
        elif cmd == "stop":
            engine.cmd_stop()
        elif cmd == "kill":
            engine.cmd_kill()
        elif cmd == "status":
            s = engine.state()
            engine.log("INFO", f"{s['status']} {s['mode'].upper()} balance {s['balance']} "
                               f"P/L {s['pnl']:+.2f} trades {s['trades']}/{s['max_trades']} "
                               f"loss {s['loss_used']:.2f}/{s['loss_limit']}")
        elif cmd == "set" and len(args) == 2:
            engine.set_config({args[0]: args[1]})
        elif cmd in ("mute", "unmute") and len(args) == 1:
            sym = args[0].upper()
            if sym not in SYMBOLS:
                engine.log("ERROR", f"unknown market {sym}")
            else:
                engine.set_config({"markets": {sym: cmd == "unmute"}})
        elif cmd == "save" and args[:1] == ["ticks"]:
            sym = (args[1] if len(args) > 1 else "").upper()
            asyncio.create_task(engine.save_ticks(sym))
        elif cmd == "help":
            engine.log("INFO", "commands: start, stop, kill, status, set <stake|cooldown|loss_pause|"
                               "max_trades|loss_limit|rec_mult|rec_rounds> <value>, mute <SYMBOL>, "
                               "unmute <SYMBOL>, save ticks <SYMBOL>, export")
        else:
            engine.log("ERROR", f"unknown command: {text.strip()} (try help)")

    @app.websocket("/ws")
    async def ws_endpoint(ws: WebSocket):
        origin = ws.headers.get("origin")
        if origin and urlparse(origin).netloc != ws.headers.get("host"):
            return await ws.close(code=1008)      # blocks other web pages from driving the bot
        user = auth.user_from_cookies(ws.cookies)
        if not user:
            return await ws.close(code=1008)
        await ws.accept()
        hub, problem = hub_for(user)
        if hub is None:
            await ws.send_text(json.dumps({"type": problem}))
            return await ws.close(code=1000)
        engine, clients = hub.engine, hub.clients
        q = asyncio.Queue(maxsize=5000)
        clients[ws] = q
        await ws.send_text(json.dumps(engine.snapshot()))

        async def sender():
            while True:
                await ws.send_text(await q.get())
        send_task = asyncio.create_task(sender())
        try:
            while True:
                msg = json.loads(await ws.receive_text())
                t = msg.get("type")
                if t == "start":
                    engine.cmd_start()
                elif t == "stop":
                    engine.cmd_stop()
                elif t == "kill":
                    engine.cmd_kill()
                elif t == "config":
                    engine.set_config(msg.get("patch") or {})
                elif t == "mode":
                    engine.set_mode(msg.get("mode"), msg.get("confirm", ""))
                elif t == "save_ticks":
                    asyncio.create_task(engine.save_ticks(str(msg.get("symbol", ""))))
                elif t == "cmd":
                    run_text_command(engine, str(msg.get("text", ""))[:200])
        except (WebSocketDisconnect, RuntimeError):
            pass
        except Exception as e:
            engine.log("ERROR", f"bad message from UI: {e}")
        finally:
            send_task.cancel()
            clients.pop(ws, None)

    return app


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sim", action="store_true", help="offline simulator, no Deriv account")
    ap.add_argument("--speed", type=float, default=1.0, help="simulator speed multiplier")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--host", default="127.0.0.1", help="0.0.0.0 inside a container; keep 127.0.0.1 otherwise")
    ap.add_argument("--behind-proxy", action="store_true",
                    help="trust X-Forwarded-* from a reverse proxy (HTTPS terminator) in front of this server")
    a = ap.parse_args()
    print(f"Digit Bot UI: http://{a.host}:{a.port}  ({'SIMULATOR' if a.sim else 'Deriv demo'})")
    uvicorn.run(create_app(a.sim, a.speed), host=a.host, port=a.port, log_level="warning",
                proxy_headers=a.behind_proxy, forwarded_allow_ips="*" if a.behind_proxy else None)
