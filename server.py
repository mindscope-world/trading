"""
Local web server for the digit bot UI.

    python server.py              # demo account (real needs the typed confirmation in the UI)
    python server.py --sim        # offline simulator, no account needed
    python server.py --port 8000

Binds to 127.0.0.1 only. The browser sends commands; it never sees the token and
never talks to Deriv. Set UI_PASSWORD in .env to require a password (HTTP basic auth)
if you ever expose the port (for example through an SSH tunnel to your phone).
"""
import argparse
import asyncio
import base64
import datetime as dt
import hmac
import json
import os
import time
from contextlib import asynccontextmanager
from urllib.parse import urlparse

import requests
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, Response

from engine import Engine, SYMBOLS

HERE = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(HERE, ".env"))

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


def create_app(sim, speed):
    clients = {}      # websocket -> queue

    def broadcast(ev):
        data = json.dumps(ev)
        for ws, q in list(clients.items()):
            try:
                q.put_nowait(data)
            except asyncio.QueueFull:
                clients.pop(ws, None)
                asyncio.create_task(ws.close())

    engine = Engine(broadcast, sim=sim, sim_speed=speed)

    @asynccontextmanager
    async def lifespan(app):
        task = asyncio.create_task(engine.supervisor())
        yield
        task.cancel()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    password = os.environ.get("UI_PASSWORD", "")

    def authed(headers):
        if not password:
            return True
        h = headers.get("authorization", "")
        if not h.lower().startswith("basic "):
            return False
        try:
            given = base64.b64decode(h[6:]).decode().split(":", 1)[1]
        except Exception:
            return False
        return hmac.compare_digest(given, password)

    @app.middleware("http")
    async def guard(request: Request, call_next):
        if not authed(request.headers):
            return Response("Password required", status_code=401,
                            headers={"WWW-Authenticate": 'Basic realm="Digit Bot"'})
        return await call_next(request)

    @app.get("/")
    async def index():
        return FileResponse(os.path.join(HERE, "ui", "index.html"),
                            headers={"Cache-Control": "no-store"})

    @app.get("/api/ticker")
    async def ticker():
        if time.time() - _ticker_cache["at"] > 60 or _ticker_cache["data"] is None:
            items = await asyncio.to_thread(fetch_ticker)
            if items or _ticker_cache["data"] is None:
                _ticker_cache["data"] = items
            _ticker_cache["at"] = time.time() if items else time.time() - 45
        return JSONResponse({"items": _ticker_cache["data"], "display_only": True})

    @app.get("/api/export/log")
    async def export_log():
        lines = []
        for e in engine.logbuf:
            t = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e["t"]))
            lines.append(f"{t} {e['tag']:<7} {e['text']}")
        return PlainTextResponse("\n".join(lines) + "\n", headers={
            "Content-Disposition": 'attachment; filename="digitbot_log.txt"'})

    @app.get("/api/ticks/{name}")
    async def get_ticks(name: str):
        import re
        if not re.fullmatch(r"ticks_[A-Za-z0-9_]+_\d{8}_\d{6}\.csv", name):
            return PlainTextResponse("not found", status_code=404)
        f = os.path.join(HERE, name)
        if not os.path.exists(f):
            return PlainTextResponse("not found", status_code=404)
        return FileResponse(f, media_type="text/csv", filename=name)

    @app.get("/api/export/trades")
    async def export_trades():
        f = os.path.join(HERE, engine.log_file())
        body = open(f).read() if os.path.exists(f) else "time,symbol,rule,barrier,contract,stake,profit,latency_ms,ticks_late\n"
        return PlainTextResponse(body, media_type="text/csv", headers={
            "Content-Disposition": 'attachment; filename="digitbot_trades.csv"'})

    def run_text_command(text):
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
        if not authed(ws.headers):
            return await ws.close(code=1008)
        await ws.accept()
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
                    run_text_command(str(msg.get("text", ""))[:200])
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
    a = ap.parse_args()
    print(f"Digit Bot UI: http://127.0.0.1:{a.port}  ({'SIMULATOR' if a.sim else 'Deriv demo'})")
    uvicorn.run(create_app(a.sim, a.speed), host="127.0.0.1", port=a.port, log_level="warning")
