"""
Digit bot engine (v6): the v5 strategy (Over 2 / Under 7 / Differs) turned into a
controllable engine that reports everything as JSON-able events.

It owns the Deriv connection and every order. The UI never sees the token.
Run it through server.py:   python server.py          (demo account)
                            python server.py --sim    (built-in simulator, no account)

.env: DERIV_APP_ID, DERIV_PAT, and DERIV_ACCOUNT_ID_DEMO / DERIV_ACCOUNT_ID_REAL
      (DERIV_ACCOUNT_ID is used for either mode if the specific one is absent;
       the websocket URL path is still checked, so a demo account can never run
       in real mode or the reverse).
"""
import asyncio
import csv
import json
import os
import random
import time
from collections import deque
from urllib.parse import urlparse

import requests
import websockets
from dotenv import load_dotenv

API_BASE = "https://api.derivws.com"
CONFIRM_PHRASE = "TRADE REAL"
DURATION_TICKS = 1
SAVE_TICKS = 2000
KEEPALIVE_SEC = 30       # Deriv closes a connection after ~2 min without a client message
RECONNECT_WAIT = 5       # seconds before an automatic reconnect (doubles after each failed attempt, max 60)

MARKETS = [  # (symbol, label, group, tick interval seconds)
    ("1HZ100V", "Volatility 100 (1s)", "1s", 1), ("1HZ90V", "Volatility 90 (1s)", "1s", 1),
    ("1HZ75V", "Volatility 75 (1s)", "1s", 1), ("1HZ50V", "Volatility 50 (1s)", "1s", 1),
    ("1HZ30V", "Volatility 30 (1s)", "1s", 1), ("1HZ25V", "Volatility 25 (1s)", "1s", 1),
    ("1HZ15V", "Volatility 15 (1s)", "1s", 1), ("1HZ10V", "Volatility 10 (1s)", "1s", 1),
    ("R_100", "Volatility 100", "2s", 2), ("R_75", "Volatility 75", "2s", 2),
    ("R_50", "Volatility 50", "2s", 2), ("R_25", "Volatility 25", "2s", 2),
    ("R_10", "Volatility 10", "2s", 2),
]
SYMBOLS = [m[0] for m in MARKETS]
TICK_INTERVAL = {m[0]: m[3] for m in MARKETS}

DEFAULT_CONFIG = {
    "stake": 0.35, "rec_mult": 2, "rec_rounds": 2,
    "cooldown": 10, "loss_pause": 60, "max_trades": 50, "loss_limit": 10.0,
    "rules": {"over2": {"on": True, "n": 6}, "under7": {"on": True, "n": 6},
              "differs": {"on": True, "n": 4}},
    "markets": {s: True for s in SYMBOLS},
}
# (min, max) for every numeric setting: the server refuses anything outside
LIMITS = {"stake": (0.35, 50), "rec_mult": (1, 5), "rec_rounds": (0, 5),
          "cooldown": (0, 600), "loss_pause": (0, 3600),
          "max_trades": (1, 1000), "loss_limit": (0.5, 1000)}
RULE_N_LIMITS = (2, 20)
CONTRACTS = {"over2": ("DIGITOVER", "2"), "under7": ("DIGITUNDER", "7"),
             "differs": ("DIGITDIFF", None)}
SIM_UNAVAILABLE = {"1HZ15V", "1HZ30V", "1HZ90V"}


def creds_expired(creds: dict) -> bool:
    """OAuth tokens expire and Deriv gives no refresh token: the user has to log in again."""
    exp = creds.get("expires_at")
    return bool(exp) and time.time() >= exp


def get_ws_url(mode: str, creds: dict) -> str:
    """One-time websocket URL for this user's own Deriv account.
    creds = {"app_id", "pat", "account_demo", "account_real"}; nothing is read from the
    environment, so one user can never trade on another user's account."""
    account = creds.get("account_demo") if mode == "demo" else creds.get("account_real")
    if not account:
        raise RuntimeError(f"No {mode.upper()} account ID saved. Add it in Settings.")
    if creds_expired(creds):
        raise RuntimeError("Your Deriv login has expired. Reconnect Deriv in Settings.")
    url_ = f"{API_BASE}/trading/v1/options/accounts/{account}/otp"
    headers = {"Authorization": f"Bearer {creds['pat']}"}
    oauth = creds.get("auth") == "oauth"
    if not oauth:
        headers["Deriv-App-ID"] = creds["app_id"]      # personal tokens need it; OAuth tokens identify the app
    r = requests.post(url_, headers=headers, timeout=15)
    if oauth and r.status_code in (400, 403) and creds.get("app_id"):
        # Deriv's docs disagree on whether OAuth calls also want the header: retry once with it.
        r = requests.post(url_, headers={**headers, "Deriv-App-ID": creds["app_id"]}, timeout=15)
    if oauth and r.status_code == 401:
        raise RuntimeError("Deriv rejected your login token. Reconnect Deriv in Settings.")
    r.raise_for_status()
    body = r.json()
    url = body.get("url") or body.get("data", {}).get("url")
    if not url or not urlparse(url).path.rstrip("/").endswith("/" + mode):
        raise RuntimeError(
            f"Refusing to connect: this account does not give a {mode.upper()} "
            "websocket URL. Check the account ID in Settings.")
    return url


def run_len(digits, key):
    n = 0
    for d in reversed(digits):
        if key(d) != key(digits[-1]):
            break
        n += 1
    return n


def streaks_of(digits):
    d = list(digits)
    if not d:
        return {"over2": 0, "under7": 0, "differs": 0}
    last = d[-1]
    return {"over2": run_len(d, lambda x: x <= 2) if last <= 2 else 0,
            "under7": run_len(d, lambda x: x >= 7) if last >= 7 else 0,
            "differs": run_len(d, lambda x: x)}


def clean_patch(patch, cur):
    """Validate a config patch. Returns (clean_patch, error)."""
    out = {}
    for k, v in patch.items():
        if k in LIMITS:
            try:
                v = float(v)
            except (TypeError, ValueError):
                return None, f"{k}: not a number"
            lo, hi = LIMITS[k]
            if not lo <= v <= hi:
                return None, f"{k}: must be between {lo} and {hi}"
            out[k] = v if k in ("stake", "loss_limit", "rec_mult") else int(v)
            if k in ("rec_mult",):
                out[k] = float(v)
        elif k == "rules":
            rules = {}
            for r, rv in (v or {}).items():
                if r not in cur["rules"]:
                    return None, f"unknown rule {r}"
                new = {}
                if "on" in rv:
                    new["on"] = bool(rv["on"])
                if "n" in rv:
                    try:
                        n = int(rv["n"])
                    except (TypeError, ValueError):
                        return None, f"{r}: streak must be a whole number"
                    if not RULE_N_LIMITS[0] <= n <= RULE_N_LIMITS[1]:
                        return None, f"{r}: streak must be {RULE_N_LIMITS[0]}-{RULE_N_LIMITS[1]}"
                    new["n"] = n
                rules[r] = new
            out[k] = rules
        elif k == "markets":
            ms = {}
            for s, on in (v or {}).items():
                if s not in cur["markets"]:
                    return None, f"unknown market {s}"
                ms[s] = bool(on)
            out[k] = ms
        else:
            return None, f"unknown setting {k}"
    return out, None


class Engine:
    def __init__(self, emit, sim=False, sim_speed=1.0, creds=None, data_dir=None):
        self._emit = emit
        self.creds = creds or {}
        self.data_dir = data_dir or os.path.dirname(os.path.abspath(__file__))
        os.makedirs(self.data_dir, exist_ok=True)
        self.sim = sim
        self.sim_speed = sim_speed
        self.mode = "demo"
        self.cfg = json.loads(json.dumps(DEFAULT_CONFIG))
        self.cfg_pending = {}
        self.market_status = {s: "pending" for s in SYMBOLS}
        self.hist = {s: deque(maxlen=400) for s in SYMBOLS}      # (epoch, quote)
        self.digits = {s: deque(maxlen=100) for s in SYMBOLS}
        self.pip = {s: 2 for s in SYMBOLS}
        self.seq = {s: 0 for s in SYMBOLS}
        self.last_trade = {s: 0.0 for s in SYMBOLS}
        self.trades = deque(maxlen=300)                         # settled trades
        self.logbuf = deque(maxlen=5000)
        self.api = None
        self.connected = False
        self.rtt_ms = None
        self.balance = None
        self.currency = "USD"
        self.req_id = 0
        self.pending = {}
        self._wake = asyncio.Event()
        self._shutdown = False
        self.position = None
        self._conn_at = self._last_msg = time.time()
        self._max_lag = 0.0
        self._verified = False      # markets already quote-checked on this account (skip on reconnect)
        self._fails = 0             # consecutive failed connection attempts
        self._resume = False        # set when a drop stops trading; cleared by STOP/KILL/halt/mode switch
        self.reset_session(quiet=True)
        self.running = False
        self.halted = ""            # reason, empty when not halted

    # ----------------------------------------------------------- plumbing
    def emit(self, ev):
        ev.setdefault("ts", time.time())
        self._emit(ev)

    def log(self, tag, text):
        line = {"type": "log", "t": time.time(), "tag": tag, "text": text}
        self.logbuf.append(line)
        self.emit(dict(line))

    def reset_session(self, quiet=False):
        self.pnl = 0.0
        self.n_trades = 0
        self.wins = 0
        self.losses = 0
        self.peak = 0.0
        self.max_dd = 0.0
        self.best = None
        self.worst = None
        self.per_rule = {r: {"trades": 0, "wins": 0, "pnl": 0.0} for r in CONTRACTS}
        self.stale = 0
        self.delays = []
        self.paused_until = 0.0
        self.recovery_left = 0
        self.busy = False
        self.trades.clear()
        if not quiet:
            self.emit_all_trades()

    def emit_all_trades(self):
        self.emit({"type": "trades", "trades": list(self.trades)})

    def status(self):
        if self.halted:
            return "HALTED"
        if not self.running:
            return "STOPPING" if self.busy else "STOPPED"
        if time.time() < self.paused_until:
            return "PAUSED"
        if self.recovery_left:
            return "RECOVERY"
        return "RUNNING"

    def stats(self):
        n = self.n_trades
        return {"trades": n, "wins": self.wins, "losses": self.losses,
                "pnl": round(self.pnl, 2), "max_dd": round(self.max_dd, 2),
                "best": self.best, "worst": self.worst,
                "per_rule": self.per_rule, "stale": self.stale,
                "avg_delay_ms": round(sum(self.delays) / len(self.delays)) if self.delays else None}

    def state(self):
        return {"type": "state", "status": self.status(), "halted": self.halted,
                "mode": self.mode, "sim": self.sim, "connected": self.connected,
                "balance": self.balance, "currency": self.currency,
                "pnl": round(self.pnl, 2), "trades": self.n_trades,
                "max_trades": self.cfg["max_trades"],
                "loss_used": round(max(0.0, -self.pnl), 2),
                "loss_limit": self.cfg["loss_limit"],
                "paused_until": self.paused_until, "recovery_left": self.recovery_left,
                "rec_rounds": self.cfg["rec_rounds"], "busy": self.busy,
                "position": self.position, "rtt_ms": self.rtt_ms,
                "stats": self.stats(), "cfg_pending": bool(self.cfg_pending),
                "needs_setup": self.needs_setup(),
                "deriv_expiry": self.creds.get("expires_at") if self.creds.get("auth") == "oauth" else None}

    def push_state(self):
        self.emit(self.state())

    def markets_event(self):
        return {"type": "markets", "status": self.market_status}

    def snapshot(self):
        return {"type": "snapshot", "state": self.state(), "config": self.cfg,
                "markets": [{"sym": s, "name": n, "group": g} for s, n, g, _ in MARKETS],
                "market_status": self.market_status,
                "hist": {s: list(self.hist[s])[-200:] for s in SYMBOLS},
                "digits": {s: list(self.digits[s]) for s in SYMBOLS},
                "pip": self.pip,
                "streaks": {s: streaks_of(self.digits[s]) for s in SYMBOLS},
                "trades": list(self.trades),
                "log": list(self.logbuf)[-600:]}

    # ----------------------------------------------------------- tick export
    async def save_ticks(self, symbol, count=SAVE_TICKS):
        """On request only: fetch the last `count` ticks of one market (one ticks_history
        call) and write them to ticks_<symbol>_<time>.csv. Does not touch trading state."""
        if symbol not in SYMBOLS:
            return self.log("ERROR", f"save ticks: unknown market {symbol}")
        if not self.connected or self.api is None:
            return self.log("ERROR", "save ticks: not connected")
        if getattr(self, "_saving", False):
            return self.log("INFO", "save ticks: already in progress")
        self._saving = True
        try:
            self.log("INFO", f"save ticks: requesting last {count} ticks of {symbol}")
            h = await self.api.history(symbol, count)
            pip, rows = h["pip"], list(zip(h["times"], h["prices"]))
            if not rows:
                return self.log("ERROR", "save ticks: Deriv returned no ticks")
            name = f"ticks_{symbol}_{time.strftime('%Y%m%d_%H%M%S')}.csv"
            path = os.path.join(self.data_dir, name)
            with open(path, "w", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["epoch", "time", "quote", "digit"])
                for ep, q in rows:
                    qs = f"{float(q):.{pip}f}"
                    w.writerow([ep, time.strftime("%F %T", time.localtime(ep)), qs, qs[-1]])
            self.log("INFO", f"save ticks: {len(rows)} ticks of {symbol} saved to {name}")
            self.emit({"type": "ticks_saved", "file": name, "count": len(rows), "symbol": symbol})
        except Exception as e:
            self.log("ERROR", f"save ticks failed: {e}")
        finally:
            self._saving = False

    # ----------------------------------------------------------- commands
    def alert(self, level, text):
        self.emit({"type": "alert", "level": level, "text": text})

    def halt(self, reason, level="halt"):
        if self.halted:
            return
        self.halted = reason
        self.running = False
        self.log("HALT", reason)
        self.alert(level, reason)
        self.push_state()

    def cmd_start(self):
        if not self.connected:
            if self.login_expired():
                return self.log("ERROR", "cannot start: your Deriv login expired. Reconnect Deriv in Settings")
            if self.needs_setup():
                return self.log("ERROR", f"cannot start: add your {self.mode.upper()} Deriv details in Settings first")
            return self.log("ERROR", "cannot start: not connected to Deriv")
        if not any(self.cfg["markets"][s] and self.market_status[s] == "ok" for s in SYMBOLS):
            return self.log("ERROR", "cannot start: no tradable market selected")
        if self.running:
            return self.log("INFO", "already running")
        if self.halted:
            self.halted = ""
            self.reset_session()
            self.log("INFO", "NEW SESSION: counters reset after the previous halt")
        self.running = True
        self.log("INFO", f"START ({self.mode.upper()}) config "
                         + json.dumps({k: v for k, v in self.cfg.items() if k != "markets"},
                                      separators=(",", ":")))
        self.push_state()
        self.emit({"type": "stats", "stats": self.stats()})

    def cmd_stop(self):
        if not self.running:
            return self.log("INFO", "already stopped")
        self.running = False
        self._resume = False
        self.log("INFO", "STOP: finishing the open trade, then idle" if self.busy
                 else "STOP: no new trades")
        self.push_state()

    def cmd_kill(self):
        self.running = False
        self._resume = False
        if not self.halted:
            self.halted = "KILL switch pressed"
            self.alert("halt", "KILL switch: no new orders will be sent")
        self.log("HALT", "KILL: no new orders. An already-bought contract still settles on its own")
        self.push_state()

    def set_config(self, patch):
        clean, err = clean_patch(patch, self.cfg)
        if err:
            self.log("ERROR", f"config refused: {err}")
            return False
        if self.busy:
            for k, v in clean.items():
                if isinstance(v, dict):
                    self.cfg_pending.setdefault(k, {})
                    for kk, vv in v.items():
                        if isinstance(vv, dict):
                            self.cfg_pending[k].setdefault(kk, {}).update(vv)
                        else:
                            self.cfg_pending[k][kk] = vv
                else:
                    self.cfg_pending[k] = v
            self.log("INFO", "config queued: applies when the open trade settles")
            self.push_state()
            return True
        self._apply(clean)
        return True

    def _apply(self, clean):
        for k, v in clean.items():
            if isinstance(v, dict):
                for kk, vv in v.items():
                    if isinstance(vv, dict):
                        self.cfg[k][kk].update(vv)
                    else:
                        self.cfg[k][kk] = vv
            else:
                self.cfg[k] = v
        self.emit({"type": "config", "config": self.cfg})
        self.log("INFO", "config updated: " + json.dumps(clean, separators=(",", ":")))
        self.push_state()

    def set_mode(self, mode, confirm=""):
        if mode not in ("demo", "real"):
            return self.log("ERROR", "mode must be demo or real")
        if mode == self.mode:
            return
        if self.busy:
            return self.log("ERROR", "cannot switch mode while a contract is open")
        if mode == "real":
            if self.sim:
                return self.log("ERROR", "the simulator is demo only")
            if not self.creds.get("account_real"):
                return self.log("ERROR", "real mode refused: no REAL account ID saved in Settings")
            if confirm != CONFIRM_PHRASE:
                return self.log("ERROR", f"real mode refused: confirmation text must be {CONFIRM_PHRASE}")
        self.running = False
        self._resume = False
        self._verified = False      # a different account may offer different markets
        self.halted = ""
        self.mode = mode
        self.reset_session()
        self.connected = False
        self.log("INFO", f"MODE -> {mode.upper()}: reconnecting")
        self.push_state()
        self._wake.set()      # drop the current connection, supervisor reconnects

    # ------------------------------------------------------------ session
    def log_file(self):
        return os.path.join(self.data_dir, f"trades_{'sim' if self.sim else self.mode}.csv")

    def write_trade(self, row):
        try:
            f = self.log_file()
            new = not os.path.exists(f)
            with open(f, "a", newline="") as fh:
                w = csv.writer(fh)
                if new:
                    w.writerow(["time", "symbol", "rule", "barrier", "contract",
                                "stake", "profit", "latency_ms", "ticks_late"])
                w.writerow(row)
        except OSError as e:
            self.log("ERROR", f"trade log write failed: {e}")

    def shutdown(self):
        """Stop this engine for good (user removed, idle, or credentials changed)."""
        self._shutdown = True
        self.running = False
        self._resume = False
        self._wake.set()

    async def supervisor(self):
        beat = asyncio.create_task(self.heartbeat())
        try:
            await self._supervise()
        finally:
            beat.cancel()

    def needs_setup(self):
        acct = self.creds.get("account_demo") if self.mode == "demo" else self.creds.get("account_real")
        return (not self.sim) and not (self.creds.get("pat") and self.creds.get("app_id") and acct)

    def login_expired(self):
        return (not self.sim) and creds_expired(self.creds)

    async def _supervise(self):
        while not self._shutdown:
            self._wake.clear()
            if self.needs_setup() or self.login_expired():
                # No (or expired) Deriv details: the dashboard still works, nothing connects.
                if self.login_expired() and self.running:
                    self.running = False
                    self.log("ERROR", "Deriv login expired: trading stopped. Reconnect Deriv in Settings.")
                self.connected = False
                self.push_state()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=30)
                except asyncio.TimeoutError:
                    pass
                continue
            try:
                await self.session()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                now = time.time()
                self.log("ERROR", f"connection problem: {type(e).__name__}: {e}")
                self.log("ERROR", "  diag: connected for "
                         f"{now - self._conn_at:.0f}s, last message {now - self._last_msg:.1f}s ago, "
                         f"worst event-loop lag {self._max_lag:.2f}s, "
                         f"close frame received={getattr(e, 'rcvd', None)} sent={getattr(e, 'sent', None)}")
            was = self.connected
            self.connected = False
            self._fails = 0 if was else min(self._fails + 1, 4)
            if self.busy:
                # a contract may be open: its trade task looks it up again after the reconnect
                # (and halts only if it cannot). Nothing new is sent meanwhile.
                if self.running:
                    self.running = False
                    self._resume = True
                self.log("CONN", "connection lost while a trade was in progress: will look the contract up after reconnect")
            elif self.running:
                self.running = False
                self._resume = True
                self.log("CONN", "connection lost: trading stopped, will resume after reconnect")
            if was:
                self.alert("conn", "Connection to Deriv lost, retrying")
            self.push_state()
            try:
                # A reconnect no longer re-sends the 39 startup quotes, so a short wait is safe.
                # Failed attempts back off (5, 10, 20, 40, 60 s). A mode switch wakes it at once.
                await asyncio.wait_for(self._wake.wait(),
                                       timeout=min(RECONNECT_WAIT * 2 ** self._fails, 60))
            except asyncio.TimeoutError:
                pass

    async def heartbeat(self):
        while True:
            t0 = time.monotonic()
            await asyncio.sleep(2)
            lag = time.monotonic() - t0 - 2          # how late the loop woke us: >1s = loop blocked
            self._max_lag = max(self._max_lag, lag)
            if lag > 1:
                self.log("INFO", f"event loop was blocked for {lag:.1f}s")
            self.push_state()

    async def session(self):
        if self.sim:
            self.api = SimApi(self)
        else:
            url = await asyncio.to_thread(get_ws_url, self.mode, self.creds)
            ws = await websockets.connect(url)
            self._conn_at = self._last_msg = time.time()
            self._max_lag = 0.0
            self.api = RealApi(self, ws)
        api = self.api
        reader = asyncio.create_task(api.reader())
        waker = asyncio.create_task(self._wake.wait())
        keeper = asyncio.create_task(self._keepalive(api))
        try:
            await self.startup(api)
            self.connected = True
            self.log("INFO", f"connected: {'SIMULATOR' if self.sim else self.mode.upper()} "
                             f"balance {self.balance} {self.currency}")
            if self._resume:
                self._resume = False
                if not self.halted and not self._shutdown:
                    self.running = True
                    self.log("CONN", "reconnected: trading RESUMED (limits unchanged)")
            self.push_state()
            await asyncio.wait({reader, waker}, return_when=asyncio.FIRST_COMPLETED)
            if reader.done() and not waker.done():
                reader.result()
                raise RuntimeError("connection closed")
        finally:
            for t in (reader, waker, keeper):
                t.cancel()
            await api.close()

    async def _keepalive(self, api):
        """Deriv drops a connection that has sent nothing for about 2 minutes (tested: cuts at
        ~121 s with no client message, none with a ping every 30 s). A ping every 30 s keeps
        it open. A failed ping is ignored: a dead connection is the reader's job to report."""
        while True:
            await asyncio.sleep(KEEPALIVE_SEC)
            try:
                await api.send({"ping": 1})
            except Exception:
                pass

    async def _refresh_quietly(self):
        try:
            await self.refresh_balance()
            self.push_state()
        except Exception:
            pass

    async def refresh_balance(self):
        b = (await self.api.send({"balance": 1}))["balance"]
        if isinstance(b, dict):
            self.balance = b.get("balance")
            self.currency = b.get("currency", self.currency)
        else:
            self.balance = b
        return self.balance

    async def startup(self, api):
        await self.refresh_balance()
        for s_ in SYMBOLS:       # a reconnect leaves a gap: never join old digits to new ones
            self.digits[s_].clear()
            self.hist[s_].clear()
        if not self._verified:
            self.market_status = {s: "pending" for s in SYMBOLS}
        todo = [s for s in SYMBOLS if not self._verified or self.market_status[s] != "ok"]
        self.emit(self.markets_event())

        gate = asyncio.Semaphore(3)      # 13 x 3 quotes at once can hit Deriv's rate limit

        async def check(symbol):     # proposals are quotes only, nothing is bought
          async with gate:
            try:
                for ctype, barrier in (("DIGITOVER", "2"), ("DIGITUNDER", "7"), ("DIGITDIFF", "0")):
                    await api.send({"proposal": 1, "amount": self.cfg["stake"], "basis": "stake",
                                    "contract_type": ctype, "currency": self.currency,
                                    "duration": DURATION_TICKS, "duration_unit": "t",
                                    "underlying_symbol": symbol, "barrier": barrier})
                self.market_status[symbol] = "ok"
            except Exception as e:
                self.market_status[symbol] = "unavailable"
                self.log("INFO", f"{symbol} unavailable for digit contracts: {e}")
        await asyncio.gather(*(check(s) for s in todo))
        self._verified = True
        self.emit(self.markets_event())
        for s in SYMBOLS:
            await api.subscribe(s)

    # -------------------------------------------------------------- ticks
    def on_tick(self, tick):
        symbol = tick["symbol"]
        if symbol not in self.digits:
            return
        if "pip_size" not in tick:
            return self.halt("No pip_size in tick: cannot read the last digit safely")
        pip = int(tick["pip_size"])
        quote = float(tick["quote"])
        digit = int(f"{quote:.{pip}f}"[-1])     # keep trailing zeros: 123.40 -> 0
        epoch = tick.get("epoch") or int(time.time())
        self.pip[symbol] = pip
        self.digits[symbol].append(digit)
        self.hist[symbol].append((epoch, quote))
        self.seq[symbol] += 1
        st = streaks_of(self.digits[symbol])
        self.emit({"type": "tick", "symbol": symbol, "quote": quote, "digit": digit,
                   "epoch": epoch, "pip": pip, "streaks": st})

        d = list(self.digits[symbol])
        rules = self.cfg["rules"]
        for r, key in (("over2", "low"), ("under7", "high")):     # near-fire lines only
            if rules[r]["on"] and st[r] == rules[r]["n"] - 1 and self.is_active(symbol):
                self.log("TICK", f"{symbol:<8} digit {digit}   streak({key}) {st[r]}/{rules[r]['n']}")
        signals = []
        for r in CONTRACTS:
            if rules[r]["on"] and st[r] == rules[r]["n"]:    # "==" so it fires once
                signals.append(r)
        if not signals:
            return
        for r in signals:
            self.emit({"type": "signal", "symbol": symbol, "rule": r})
        if self.recovery_left:
            signals = [r for r in signals if r != "differs"]
        now = time.time()
        if (not signals or not self.running or self.busy or self.halted
                or not self.is_active(symbol) or now < self.paused_until
                or now - self.last_trade[symbol] < self.cfg["cooldown"]):
            return
        rule = signals[0]
        ctype, barrier = CONTRACTS[rule]
        barrier = barrier if barrier is not None else str(digit)
        n = rules[rule]["n"]
        self.log("SIGNAL", f"{symbol:<8} {rule} ({n} in a row: {','.join(map(str, d[-n:]))})")
        self.busy = True
        self.push_state()
        asyncio.create_task(self.trade(symbol, rule, ctype, barrier))

    def is_active(self, symbol):
        return self.cfg["markets"][symbol] and self.market_status[symbol] == "ok"

    # -------------------------------------------------------------- trade
    async def trade(self, symbol, rule, ctype, barrier):
        bought = False
        recovering = self.recovery_left > 0
        stake = round(self.cfg["stake"] * (self.cfg["rec_mult"] if recovering else 1), 2)
        seen, started = self.seq[symbol], time.monotonic()
        try:
            req = {"proposal": 1, "amount": stake, "basis": "stake", "contract_type": ctype,
                   "currency": self.currency, "duration": DURATION_TICKS, "duration_unit": "t",
                   "underlying_symbol": symbol, "barrier": barrier}
            prop = (await self.api.send(req))["proposal"]
            self.log("QUOTE", f"{ctype} barrier {barrier} stake {stake:.2f}")
            if self.seq[symbol] != seen:
                self.stale += 1
                self.log("SKIP", f"{symbol} stale: new tick during quote")
                return
            if not self.running:     # STOP or KILL arrived while quoting: buy nothing
                self.log("SKIP", f"{symbol} order cancelled: bot no longer running")
                return
            bought = True        # from here an error means unknown outcome
            buy = await self.api.send({"buy": prop["id"], "price": stake})
            cid = buy["buy"]["contract_id"]
            start_t = buy["buy"].get("start_time") or buy["buy"].get("purchase_time") or time.time()
            latency = round((time.monotonic() - started) * 1000)
            self.delays.append(latency)
            late = self.seq[symbol] - seen
            self.last_trade[symbol] = time.time()
            entry_e, entry_q = (self.hist[symbol][-1] if self.hist[symbol] else (time.time(), 0))
            self.log("BUY", f"contract {cid}  latency {latency}ms")
            self.position = {"symbol": symbol, "rule": rule, "contract": ctype,
                             "barrier": barrier, "stake": stake, "recovery": recovering,
                             "started": time.time(), "est_s": TICK_INTERVAL[symbol] + 1,
                             "contract_id": cid}
            self.push_state()
            deadline = time.monotonic() + 30
            while True:
                if time.monotonic() > deadline:
                    return self.halt(f"Contract {cid} unsettled after 30s: check Deriv", "unknown")
                await asyncio.sleep(1)
                api = self.api
                try:
                    c = (await api.send({"proposal_open_contract": 1,
                                         "contract_id": cid}))["proposal_open_contract"]
                except RuntimeError:
                    raise            # Deriv answered with an error: handled below, as before
                except Exception as ex:      # connection trouble (timeout / closed socket)
                    self.log("CONN", f"connection lost with contract {cid} open "
                                     f"({type(ex).__name__}): waiting to look it up again")
                    if not await self._wait_reconnect(api, 120):
                        return self.halt(f"Contract {cid} outcome unknown, no reconnect within "
                                         "120s: check the Deriv statement", "unknown")
                    self.log("CONN", f"reconnected: looking up contract {cid}")
                    deadline = time.monotonic() + 30
                    continue
                if c.get("is_sold"):
                    profit = float(c["profit"])
                    exit_e, exit_q, src = self.exit_tick(symbol, c, start_t)
                    self.check_settlement(symbol, ctype, barrier, profit, c, exit_q, src)
                    self.settle(symbol, rule, ctype, barrier, cid, stake, profit, latency,
                                late, recovering, entry_e, entry_q, exit_e, exit_q)
                    break
            if not self.halted:
                if self.n_trades >= self.cfg["max_trades"]:
                    self.halt("Max trades per session reached")
                else:
                    nxt = self.cfg["stake"] * (self.cfg["rec_mult"] if self.recovery_left else 1)
                    if self.pnl - nxt < -self.cfg["loss_limit"]:
                        self.halt("Session loss limit reached")
        except Exception as e:
            if bought:
                self.halt(f"Outcome unknown, check the Deriv statement: {e}", "unknown")
            else:
                self.log("ERROR", f"proposal failed: {e}")
        finally:
            self.busy = False
            asyncio.create_task(self._refresh_quietly())   # after busy clears: never blocks a signal
            self.position = None
            if self.cfg_pending:
                pend, self.cfg_pending = self.cfg_pending, {}
                self._apply(pend)
            self.push_state()
            self.emit({"type": "stats", "stats": self.stats()})

    async def _wait_reconnect(self, old_api, timeout):
        """True once a NEW connection is up and ready (startup finished), False on timeout."""
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.connected and self.api is not old_api:
                return True
            await asyncio.sleep(0.5)
        return False

    def exit_tick(self, symbol, c, start_t):
        """The tick the contract settled on. Deriv's poc often omits exit_tick for a sold
        1-tick contract, and the latest tick at poll time is NOT the settlement tick, so
        fall back to the first tick of our own stream after the contract started."""
        for qk, tk in (("exit_tick", "exit_tick_time"), ("sell_spot", "sell_spot_time")):
            if c.get(qk) is not None:
                return (c.get(tk) or time.time(), float(c[qk]), "deriv")
        for e, q in self.hist[symbol]:
            if e > start_t:
                return e, q, "stream"
        return None, 0.0, "none"

    def check_settlement(self, symbol, ctype, barrier, profit, c, exit_q, src):
        """Cross-check Deriv's verdict with our own reading of the exit digit."""
        if src == "none":
            return self.log("INFO", f"settlement check skipped: no exit tick. poc keys: {sorted(c)}")
        pip, b = self.pip[symbol], int(barrier)
        d = int(f"{exit_q:.{pip}f}"[-1])
        ours = {"DIGITOVER": d > b, "DIGITUNDER": d < b, "DIGITDIFF": d != b}[ctype]
        if ours == (profit > 0):
            self.log("INFO", f"settlement check ok ({src} tick): exit digit {d} vs barrier {barrier}")
        elif src == "deriv":
            self.log("ERROR", f"settlement MISMATCH: Deriv exit digit {d} vs barrier {barrier} "
                              f"but paid {profit:+.2f}: check the digit reading")
        else:
            self.log("INFO", f"stream tick digit {d} disagrees with Deriv's result for barrier {barrier}: "
                             f"tick alignment is approximate. poc keys: {sorted(c)}")

    def settle(self, symbol, rule, ctype, barrier, cid, stake, profit, latency, late,
               recovering, entry_e, entry_q, exit_e, exit_q):
        self.pnl += profit
        self.n_trades += 1
        win = profit > 0
        self.wins += win
        self.losses += not win
        self.peak = max(self.peak, self.pnl)
        self.max_dd = max(self.max_dd, self.peak - self.pnl)
        self.best = profit if self.best is None else max(self.best, profit)
        self.worst = profit if self.worst is None else min(self.worst, profit)
        pr = self.per_rule[rule]
        pr["trades"] += 1
        pr["wins"] += win
        pr["pnl"] = round(pr["pnl"] + profit, 2)
        was_recovering = recovering
        if recovering:
            self.recovery_left -= 1
        elif profit < 0:
            self.recovery_left = self.cfg["rec_rounds"]
        trade = {"id": cid, "symbol": symbol, "rule": rule, "contract": ctype,
                 "barrier": barrier, "stake": stake, "profit": profit, "win": win,
                 "recovery": was_recovering, "entry_epoch": entry_e, "entry_quote": entry_q,
                 "exit_epoch": exit_e, "exit_quote": exit_q, "closed": time.time()}
        self.trades.append(trade)
        self.write_trade([time.strftime("%F %T"), symbol, rule, barrier, cid, stake,
                          profit, latency, late])
        self.emit({"type": "trade", "trade": trade})
        self.log("WIN" if win else "LOSS",
                 f"{profit:+.2f}  session {self.pnl:+.2f}  trades {self.n_trades}")
        if profit < 0 and self.cfg["loss_pause"]:
            self.paused_until = time.time() + self.cfg["loss_pause"]
            self.log("PAUSE", f"loss pause {self.cfg['loss_pause']}s")
        if profit < 0 and not was_recovering and self.cfg["rec_rounds"]:
            self.log("RECOVER", f"next {self.cfg['rec_rounds']} trades Over/Under only "
                                f"stake {self.cfg['stake'] * self.cfg['rec_mult']:.2f}")


class RealApi:
    def __init__(self, eng, ws):
        self.e, self.ws = eng, ws

    async def send(self, payload):
        e = self.e
        e.req_id += 1
        rid = payload["req_id"] = e.req_id
        fut = asyncio.get_running_loop().create_future()
        e.pending[rid] = fut
        t0 = time.monotonic()
        try:
            await self.ws.send(json.dumps(payload))
            resp = await asyncio.wait_for(fut, timeout=15)
        finally:
            e.pending.pop(rid, None)
        e.rtt_ms = round((time.monotonic() - t0) * 1000)
        if "error" in resp:
            err = resp["error"]
            raise RuntimeError(err.get("message", err) if isinstance(err, dict) else err)
        return resp

    async def history(self, symbol, count):
        base = {"end": "latest", "count": count, "style": "ticks"}
        try:
            r = await self.send({"ticks_history": symbol, **base})
        except RuntimeError:       # the newer API may name the field differently (see backtest.py)
            r = await self.send({"ticks_history": 1, "underlying_symbol": symbol, **base})
        h = r["history"]
        pip = r.get("pip_size")
        if pip is None:
            pip = max((len(str(x).split(".")[1]) if "." in str(x) else 0) for x in h["prices"])
        return {"times": h["times"], "prices": h["prices"], "pip": int(pip)}

    async def subscribe(self, symbol):
        self.e.req_id += 1
        await self.ws.send(json.dumps({"ticks": symbol, "subscribe": 1, "req_id": self.e.req_id}))

    async def reader(self):
        e = self.e
        async for raw in self.ws:
            e._last_msg = time.time()
            msg = json.loads(raw)
            if msg.get("msg_type") == "tick":
                if "error" in msg:
                    e.halt(f"Tick error: {msg['error']}")
                    return
                e.on_tick(msg["tick"])
            else:
                fut = e.pending.get(msg.get("req_id"))
                if fut and not fut.done():
                    fut.set_result(msg)

    async def close(self):
        await self.ws.close()


class SimApi:
    """Offline stand-in for Deriv: independent uniform digits, fake quotes, fair-odds payouts
    less 5%. Lets you try the UI without an account. Never touches the network. Its P/L says
    nothing about the strategy: it only exercises the UI and the order flow."""

    def __init__(self, eng):
        self.e = eng
        if not hasattr(eng, "_sim_store"):      # survives reconnects, like contracts on a real account
            eng._sim_store = {"props": {}, "contracts": {}, "cid": 8800}
        self.store = eng._sim_store
        self.props, self.contracts = self.store["props"], self.store["contracts"]
        self.tasks = []
        self.price = {s: random.uniform(900, 1100) for s in SYMBOLS}
        self.pending_sub = []

    async def send(self, p):
        e = self.e
        t0 = time.monotonic()
        await asyncio.sleep(random.uniform(0.08, 0.25) / max(e.sim_speed, 0.2))
        e.rtt_ms = round((time.monotonic() - t0) * 1000 * max(e.sim_speed, 0.2))
        if "ping" in p:
            return {"ping": "pong"}
        if "balance" in p:
            return {"balance": {"balance": round(10000 + e.pnl, 2), "currency": "USD"}}
        if "proposal" in p:
            if p["underlying_symbol"] in SIM_UNAVAILABLE:
                raise RuntimeError("Contract type not offered on this market (simulated)")
            pid = f"sim{len(self.props)}"
            self.props[pid] = p
            return {"proposal": {"id": pid, "ask_price": p["amount"]}}
        if "buy" in p:
            self.store["cid"] += 1
            cid = self.store["cid"]
            pr = self.props[p["buy"]]
            self.contracts[cid] = (pr, e.seq[pr["underlying_symbol"]])
            return {"buy": {"contract_id": cid}}
        if "proposal_open_contract" in p:
            pr, seq0 = self.contracts[p["contract_id"]]
            s = pr["underlying_symbol"]
            if e.seq[s] <= seq0:
                return {"proposal_open_contract": {"is_sold": 0}}
            # settle on the first tick AFTER the buy, like a real 1-tick contract
            k = min(e.seq[s] - seq0, len(e.digits[s]))
            if k <= 0:
                return {"proposal_open_contract": {"is_sold": 0}}
            d = e.digits[s][-k]
            b = pr["barrier"]
            ct = pr["contract_type"]
            win = ((ct == "DIGITOVER" and d > int(b)) or (ct == "DIGITUNDER" and d < int(b))
                   or (ct == "DIGITDIFF" and d != int(b)))
            prob = 0.9 if ct == "DIGITDIFF" else 0.7
            profit = round(pr["amount"] * (0.95 / prob - 1), 2) if win else -pr["amount"]
            ep, q = e.hist[s][-min(k, len(e.hist[s]))]
            return {"proposal_open_contract": {"is_sold": 1, "profit": profit,
                                               "exit_tick": q, "exit_tick_time": ep}}
        raise RuntimeError("unsupported simulated request")

    async def history(self, symbol, count):
        step, now = TICK_INTERVAL[symbol], int(time.time())
        return {"times": [now - (count - i) * step for i in range(count)],
                "prices": [round(1000 + random.gauss(0, 3), 2) for _ in range(count)], "pip": 2}

    async def subscribe(self, symbol):
        self.tasks.append(asyncio.create_task(self.feed(symbol)))

    async def feed(self, s):
        e = self.e
        scale = 0.02
        await asyncio.sleep(random.random())
        while True:
            await asyncio.sleep(TICK_INTERVAL[s] / e.sim_speed)
            self.price[s] += random.gauss(0, scale * self.price[s] / 10)
            d = random.randint(0, 9)      # independent, uniform digits (like the real indices)
            q = int(self.price[s] * 10) / 10 + d / 100
            e.on_tick({"symbol": s, "quote": q, "pip_size": 2, "epoch": int(time.time())})

    async def reader(self):
        await asyncio.Event().wait()

    async def close(self):
        for t in self.tasks:
            t.cancel()
