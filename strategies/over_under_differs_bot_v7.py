"""
Deriv digit bot: Over 2 / Under 7 and Differs (v6: choose demo or real at launch).

    pip install websockets requests python-dotenv
    .env: DERIV_APP_ID, DERIV_PAT,
          DERIV_ACCOUNT_ID_DEMO   (used in demo mode)
          DERIV_ACCOUNT_ID        (used in real mode; DERIV_ACCOUNT_ID_REAL
                                   also works and takes priority)

    python deriv_over_under_differs_v6_bot.py            # asks demo or real
    python deriv_over_under_differs_v6_bot.py --mode demo
    python deriv_over_under_differs_v6_bot.py --mode real

Live tick display (off by default; ticks are still saved to ticks.csv):
    --show                       print the live tick feed
    --watch R_100,1HZ100V        with --show, only print these markets
"""
import argparse
import asyncio
import csv
import json
import os
import time
from collections import deque
from urllib.parse import urlparse

import requests
import websockets
from dotenv import load_dotenv

MODE = None             # "demo" or "real", chosen when the script starts
SYMBOLS = [
    # Volatility (1s)
    "1HZ100V", "1HZ90V", "1HZ75V", "1HZ50V",
    "1HZ30V", "1HZ25V", "1HZ15V", "1HZ10V",
    # Volatility (2s ticks)
    "R_100", "R_75", "R_50", "R_25", "R_10",
]
STAKE = 0.35
DURATION_TICKS = 1
RECOVERY_STAKE = STAKE * 2
RECOVERY_ROUNDS = 2     # Over/Under only, after a loss

OU_STREAK = 6           # 0/1/2 (Over 2) or 7/8/9 (Under 7) in a row
DIFF_STREAK = 4         # same digit in a row

COOLDOWN_SEC = 10       # per market
LOSS_PAUSE_SEC = 60     # all markets pause after a loss
LOG_FILE = None         # trades_demo.csv or trades_real.csv
MAX_TRADES = 50
MAX_SESSION_LOSS = 10.0
API_BASE = "https://api.derivws.com"

SHOW_TICKS = False      # live tick feed on the terminal (--show turns it on)
WATCH = set()           # empty = show every market (--watch to filter)
TRAIL_LEN = 12          # how many recent digits to show on each tick line
TICKS_FILE = "ticks.csv"
TICKS_SAVE_AFTER = 1000  # save the first N ticks (all markets combined) once


def get_ws_url() -> str:
    if MODE == "demo":
        account = os.environ.get("DERIV_ACCOUNT_ID_DEMO")
    else:
        account = (os.environ.get("DERIV_ACCOUNT_ID_REAL")
                   or os.environ.get("DERIV_ACCOUNT_ID"))
    if not account:
        raise RuntimeError(f"No account ID set for {MODE} mode. See .env notes at the top.")
    r = requests.post(
        f"{API_BASE}/trading/v1/options/accounts/{account}/otp",
        headers={"Authorization": f"Bearer {os.environ['DERIV_PAT']}",
                 "Deriv-App-ID": os.environ["DERIV_APP_ID"]},
        timeout=15,
    )
    r.raise_for_status()
    body = r.json()
    url = body.get("url") or body.get("data", {}).get("url")
    if not url or not urlparse(url).path.rstrip("/").endswith("/" + MODE):
        raise RuntimeError(
            f"Refusing to run: account ID does not give a {MODE.upper()} "
            "WebSocket URL. Check DERIV_ACCOUNT_ID and MODE.")
    return url


def choose_mode() -> str:
    """Parse command-line options. Returns the mode; sets the tick-display globals."""
    global SHOW_TICKS, WATCH
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["demo", "real"])
    parser.add_argument("--show", action="store_true",
                        help="print the live tick feed")
    parser.add_argument("--watch", default="",
                        help="comma-separated markets to show ticks for, e.g. R_100,1HZ100V")
    args = parser.parse_args()

    SHOW_TICKS = args.show
    WATCH = {s.strip().upper() for s in args.watch.split(",") if s.strip()}
    unknown = WATCH - set(SYMBOLS)
    if unknown:
        print("Warning: not in SYMBOLS, will never show:", ", ".join(sorted(unknown)))

    mode = args.mode
    while not mode:
        answer = input("Trade on (d)emo or (r)eal account? ").strip().lower()
        mode = {"d": "demo", "demo": "demo", "r": "real", "real": "real"}.get(answer)
    return mode


def streak(digits, key):
    """Length of the run at the end of digits sharing the same key."""
    n = 0
    for d in reversed(digits):
        if key(d) != key(digits[-1]):
            break
        n += 1
    return n


def find_signals(digits):
    """Return [(rule, contract_type, barrier)] triggered by the latest digit."""
    d = list(digits)
    last = d[-1]
    out = []

    if last <= 2 and streak(d, lambda x: x <= 2) == OU_STREAK:
        out.append(("over2", "DIGITOVER", "2"))
    if last >= 7 and streak(d, lambda x: x >= 7) == OU_STREAK:
        out.append(("under7", "DIGITUNDER", "7"))

    # "==" so each streak fires once, not on every extra tick
    if streak(d, lambda x: x) == DIFF_STREAK:
        out.append(("differs", "DIGITDIFF", str(last)))
    return out


class Bot:
    def __init__(self, ws):
        self.ws = ws
        self.digits = {s: deque(maxlen=20) for s in SYMBOLS}
        self.pending = {}
        self.req_id = 0
        self.busy = False        # only one open trade at a time
        self.last_trade = {s: 0.0 for s in SYMBOLS}
        self.paused_until = 0.0
        self.recovery_left = 0
        self.seq = {s: 0 for s in SYMBOLS}   # ticks seen per market
        self.trades = 0
        self.pnl = 0.0
        self.task = None
        self.stop = asyncio.Event()
        self.reason = ""
        self.tick_rows = []      # buffered ticks until they are saved
        self.ticks_saved = False

    def save_ticks(self):
        """Write the buffered ticks to ticks.csv (called once)."""
        try:
            with open(TICKS_FILE, "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["time", "symbol", "quote", "digit", "signals"])
                w.writerows(self.tick_rows)
            print(f"Saved {len(self.tick_rows)} ticks to {TICKS_FILE}")
        except OSError as e:      # e.g. file open in Excel
            print(f"Could not save {TICKS_FILE}: {e}. Will retry on the next tick.")
            return
        self.ticks_saved = True
        self.tick_rows = []       # free the buffer
        self.halt(f"Reached {TICKS_SAVE_AFTER} ticks, saved to {TICKS_FILE}.")

    def halt(self, reason):
        self.reason = reason
        self.stop.set()

    def log(self, row):
        try:
            new = not os.path.exists(LOG_FILE)
            with open(LOG_FILE, "a", newline="") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(["time", "symbol", "rule", "barrier", "contract",
                                "stake", "profit", "latency_ms", "ticks_late"])
                w.writerow(row)
        except OSError as e:      # e.g. file open in Excel
            print("Log failed:", e, row)

    async def send(self, payload):
        self.req_id += 1
        rid = payload["req_id"] = self.req_id
        fut = asyncio.get_running_loop().create_future()
        self.pending[rid] = fut
        try:
            await self.ws.send(json.dumps(payload))
            resp = await asyncio.wait_for(fut, timeout=15)
        finally:
            self.pending.pop(rid, None)
        if "error" in resp:
            raise RuntimeError(resp["error"])
        return resp

    async def reader(self):
        async for raw in self.ws:
            msg = json.loads(raw)
            fut = self.pending.get(msg.get("req_id"))
            if msg.get("msg_type") == "tick":
                if "error" in msg:
                    return self.halt(f"Tick error: {msg['error']}")
                self.on_tick(msg["tick"])
            elif fut and not fut.done():
                fut.set_result(msg)

    def show_tick(self, symbol, quote, digit, signals):
        """Print one live tick line, e.g.
        12:48:03 1HZ100V     1234.56  digit 6  ..3 1 0 0 2 6  << over2
        """
        if not SHOW_TICKS or (WATCH and symbol not in WATCH):
            return
        trail = " ".join(str(d) for d in list(self.digits[symbol])[-TRAIL_LEN:])
        flag = "  << " + ",".join(s[0] for s in signals) if signals else ""
        print(f"{time.strftime('%X')} {symbol:<8} {quote:>10}  "
              f"digit {digit}  .. {trail}{flag}")

    def on_tick(self, tick):
        symbol = tick["symbol"]
        if "pip_size" not in tick:
            return self.halt("No pip_size, cannot read last digit safely.")
        # Format to pip_size so trailing zeros are kept (123.40 -> digit 0)
        quote = f"{float(tick['quote']):.{int(tick['pip_size'])}f}"
        digit = int(quote[-1])
        self.digits[symbol].append(digit)
        self.seq[symbol] += 1

        signals = find_signals(self.digits[symbol])
        self.show_tick(symbol, quote, digit, signals)
        if not self.ticks_saved:     # record every tick, even if hidden by --quiet/--watch
            self.tick_rows.append([time.strftime("%F %T"), symbol, quote, digit,
                                   ",".join(s[0] for s in signals)])
            if len(self.tick_rows) >= TICKS_SAVE_AFTER:
                self.save_ticks()
        if self.recovery_left:       # ignore Differs while recovering
            signals = [x for x in signals if x[0] in ("over2", "under7")]
        if (not signals or self.busy or self.stop.is_set()
                or time.time() < self.paused_until
                or time.time() - self.last_trade[symbol] < COOLDOWN_SEC):
            return
        rule, contract, barrier = signals[0]
        self.busy = True
        self.task = asyncio.create_task(self.trade(symbol, rule, contract, barrier))

    async def trade(self, symbol, rule, contract, barrier):
        bought = False
        recovering = self.recovery_left > 0
        stake = RECOVERY_STAKE if recovering else STAKE
        seen, started = self.seq[symbol], time.monotonic()
        try:
            request = {
                "proposal": 1, "amount": stake, "basis": "stake",
                "contract_type": contract, "currency": "USD",
                "duration": DURATION_TICKS, "duration_unit": "t",
                "underlying_symbol": symbol,
            }
            if barrier is not None:
                request["barrier"] = barrier
            prop = (await self.send(request))["proposal"]

            if self.seq[symbol] != seen:
                print(f"Skipped stale {rule} on {symbol}: new tick arrived")
                return

            bought = True        # from here, an error means unknown outcome
            buy = await self.send({"buy": prop["id"], "price": stake})
            cid = buy["buy"]["contract_id"]
            latency_ms = round((time.monotonic() - started) * 1000)
            ticks_late = self.seq[symbol] - seen   # ticks seen during buy
            self.last_trade[symbol] = time.time()
            self.trades += 1
            print(f"[{time.strftime('%X')}] {symbol} {rule} {contract} "
                  f"{barrier or ''} stake {stake:.2f} contract {cid}")

            for _ in range(30):
                await asyncio.sleep(1)
                r = await self.send({"proposal_open_contract": 1,
                                     "contract_id": cid})
                c = r["proposal_open_contract"]
                if c.get("is_sold"):
                    profit = float(c["profit"])
                    self.pnl += profit
                    if recovering:        # never doubles again or restarts
                        self.recovery_left -= 1
                    elif profit < 0:
                        self.recovery_left = RECOVERY_ROUNDS
                    if profit < 0:
                        self.paused_until = time.time() + LOSS_PAUSE_SEC
                    self.log([time.strftime("%F %T"), symbol, rule, barrier,
                              cid, stake, profit, latency_ms, ticks_late])
                    print(f"  settled {profit:+.2f} | P/L {self.pnl:+.2f} "
                          f"| trades {self.trades}")
                    break
            else:
                return self.halt(f"Contract {cid} unsettled. Check Deriv.")

            if self.trades >= MAX_TRADES:
                self.halt("Max trades reached.")
            elif (self.pnl - (RECOVERY_STAKE if self.recovery_left else STAKE)
                    < -MAX_SESSION_LOSS):
                self.halt("Session loss limit reached.")
        except Exception as e:
            if bought:
                self.halt(f"Outcome unknown, check Deriv statement: {e}")
            else:
                print("Proposal failed:", e)
        finally:
            self.busy = False


async def main():
    global MODE, LOG_FILE
    load_dotenv()
    MODE = choose_mode()
    LOG_FILE = f"trades_{MODE}.csv"
    print(f"Mode: {MODE.upper()}")
    if MODE == "real":
        print(f"REAL MONEY: stake {STAKE}, recovery stake {RECOVERY_STAKE}, "
              f"loss limit {MAX_SESSION_LOSS}, max trades {MAX_TRADES}.")
        if input("Type TRADE REAL to continue: ").strip() != "TRADE REAL":
            print("Cancelled.")
            return
    async with websockets.connect(get_ws_url()) as ws:
        bot = Bot(ws)
        reader = asyncio.create_task(bot.reader())
        print(f"{MODE.capitalize()} balance:", (await bot.send({"balance": 1}))["balance"])
        # Drop any market that cannot offer all the digit contracts we use.
        # Proposals are quotes only, nothing is bought.
        for symbol in list(SYMBOLS):
            try:
                for ctype, barrier in (("DIGITOVER", "2"), ("DIGITUNDER", "7"),
                                       ("DIGITDIFF", "0")):
                    await bot.send({
                        "proposal": 1, "amount": STAKE, "basis": "stake",
                        "contract_type": ctype, "currency": "USD",
                        "duration": DURATION_TICKS, "duration_unit": "t",
                        "underlying_symbol": symbol, "barrier": barrier})
            except Exception as e:
                print(f"Skipping {symbol}: {e}")
                SYMBOLS.remove(symbol)
        if not SYMBOLS:
            reader.cancel()
            return print("No usable markets.")
        print("Trading:", ", ".join(SYMBOLS))
        for symbol in SYMBOLS:
            bot.req_id += 1
            await ws.send(json.dumps(
                {"ticks": symbol, "subscribe": 1, "req_id": bot.req_id}))

        stopper = asyncio.create_task(bot.stop.wait())
        await asyncio.wait({reader, stopper}, return_when=asyncio.FIRST_COMPLETED)
        if reader.done():
            reader.result()      # surface any crash
        elif bot.task and not bot.task.done():
            print("Waiting for the open trade to settle...")
            await bot.task       # reader keeps running so it can settle
        print("Stopped:", bot.reason or "connection closed")
        reader.cancel()
        stopper.cancel()


if __name__ == "__main__":
    asyncio.run(main())