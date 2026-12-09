"""
Deriv DEMO digit bot: Over 2 / Under 7, Differs, Even / Odd.
Markets: Volatility 10, 25, 50, 75, 100 (NOT the 1s versions).

    pip install websockets requests python-dotenv
    .env: DERIV_APP_ID, DERIV_PAT, DERIV_ACCOUNT_ID (demo account)

    python deriv_digit_demo_bot.py
"""
import asyncio
import json
import os
import time
from collections import deque
from urllib.parse import urlparse

import requests
import websockets
from dotenv import load_dotenv

SYMBOLS = ["R_10", "R_25", "R_50", "R_75", "R_100"]
STAKE = 1.0
DURATION_TICKS = 1

OU_STREAK = 7           # 0/1/2 (Over 2) or 7/8/9 (Under 7) in a row
DIFF_STREAK = 4         # same digit in a row
PARITY_STREAK = 10      # same parity in a row

COOLDOWN_SEC = 10
MAX_TRADES = 50
MAX_SESSION_LOSS = 10.0
API_BASE = "https://api.derivws.com"


def get_demo_ws_url() -> str:
    account = os.environ["DERIV_ACCOUNT_ID"]
    r = requests.post(
        f"{API_BASE}/trading/v1/options/accounts/{account}/otp",
        headers={"Authorization": f"Bearer {os.environ['DERIV_PAT']}",
                 "Deriv-App-ID": os.environ["DERIV_APP_ID"]},
        timeout=15,
    )
    r.raise_for_status()
    body = r.json()
    url = body.get("url") or body.get("data", {}).get("url")
    if not url or not urlparse(url).path.rstrip("/").endswith("/demo"):
        raise RuntimeError("Refusing to run: no DEMO WebSocket URL.")
    return url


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
    if streak(d, lambda x: x % 2) == PARITY_STREAK:
        contract = "DIGITODD" if last % 2 == 0 else "DIGITEVEN"
        out.append(("parity", contract, None))
    return out


class Bot:
    def __init__(self, ws):
        self.ws = ws
        self.digits = {s: deque(maxlen=20) for s in SYMBOLS}
        self.pending = {}
        self.req_id = 0
        self.busy = False        # only one open trade at a time
        self.last_trade = 0.0
        self.trades = 0
        self.pnl = 0.0
        self.task = None
        self.stop = asyncio.Event()
        self.reason = ""

    def halt(self, reason):
        self.reason = reason
        self.stop.set()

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

    def on_tick(self, tick):
        symbol = tick["symbol"]
        if "pip_size" not in tick:
            return self.halt("No pip_size, cannot read last digit safely.")
        # Format to pip_size so trailing zeros are kept (123.40 -> digit 0)
        digit = int(f"{float(tick['quote']):.{int(tick['pip_size'])}f}"[-1])
        self.digits[symbol].append(digit)

        signals = find_signals(self.digits[symbol])
        if (not signals or self.busy or self.stop.is_set()
                or time.time() - self.last_trade < COOLDOWN_SEC):
            return
        rule, contract, barrier = signals[0]
        self.busy = True
        self.task = asyncio.create_task(self.trade(symbol, rule, contract, barrier))

    async def trade(self, symbol, rule, contract, barrier):
        bought = False
        try:
            request = {
                "proposal": 1, "amount": STAKE, "basis": "stake",
                "contract_type": contract, "currency": "USD",
                "duration": DURATION_TICKS, "duration_unit": "t",
                "underlying_symbol": symbol,
            }
            if barrier is not None:
                request["barrier"] = barrier
            prop = (await self.send(request))["proposal"]

            bought = True        # from here, an error means unknown outcome
            buy = await self.send({"buy": prop["id"], "price": STAKE})
            cid = buy["buy"]["contract_id"]
            self.last_trade = time.time()
            self.trades += 1
            # Clear so the same digits cannot trigger another trade
            self.digits[symbol].clear()
            print(f"[{time.strftime('%X')}] {symbol} {rule} {contract} "
                  f"{barrier or ''} contract {cid}")

            for _ in range(30):
                await asyncio.sleep(1)
                r = await self.send({"proposal_open_contract": 1,
                                     "contract_id": cid})
                c = r["proposal_open_contract"]
                if c.get("is_sold"):
                    profit = float(c["profit"])
                    self.pnl += profit
                    print(f"  settled {profit:+.2f} | P/L {self.pnl:+.2f} "
                          f"| trades {self.trades}")
                    break
            else:
                return self.halt(f"Contract {cid} unsettled. Check Deriv.")

            if self.trades >= MAX_TRADES:
                self.halt("Max trades reached.")
            elif self.pnl - STAKE < -MAX_SESSION_LOSS:
                self.halt("Session loss limit reached.")
        except Exception as e:
            if bought:
                self.halt(f"Outcome unknown, check Deriv statement: {e}")
            else:
                print("Proposal failed:", e)
        finally:
            self.busy = False


async def main():
    load_dotenv()
    async with websockets.connect(get_demo_ws_url()) as ws:
        bot = Bot(ws)
        reader = asyncio.create_task(bot.reader())
        print("Demo balance:", (await bot.send({"balance": 1}))["balance"])
        for symbol in SYMBOLS:
            bot.req_id += 1
            await ws.send(json.dumps(
                {"ticks": symbol, "subscribe": 1, "req_id": bot.req_id}))

        stopper = asyncio.create_task(bot.stop.wait())
        await asyncio.wait({reader, stopper}, return_when=asyncio.FIRST_COMPLETED)
        if reader.done():
            reader.result()      # surface any crash
        print("Stopped:", bot.reason or "connection closed")
        reader.cancel()
        stopper.cancel()


if __name__ == "__main__":
    asyncio.run(main())