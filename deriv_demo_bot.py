"""
Deriv DEMO trading bot (Options, WebSocket).
Flow: PAT -> REST OTP -> authenticated demo WebSocket -> ticks -> signal
      -> proposal -> buy BY PROPOSAL ID -> track contract -> log result.

Setup:
    pip install websockets requests python-dotenv
    .env file:
        DERIV_APP_ID=your_app_id
        DERIV_PAT=your_personal_access_token      # scopes: trade (+ account_manage)
        DERIV_ACCOUNT_ID=your_DEMO_account_id

Run:  python deriv_demo_bot.py
"""
import asyncio
import json
import os
import time
from collections import deque

import requests
import websockets
from dotenv import load_dotenv

load_dotenv()

APP_ID = os.environ["DERIV_APP_ID"]
PAT = os.environ["DERIV_PAT"]
ACCOUNT_ID = os.environ["DERIV_ACCOUNT_ID"]
API_BASE = "https://api.derivws.com"

# ---------- Config ----------
SYMBOL = "R_100"           # synthetic index, 24/7
STAKE = 1.0                # USD per trade (demo)
DURATION_TICKS = 5
FAST, SLOW = 5, 20         # SMA periods
COOLDOWN_SEC = 30          # min seconds between trades
MAX_TRADES = 50            # hard stop per session
MAX_SESSION_LOSS = 10.0    # stop if cumulative P/L <= -this
# ----------------------------


def get_demo_ws_url() -> str:
    """Exchange PAT for a one-time-password WebSocket URL (demo)."""
    r = requests.post(
        f"{API_BASE}/trading/v1/options/accounts/{ACCOUNT_ID}/otp",
        headers={"Authorization": f"Bearer {PAT}", "Deriv-App-ID": APP_ID},
        timeout=15,
    )
    r.raise_for_status()
    body = r.json()
    url = body.get("url") or body.get("data", {}).get("url")
    if not url:
        raise RuntimeError(f"No WebSocket URL in OTP response: {body}")
    if "/demo" not in url:
        raise RuntimeError("Refusing to run: URL is not a DEMO endpoint.")
    return url


def sma(values, n):
    return sum(list(values)[-n:]) / n


class Bot:
    def __init__(self, ws):
        self.ws = ws
        self.prices = deque(maxlen=200)
        self.prev_diff = None
        self.last_trade = 0.0
        self.trades = 0
        self.pnl = 0.0
        self.pending = {}      # req_id -> asyncio.Future
        self.req_id = 0

    async def send(self, payload: dict):
        """Send a request and await its response (matched by req_id)."""
        self.req_id += 1
        payload["req_id"] = self.req_id
        fut = asyncio.get_event_loop().create_future()
        self.pending[self.req_id] = fut
        await self.ws.send(json.dumps(payload))
        resp = await asyncio.wait_for(fut, timeout=15)
        if "error" in resp:
            raise RuntimeError(resp["error"])
        return resp

    async def reader(self):
        async for raw in self.ws:
            msg = json.loads(raw)
            rid = msg.get("req_id")
            # Streaming ticks come back with the same req_id; route by type.
            if msg.get("msg_type") == "tick":
                await self.on_tick(float(msg["tick"]["quote"]))
            elif rid in self.pending and not self.pending[rid].done():
                self.pending[rid].set_result(msg)

    async def on_tick(self, price: float):
        self.prices.append(price)
        if len(self.prices) < SLOW + 1:
            return
        diff = sma(self.prices, FAST) - sma(self.prices, SLOW)
        signal = None
        if self.prev_diff is not None:
            if self.prev_diff <= 0 < diff:
                signal = "CALL"   # fast crossed above slow
            elif self.prev_diff >= 0 > diff:
                signal = "PUT"    # fast crossed below slow
        self.prev_diff = diff
        if signal:
            asyncio.create_task(self.trade(signal))

    async def trade(self, side: str):
        now = time.time()
        if now - self.last_trade < COOLDOWN_SEC:
            return
        if self.trades >= MAX_TRADES or self.pnl <= -MAX_SESSION_LOSS:
            print("Risk limit hit - stopping.")
            os._exit(0)
        self.last_trade = now
        self.trades += 1
        try:
            # 1. Fresh quote
            prop = await self.send({
                "proposal": 1,
                "amount": STAKE,
                "basis": "stake",
                "contract_type": side,
                "currency": "USD",
                "duration": DURATION_TICKS,
                "duration_unit": "t",
                "underlying_symbol": SYMBOL,   # verify field name vs current docs
            })
            p = prop["proposal"]
            # 2. Buy by proposal ID (can't be double-bought), with max price
            buy = await self.send({"buy": p["id"], "price": STAKE})
            cid = buy["buy"]["contract_id"]
            print(f"[{time.strftime('%X')}] {side} bought, contract {cid}")
            # 3. Track to settlement
            asyncio.create_task(self.track(cid))
        except Exception as e:
            print("Trade failed:", e)

    async def track(self, contract_id):
        for _ in range(60):
            await asyncio.sleep(2)
            r = await self.send({"proposal_open_contract": 1,
                                 "contract_id": contract_id})
            c = r["proposal_open_contract"]
            if c.get("is_sold"):
                profit = float(c["profit"])
                self.pnl += profit
                print(f"  contract {contract_id} settled: {profit:+.2f} "
                      f"| session P/L {self.pnl:+.2f} | trades {self.trades}")
                return


async def main():
    url = get_demo_ws_url()
    async with websockets.connect(url) as ws:
        bot = Bot(ws)
        reader = asyncio.create_task(bot.reader())
        bal = await bot.send({"balance": 1})
        print("Connected. Demo balance:", bal.get("balance"))
        # Subscribe to live ticks
        await ws.send(json.dumps({"ticks": SYMBOL, "subscribe": 1}))
        await reader


if __name__ == "__main__":
    asyncio.run(main())