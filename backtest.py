"""
Backtest the SMA-crossover signal on Deriv tick data (no auth needed).

Usage:
    python backtest.py fetch  R_100 50000    # download ~50k ticks to ticks_R_100.csv
    python backtest.py record R_100 3600     # fallback: record live ticks for 1 hour
    python backtest.py test   R_100          # run the backtest

pip install websockets
"""
import asyncio
import csv
import json
import math
import sys
import time

import websockets

WS_PUBLIC = "wss://api.derivws.com/trading/v1/options/ws/public"
PAYOUT = 0.92            # profit on a win (loss = -1.0 per $1 stake)
DURATION = 5             # ticks
ENTRY_DELAY = 1          # entry = first tick after the signal tick
COOLDOWN = 30            # ticks between trades (~30s at 1 tick/s)
BREAKEVEN = 1 / (1 + PAYOUT)   # 0.5208


# ------------------------------------------------------------------ data
async def _request(ws, payload):
    await ws.send(json.dumps(payload))
    while True:
        msg = json.loads(await ws.recv())
        if msg.get("req_id") == payload["req_id"]:
            return msg


async def fetch(symbol, total):
    """Page backwards through ticks_history, 5000 ticks per request."""
    rows, end = [], "latest"
    async with websockets.connect(WS_PUBLIC) as ws:
        rid = 0
        while len(rows) < total:
            rid += 1
            req = {"ticks_history": symbol, "end": end, "count": 5000,
                   "style": "ticks", "req_id": rid}
            r = await _request(ws, req)
            if "error" in r:   # field name may differ on the new API
                req.pop("ticks_history")
                req = {"ticks_history": 1, "underlying_symbol": symbol,
                       "end": end, "count": 5000, "style": "ticks",
                       "req_id": rid}
                r = await _request(ws, req)
            if "error" in r:
                print("ticks_history failed:", r["error"])
                print("Try:  python backtest.py record", symbol, "3600")
                break
            h = r["history"]
            batch = list(zip(h["times"], h["prices"]))
            if not batch:
                break
            rows = batch + rows
            end = batch[0][0] - 1
            print(f"  {len(rows)} ticks...")
    save(symbol, rows)


async def record(symbol, seconds):
    rows, stop = [], time.time() + seconds
    async with websockets.connect(WS_PUBLIC) as ws:
        await ws.send(json.dumps({"ticks": symbol, "subscribe": 1}))
        while time.time() < stop:
            m = json.loads(await ws.recv())
            if m.get("msg_type") == "tick":
                t = m["tick"]
                rows.append((t["epoch"], t["quote"]))
    save(symbol, rows)


def save(symbol, rows):
    with open(f"ticks_{symbol}.csv", "w", newline="") as f:
        csv.writer(f).writerows(rows)
    print(f"Saved {len(rows)} ticks to ticks_{symbol}.csv")


def load(symbol):
    with open(f"ticks_{symbol}.csv") as f:
        return [float(r[1]) for r in csv.reader(f)]


# ------------------------------------------------------------- backtest
def wilson(wins, n, z=1.96):
    if n == 0:
        return 0.0, 0.0
    p = wins / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return c - h, c + h


def run(prices, fast, slow):
    # rolling sums for speed
    n = len(prices)
    cs = [0.0]
    for p in prices:
        cs.append(cs[-1] + p)
    sma = lambda i, k: (cs[i + 1] - cs[i + 1 - k]) / k
    prev, last_trade, wins, trades = None, -10**9, 0, 0
    for i in range(slow, n - ENTRY_DELAY - DURATION):
        diff = sma(i, fast) - sma(i, slow)
        side = None
        if prev is not None:
            if prev <= 0 < diff:
                side = "CALL"
            elif prev >= 0 > diff:
                side = "PUT"
        prev = diff
        if side and i - last_trade >= COOLDOWN:
            last_trade = i
            entry = prices[i + ENTRY_DELAY]
            exit_ = prices[i + ENTRY_DELAY + DURATION]
            win = exit_ > entry if side == "CALL" else exit_ < entry
            trades += 1
            wins += win
    return trades, wins


def report(label, trades, wins):
    if trades == 0:
        print(f"{label}: no trades")
        return
    wr = wins / trades
    lo, hi = wilson(wins, trades)
    ev = wr * PAYOUT - (1 - wr)
    # one-sided z-test: is win rate > breakeven?
    se = math.sqrt(BREAKEVEN * (1 - BREAKEVEN) / trades)
    z = (wr - BREAKEVEN) / se
    print(f"{label}: trades={trades} win={wr:.1%} "
          f"95%CI=[{lo:.1%},{hi:.1%}] EV/trade={ev:+.3f} z={z:+.2f}")


def test(symbol):
    prices = load(symbol)
    print(f"{len(prices)} ticks | breakeven win rate = {BREAKEVEN:.2%}\n")

    # Baseline: random-direction bet on every tick (what a coin flip earns)
    ups = sum(prices[i + ENTRY_DELAY + DURATION] > prices[i + ENTRY_DELAY]
              for i in range(len(prices) - ENTRY_DELAY - DURATION))
    ties = sum(prices[i + ENTRY_DELAY + DURATION] == prices[i + ENTRY_DELAY]
               for i in range(len(prices) - ENTRY_DELAY - DURATION))
    m = len(prices) - ENTRY_DELAY - DURATION
    print(f"Baseline: up={ups/m:.1%} flat={ties/m:.1%} down={(m-ups-ties)/m:.1%}\n")

    print("Your bot (5/20 crossover):")
    t, w = run(prices, 5, 20)
    report("  5/20", t, w)

    print("\nParameter sweep (beware: more combos = more false positives):")
    for f, s in [(3, 10), (5, 20), (10, 30), (10, 50), (20, 100)]:
        t, w = run(prices, f, s)
        report(f"  {f}/{s}", t, w)

    print("\nRead it like this: z above ~+2 is a hint of edge, but with 5 "
          "combos tested\nyou need z above ~+2.6 to take it seriously, and "
          "should confirm on fresh,\nunseen ticks before trusting it.")


if __name__ == "__main__":
    cmd, sym = sys.argv[1], sys.argv[2]
    if cmd == "fetch":
        asyncio.run(fetch(sym, int(sys.argv[3]) if len(sys.argv) > 3 else 50000))
    elif cmd == "record":
        asyncio.run(record(sym, int(sys.argv[3])))
    elif cmd == "test":
        test(sym)