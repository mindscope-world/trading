# Deriv live-run observation (REAL account, server on :8010)

Observed passively on 2026-12-09 from the bot's own event stream (a read-only WebSocket client that sent no commands).
The run was started and controlled by the user; nothing was started, stopped or changed during the observation.

**Scope and limits**
- Window analysed: about 80 seconds (16:31-16:33), 4 settled trades, taken from a session already at 18 trades. The session total at the end of the window was 22 trades.
- I watched the event stream, not the screen, so layout, sounds and click behaviour are NOT assessed here.
- 4 trades is far too few to judge strategy performance. Anything about win rate below is arithmetic, not a conclusion.

## Session snapshot at the end of the window
| Item | Value |
|---|---|
| Mode / status | REAL, PAUSED (loss pause), 2 recovery trades queued |
| Session P/L | +0.17 (peaked at +0.52 before one loss) |
| Trades | 22: 21 wins, 1 loss; 21 Differs, 1 Over 2 |
| Balance | 6.32 USD (6.15 at session start + 0.17: reconciles with the P/L) |
| Settings | stake 0.35, Differs streak 3 (default is 4), Over 2 / Under 7 streak 6, loss limit $10, max trades 50 |
| Avg order delay | 907 ms; last round trip 393 ms; one buy took 3028 ms |

## Strengths
1. **Accounting is correct.** Balance minus session P/L equals the starting balance at every check, so profit figures and the Deriv balance agree.
2. **Stale-signal guard works.** At 16:32:26 a signal on 1HZ50V was skipped ("new tick during quote") and no order was sent. The next valid signal on that market traded normally.
3. **Settlement cross-check works.** Every settled trade logged `settlement check ok`, including the loss (exit digit 2 equalled barrier 2, which is a Differs loss).
4. **Loss handling follows the rules.** After the loss: 60 s pause, recovery stake 0.70, Over/Under only, all logged in order.
5. **Connection recovery.** Earlier in the day (15:53-15:56) the link dropped (keepalive timeout, then DNS failure). The engine retried every 5 s, reconnected, stopped trading safely and did not trade through the outage.
6. **Safety rails held.** The demo/real URL check refused the real account in demo mode. Real mode needs the typed phrase. KILL stopped orders at once and contracts already bought still settled.

## Issues found
1. **The risk/reward on Differs is lopsided.** A win pays +0.02 on a 0.35 stake and a loss costs -0.35, so one loss cancels about 17.5 wins. The break-even win rate is about 94.6%. The observed 20 of 21 (95.2%) is right at break-even. Digits on these indices are independent, and Deriv prices Differs around a 90% win chance, so the long-run expectation per trade works out slightly negative. The sample here cannot confirm or refute this.
2. **Loss limit is larger than the account.** The limit is $10 but the real balance is about $6. The loss limit therefore cannot protect the account; the balance would run out first.
3. **Differs fires almost constantly at streak 3.** 21 of 22 trades are Differs, so the strategy is effectively Differs-only. At streak 3 the signal fires many times per minute across 13 markets.
4. **Recovery mode is mostly idle.** During recovery only Over 2 / Under 7 may trade, and those need 6 in a row, so the bot can wait a long time after a single loss with nothing to do.
5. **Many signals are not traded.** 8 signals in the window led to 4 trades. While one contract is open (3-4 s for a 1-tick contract) every other signal is ignored. Nothing in the UI counts these "busy" skips, only stale ones.
6. **Order latency is high.** About 0.7-1 s from signal to buy, with a 3 s spike. A 1-second market produces a new tick every second, so the entry tick is often one or two ticks after the signal tick. The streak the signal saw is already history.
7. **Slow settle detection.** The bot polls the contract once per second, so a 1-tick contract blocks new trades for 3-4 s.
8. **Any open browser tab can change the mode or start trading.** The server has one shared state with no notion of who is "in control". A second tab, or a script, can switch demo/real while another person is watching. (I did this myself earlier when I switched the server from real back to demo, so it is real.)
9. **Session data lives only in memory.** Restarting `server.py` resets the session counters, loss used and trade count. The loss limit and max trades could be bypassed by a restart. Only the CSV keeps history.
10. **Exit tick is approximate.** Deriv's settled-contract response had no `exit_tick`, so the exit marker and digit check use the first tick of our own stream after the buy. It is a sound estimate but not Deriv's own figure.
11. **Log noise.** TICK lines for near-fire streaks flood the terminal on 13 markets, burying the SIGNAL/BUY/WIN lines.

## Suggested improvements, in priority order
1. **Cap loss limit by balance.** Refuse a loss limit above the current real balance (or warn loudly), and show "balance left" next to loss used.
2. **Lock control to one client.** Require a short-lived control token. Other tabs become view-only until they take over. Refuse a mode change while status is RUNNING.
3. **Persist the session** (counters, P/L, loss used, halt reason) to disk and reload on start so a restart cannot reset the limits. Reset only on an explicit "new session".
4. **Cut order latency.** Check the Deriv docs for placing the buy with its parameters directly instead of proposal then buy (one round trip instead of two). Re-check the stale rule against the tick that triggered the signal, not just ticks during the quote.
5. **Faster settlement.** Subscribe to the contract, or poll every 0.3-0.5 s for 1-tick contracts. This shortens the busy window and lets more signals trade (note: more trades also means more exposure; the loss limit should stay the controlling cap).
6. **Show the real numbers in the stats card:** break-even win rate for each rule (for example 94.6% for Differs at 0.02/-0.35), the count of signals skipped as busy, and a rolling confidence note. Today it shows win rate with only "under 100 trades is not meaningful".
7. **Add a per-rule recovery option.** Let recovery include Differs (or a shorter wait), or make the recovery rule explicit in the header so the user knows the bot is intentionally idle.
8. **Tidy the terminal.** Make TICK lines opt-in (a chip default off), and add a BUSY/SKIP counter instead.
9. **Get Deriv's exit tick.** Log the raw field names of one settled contract and switch to the exact settlement tick field once known.
10. **Alert on the first connection error**, not just a sustained drop, and add a "server restarted" notice in the UI.

## Not verified here
- Sound alerts, banner, the minimize buttons, and mobile layout under live conditions.
- A halt (loss limit or max trades) on the real account.
- Behaviour across a full session (50 trades) or a recovery sequence.
