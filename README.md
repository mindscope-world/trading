# Digit Bot

A multi-user web platform that runs an automated digit-trading strategy on Deriv **Options** accounts. Each user signs in, connects their **own** Deriv account, and controls their **own** bot from a live dashboard. An admin dashboard manages users and bots.

> **Risk notice.** This software places real orders. Trading digit contracts can lose the whole stake. Nothing here is financial advice, and no profit is implied or guaranteed. Always test on a **demo** account first. Real-money trading is off by default and needs a real account ID, an explicit mode switch, and a typed confirmation.

## Contents

- [Features](#features)
- [How it works](#how-it-works)
- [The strategy](#the-strategy)
- [Quick start (local)](#quick-start-local)
- [Configuration](#configuration)
- [Authentication and security](#authentication-and-security)
- [Connecting a Deriv account](#connecting-a-deriv-account)
- [Admin dashboard](#admin-dashboard)
- [Deployment](#deployment)
- [Operations](#operations)
- [HTTP and WebSocket interface](#http-and-websocket-interface)
- [Project layout](#project-layout)
- [Troubleshooting](#troubleshooting)
- [Known limitations](#known-limitations)
- [Licence](#licence)

## Features

- **Per-user bots.** Every user gets a separate engine, settings, trade log and Deriv connection. Users never share an account.
- **Sign-up and login.** Email + password with a 6-digit email code, or Google sign-in.
- **Connect Deriv two ways.** "Log in with Deriv" (OAuth 2.0 + PKCE, accounts found automatically) or a personal access token entered by hand. Credentials are stored encrypted.
- **Live dashboard.** Market streaks and digit statistics, open position, trade history, bot log, P/L and limits, over a WebSocket. KILL switch, CSV export of trades and logs, and a 2,000-tick export per market.
- **Safety limits.** Per-session trade cap, loss limit, cooldowns, a pause after a loss, a halt on unknown outcomes, and a typed confirmation for real money.
- **Resilient connection.** 30-second keepalive, automatic reconnect with backoff, automatic resume of trading, and a lookup of any contract that was open when the connection dropped.
- **Admin dashboard.** Users, balances of connected bots, strategies, suspend / reset password / log out everywhere, announcements, and an audit log.
- **Simulator.** An offline mode (`--sim`) that needs no Deriv account.

## How it works

```
Browser ──HTTPS──▶ FastAPI server (server.py)
   ▲                 ├─ auth.py      users, sessions, OTP email, Google, encrypted credentials (SQLite)
   │  WebSocket      ├─ Hub (one per logged-in user)
   └────────────────▶│    └─ Engine (engine.py): strategy, orders, risk limits ──WebSocket──▶ Deriv
                     └─ admin routes (separate admin login)
```

- The browser only sends commands and receives events. It never sees a Deriv token and never talks to Deriv.
- A user's bot starts when they open the dashboard and is shut down after 15 minutes with no browser open and no trading. At most `MAX_ENGINES` bots run at once.
- Everything per user (trade CSVs, tick exports) lives in `DATA_DIR/data/<user id>/`.

## The strategy

Defaults (all adjustable per user in the dashboard, within enforced limits):

| Rule | Trigger | Contract |
|---|---|---|
| Over 2 | the last 6 digits are all `≤ 2` | Digit Over, barrier 2 |
| Under 7 | the last 6 digits are all `≥ 7` | Digit Under, barrier 7 |
| Differs | the last 4 digits are the same | Digit Differs from that digit |

Contracts last 1 tick. Default stake is 0.35. After a loss, the next 2 Over/Under trades use a 2× stake (recovery). Other defaults: 10 s cooldown per market, 60 s pause after any loss, a maximum of 50 trades and a 10.00 loss limit per session. The engine trades the 13 supported Volatility markets (1-second and 2-second tick indices) it finds tradable.

The strategy is a statistical heuristic on random-digit synthetic indices. It has no proven edge.

## Quick start (local)

Requirements: Python 3.14 (what it is developed, tested and containerised on).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python server.py --sim            # offline simulator, no Deriv account needed
# or
python server.py                  # Deriv demo
```

Open `http://127.0.0.1:8000`, sign up, and (without SMTP configured) read the 6-digit code from the server console. Options:

| Flag | Meaning |
|---|---|
| `--port N` | Port (default 8000) |
| `--host H` | Bind address (default `127.0.0.1`; use `0.0.0.0` only in a container) |
| `--behind-proxy` | Trust `X-Forwarded-*` headers from a reverse proxy that terminates HTTPS |
| `--sim` / `--speed X` | Simulator, and its speed multiplier |

Secrets live in `.env` (git-ignored). Copy `.env.example` as a starting point.

## Configuration

All settings are environment variables (or `.env`).

| Variable | Required | Purpose |
|---|---|---|
| `ADMIN_USER`, `ADMIN_PASSWORD` | for `/admin` | Admin login. If either is empty nobody can log in as admin. Use a long password. |
| `SESSION_SECRET` | recommended | Signs login cookies. If unset, a random one is stored in `DATA_DIR/.session_secret`. **Set it on hosts without a persistent disk.** |
| `DATA_KEY` | recommended | Fernet key that encrypts saved Deriv credentials. If unset, one is stored in `DATA_DIR/.data_key`. **Set it on hosts without a persistent disk.** Generate: `python -c "from cryptography.fernet import Fernet;print(Fernet.generate_key().decode())"` |
| `DATA_DIR` | no | Where `users.db`, keys and per-user data live (default: project folder). |
| `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD`, `SMTP_FROM` | for email | Sends sign-up codes (port 465 = SSL, otherwise STARTTLS). Without `SMTP_HOST` the code is printed in the server console. |
| `BREVO_API_KEY` (+ `SMTP_FROM`) | alternative | Sends codes through Brevo's HTTPS API. Use this where SMTP ports are blocked (for example Render's free plan). `SMTP_FROM` must be a sender verified in Brevo. |
| `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, `GOOGLE_REDIRECT_URI` | for Google login | OAuth client. The redirect URI must be registered in Google Cloud exactly. |
| `DERIV_OAUTH_CLIENT_ID` | for "Log in with Deriv" | App ID of an **OAuth** app registered at developers.deriv.com (scope `trade`). |
| `DERIV_OAUTH_CLIENT_SECRET` | no | Only if Deriv issued one. Normally leave unset. |
| `DERIV_OAUTH_REDIRECT_URI` | no | Defaults to `<site>/auth/deriv/callback`. It must match the app's registered redirect URL exactly (no trailing characters). |
| `ALLOWED_EMAILS` | no | Up to two owner emails. An owner with no saved Deriv details of their own uses the server's `DERIV_*` values. Nobody else can. |
| `DERIV_APP_ID`, `DERIV_PAT`, `DERIV_ACCOUNT_ID_DEMO`, `DERIV_ACCOUNT_ID_REAL` | no | Server-level Deriv credentials for the owners above. |
| `MAX_ENGINES` | no | Bots running at once (default 25). |

## Authentication and security

- **Passwords** are hashed with scrypt. **Email codes** last 10 minutes, are single-use, stored only as an HMAC, burned after 5 wrong guesses, and can be resent once a minute. Code requests are also capped server-wide per hour.
- **Sessions** are signed, `HttpOnly`, `SameSite=Lax` cookies (7 days, `Secure` on HTTPS). A suspended user or "log out everywhere" invalidates existing sessions immediately.
- **Google sign-in** uses the authorization-code flow with a `state` check and verifies the token audience and `email_verified`. Linking Google to an unverified email account clears any password someone pre-registered on it.
- **Deriv credentials** are encrypted with Fernet and never returned by the API. Admins see only masked account IDs. OAuth tokens expire; the dashboard warns 48 hours before and the bot refuses to start after expiry.
- **Cross-site protection.** State-changing requests must be same-origin JSON; the WebSocket checks the `Origin` header.
- **Rate limits** apply to login, sign-up, code verification and admin login. Login errors are generic.
- **Admin** has a separate login and cookie (`SameSite=Strict`, 8 hours), and every admin action is written to an audit log.
- **Real money** needs a saved real account ID, the REAL switch, and typing `TRADE REAL`. The engine also checks that the account's WebSocket URL is really `demo` or `real`, so a demo account can never trade in real mode.

## Connecting a Deriv account

In **Settings**, choose one:

1. **Log in with Deriv.** Sign in on Deriv and approve trading. Accounts are detected and verified automatically. The login has a limited lifetime and cannot be renewed in the background, so reconnect from Settings when prompted. Register the OAuth app at developers.deriv.com with the exact redirect URL `https://<your-site>/auth/deriv/callback` and the `trade` scope.
2. **Personal access token.** Enter the App ID of a personal-token app, the token, and the demo (and optionally real) account ID. The details are checked against Deriv before saving. A token created this way does not expire on its own, which suits an always-on bot.

A user with no Deriv details can still log in and use the dashboard, but the bot cannot start and a reminder is shown.

## Admin dashboard

`/admin` (admin login from `.env`). Tabs: **Overview** (user and bot totals, session P/L, real-money balances of connected bots), **Users** (details, bot state, balance, trade history, log, strategy), **Strategies** (defaults and every running bot's settings), **Announce** (banner to everyone online) and **Audit log**.

Per-user actions: stop or kill the bot, connect to read the balance (no trading), suspend / unsuspend, log out everywhere, reset password (temporary password shown once), mark verified, clear Deriv details, delete, and download trades as CSV. Actions that would disturb an open trade are refused until it settles.

## Deployment

The app needs a long-running process with WebSocket support and a writable disk, so serverless platforms (for example Vercel) cannot host it. Any container host works.

- **Docker.** `Dockerfile` runs the server on `$PORT` (default 8000) behind a TLS-terminating proxy, as a non-root user, with data in `/data`.
- **Render.** See [DEPLOY-RENDER.md](DEPLOY-RENDER.md) and `render.yaml`. On the **free plan** the service sleeps after 15 minutes without web traffic (stopping every bot) and its disk is wiped on every restart. For real use choose a paid plan and attach a disk at `/data`.
- Set the variables above, serve over HTTPS, and register the Google and Deriv redirect URLs for your domain.

## Operations

- **Data.** `users.db`, `.session_secret` and `.data_key` (or the env equivalents) plus `data/<user id>/` hold all state. Back them up together: without the data key, saved Deriv credentials cannot be decrypted and users must re-enter them.
- **Updating.** A restart stops all running bots; trading resumes only when each user's dashboard is opened and started again. Do not deploy while real-money trades are open.
- **Logs.** The server logs sign-in code delivery failures (`[auth]`) and Deriv login failures (`[deriv-oauth]`). Each bot's own log is shown in its dashboard and in the admin user view.
- **Capacity.** One process, one event loop. Each running bot holds one Deriv connection. Raise `MAX_ENGINES` only with enough memory.

## HTTP and WebSocket interface

| Path | Auth | Purpose |
|---|---|---|
| `/login`, `/api/auth/{signup,verify,resend,login,logout,me,config}` | public | Account flows |
| `/auth/google`, `/auth/google/callback` | public | Google sign-in |
| `/`, `/settings` | user | Dashboard and Deriv settings pages |
| `/auth/deriv`, `/auth/deriv/callback` | user | Log in with Deriv |
| `/api/settings`, `/api/settings/clear` | user | Save or remove Deriv details |
| `/ws` | user | Live bot events and commands |
| `/api/export/{log,trades}`, `/api/ticks/<file>`, `/api/ticker` | user | Exports and a display-only market ticker |
| `/admin`, `/api/admin/*` | admin | Admin dashboard and actions |

## Project layout

```
server.py         HTTP/WebSocket server, per-user hubs, settings, Deriv OAuth, admin API
engine.py         Trading engine: strategy, orders, limits, reconnects, simulator
auth.py           Accounts, sessions, email codes, Google, encrypted credentials, admin helpers
ui/               index.html (dashboard), login.html, settings.html, admin.html
Dockerfile        Container image
render.yaml       Render blueprint
requirements.txt  Pinned dependencies
.env.example      Variable template
strategies/       Earlier standalone strategy scripts (v2 to v7), for reference
backtest.py, deriv_*.py   Early standalone experiments, not used by the server
DEPLOY-RENDER.md  Render deployment guide
```

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| "Could not send the email" | SMTP ports are blocked on many hosts (Render free plan). Use `BREVO_API_KEY` with a verified `SMTP_FROM`. The server log line starting `[auth] could not send email:` gives the exact reason. |
| Google `redirect_uri_mismatch` | The redirect URI in the Google OAuth client must equal the one the app sends, including `https` and no trailing slash. It goes under *Authorised redirect URIs*. |
| Deriv login shows "We couldn't find that page" | Usually an unknown client ID or a redirect URL that does not match the app's registered one character for character (check for a trailing full stop). |
| "Deriv rejected the DEMO details (HTTP 401)" | The App ID, token and account ID do not belong together. A personal token needs the App ID of a personal-token app, not an OAuth app. |
| Bot disconnects every ~2 minutes | Deriv closes idle connections; the engine sends a 30-second keepalive and reconnects automatically. |
| Everyone logged out / credentials unreadable after a restart | `SESSION_SECRET` / `DATA_KEY` were not set and the disk is not persistent. |
| Login with Deriv button missing | `DERIV_OAUTH_CLIENT_ID` is not set, or the latest build is not deployed. |

## Known limitations

- Deriv OAuth tokens expire and have no refresh token, so users reconnect periodically.
- Strategy settings are kept in memory while a user's bot runs and reset when it is shut down.
- Balances in the admin view exist only for bots that are connected.
- There is no automated test suite; changes have been verified with scripted end-to-end checks against a simulator and stand-ins for Deriv, Google and Brevo.
- A single server process; there is no horizontal scaling.
- No password-reset or email-change flow for users (an admin can reset a password).

## Licence

Copyright (c) 2026 Paul. All rights reserved. This is proprietary software: no permission is granted to use, copy, modify, host or distribute it without the copyright holder's written consent. See [LICENSE](LICENSE).
