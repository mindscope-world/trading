"""
Login / signup for the digit bot UI.

  * Email + password signup with a 6-digit email code (OTP) before the account is active
  * "Continue with Google" (OAuth 2.0 authorization-code flow)
  * Anyone can sign up with their own email (after confirming the emailed code).
  * Each user saves their OWN Deriv details (app id, token, account ids) in Settings. They are
    stored encrypted (Fernet key in .data_key) and used only for that user's own bot.
  * ALLOWED_EMAILS (comma separated, meant for up to two owners) are the "server owners": if an
    owner has saved no details of their own, the server's DERIV_* values in .env are used for them.
    Nobody else can ever use the .env credentials.

.env settings
    ALLOWED_EMAILS=you@example.com,partner@example.com   (optional owners)
    SMTP_HOST=smtp.gmail.com  SMTP_PORT=587  SMTP_USER=...  SMTP_PASSWORD=...  [SMTP_FROM=...]
        (port 465 uses SSL, anything else uses STARTTLS. Without SMTP_HOST the code is printed
         in the server console instead of being emailed.)
    GOOGLE_CLIENT_ID=...  GOOGLE_CLIENT_SECRET=...  [GOOGLE_REDIRECT_URI=...]
        (redirect URI to register in Google Cloud: http://127.0.0.1:<port>/auth/google/callback)
    SESSION_SECRET=...   optional; otherwise a random one is kept in .session_secret

Users live in users.db (SQLite). Passwords are scrypt-hashed. Codes are stored only as an HMAC.
Back up .data_key with users.db: without it the saved Deriv details cannot be read (users re-enter them).
Slow work (password hashing, SMTP, Google calls) runs in threads so it never stalls trading.
"""
import asyncio
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import smtplib
import sqlite3
import time
from email.message import EmailMessage
from urllib.parse import urlencode, urlparse

import requests
from cryptography.fernet import Fernet, InvalidToken
from fastapi import Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse

ID_RE = re.compile(r"^[A-Za-z0-9_-]{2,64}$")        # app / account ids: no path characters
PAT_RE = re.compile(r"^[A-Za-z0-9_.\-]{8,200}$")
OTP_TTL = 600            # a code is valid for 10 minutes
OTP_MAX_TRIES = 5        # wrong guesses before the code is burned
RESEND_COOLDOWN = 60     # seconds between codes for one email
SESSION_TTL = 7 * 86400
MIN_PASSWORD = 8
EMAIL_RE = re.compile(r"^[^@\s]{1,64}@[^@\s]{1,255}\.[^@\s]{2,}$")
GOOGLE_AUTH = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN = "https://oauth2.googleapis.com/token"
GOOGLE_TOKENINFO = "https://oauth2.googleapis.com/tokeninfo"


class Auth:
    def __init__(self, here):
        self.here = here
        self.db_path = os.path.join(here, "users.db")
        self.secret = self._load_secret()
        self._hits = {}                       # rate-limit buckets: key -> [timestamps]
        with self._db() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS users(
                id INTEGER PRIMARY KEY, email TEXT UNIQUE NOT NULL, pw_hash TEXT,
                google_sub TEXT, verified INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS otps(
                email TEXT PRIMARY KEY, code_hash TEXT NOT NULL, expires REAL NOT NULL,
                tries INTEGER NOT NULL DEFAULT 0, sent_at REAL NOT NULL)""")
            cols = {r[1] for r in db.execute("PRAGMA table_info(users)")}
            if "suspended" not in cols:
                db.execute("ALTER TABLE users ADD COLUMN suspended INTEGER NOT NULL DEFAULT 0")
            if "epoch" not in cols:
                db.execute("ALTER TABLE users ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0")
            if "last_login" not in cols:
                db.execute("ALTER TABLE users ADD COLUMN last_login REAL")
            db.execute("""CREATE TABLE IF NOT EXISTS admin_log(
                id INTEGER PRIMARY KEY, ts REAL NOT NULL, action TEXT NOT NULL, target TEXT, detail TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS deriv_creds(
                user_id INTEGER PRIMARY KEY, blob TEXT NOT NULL, updated REAL NOT NULL)""")
        self.fernet = Fernet(self._load_data_key())
        if not os.environ.get("SMTP_HOST") and not os.environ.get("BREVO_API_KEY"):
            print("[auth] SMTP_HOST not set: verification codes will be printed here, not emailed.",
                  flush=True)

    # ------------------------------------------------------------ plumbing
    def _db(self):
        db = sqlite3.connect(self.db_path, timeout=10)
        db.row_factory = sqlite3.Row
        return db

    def _load_secret(self):
        s = os.environ.get("SESSION_SECRET")
        if s:
            return s.encode()
        p = os.path.join(self.here, ".session_secret")
        if os.path.exists(p):
            return open(p, "rb").read().strip()
        key = secrets.token_hex(32).encode()
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(key)
        return key

    def _load_data_key(self):
        k = os.environ.get("DATA_KEY")
        if k:
            return k.encode()
        p = os.path.join(self.here, ".data_key")
        if os.path.exists(p):
            return open(p, "rb").read().strip()
        key = Fernet.generate_key()
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(key)
        return key

    # ------------------------------------------------------------ each user's Deriv details
    def save_creds(self, uid, creds):
        blob = self.fernet.encrypt(json.dumps(creds).encode()).decode()
        with self._db() as db:
            db.execute("INSERT INTO deriv_creds(user_id,blob,updated) VALUES(?,?,?) "
                       "ON CONFLICT(user_id) DO UPDATE SET blob=excluded.blob, updated=excluded.updated",
                       (uid, blob, time.time()))

    def load_creds(self, uid):
        with self._db() as db:
            row = db.execute("SELECT blob FROM deriv_creds WHERE user_id=?", (uid,)).fetchone()
        if not row:
            return None
        try:
            return json.loads(self.fernet.decrypt(row["blob"].encode()))
        except (InvalidToken, ValueError):
            return None            # key changed or data damaged: the user re-enters their details

    def clear_creds(self, uid):
        with self._db() as db:
            db.execute("DELETE FROM deriv_creds WHERE user_id=?", (uid,))

    @staticmethod
    def allowed_set():
        return {e.strip().lower() for e in os.environ.get("ALLOWED_EMAILS", "").split(",") if e.strip()}

    def is_owner(self, email):
        return email.lower() in self.allowed_set()

    def limited(self, key, limit, window):
        """True when `key` has already been used `limit` times in the last `window` seconds."""
        now = time.time()
        hits = [t for t in self._hits.get(key, []) if now - t < window]
        if len(hits) >= limit:
            self._hits[key] = hits
            return True
        hits.append(now)
        self._hits[key] = hits
        return False

    # ------------------------------------------------------------ passwords, codes, sessions
    @staticmethod
    def hash_password(pw):
        salt = secrets.token_bytes(16)
        h = hashlib.scrypt(pw.encode(), salt=salt, n=2 ** 14, r=8, p=1, dklen=32)
        return f"scrypt${salt.hex()}${h.hex()}"

    @staticmethod
    def check_password(pw, stored):
        try:
            _, salt, h = stored.split("$")
            calc = hashlib.scrypt(pw.encode(), salt=bytes.fromhex(salt), n=2 ** 14, r=8, p=1, dklen=32)
            return hmac.compare_digest(calc.hex(), h)
        except Exception:
            return False

    def _otp_hash(self, email, code):
        return hmac.new(self.secret, f"{email}:{code}".encode(), hashlib.sha256).hexdigest()

    def make_session(self, uid):
        with self._db() as db:
            row = db.execute("SELECT epoch FROM users WHERE id=?", (uid,)).fetchone()
            db.execute("UPDATE users SET last_login=? WHERE id=?", (time.time(), uid))
        body = base64.urlsafe_b64encode(json.dumps(
            {"u": uid, "e": int(time.time()) + SESSION_TTL, "s": row["epoch"] if row else 0}).encode())
        sig = hmac.new(self.secret, body, hashlib.sha256).hexdigest()
        return f"{body.decode()}.{sig}"

    def user_from_cookies(self, cookies):
        """The logged-in, still-allowed user row for this request, or None."""
        tok = cookies.get("session", "")
        try:
            body, sig = tok.rsplit(".", 1)
            good = hmac.new(self.secret, body.encode(), hashlib.sha256).hexdigest()
            if not hmac.compare_digest(sig, good):
                return None
            data = json.loads(base64.urlsafe_b64decode(body.encode()))
            if data["e"] < time.time():
                return None
            with self._db() as db:
                row = db.execute("SELECT * FROM users WHERE id=? AND verified=1", (data["u"],)).fetchone()
        except Exception:
            return None
        if row is None or row["suspended"] or data.get("s", 0) != row["epoch"]:
            return None          # suspended, or "log out everywhere" was used since this cookie was issued
        return row

    # ------------------------------------------------------------ admin
    @staticmethod
    def admin_configured():
        return bool(os.environ.get("ADMIN_USER") and os.environ.get("ADMIN_PASSWORD"))

    @staticmethod
    def check_admin(user, password):
        u, p = os.environ.get("ADMIN_USER", ""), os.environ.get("ADMIN_PASSWORD", "")
        if not (u and p):
            return False                                   # not configured: nobody is admin
        ok_u = hmac.compare_digest(user.encode(), u.encode())
        ok_p = hmac.compare_digest(password.encode(), p.encode())
        return ok_u and ok_p

    def make_admin_session(self):
        body = base64.urlsafe_b64encode(json.dumps({"admin": 1, "e": int(time.time()) + 8 * 3600}).encode())
        return f"{body.decode()}.{hmac.new(self.secret, b'admin:' + body, hashlib.sha256).hexdigest()}"

    def is_admin(self, cookies):
        if not self.admin_configured():
            return False
        try:
            body, sig = cookies.get("admin_session", "").rsplit(".", 1)
            good = hmac.new(self.secret, b"admin:" + body.encode(), hashlib.sha256).hexdigest()
            data = json.loads(base64.urlsafe_b64decode(body.encode()))
            return hmac.compare_digest(sig, good) and data.get("admin") == 1 and data["e"] > time.time()
        except Exception:
            return False

    def get_user(self, uid):
        with self._db() as db:
            return db.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()

    def update_user(self, uid, **fields):
        allowed = {"suspended", "verified", "pw_hash"}
        assert set(fields) <= allowed
        sets = ", ".join(f"{k}=?" for k in fields)
        with self._db() as db:
            db.execute(f"UPDATE users SET {sets} WHERE id=?", (*fields.values(), uid))

    def bump_epoch(self, uid):
        with self._db() as db:
            db.execute("UPDATE users SET epoch=epoch+1 WHERE id=?", (uid,))

    def audit(self, action, target="", detail=""):
        with self._db() as db:
            db.execute("INSERT INTO admin_log(ts,action,target,detail) VALUES(?,?,?,?)",
                       (time.time(), action, target, detail))

    def audit_rows(self, n=100):
        with self._db() as db:
            return [dict(r) for r in db.execute("SELECT ts,action,target,detail FROM admin_log ORDER BY id DESC LIMIT ?", (n,))]

    def list_users(self):
        with self._db() as db:
            rows = db.execute("""SELECT u.id,u.email,u.verified,u.created,u.suspended,u.last_login,
                (u.google_sub IS NOT NULL) AS google, (u.pw_hash IS NOT NULL) AS password,
                (c.user_id IS NOT NULL) AS has_creds
                FROM users u LEFT JOIN deriv_creds c ON c.user_id=u.id ORDER BY u.created DESC""").fetchall()
        return [dict(r) for r in rows]

    def delete_user(self, uid):
        with self._db() as db:
            row = db.execute("SELECT email FROM users WHERE id=?", (uid,)).fetchone()
            if not row:
                return False
            db.execute("DELETE FROM deriv_creds WHERE user_id=?", (uid,))
            db.execute("DELETE FROM otps WHERE email=?", (row["email"],))
            db.execute("DELETE FROM users WHERE id=?", (uid,))
        return True

    # ------------------------------------------------------------ email
    @staticmethod
    def send_code(to, code):
        # Hosts such as Render's free plan block SMTP ports, so an HTTPS email API is supported too.
        api_key = os.environ.get("BREVO_API_KEY")
        if api_key:
            sender = os.environ.get("SMTP_FROM") or os.environ.get("SMTP_USER")
            if not sender:
                raise RuntimeError("BREVO_API_KEY is set but SMTP_FROM (the verified sender address) is not")
            r = requests.post("https://api.brevo.com/v3/smtp/email", timeout=15,
                              headers={"api-key": api_key, "accept": "application/json"},
                              json={"sender": {"name": "Digit Bot", "email": sender},
                                    "to": [{"email": to}], "subject": "Your Digit Bot verification code",
                                    "textContent": f"Your Digit Bot verification code is {code}\n\n"
                                                   f"It expires in {OTP_TTL // 60} minutes. "
                                                   "If you did not sign up, ignore this email."})
            if r.status_code >= 300:
                raise RuntimeError(f"Brevo refused the email: HTTP {r.status_code} {r.text[:200]}")
            return "brevo"
        host = os.environ.get("SMTP_HOST")
        if not host:
            print(f"[auth] SMTP not configured. Verification code for {to}: {code}", flush=True)
            return "console"
        msg = EmailMessage()
        msg["Subject"] = "Your Digit Bot verification code"
        msg["From"] = os.environ.get("SMTP_FROM") or os.environ.get("SMTP_USER") or "digitbot@localhost"
        msg["To"] = to
        msg.set_content(f"Your Digit Bot verification code is {code}\n\n"
                        f"It expires in {OTP_TTL // 60} minutes. If you did not sign up, ignore this email.")
        port = int(os.environ.get("SMTP_PORT", "587"))
        if port == 465:
            srv = smtplib.SMTP_SSL(host, port, timeout=15)
        else:
            srv = smtplib.SMTP(host, port, timeout=15)
            srv.starttls()
        with srv:
            if os.environ.get("SMTP_USER"):
                srv.login(os.environ["SMTP_USER"], os.environ.get("SMTP_PASSWORD", ""))
            srv.send_message(msg)
        return "smtp"

    async def issue_code(self, email):
        """Make and send a fresh code. Returns an error string, or None when sent."""
        with self._db() as db:
            row = db.execute("SELECT sent_at FROM otps WHERE email=?", (email,)).fetchone()
        if row and time.time() - row["sent_at"] < RESEND_COOLDOWN:
            wait = int(RESEND_COOLDOWN - (time.time() - row["sent_at"])) + 1
            return f"Please wait {wait}s before asking for another code."
        if self.limited("otp:global", 100, 3600):      # stops the signup form being used to mass-mail
            return "Too many codes were requested just now. Try again in a while."
        code = f"{secrets.randbelow(10 ** 6):06d}"
        with self._db() as db:
            db.execute("INSERT OR REPLACE INTO otps(email,code_hash,expires,tries,sent_at) VALUES(?,?,?,0,?)",
                       (email, self._otp_hash(email, code), time.time() + OTP_TTL, time.time()))
        try:
            await asyncio.to_thread(self.send_code, email, code)
        except Exception as e:
            print(f"[auth] could not send email: {e}", flush=True)
            return "Could not send the email. Check the SMTP settings on the server."
        return None


def create_routes(app, here, data_dir=None):
    auth = Auth(data_dir or here)      # users.db and the secret keys live in data_dir (a volume when deployed)
    ui = os.path.join(here, "ui")

    def json_err(msg, status=400):
        return JSONResponse({"ok": False, "error": msg}, status_code=status)

    def same_origin(request):
        origin = request.headers.get("origin")
        return not origin or urlparse(origin).netloc == request.headers.get("host")

    async def body_of(request):
        if "application/json" not in request.headers.get("content-type", ""):
            return None
        try:
            data = await request.json()
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    def with_session(resp, request, uid):
        resp.set_cookie("session", auth.make_session(uid), max_age=SESSION_TTL, httponly=True,
                        samesite="lax", secure=request.url.scheme == "https", path="/")
        return resp

    def client_ip(request):
        return request.client.host if request.client else "?"

    @app.get("/login")
    async def login_page(request: Request):
        if auth.user_from_cookies(request.cookies):
            return RedirectResponse("/")
        return FileResponse(os.path.join(ui, "login.html"), headers={"Cache-Control": "no-store"})

    @app.get("/api/auth/config")
    async def config():
        return {"google": bool(os.environ.get("GOOGLE_CLIENT_ID") and os.environ.get("GOOGLE_CLIENT_SECRET")),
                "email": "smtp" if (os.environ.get("SMTP_HOST") or os.environ.get("BREVO_API_KEY")) else "console"}

    @app.get("/api/auth/me")
    async def me(request: Request):
        u = auth.user_from_cookies(request.cookies)
        if not u:
            return json_err("not logged in", 401)
        return {"ok": True, "email": u["email"]}

    @app.post("/api/auth/signup")
    async def signup(request: Request):
        d = await body_of(request)
        if d is None or not same_origin(request):
            return json_err("bad request", 400)
        email, pw = str(d.get("email", "")).strip().lower(), str(d.get("password", ""))
        if not EMAIL_RE.match(email):
            return json_err("Enter a valid email address.")
        if len(pw) < MIN_PASSWORD:
            return json_err(f"Password must be at least {MIN_PASSWORD} characters.")
        if auth.limited(f"signup:{client_ip(request)}", 10, 600):
            return json_err("Too many attempts. Try again later.", 429)
        with auth._db() as db:
            row = db.execute("SELECT verified FROM users WHERE email=?", (email,)).fetchone()
        if row and row["verified"]:
            return json_err("An account with this email already exists. Log in instead.", 409)
        pw_hash = await asyncio.to_thread(auth.hash_password, pw)
        with auth._db() as db:
            db.execute("INSERT INTO users(email,pw_hash,verified,created) VALUES(?,?,0,?) "
                       "ON CONFLICT(email) DO UPDATE SET pw_hash=excluded.pw_hash", (email, pw_hash, time.time()))
        err = await auth.issue_code(email)
        if err:
            return json_err(err, 429 if err.startswith("Please wait") else 502)
        return {"ok": True, "message": "We sent a 6-digit code to your email."}

    @app.post("/api/auth/resend")
    async def resend(request: Request):
        d = await body_of(request)
        if d is None or not same_origin(request):
            return json_err("bad request", 400)
        email = str(d.get("email", "")).strip().lower()
        with auth._db() as db:
            row = db.execute("SELECT verified FROM users WHERE email=?", (email,)).fetchone()
        if not row or row["verified"]:
            return {"ok": True, "message": "If that account is waiting for a code, a new one was sent."}
        err = await auth.issue_code(email)
        if err:
            return json_err(err, 429 if err.startswith("Please wait") else 502)
        return {"ok": True, "message": "A new code was sent."}

    @app.post("/api/auth/verify")
    async def verify(request: Request):
        d = await body_of(request)
        if d is None or not same_origin(request):
            return json_err("bad request", 400)
        email, code = str(d.get("email", "")).strip().lower(), str(d.get("code", "")).strip()
        if auth.limited(f"verify:{client_ip(request)}", 20, 600):
            return json_err("Too many attempts. Try again later.", 429)
        with auth._db() as db:
            otp = db.execute("SELECT * FROM otps WHERE email=?", (email,)).fetchone()
            if not otp or otp["expires"] < time.time():
                return json_err("That code has expired. Ask for a new one.", 400)
            if otp["tries"] >= OTP_MAX_TRIES:
                db.execute("DELETE FROM otps WHERE email=?", (email,))
                return json_err("Too many wrong codes. Ask for a new one.", 400)
            if not hmac.compare_digest(otp["code_hash"], auth._otp_hash(email, code)):
                db.execute("UPDATE otps SET tries=tries+1 WHERE email=?", (email,))
                return json_err("Wrong code.", 400)
            db.execute("DELETE FROM otps WHERE email=?", (email,))
            db.execute("UPDATE users SET verified=1 WHERE email=?", (email,))
            uid = db.execute("SELECT id FROM users WHERE email=?", (email,)).fetchone()["id"]
        return with_session(JSONResponse({"ok": True}), request, uid)

    @app.post("/api/auth/login")
    async def login(request: Request):
        d = await body_of(request)
        if d is None or not same_origin(request):
            return json_err("bad request", 400)
        email, pw = str(d.get("email", "")).strip().lower(), str(d.get("password", ""))
        if auth.limited(f"login:{client_ip(request)}:{email}", 8, 600):
            return json_err("Too many attempts. Try again later.", 429)
        with auth._db() as db:
            row = db.execute("SELECT * FROM users WHERE email=?", (email,)).fetchone()
        stored = (row["pw_hash"] if row and row["pw_hash"] else None) or auth.hash_password("x" * 12)
        ok = await asyncio.to_thread(auth.check_password, pw, stored)     # same work for unknown users
        if row and row["suspended"] and ok:
            return json_err("This account is suspended. Contact the administrator.", 403)
        if not (row and row["pw_hash"] and ok and row["verified"]):
            if row and not row["verified"] and ok:
                return json_err("Verify your email first: sign up again to get a new code.", 403)
            return json_err("Wrong email or password.", 401)
        return with_session(JSONResponse({"ok": True}), request, row["id"])

    @app.post("/api/auth/logout")
    async def logout(request: Request):
        resp = JSONResponse({"ok": True})
        resp.delete_cookie("session", path="/")
        return resp

    # ---------------------------------------------------------------- Google
    def google_redirect_uri(request):
        return os.environ.get("GOOGLE_REDIRECT_URI") or f"{request.url.scheme}://{request.headers.get('host')}/auth/google/callback"

    @app.get("/auth/google")
    async def google_start(request: Request):
        cid = os.environ.get("GOOGLE_CLIENT_ID")
        if not (cid and os.environ.get("GOOGLE_CLIENT_SECRET")):
            return RedirectResponse("/login?err=google_not_configured")
        state = secrets.token_urlsafe(24)
        url = GOOGLE_AUTH + "?" + urlencode({
            "client_id": cid, "redirect_uri": google_redirect_uri(request), "response_type": "code",
            "scope": "openid email", "state": state, "prompt": "select_account"})
        resp = RedirectResponse(url)
        resp.set_cookie("oauth_state", state, max_age=600, httponly=True, samesite="lax",
                        secure=request.url.scheme == "https", path="/")
        return resp

    def google_exchange(code, redirect_uri):
        r = requests.post(GOOGLE_TOKEN, timeout=10, data={
            "code": code, "client_id": os.environ["GOOGLE_CLIENT_ID"],
            "client_secret": os.environ["GOOGLE_CLIENT_SECRET"],
            "redirect_uri": redirect_uri, "grant_type": "authorization_code"})
        r.raise_for_status()
        # Google checks the signature; we check the audience and that the email is verified.
        info = requests.get(GOOGLE_TOKENINFO, params={"id_token": r.json()["id_token"]}, timeout=10)
        info.raise_for_status()
        info = info.json()
        if info.get("aud") != os.environ["GOOGLE_CLIENT_ID"] or str(info.get("email_verified")).lower() != "true":
            raise ValueError("token not valid for this app, or email not verified")
        return info["email"].lower(), info["sub"]

    @app.get("/auth/google/callback")
    async def google_callback(request: Request):
        q = request.query_params
        state = request.cookies.get("oauth_state", "")
        if q.get("error") or not q.get("code") or not state or not hmac.compare_digest(state, q.get("state", "")):
            return RedirectResponse("/login?err=google_failed")
        try:
            email, sub = await asyncio.to_thread(google_exchange, q["code"], google_redirect_uri(request))
        except Exception as e:
            print(f"[auth] Google sign-in failed: {e}", flush=True)
            return RedirectResponse("/login?err=google_failed")
        with auth._db() as db:
            row = db.execute("SELECT * FROM users WHERE email=?", (email,)).fetchone()
            if row is not None and row["suspended"]:
                return RedirectResponse("/login?err=suspended")
            if row is None:
                cur = db.execute("INSERT INTO users(email,google_sub,verified,created) VALUES(?,?,1,?)",
                                 (email, sub, time.time()))
                uid = cur.lastrowid
            else:      # Google vouches for the email, so it also completes an unfinished email signup
                if row["google_sub"] and row["google_sub"] != sub:
                    return RedirectResponse("/login?err=google_failed")
                # An unverified row may have been pre-registered by someone else with their own
                # password: drop it, so only the real owner of the email (Google) can get in.
                db.execute("UPDATE users SET google_sub=?, verified=1, "
                           "pw_hash=CASE WHEN verified=1 THEN pw_hash ELSE NULL END WHERE id=?", (sub, row["id"]))
                uid = row["id"]
        resp = with_session(RedirectResponse("/"), request, uid)
        resp.delete_cookie("oauth_state", path="/")
        return resp

    return auth
