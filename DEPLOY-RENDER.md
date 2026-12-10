# Deploy on Render

## Read this first: the free plan does not suit a trading bot
- A free web service **sleeps after 15 minutes without web traffic**. A sleeping service stops every bot
  (no ticks, no trades), and an open Deriv contract is only looked up again after it wakes.
- A free service has **no persistent disk**: every restart or deploy **erases users.db, saved Deriv details and
  trade history**. Users would have to sign up again.
- Fine for trying the app out. For real use pick a paid plan (Starter) and enable the `disk:` block in `render.yaml`.

## Steps
1. Push the repo to GitHub (already done). In Render: **New → Blueprint** (or **New → Web Service**, runtime Docker) and pick the repo. Render builds the `Dockerfile`.
2. In the service's **Environment** tab set the variables from `render.yaml` / `.env.example`:
   `ADMIN_USER`, `ADMIN_PASSWORD`, `SESSION_SECRET`, `DATA_KEY`, `SMTP_*`, `GOOGLE_*`.
   Set `GOOGLE_REDIRECT_URI` to `https://<your-service>.onrender.com/auth/google/callback` and add the same address
   under **Authorised redirect URIs** in Google Cloud.
   On a plan without a disk, `SESSION_SECRET` and `DATA_KEY` must be set here or they change on every restart.
3. Deploy. Open `https://<your-service>.onrender.com` and `/admin`.

## Notes
- Render provides the HTTPS and the `PORT`; the container reads both (`--behind-proxy`, `--port $PORT`).
- Websockets work on Render. Keep `MAX_ENGINES` small on the free plan (512 MB RAM).
- Do not put owner Deriv credentials (`DERIV_PAT` etc.) in a service others can access; users enter their own in Settings.
