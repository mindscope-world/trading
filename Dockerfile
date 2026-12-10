FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 DATA_DIR=/data
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# only what the server needs (see .dockerignore): no .env, no data, no old scripts
COPY engine.py server.py auth.py ./
COPY ui ./ui

# run as a normal user; /data is the volume holding users.db, the keys and each user's files
RUN useradd --system --uid 10001 bot && mkdir /data && chown bot /data
USER bot
VOLUME /data
EXPOSE 8000

# Render sets $PORT and terminates HTTPS in front of the app, so trust its forwarded headers.
# 0.0.0.0 is needed inside the container; the platform decides what is public.
CMD ["sh", "-c", "python server.py --host 0.0.0.0 --port ${PORT:-8000} --behind-proxy"]
