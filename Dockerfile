# GitLab Duo -> OpenAI API Proxy
# Lightweight HTTP/WS image. Uses PAT or full cookie based account pool access.
FROM python:3.11-slim

WORKDIR /app

# Install dependencies first for better Docker layer caching.
COPY requirements.txt .
RUN pip install --no-cache-dir --timeout 60 --retries 10 -r requirements.txt

# Copy application source. Runtime config is provided by bind mount or env vars.
COPY server.py account_pool.py api_keys.py duo_ws_client.py rate_limit.py request_log.py storage_utils.py crypto_utils.py tool_emulation.py ./
COPY web ./web

# accounts.json / api_keys.json / request_logs.jsonl are intended to be persisted with mounted volumes.
ENV PYTHONUNBUFFERED=1
EXPOSE 58812

# Port and auth settings can be overridden with environment variables.
CMD ["python", "server.py"]
