# Docker Deployment

## Quick Start

```bash
cp config.yaml.example config.yaml      # gitignored; edit your local copy
docker compose up -d --build
```

Runtime data (accounts, API keys, logs) is persisted in the `./data` directory,
which is created automatically. The whole directory is mounted into the container
(not individual files) — this avoids "Errno 16 Device or resource busy" errors that
single-file bind mounts cause when the app does atomic writes.

That's it — no password setup required. The login token is **auto-generated on first
start**.

### Get your login token

```bash
docker compose logs duogate | grep -A1 "登录令牌"
```

You'll see a boxed banner with the token. Then open the WebUI:

```text
http://your-server-ip:58812/web
```

Paste the token as the login password.

> The auto-generated token changes every restart. To keep a **stable password you
> control**, set it once in `.env` (see below).

### Optional: set a fixed password

```bash
cp .env.example .env
# generate a strong token:
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

Put it in `.env`, then restart:

```env
WEBUI_TOKEN=your-fixed-long-random-token
```

```bash
docker compose up -d
```

Now the token never changes across restarts.

## Security Notes

- `.env`, `accounts.json`, `api_keys.json`, and `request_logs.jsonl` are runtime files and should not be committed.
- `docker-compose.yml` requires `WEBUI_TOKEN`; the service will not start without it.
- For public servers, prefer HTTPS reverse proxy and firewall/IP allowlist.
- Keep `pool.allow_anonymous: false` in `config.yaml` unless you intentionally want unauthenticated API access.

## Useful Commands

```bash
docker compose logs -f
docker compose restart
docker compose down
docker compose up -d --build
```
