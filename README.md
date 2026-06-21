# DuoGate

GitLab Duo to OpenAI / Anthropic compatible API gateway.

DuoGate turns GitLab Duo Chat into standard AI API endpoints. It supports account pools, Personal Access Token authentication, OpenAI-compatible API keys, streaming responses, WebUI management, request logs, and a usage dashboard.

## Features

- OpenAI Chat Completions: `POST /v1/chat/completions`
- Anthropic Messages: `POST /v1/messages`
- OpenAI Responses: `POST /v1/responses`
- OpenAI Embeddings probe: `POST /v1/embeddings` returns a clear `501` (Duo has no embeddings)
- Multi-account pool with `round_robin`, `random`, and `least_used` scheduling
- Account failure cooldown, invalid-account marking, and **auto-recovery** via background health checks
- Per-account concurrency cap to rate-limit individual accounts
- GitLab PAT, cookie, session token, and OAuth bearer account types
- WebUI with an **Overview** dashboard (pool health, credits, usage charts, alerts)
- Account pool shown as status cards with credits and trial-expiry countdown
- API keys with quota, expiration, revoke, delete, and reveal support
- Request logs stored in `request_logs.jsonl` with **size-bounded rotation**
- Admin **audit log** (`audit_log.jsonl`) for account/key/config changes
- Prometheus metrics at `GET /metrics` (WebUI-token gated)
- **Credit-aware scheduling**: accounts with depleted/unqueryable credits are skipped
- **Tool-call emulation** so [opencode](https://opencode.ai) can drive file edits (experimental, see below)
- **Client-disconnect handling**: cancels the upstream GitLab request to save credits
- **Optional credential encryption at rest** (`DUOGATE_SECRET_KEY`)
- **Brute-force lockout** on the WebUI management token
- Auto-generated login token on first start (or set a fixed `WEBUI_TOKEN`)
- Docker Compose deployment

## Docker Deployment

Copy the config template, then start:

```bash
cp config.yaml.example config.yaml      # then edit gitlab/model settings if needed
docker compose up -d --build
```

Runtime data (accounts, keys, logs) is auto-created under `./data/`.
`config.yaml` is gitignored — edit your local copy; it is never committed.

No password setup needed — a login token is **auto-generated on first start**.
Read it from the logs:

```bash
docker compose logs duogate | grep -A1 "登录令牌"
```

Open the WebUI and paste the token as the password:

```text
http://your-server:58812/web
```

> The auto-generated token changes on every restart. To keep a **stable password**,
> set `WEBUI_TOKEN` in `.env` (`python -c "import secrets; print(secrets.token_urlsafe(32))"`)
> and restart. See [DOCKER.md](DOCKER.md) for details.

Current Docker names:

- Compose project: `duogate`
- Service: `duogate`
- Container: `duogate`
- Image: `duogate:latest`
- Network: `duogate_default`

`WEBUI_TOKEN` is optional — if unset, a token is generated on first start and printed
to the logs (see above).

## Manual Python Run

```bash
python -m venv venv
venv/bin/pip install -r requirements.txt
WEBUI_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')" GITLAB_PROXY_PORT=58812 venv/bin/python server.py
```

On Windows PowerShell:

```powershell
python -m venv venv
.\venv\Scripts\pip install -r requirements.txt
$env:WEBUI_TOKEN = python -c "import secrets; print(secrets.token_urlsafe(32))"
$env:GITLAB_PROXY_PORT = "58812"
.\venv\Scripts\python server.py
```

## Configuration

Main config file: `config.yaml`.

Important defaults:

```yaml
server:
  host: "0.0.0.0"
  port: 58812

pool:
  enabled: true
  strategy: "round_robin"
  allow_anonymous: false
  webui_token: ""

rate_limit:
  enabled: true
  rpm: 60
  window_seconds: 60
```

Rate limiting is in-process. Deploy as a single process (the default Docker
Compose setup is single-process). With multiple workers or replicas each process
counts independently and the limit no longer holds.

For Docker deployment, set the WebUI login token in `.env` through `WEBUI_TOKEN`. Do not commit `.env`.

### Chat history truncation (optional)

Clients resend the full conversation on every turn, so a long chat costs
roughly O(N²) tokens/credits as it grows. To cap this, keep only the system
prompt plus the most recent turns:

```yaml
chat:
  max_history_turns: 0   # keep system + last N turns (1 turn = 1 user + 1 assistant); 0 = keep all
  max_history_chars: 0   # cap total history characters; 0 = no cap
```

Both limits apply (whichever triggers first). System messages are always kept,
and a kept window never starts on an orphaned assistant message. Defaults are
`0` (no truncation), preserving the previous behavior. See
`PLAN_WORKFLOW_REUSE.md` for the deeper workflow-reuse approach this complements.

### Tool calling for coding agents (opencode) — experimental

GitLab Duo Chat has **no native function calling**, so coding agents that rely on
tools cannot drive file edits / shell commands out of the box.
DuoGate can **emulate** tool calling via prompt engineering: tool definitions are
injected into the prompt, and the model is instructed to emit
`<tool_call>{...}</tool_call>` blocks, which DuoGate parses back into standard
`tool_calls` (Chat Completions) or `function_call` items (Responses API).

```yaml
chat:
  tool_emulation_enabled: true                          # default false
  tool_emulation_force_model: claude_sonnet_4_5_20250929  # auto-forced model (see below)
```

- Works on both `/v1/chat/completions` and `/v1/responses` (streaming and non-streaming).
- **Verified working with [opencode](https://opencode.ai)** — the full tool loop
  (model emits `<tool_call>` → DuoGate parses → opencode executes → result fed back)
  was confirmed end-to-end, including real local file reads/writes/edits.

#### Model matters — and DuoGate locks it for you

Whether the model cooperates with the text protocol is **highly model-dependent**.
Tested against every Duo model:

| Model | Tool protocol |
|-------|---------------|
| **`claude_sonnet_4_5_20250929`** (+ its `_bedrock`/`_vertex` routes) | ✅ **100% reliable** |
| `claude_haiku_4_5` | ⚠️ unstable (sometimes refuses) |
| Claude Opus 4.5 / 4.6 / 4.7 / 4.8 (any provider route) | ❌ refuses |
| All GPT-5.x including `*_codex` | ❌ refuses |
| Gemini | ❌ refuses |

Models that refuse insist they are "GitLab Duo Chat" and decline the injected
`<tool_call>` protocol — this is a GitLab-side persona constraint, not fixable by prompting.

Because of this, **when tool emulation is on, DuoGate ignores the model your client
sends and forces `tool_emulation_force_model`** (default `claude_sonnet_4_5_20250929`).
So your opencode model choice doesn't matter — DuoGate routes tool requests to the one
model that works. Set `tool_emulation_force_model: ""` to disable the override.

- **Codex does NOT work** regardless: its prompt keeps the model in native
  function-calling mode and it refuses the text protocol. Use opencode instead.
- More credits per request (tool schemas are injected every turn); not 100% reliable.
- The `_vertex` / `_bedrock` suffixes are just different infrastructure routes (Vertex AI
  / AWS Bedrock) for the *same* model — they don't change tool cooperation.
- If you only need a **chat model** (ask questions, generate snippets you paste
  yourself), leave this off — plain chat works without it.

#### opencode setup

Point opencode at DuoGate as an OpenAI-compatible provider:

```json
{
  "provider": {
    "duogate": {
      "npm": "@ai-sdk/openai-compatible",
      "options": { "baseURL": "http://localhost:58812/v1", "apiKey": "sk-your-key" },
      "models": { "claude_sonnet_4_5_20250929": {} }
    }
  }
}
```

Then enable tool emulation in DuoGate's Settings page (or `chat.tool_emulation_enabled: true`).
The model you list here is overridden anyway — DuoGate forces the working model.

## Usage

1. Open `http://your-server:58812/web`.
2. Log in with your WebUI token.
3. Add a GitLab account in the account pool.
4. Generate an API key in the API keys page.
5. Use the API key from clients.

Recommended GitLab account type:

- `Personal Access Token`: recommended for server deployment. Create it in GitLab with the `api` scope.
- `Cookie`: works, but may expire and may need `cf_clearance` when Cloudflare is involved.

Example:

```bash
curl http://your-server:58812/v1/chat/completions \
  -H "Authorization: Bearer sk-xxxxxxxx" \
  -H "Content-Type: application/json" \
  -d '{"model":"claude_haiku_4_5_20251001","messages":[{"role":"user","content":"hello"}]}'
```

OpenAI SDK:

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://your-server:58812/v1",
    api_key="sk-xxxxxxxx",
)

response = client.chat.completions.create(
    model="claude_haiku_4_5_20251001",
    messages=[{"role": "user", "content": "hello"}],
)
print(response.choices[0].message.content)
```

## WebUI Security

The WebUI uses a single management token, not a username/password account system.

- Token is sent as `X-WebUI-Token`.
- Token is stored in browser `localStorage`.
- Query-string tokens are not accepted.
- Weak tokens trigger a startup warning.
- If `WEBUI_TOKEN` is unset, a strong token is auto-generated and printed to the logs.
- Failed management-token attempts are rate-limited per IP with temporary lockout
  (`security.webui_auth_max_failures` / `webui_auth_lockout_seconds`).

### Credential encryption at rest (optional)

By default `accounts.json` stores GitLab cookies/PATs in plaintext. To encrypt them
at rest, set a stable `DUOGATE_SECRET_KEY` (any long random string):

```bash
DUOGATE_SECRET_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')" python server.py
```

- Sensitive fields are encrypted with `enc:v1:` prefix (Fernet/AES); decrypted only in memory.
- Without the key, storage stays plaintext (backward compatible). Plaintext and encrypted
  entries can coexist and are migrated to encrypted on the next write.
- Requires `cryptography` (in `requirements.txt`). Keep the key stable — losing it makes
  existing encrypted accounts unrecoverable.

For public servers:

- Use a long random `WEBUI_TOKEN`.
- Keep `pool.allow_anonymous: false`.
- Prefer HTTPS reverse proxy.
- Consider firewall or IP allowlist.
- Protect `.env`, `accounts.json`, `api_keys.json`, and `config.yaml`.

## Runtime Data

These files contain runtime state and secrets (all gitignored):

- `accounts.json`: account pool, including GitLab auth values
- `api_keys.json`: generated API keys (stored as SHA-256 hashes)
- `request_logs.jsonl`: request and usage logs
- `audit_log.jsonl`: admin actions (account/key/config changes)
- `.env`: optional `WEBUI_TOKEN` / `DUOGATE_SECRET_KEY` for Docker
- `config.yaml`: service configuration (copy from `config.yaml.example`)

Under Docker, the first four live in `./data/` (the whole directory is mounted, not
individual files — single-file bind mounts break atomic writes with
"Errno 16 Device or resource busy"). `config.yaml` is mounted separately.

## Usage Dashboard

The WebUI usage page reads from `request_logs.jsonl` and shows:

- total requests
- success and failure counts
- success rate
- estimated prompt/completion tokens
- average latency
- grouping by endpoint, model, API key, and account label
- recent requests

Token counts are estimated from text length, not provider-side exact tokenization.

## Development

Production dependencies:

```bash
pip install -r requirements.txt
```

Development and tests:

```bash
pip install -r requirements-dev.txt
python -m pytest
```

The test suite (85 tests) covers account pool scheduling/credit-awareness, API keys,
storage helpers, server helpers, the Duo WS client, tool-call emulation, and the
OpenAI/Anthropic/Responses endpoints.

## Architecture

```text
OpenWebUI / ChatBox / SDK
        |
        v
    DuoGate
    - /v1/chat/completions
    - /v1/messages
    - /v1/responses
    - account pool
    - API key manager
    - usage log
        |
        v
GitLab Duo GraphQL + WebSocket workflow API
```

Core files:

- `server.py`: FastAPI app, routes, auth, rate limiting, WebUI entry
- `duo_ws_client.py`: GitLab Duo protocol client
- `account_pool.py`: account pool scheduling, credit-awareness, persistence
- `api_keys.py`: API key lifecycle, quota, and expiration
- `request_log.py`: JSONL request log, rotation, aggregation
- `tool_emulation.py`: prompt-based tool-call emulation for coding agents
- `crypto_utils.py`: optional credential encryption at rest
- `storage_utils.py`: atomic JSON writes
- `web/index.html`: single-file WebUI

## Protocol Notes

DuoGate talks to GitLab Duo through HTTP and WebSocket:

- GraphQL endpoint: `/api/graphql`
- Workflow creation: `createAiDuoWorkflow`
- Streaming receive path: GitLab Duo workflow WebSocket
- Cookie auth uses CSRF token extraction from GitLab HTML
- PAT auth is preferred for long-running deployments

See `PROTOCOL_ANALYSIS.md` for the reverse-engineering notes.

## License

MIT
