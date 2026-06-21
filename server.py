#!/usr/bin/env python3
"""
GitLab Duo Chat → OpenAI Compatible API Proxy (v2)
====================================================

基于真实逆向分析的 GitLab Duo Chat 协议构建。

协议发现 (2026-06-17 通过浏览器网络拦截验证):
==================================================
1. GitLab Duo Chat 使用 GraphQL 端点: POST /api/graphql
2. 聊天基于 Duo Workflow 系统 (Ai::DuoWorkflows::Workflow)
3. 消息通过 GraphQL mutation 发送到工作流
4. 响应通过 getWorkflowLatestCheckpoint 查询轮询
5. 工作流状态: INPUT_REQUIRED → processing → complete
6. 消息类型: user(用户) / agent(AI助手)
7. 认证: Cookie (_gitlab_session) + CSRF Token

功能：
- /v1/chat/completions — 完全兼容 OpenAI SDK
- 支持流式响应 (SSE)
- 多模型切换
- Cookie/Token 切换账号
- 多轮对话 (客户端重发完整 messages 历史；服务端逐次新建 workflow 承载上下文)

使用方式：
    pip install -r requirements.txt
    python server.py
"""

import asyncio
import json
import os
import re
import sys
import time
import uuid
import logging
import secrets
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Optional, AsyncGenerator, Dict, List, Any, Callable, Awaitable
from pathlib import Path

try:
    from fastapi import FastAPI, Request, HTTPException, Header, Query
    from fastapi.responses import JSONResponse, StreamingResponse, HTMLResponse, FileResponse
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.staticfiles import StaticFiles
    from pydantic import BaseModel, Field
    import httpx
    import yaml
except ImportError as e:
    print(f"Missing dependency: {e}")
    print("Run: pip install -r requirements.txt")
    sys.exit(1)

# Account pool (local modules)
sys.path.insert(0, str(Path(__file__).parent))
from account_pool import AccountPool, Account, SCHEDULE_STRATEGIES  # noqa: E402
from api_keys import ApiKeyManager  # noqa: E402
from duo_ws_client import DuoAgentClient, DEFAULT_MODEL as DEFAULT_DUO_MODEL  # noqa: E402
from rate_limit import RateLimiter as ImportedRateLimiter, rate_limit_key  # noqa: E402
from request_log import RequestLogStore  # noqa: E402
import tool_emulation as te  # noqa: E402


# ============================================================
# Configuration
# ============================================================

CONFIG_PATH = Path(__file__).parent / "config.yaml"

DEFAULT_CONFIG = {
    "server": {
        "host": "0.0.0.0",
        "port": 58812,
        "debug": False,
    },
    "gitlab": {
        "base_url": "https://gitlab.com",
        "auth_type": "cookie",       # cookie | token | session | oauth
        "auth_value": "",
        "graphql_endpoint": "/api/graphql",
        "timeout": 120,
        "default_model": "claude_haiku_4_5_20251001",
        # CSRF token (auto-fetched or manually set)
        "csrf_token": "",
        # Polling interval for workflow checkpoint (seconds)
        "poll_interval": 1.0,
        # Verify GitLab TLS certificates. Set false only for private GitLab with self-signed certs.
        "tls_verify": True,
    },
    "models": {
        # 默认 Haiku 4.5(最便宜 $)；完整列表用 WebUI「刷新模型」或 config.yaml
        "claude_haiku_4_5_20251001": {"provider": "anthropic", "identifier": "claude_haiku_4_5_20251001"},
    },
}


@dataclass
class AppConfig:
    host: str = "0.0.0.0"
    port: int = 58812
    debug: bool = False
    gitlab_base_url: str = "https://gitlab.com"
    auth_type: str = "cookie"
    auth_value: str = ""
    graphql_endpoint: str = "/api/graphql"
    timeout: int = 120
    default_model: str = "claude_haiku_4_5_20251001"
    csrf_token: str = ""
    poll_interval: float = 1.0
    max_poll_rounds: int = 180
    tls_verify: bool = True
    models: Dict[str, Dict[str, str]] = field(default_factory=dict)
    # Account pool
    pool_enabled: bool = True
    pool_strategy: str = "round_robin"
    pool_cooldown_seconds: int = 60
    pool_max_failures: int = 3
    pool_retry_count: int = 3
    pool_invalid_on_auth_error: bool = True
    # 单账号并发上限(0=不限)；给账号限速、降低被风控概率
    pool_max_concurrent_per_account: int = 0
    # WebUI access token (auto-generated if empty; protects management UI)
    webui_token: str = ""
    # Allow requests without auth header to use pool (vs require Authorization)
    allow_anonymous_pool: bool = False
    # 后台定期探活间隔(秒)，0=关闭
    pool_health_interval: int = 0
    # CORS 允许来源；["*"] 为全开(公网不推荐)
    cors_origins: List[str] = field(default_factory=lambda: ["*"])
    # 限流：对 /v1/chat/completions、/v1/messages、/v1/responses 生效
    rate_limit_enabled: bool = True
    rate_limit_rpm: int = 60          # 每个凭据/IP 每窗口最大请求数
    rate_limit_window: float = 60.0   # 窗口秒数
    # WebUI 管理令牌防爆破：同一 IP 在窗口内失败 N 次则锁定一段时间
    webui_auth_max_failures: int = 10
    webui_auth_lockout_seconds: int = 300
    # 对话历史截断：客户端每轮重发完整历史，长对话会 O(N²) 浪费 token/credits。
    # 只保留 system + 最近 N 轮 user/assistant，更早的丢弃。0=不截断(保留全部历史)。
    chat_max_history_turns: int = 0
    # 历史总字符上限(估算 token 用)。0=不限。两个限制谁先触发都生效。
    chat_max_history_chars: int = 0
    # 工具调用模拟(prompt-based function calling)：让 Codex/opencode 等需要 tools 的
    # agent 能在 Duo 之上工作。默认关(更费 credits 且非 100% 可靠)。
    tool_emulation_enabled: bool = False
    # 工具模拟时强制使用的模型。实测 claude_sonnet_4_5 稳定 100% 配合 <tool_call> 协议
    # (haiku 时好时坏、opus/gpt/codex 系列均拒绝)。开启工具模拟时无视客户端传来的
    # model，统一用这个；留空则不强制。
    tool_emulation_force_model: str = "claude_sonnet_4_5_20250929"


def load_config(path: Path = CONFIG_PATH) -> AppConfig:
    cfg_dict = DEFAULT_CONFIG.copy()
    if path.exists():
        with open(path, 'r', encoding='utf-8') as f:
            user_cfg = yaml.safe_load(f) or {}
        for section, values in user_cfg.items():
            if section in cfg_dict and isinstance(cfg_dict[section], dict):
                cfg_dict[section].update(values)
            else:
                cfg_dict[section] = values

    env_map = {
        ("server", "host"): "GITLAB_PROXY_HOST",
        ("server", "port"): "GITLAB_PROXY_PORT",
        ("gitlab", "auth_type"): "GITLAB_AUTH_TYPE",
        ("gitlab", "auth_value"): "GITLAB_AUTH_VALUE",
        ("gitlab", "base_url"): "GITLAB_BASE_URL",
        ("gitlab", "default_model"): "GITLAB_DEFAULT_MODEL",
        ("gitlab", "csrf_token"): "GITLAB_CSRF_TOKEN",
        ("gitlab", "tls_verify"): "GITLAB_TLS_VERIFY",
    }
    for (section, key), env_var in env_map.items():
        val = os.environ.get(env_var)
        if val is not None:
            if key == "port":
                val = int(val)
            elif key == "tls_verify":
                val = val.lower() in ("1", "true", "yes", "on")
            cfg_dict[section][key] = val

    sc = cfg_dict["server"]
    gc = cfg_dict["gitlab"]
    pool = cfg_dict.get("pool", {})
    rl = cfg_dict.get("rate_limit", {})
    sec = cfg_dict.get("security", {})
    chat = cfg_dict.get("chat", {})
    return AppConfig(
        host=sc.get("host", "0.0.0.0"),
        port=sc.get("port", 58812),
        cors_origins=sc.get("cors_origins", ["*"]),
        debug=sc.get("debug", False),
        gitlab_base_url=gc.get("base_url", "https://gitlab.com"),
        auth_type=gc.get("auth_type", "cookie"),
        auth_value=gc.get("auth_value", ""),
        graphql_endpoint=gc.get("graphql_endpoint", "/api/graphql"),
        timeout=gc.get("timeout", 120),
        default_model=gc.get("default_model", "claude_haiku_4_5_20251001"),
        csrf_token=gc.get("csrf_token", ""),
        poll_interval=gc.get("poll_interval", 1.0),
        max_poll_rounds=gc.get("max_poll_rounds", 180),
        tls_verify=gc.get("tls_verify", True),
        models=cfg_dict.get("models", DEFAULT_CONFIG["models"]),
        pool_enabled=pool.get("enabled", True),
        pool_strategy=pool.get("strategy", "round_robin"),
        pool_cooldown_seconds=pool.get("cooldown_seconds", 60),
        pool_max_failures=pool.get("max_failures", 3),
        pool_retry_count=pool.get("retry_count", 3),
        pool_invalid_on_auth_error=pool.get("invalid_on_auth_error", True),
        pool_max_concurrent_per_account=pool.get("max_concurrent_per_account", 0),
        webui_token=os.environ.get("WEBUI_TOKEN") or pool.get("webui_token", "") or cfg_dict.get("webui_token", ""),
        allow_anonymous_pool=pool.get("allow_anonymous", False),
        pool_health_interval=pool.get("health_interval", 0),
        rate_limit_enabled=rl.get("enabled", True),
        rate_limit_rpm=rl.get("rpm", 60),
        rate_limit_window=rl.get("window_seconds", 60.0),
        webui_auth_max_failures=sec.get("webui_auth_max_failures", 10),
        webui_auth_lockout_seconds=sec.get("webui_auth_lockout_seconds", 300),
        chat_max_history_turns=chat.get("max_history_turns", 0),
        chat_max_history_chars=chat.get("max_history_chars", 0),
        tool_emulation_enabled=chat.get("tool_emulation_enabled", False),
        tool_emulation_force_model=chat.get("tool_emulation_force_model", "claude_sonnet_4_5_20250929"),
    )


# ============================================================
# Pydantic Models (OpenAI-compatible)
# ============================================================

class ChatMessage(BaseModel):
    role: str
    content: Optional[str] = None
    name: Optional[str] = None
    tool_calls: Optional[List[Dict]] = None
    tool_call_id: Optional[str] = None


class ChatCompletionRequest(BaseModel):
    model: str = ""
    messages: List[ChatMessage] = Field(..., description="Chat messages")
    stream: bool = False
    temperature: Optional[float] = Field(default=None, ge=0, le=2)
    max_tokens: Optional[int] = Field(default=None, ge=1)
    top_p: Optional[float] = Field(default=None, ge=0, le=1)
    stop: Optional[List[str]] = None
    presence_penalty: Optional[float] = Field(default=None, ge=-2, le=2)
    frequency_penalty: Optional[float] = Field(default=None, ge=-2, le=2)
    # 接受但当前不透传给 Duo(避免客户端因未知字段 422)；命中时服务端会告警
    tools: Optional[List[Dict]] = None
    tool_choice: Optional[Any] = None
    response_format: Optional[Dict] = None
    user: Optional[str] = None
    conversation_id: Optional[str] = Field(
        default=None,
        description="预留字段，当前忽略。多轮上下文请按 OpenAI 标准方式重发完整 messages 历史即可；"
                    "服务端 workflow 续接尚未实现(见 README)"
    )
    resource: Optional[str] = Field(default=None, description="GitLab resource context")


class UsageInfo(BaseModel):
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0


class ChoiceMessage(BaseModel):
    role: str = "assistant"
    content: Optional[str] = None
    tool_calls: Optional[List[Dict]] = None


class ChatCompletionChoice(BaseModel):
    index: int = 0
    message: Optional[ChoiceMessage] = None
    delta: Optional[Dict[str, Any]] = None
    finish_reason: Optional[str] = None


class ChatCompletionResponse(BaseModel):
    id: str = ""
    object: str = "chat.completion"
    created: int = 0
    model: str = ""
    choices: List[ChatCompletionChoice] = []
    usage: Optional[UsageInfo] = None


class ModelInfo(BaseModel):
    id: str
    object: str = "model"
    created: int = 1700000000
    owned_by: str = "gitlab-duo"


class ModelListResponse(BaseModel):
    object: str = "list"
    data: List[ModelInfo] = []


# ============================================================
# GitLab Duo Chat Protocol Client (v2 - Workflow Based)
# ============================================================


# ============================================================
# FastAPI Application
# ============================================================

@asynccontextmanager
async def lifespan(app: "FastAPI"):
    # startup/shutdown 在下方定义；lifespan 在运行时调用，故此处前向引用无碍
    await startup()
    try:
        yield
    finally:
        await shutdown()


app = FastAPI(
    title="GitLab Duo Chat → OpenAI API Proxy v2",
    version="2.0.0",
    description="Convert GitLab Duo Chat (Duo Workflow) to OpenAI-compatible API. "
                "Based on real protocol reverse-engineering of gitlab.com.",
    lifespan=lifespan,
)

_boot_cors = load_config().cors_origins
app.add_middleware(
    CORSMiddleware,
    allow_origins=_boot_cors,
    # 通配来源时浏览器禁止携带凭据，故仅在限定来源时开启 credentials
    allow_credentials=(_boot_cors != ["*"]),
    allow_methods=["*"],
    allow_headers=["*"],
)

config: Optional[AppConfig] = None
pool: Optional[AccountPool] = None
api_key_mgr: Optional[ApiKeyManager] = None
rate_limiter: Optional["RateLimiter"] = None
request_log: Optional[RequestLogStore] = None
audit_log: Optional[RequestLogStore] = None   # 管理操作审计(复用 JSONL append/recent)
_live_models: List[Dict] = []   # 动态拉取的 GitLab 真实模型缓存
_live_models_ts: float = 0.0    # 模型缓存时间戳
_credits_cache: Dict[str, Dict] = {}   # account_id -> {data, ts} 额度缓存
CREDITS_TTL = 300               # 额度缓存秒数(5分钟)
MODELS_TTL = 21600              # 模型缓存秒数(6小时)

# Storage for the account pool.
# 数据目录可用 DUOGATE_DATA_DIR 指定(Docker 推荐挂载整个目录，而非单个文件——
# 对单文件 bind mount 做原子写 os.replace() 会因挂载点被占用而报 Errno 16 Device busy)。
_DATA_DIR = Path(os.environ.get("DUOGATE_DATA_DIR") or Path(__file__).parent)
try:
    _DATA_DIR.mkdir(parents=True, exist_ok=True)
except OSError:
    pass
POOL_STORAGE_PATH = _DATA_DIR / "accounts.json"
API_KEYS_STORAGE_PATH = _DATA_DIR / "api_keys.json"
REQUEST_LOG_PATH = _DATA_DIR / "request_logs.jsonl"
AUDIT_LOG_PATH = _DATA_DIR / "audit_log.jsonl"
WEB_DIR = Path(__file__).parent / "web"


def _mask_secret(value: str, head: int = 4, tail: int = 4) -> str:
    """Mask a secret for logs while keeping it recognizable."""
    if not value:
        return ""
    if len(value) <= head + tail:
        return "***"
    return f"{value[:head]}...{value[-tail:]}"


_WEAK_TOKENS = {
    "123456", "1234567", "12345678", "123456789", "000000", "111111",
    "password", "passwd", "admin", "root", "token", "webui", "changeme",
    "test", "secret", "gitlab", "duo", "abc123", "qwerty",
}


def _is_weak_token(token: str) -> bool:
    """管理令牌是否过弱：太短或属于常见弱口令。"""
    t = (token or "").strip()
    return len(t) < 12 or t.lower() in _WEAK_TOKENS


class RateLimiter:
    """简单滑动窗口限流：同一 key 在 window 秒内最多 limit 次请求。

    内存实现，单进程足够；limit<=0 表示不限流。allow() 无 await，
    在 asyncio 单线程事件循环里对单个 key 的检查是原子的。
    """

    def __init__(self, limit: int, window: float = 60.0):
        self.limit = limit
        self.window = window
        self._hits: Dict[str, deque] = {}

    def allow(self, key: str, now: Optional[float] = None) -> tuple:
        """返回 (是否放行, 需等待秒数)。"""
        if self.limit <= 0:
            return True, 0.0
        if now is None:
            now = time.monotonic()
        dq = self._hits.setdefault(key, deque())
        cutoff = now - self.window
        while dq and dq[0] <= cutoff:
            dq.popleft()
        if len(dq) >= self.limit:
            return False, max(0.0, self.window - (now - dq[0]))
        dq.append(now)
        return True, 0.0


def _rate_limit_key(request: Request, authorization: Optional[str]) -> str:
    """限流维度：有凭据按凭据哈希(每个 API key/cookie 独立配额)，否则按来源 IP。"""
    client = request.client.host if request.client else "unknown"
    return rate_limit_key(client, authorization)


RateLimiter = ImportedRateLimiter


class AuthGuard:
    """WebUI 管理令牌的防爆破：按来源 IP 统计认证失败，超阈值临时锁定。

    限流器只覆盖推理端点，管理端点(账号池/密钥)此前对令牌爆破不设防。
    令牌虽是长随机串、爆破不现实，但加这一层是廉价的纵深防御。内存态、单进程。
    """

    def __init__(self, max_failures: int = 10, window: float = 300.0, lockout: float = 300.0):
        self.max_failures = max_failures
        self.window = window
        self.lockout = lockout
        self._fails: Dict[str, deque] = {}
        self._locked: Dict[str, float] = {}

    def locked_for(self, ip: str) -> float:
        """返回该 IP 剩余锁定秒数(0=未锁定)。"""
        now = time.monotonic()
        until = self._locked.get(ip)
        if until is None:
            return 0.0
        if now >= until:
            self._locked.pop(ip, None)
            self._fails.pop(ip, None)
            return 0.0
        return until - now

    def record_failure(self, ip: str) -> None:
        now = time.monotonic()
        dq = self._fails.setdefault(ip, deque())
        cutoff = now - self.window
        while dq and dq[0] <= cutoff:
            dq.popleft()
        dq.append(now)
        if len(dq) >= self.max_failures:
            self._locked[ip] = now + self.lockout
            dq.clear()
            logging.warning("[auth] IP %s 认证失败过多，锁定 %ds", ip, int(self.lockout))

    def record_success(self, ip: str) -> None:
        self._fails.pop(ip, None)
        self._locked.pop(ip, None)


auth_guard = AuthGuard()


def _resolve_expiry(body: dict) -> float:
    """从请求 body 解析过期 unix ts：优先 expires_at(绝对)，否则 expires_in_days(相对)。0=不过期。"""
    if body.get("expires_at") is not None:
        return max(0.0, float(body["expires_at"]))
    days = body.get("expires_in_days")
    if days is not None and float(days) > 0:
        return time.time() + float(days) * 86400
    return 0.0


def _enforce_rate_limit(request: Request, authorization: Optional[str]) -> None:
    if not rate_limiter:
        return
    ok, retry = rate_limiter.allow(_rate_limit_key(request, authorization))
    if not ok:
        raise HTTPException(
            status_code=429,
            detail=f"请求过于频繁，请约 {retry:.1f}s 后重试",
            headers={"Retry-After": str(int(retry) + 1)},
        )


def _request_identity(request: Request, is_api_key: bool, is_webui: bool, req_auth: Optional[str]) -> Dict[str, str]:
    if is_api_key:
        return {"auth_kind": "api_key", "api_key_label": getattr(request.state, "api_key_label", "api_key")}
    if is_webui:
        return {"auth_kind": "webui", "api_key_label": "webui"}
    if req_auth:
        return {"auth_kind": "direct_auth", "api_key_label": "direct_auth"}
    return {"auth_kind": "anonymous", "api_key_label": "anonymous"}


async def _log_request(record: Dict[str, Any]) -> None:
    if not request_log:
        return
    try:
        await request_log.append(record)
    except Exception:
        logging.exception("failed to write request log")


# 工具模拟调试：设环境变量 DUOGATE_TOOL_DEBUG=1 时，把每次工具模拟请求的
# prompt 尾部 + 模型原始回复 + 解析结果写到 tool_debug.log，便于定位"模型有没有按格式输出"。
def _tool_debug(endpoint: str, prompt: str, reply: str, parsed_calls) -> None:
    if os.environ.get("DUOGATE_TOOL_DEBUG") != "1":
        return
    try:
        from pathlib import Path as _P
        with (_P(__file__).parent / "tool_debug.log").open("a", encoding="utf-8") as f:
            f.write("=" * 70 + f"\n[{time.strftime('%H:%M:%S')}] endpoint={endpoint}\n")
            f.write(f"--- PROMPT tail (last 800 chars) ---\n{prompt[-800:]}\n")
            f.write(f"--- MODEL REPLY (raw, {len(reply)} chars) ---\n{reply}\n")
            f.write(f"--- PARSED tool_calls: {len(parsed_calls or [])} ---\n")
            for c in (parsed_calls or []):
                f.write(f"    {c['function']['name']}({c['function']['arguments']})\n")
            f.write("\n")
    except Exception:
        pass


async def _audit(request: Request, action: str, **detail: Any) -> None:
    """记录一次管理操作(增删账号/密钥、切换、改配置等)，便于事后追溯。

    单 WebUI token 模式下无用户身份，故只记来源 IP + UA + 动作 + 关键参数(不含密钥明文)。
    """
    if not audit_log:
        return
    try:
        await audit_log.append({
            "action": action,
            "client": request.client.host if request.client else "unknown",
            "ua": request.headers.get("user-agent", "")[:160],
            **detail,
        })
    except Exception:
        logging.exception("failed to write audit log")


def _usage_record(
    request: Request,
    endpoint: str,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
    content: str,
    started_at: float,
    errored: bool,
    req_auth: Optional[str],
    is_api_key: bool,
    is_webui: bool,
    stream: bool,
) -> Dict[str, Any]:
    identity = _request_identity(request, is_api_key, is_webui, req_auth)
    account_label = "pool" if not req_auth and (is_api_key or is_webui or config.allow_anonymous_pool) else "direct"
    return {
        "endpoint": endpoint,
        "model": model,
        "success": not errored,
        "stream": stream,
        "duration_ms": round((time.monotonic() - started_at) * 1000, 1),
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "response_chars": len(content or ""),
        "client": request.client.host if request.client else "unknown",
        "account_label": account_label,
        **identity,
    }


def _print_login_banner(token: str, generated: bool, port: int) -> None:
    """醒目打印 WebUI 登录令牌(纯 ASCII 边框，避免 Windows GBK 控制台编码报错)。
    Docker 后台部署时，用户用 `docker compose logs` 就能找到首次登录密码。"""
    bar = "=" * 60
    logging.info("")
    logging.info(bar)
    logging.info("  WebUI 登录令牌 (WebUI Login Token)%s",
                 " [本次自动生成]" if generated else "")
    logging.info("")
    logging.info("      %s", token)
    logging.info("")
    logging.info("  登录地址: http://localhost:%s/web", port)
    if generated:
        logging.info("  注意: 令牌随机生成，重启会变。想固定密码请设环境变量")
        logging.info("        WEBUI_TOKEN，或 config.yaml 的 pool.webui_token。")
    logging.info(bar)
    logging.info("")


async def startup():
    global config, pool, api_key_mgr, rate_limiter, request_log, audit_log, auth_guard
    config = load_config()
    # 在 uvicorn 之后强制重配 root logger，否则下面的 banner/WebUI 令牌会被丢弃
    logging.basicConfig(level=logging.DEBUG if config.debug else logging.INFO, force=True)

    # Initialize account pool
    pool = AccountPool(
        storage_path=POOL_STORAGE_PATH,
        strategy=config.pool_strategy,
        cooldown_seconds=config.pool_cooldown_seconds,
        max_consecutive_failures=config.pool_max_failures,
        invalid_on_auth_error=config.pool_invalid_on_auth_error,
        max_concurrent_per_account=config.pool_max_concurrent_per_account,
    )
    await pool.load()

    # Initialize API key manager
    api_key_mgr = ApiKeyManager(API_KEYS_STORAGE_PATH)
    await api_key_mgr.load()
    request_log = RequestLogStore(REQUEST_LOG_PATH)
    audit_log = RequestLogStore(AUDIT_LOG_PATH, max_lines=20000)

    # Auto-generate a WebUI access token if none set; warn on weak ones
    token_was_generated = False
    if not config.webui_token:
        config.webui_token = secrets.token_urlsafe(16)
        token_was_generated = True
    elif _is_weak_token(config.webui_token):
        logging.warning(
            "[WebUI] 管理令牌过弱(%s)，公网/内网暴露时易被爆破。"
            "建议在 config.yaml 把 webui_token 留空以自动生成强令牌，或设为长随机串。",
            _mask_secret(config.webui_token),
        )

    # Rate limiter (per credential/IP)
    rate_limiter = (
        RateLimiter(config.rate_limit_rpm, config.rate_limit_window)
        if config.rate_limit_enabled and config.rate_limit_rpm > 0 else None
    )

    # WebUI 管理令牌防爆破
    auth_guard = AuthGuard(
        max_failures=config.webui_auth_max_failures,
        lockout=config.webui_auth_lockout_seconds,
    )

    # 静态加密状态
    try:
        import crypto_utils
        if crypto_utils.encryption_enabled():
            logging.info("[security] 凭据静态加密：已启用 (DUOGATE_SECRET_KEY)")
        else:
            logging.info("[security] 凭据静态加密：未启用 (accounts.json 为明文；"
                         "设 DUOGATE_SECRET_KEY 可加密)")
    except Exception:
        pass

    logging.info("=" * 60)
    logging.info("  GitLab Duo Proxy v2 (Workflow-Based) + Account Pool")
    logging.info(f"  Listening: http://{config.host}:{config.port}")
    logging.info(f"  WebUI:     http://{config.host}:{config.port}/web")
    logging.info(f"  WebUI Token: {_mask_secret(config.webui_token)}")
    logging.info(f"  Auth Type: {config.auth_type}")
    logging.info(f"  Base URL: {config.gitlab_base_url}")
    logging.info(f"  Models:    {', '.join(config.models.keys())}")
    pool_cfg = await pool.get_config()
    logging.info(f"  Pool: enabled={config.pool_enabled} strategy={pool_cfg['strategy']} "
                 f"accounts={pool_cfg['total_accounts']} active={pool_cfg['active_accounts']}")
    if rate_limiter:
        logging.info(f"  RateLimit: {config.rate_limit_rpm} 次 / {int(config.rate_limit_window)}s (按凭据/IP)")
    else:
        logging.info("  RateLimit: 关闭")
    logging.info("=" * 60)

    # 醒目打印登录令牌(尤其方便 Docker 后台部署的用户找到首次登录密码)
    _print_login_banner(config.webui_token, token_was_generated, config.port)

    if config.pool_health_interval and config.pool_health_interval > 0:
        asyncio.create_task(_health_loop())
        logging.info(f"[pool] 后台健康检查已启用，间隔 {max(60, config.pool_health_interval)}s")


@app.get("/health")
async def health():
    return {"status": "ok", "service": "gitlab-duo-proxy-v2", "version": "2.0.0"}


@app.get("/v1/models", response_model=ModelListResponse)
async def list_models():
    # 优先返回动态拉取并缓存的 GitLab 真实模型；否则回退 config.models
    if _live_models:
        data = [ModelInfo(id=m["ref"], owned_by=(m.get("provider") or "gitlab")) for m in _live_models]
    else:
        data = [ModelInfo(id=k, owned_by=v.get("provider", "gitlab")) for k, v in config.models.items()]
    return ModelListResponse(data=data)


@app.post("/v1/models/refresh")
async def refresh_models(request: Request, force: bool = False):
    """从一个活跃账号动态拉取 GitLab Duo 真实可用模型。6小时缓存，?force=true 强制刷新。"""
    await _require_webui(request)
    global _live_models, _live_models_ts
    # 缓存命中(模型列表很少变)直接返回，不打 GitLab
    if not force and _live_models and (time.time() - _live_models_ts < MODELS_TTL):
        return {"status": "ok", "count": len(_live_models), "models": _live_models, "cached": True}
    acc = await pool.acquire() if pool else None
    if acc is None:
        raise HTTPException(status_code=503, detail="账号池无可用账号")
    try:
        duo = DuoAgentClient(acc.auth_value, base_url=config.gitlab_base_url,
                             tls_verify=config.tls_verify, auth_type=acc.auth_type)
        res = await duo.list_models()
        await pool.report_success(acc.id)
    except Exception as e:
        await pool.report_failure(acc.id, str(e))
        raise HTTPException(status_code=502, detail=f"拉取模型失败: {e}")
    _live_models = res.get("models") or []
    _live_models_ts = time.time()
    return {"status": "ok", "count": len(_live_models),
            "default": res.get("default"), "models": _live_models}


def _resolve_model_identifier(model: str) -> str:
    """把 OpenAI 风格 model 名解析为 GitLab WS 的 user_selected_model_identifier。

    解析顺序：
      1. config.models[model].identifier（精确命中）
      2. 归一化(点/横线→下划线)后再查 config.models（让 gpt-5.5 命中 gpt_5_5）
      3. 名字本身像 GitLab identifier(含下划线、无 / . -)则直接透传
      4. 回退默认
    """
    if not model:
        return DEFAULT_DUO_MODEL
    cfg = config.models.get(model, {}) or {}
    ident = cfg.get("identifier")
    if ident:
        return ident
    norm = model.replace(".", "_").replace("-", "_")
    cfg2 = config.models.get(norm, {}) or {}
    if cfg2.get("identifier"):
        return cfg2["identifier"]
    if "_" in model and "/" not in model and "." not in model and "-" not in model:
        return model
    return DEFAULT_DUO_MODEL


def _detect_unsupported(req: "ChatCompletionRequest") -> List[str]:
    """检测请求里 Duo Chat 无法处理、会被静默忽略的能力，返回告警标签列表。"""
    warns = []
    if req.tools:
        warns.append("tools")
    if req.response_format:
        warns.append("response_format")
    for m in req.messages:
        c = m.content
        if isinstance(c, list) and any(
            isinstance(b, dict) and b.get("type") in ("image_url", "image", "input_image")
            for b in c
        ):
            warns.append("image_input")
            break
    return warns


def _msg_field(m, key):
    """从 message(dict 或 pydantic 对象)取字段。"""
    return getattr(m, key, None) if not isinstance(m, dict) else m.get(key)


def _msg_text(m) -> str:
    """取 message 文本内容；content 可能是字符串或 OpenAI/Anthropic 的 block 数组。"""
    c = _msg_field(m, "content")
    if isinstance(c, list):
        c = "".join(b.get("text", "") if isinstance(b, dict) else str(b) for b in c)
    return c or ""


def _truncate_history(messages, max_turns: int = 0, max_chars: int = 0):
    """按"最近 N 轮 / 最多 M 字符"截断对话历史，system 消息始终保留。

    客户端每轮重发完整历史，长对话会 O(N²) 浪费 token/credits。
    这里只保留最近的若干非 system 消息(从尾部往前累计)，更早的丢弃。
    两个上限谁先触发都生效；都为 0 时原样返回(不截断)。
    返回截断后的 message 列表(保持原始顺序：system 在前)。
    """
    if max_turns <= 0 and max_chars <= 0:
        return list(messages)

    systems, convo = [], []
    for m in messages:
        role = (_msg_field(m, "role") or "").upper()
        (systems if role == "SYSTEM" else convo).append(m)

    # 1 轮 = 1 条 user + (可选)1 条 assistant，这里按"消息条数 = 轮数 * 2"近似
    max_msgs = max_turns * 2 if max_turns > 0 else len(convo)
    kept_rev, chars = [], 0
    for m in reversed(convo):
        if max_turns > 0 and len(kept_rev) >= max_msgs:
            break
        t = len(_msg_text(m))
        if max_chars > 0 and kept_rev and (chars + t) > max_chars:
            break
        kept_rev.append(m)
        chars += t
    kept = list(reversed(kept_rev))
    # 截断后若开头是 assistant(它的 user 被切掉了)，去掉这条"无头"回复，
    # 让保留的历史从一条完整的 user 开始，模型看到的对话更连贯。
    while kept and (_msg_field(kept[0], "role") or "").upper() == "ASSISTANT":
        kept.pop(0)
    return systems + kept


def _normalize_responses_input(items) -> list:
    """把 OpenAI Responses 的 input 数组归一化为 {role, content, ...} 列表。

    Responses 用专门的 item 类型表达工具往返(普通 message 仍是 role/content)：
      - {"type":"function_call", "name", "arguments", "call_id"}  → 上一轮模型的工具调用
      - {"type":"function_call_output", "call_id", "output"}      → 工具执行结果
    分别转成 assistant(带 tool_calls) 和 tool 消息，让 _build_prompt 能回放工具循环。
    """
    out = []
    for it in items:
        if not isinstance(it, dict):
            out.append(it); continue
        t = it.get("type")
        if t == "function_call":
            out.append({"role": "assistant", "content": "", "tool_calls": [{
                "id": it.get("call_id") or it.get("id") or "",
                "function": {"name": it.get("name", ""), "arguments": it.get("arguments", "")},
            }]})
        elif t == "function_call_output":
            out.append({"role": "tool", "name": it.get("call_id", "tool"),
                        "content": it.get("output", "")})
        else:
            out.append(it)
    return out


def _build_prompt_from_messages(messages, system: str = "", sanitize: bool = False) -> str:
    """把多轮 messages(+可选 system) 合并成单个 prompt(Duo Chat 单消息发送)。

    若 config 配置了历史上限，会先截断(只保留 system + 最近若干轮)再拼接。
    sanitize=True 时(工具模拟场景)，先清洗掉历史里"拒绝工具能力"的污染回复，
    避免模型顺着旧的拒绝继续拒绝(上下文污染死循环)。
    """
    if sanitize:
        messages = te.sanitize_history(
            messages,
            get_role=lambda m: _msg_field(m, "role"),
            get_text=_msg_text,
        )
    if config:
        messages = _truncate_history(
            messages,
            max_turns=getattr(config, "chat_max_history_turns", 0),
            max_chars=getattr(config, "chat_max_history_chars", 0),
        )
    parts = []
    if system:
        parts.append(f"[System]\n{system}")
    for m in messages:
        role = (_msg_field(m, "role") or "").upper()
        c = _msg_text(m)
        if role == "SYSTEM":
            parts.append(f"[System]\n{c}")
        elif role == "ASSISTANT":
            # assistant 之前若发起过工具调用，回放成文本让模型记得自己调了什么
            tcs = _msg_field(m, "tool_calls")
            if tcs:
                for tc in tcs:
                    fn = (tc.get("function") if isinstance(tc, dict) else None) or {}
                    parts.append(f"[Assistant 调用工具] {fn.get('name','')}({fn.get('arguments','')})")
            if c:
                parts.append(f"[Assistant]\n{c}")
        elif role in ("TOOL", "FUNCTION"):
            parts.append(te.format_tool_result_message(m))
        else:
            parts.append(c)
    return "\n\n".join(parts)


async def _authorize(request: Request, authorization: Optional[str]):
    """统一认证决策，返回 (req_auth, is_api_key, is_webui)。验证 API key 有效性。"""
    is_webui = _check_webui_token(request)
    req_auth = None
    is_api_key = False
    api_key_raw = None
    if authorization:
        token = authorization.strip()
        if token.startswith("Bearer "):
            token = token[7:].strip()
        if token.startswith("sk-"):
            is_api_key = True
            api_key_raw = token
        else:
            req_auth = token
    if is_api_key and api_key_mgr:
        key_obj = await api_key_mgr.verify(api_key_raw)
        if not key_obj or not key_obj.enabled:
            raise HTTPException(status_code=401, detail="Invalid or revoked API key")
        if key_obj.is_expired():
            raise HTTPException(status_code=403, detail="API key 已过期")
        if key_obj.quota_exceeded():
            raise HTTPException(status_code=429, detail="API key 已达请求配额上限")
        request.state.api_key_label = f"{key_obj.name} ({key_obj.id})"
        await api_key_mgr.report_usage(api_key_raw)
    return req_auth, is_api_key, is_webui


async def _generate_text(prompt: str, model: str, req_auth, is_api_key, is_webui):
    """统一对话核心：账号池(带重试/故障切换)或单账号，逐段 yield 纯文本 delta。

    所有 OpenAI/Anthropic/Responses 端点都复用此生成器，只在外层做格式包装。
    末尾若出错，yield 一个以 \\x00ERR 开头的标记串（外层据此判失败）。
    """
    use_pool = (
        config.pool_enabled and pool is not None and not req_auth
        and (config.allow_anonymous_pool or is_api_key or is_webui)
    )
    if use_pool:
        summary = await pool.get_summary()
        if (summary.get("by_status", {}) or {}).get("active", 0) == 0:
            if config.auth_value and config.auth_value.strip() not in ("", "_gitlab_session=YOUR_SESSION_HERE; _gitlab_session_random=..."):
                use_pool = False
            else:
                yield "\x00ERR账号池中没有可用账号，请先在 WebUI 添加 GitLab 账号"
                return

    model_identifier = _resolve_model_identifier(model)

    if use_pool:
        tried: List[str] = []
        last_error = "No available account"
        for attempt in range(max(1, config.pool_retry_count)):
            account = await pool.acquire(exclude=tried)
            if account is None:
                break
            tried.append(account.id)
            duo = DuoAgentClient(account.auth_value, base_url=config.gitlab_base_url,
                                 model_identifier=model_identifier, tls_verify=config.tls_verify,
                                 timeout=config.timeout, auth_type=account.auth_type)
            got = False
            err = None
            reported = False
            try:
                async for chunk in duo.chat_stream(prompt=prompt, model_name=model):
                    if chunk.startswith("data: ") and "[DONE]" not in chunk:
                        try:
                            ch = json.loads(chunk[6:])["choices"][0]
                            content = (ch.get("delta") or {}).get("content", "")
                            if ch.get("finish_reason") == "error":
                                err = content or "对话失败"
                                continue
                            if content:
                                got = True
                                yield content
                        except (json.JSONDecodeError, IndexError, KeyError):
                            pass
                if got:
                    await pool.report_success(account.id); reported = True
                    return
                last_error = err or "未产出内容"
                await pool.report_failure(account.id, last_error); reported = True
            except Exception as e:
                last_error = str(e)
                await pool.report_failure(account.id, last_error); reported = True
                if got:
                    return
            finally:
                # 客户端断连/取消会以 GeneratorExit/CancelledError 提前结束本生成器，
                # 此时不会走 report_*，需在此释放 in_flight，否则该账号并发计数泄漏。
                if not reported:
                    await pool.release(account.id)
        yield f"\x00ERR所有账号均失败: {last_error}"
        return

    # 单账号路径
    auth_value = req_auth or config.auth_value
    nonpool_auth_type = "token" if (auth_value or "").strip().startswith(("glpat-", "gldt-")) else config.auth_type
    duo = DuoAgentClient(auth_value, base_url=config.gitlab_base_url,
                         model_identifier=model_identifier, tls_verify=config.tls_verify,
                         timeout=config.timeout, auth_type=nonpool_auth_type)
    got = False
    async for chunk in duo.chat_stream(prompt, model_name=model):
        if chunk.startswith("data: ") and "[DONE]" not in chunk:
            try:
                ch = json.loads(chunk[6:])["choices"][0]
                content = (ch.get("delta") or {}).get("content", "")
                if ch.get("finish_reason") == "error":
                    if not got:
                        yield "\x00ERR" + (content or "对话失败")
                        return
                    continue
                if content:
                    got = True
                    yield content
            except (json.JSONDecodeError, IndexError, KeyError):
                pass
    if not got:
        yield "\x00ERR未产出内容"


@app.post("/v1/chat/completions")
async def chat_completions(req: ChatCompletionRequest, request: Request, authorization: Optional[str] = Header(None)):
    if not config:
        raise HTTPException(status_code=503, detail="Service not initialized")

    req_auth, is_api_key, is_webui = await _authorize(request, authorization)
    _enforce_rate_limit(request, authorization)
    started_at = time.monotonic()
    model = req.model or config.default_model
    completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
    created_ts = int(time.time())
    # 工具调用模拟：开启且请求带 tools 时，清洗历史污染 + 注入工具协议
    emulate_tools = config.tool_emulation_enabled and te.has_tools(req.tools)
    # 工具模拟下强制用配合的模型(opus/gpt 会拒绝工具协议，只有 haiku 稳定)
    if emulate_tools and config.tool_emulation_force_model and model != config.tool_emulation_force_model:
        logging.info("[chat] 工具模拟：模型 %s 已强制切换为 %s", model, config.tool_emulation_force_model)
        model = config.tool_emulation_force_model
    prompt = _build_prompt_from_messages(req.messages, sanitize=emulate_tools)
    if emulate_tools:
        tsp = te.build_tools_system_prompt(req.tools)
        if tsp:
            prompt = f"[System]\n{tsp}\n\n{prompt}{te.build_tools_reminder(req.tools)}"
    prompt_tokens = max(1, len(prompt) // 4)
    unsupported = _detect_unsupported(req)
    if emulate_tools and "tools" in unsupported:
        unsupported.remove("tools")   # 已用模拟处理，不再标记为"忽略"
    if unsupported:
        logging.warning("[chat] 请求含 Duo 不支持的能力，将被忽略: %s", ",".join(unsupported))
    warn_headers = {"X-DuoGate-Unsupported": ",".join(unsupported)} if unsupported else {}

    if req.stream:
        async def sse():
            # 首个 role chunk
            head = {"id": completion_id, "object": "chat.completion.chunk", "created": created_ts,
                    "model": model, "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}]}
            yield f"data: {json.dumps(head)}\n\n"
            errored = False
            stream_parts = []
            async for delta in _generate_text(prompt, model, req_auth, is_api_key, is_webui):
                if await request.is_disconnected():
                    break   # 客户端已断开/取消：停止消费，关闭到 GitLab 的连接，省额度
                if delta.startswith("\x00ERR"):
                    delta = f"[Proxy Error] {delta[4:]}"; errored = True
                stream_parts.append(delta)
                # 工具模拟时先缓冲不外发(<tool_call> 标签需完整解析)，结束统一发
                if not emulate_tools:
                    ck = {"id": completion_id, "object": "chat.completion.chunk", "created": created_ts,
                          "model": model, "choices": [{"index": 0, "delta": {"content": delta}, "finish_reason": None}]}
                    yield f"data: {json.dumps(ck)}\n\n"
            stream_content = "".join(stream_parts)
            fin_reason = "error" if errored else "stop"
            if emulate_tools and not errored:
                clean, calls = te.parse_tool_calls(stream_content)
                _tool_debug("chat.completions/stream", prompt, stream_content, calls)
                if calls:
                    if clean:
                        ck = {"id": completion_id, "object": "chat.completion.chunk", "created": created_ts,
                              "model": model, "choices": [{"index": 0, "delta": {"content": clean}, "finish_reason": None}]}
                        yield f"data: {json.dumps(ck)}\n\n"
                    tcs = [{"index": i, "id": c["id"], "type": "function",
                            "function": c["function"]} for i, c in enumerate(calls)]
                    ck = {"id": completion_id, "object": "chat.completion.chunk", "created": created_ts,
                          "model": model, "choices": [{"index": 0, "delta": {"tool_calls": tcs}, "finish_reason": None}]}
                    yield f"data: {json.dumps(ck)}\n\n"
                    fin_reason = "tool_calls"
                else:
                    ck = {"id": completion_id, "object": "chat.completion.chunk", "created": created_ts,
                          "model": model, "choices": [{"index": 0, "delta": {"content": stream_content}, "finish_reason": None}]}
                    yield f"data: {json.dumps(ck)}\n\n"
            fin = {"id": completion_id, "object": "chat.completion.chunk", "created": created_ts,
                   "model": model, "choices": [{"index": 0, "delta": {}, "finish_reason": fin_reason}]}
            yield f"data: {json.dumps(fin)}\n\n"
            yield "data: [DONE]\n\n"
            await _log_request(_usage_record(
                request, "chat.completions", model, prompt_tokens, max(0, len(stream_content) // 4), stream_content,
                started_at, errored, req_auth, is_api_key, is_webui, True,
            ))
        return StreamingResponse(sse(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "Connection": "keep-alive",
                                          "X-Accel-Buffering": "no", **warn_headers})

    parts, errored = [], False
    async for delta in _generate_text(prompt, model, req_auth, is_api_key, is_webui):
        if await request.is_disconnected():
            break   # 客户端已断开：停止消费，关闭到 GitLab 的连接，省额度
        if delta.startswith("\x00ERR"):
            errored = True; parts = [f"[Proxy Error] {delta[4:]}"]; break
        parts.append(delta)
    content = "".join(parts)
    completion_tokens = max(0, len(content) // 4)
    # 工具模拟：从纯文本里解析出工具调用，按 OpenAI 格式返回
    tool_calls = None
    finish = "error" if errored else "stop"
    if emulate_tools and not errored:
        clean, calls = te.parse_tool_calls(content)
        _tool_debug("chat.completions", prompt, content, calls)
        if calls:
            content = clean or None
            tool_calls = calls
            finish = "tool_calls"
    await _log_request(_usage_record(
        request, "chat.completions", model, prompt_tokens, completion_tokens, "".join(parts),
        started_at, errored, req_auth, is_api_key, is_webui, False,
    ))
    response = ChatCompletionResponse(
        id=completion_id, object="chat.completion", created=created_ts, model=model,
        choices=[ChatCompletionChoice(index=0,
                                      message=ChoiceMessage(role="assistant", content=content,
                                                            tool_calls=tool_calls),
                                      finish_reason=finish)],
        usage=UsageInfo(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens,
                        total_tokens=prompt_tokens + completion_tokens),
    )
    return JSONResponse(content=json.loads(response.model_dump_json()), headers=warn_headers)


# ============================================================
# Anthropic Messages API 兼容 (POST /v1/messages)
# ============================================================

@app.post("/v1/messages")
async def anthropic_messages(request: Request, authorization: Optional[str] = Header(None),
                             x_api_key: Optional[str] = Header(None)):
    """Anthropic Messages 格式。Authorization 或 x-api-key 均可。"""
    if not config:
        raise HTTPException(status_code=503, detail="Service not initialized")
    body = await request.json()
    # Anthropic 用 x-api-key 传 key
    auth = authorization or (f"Bearer {x_api_key}" if x_api_key else None)
    req_auth, is_api_key, is_webui = await _authorize(request, auth)
    _enforce_rate_limit(request, auth)
    started_at = time.monotonic()

    model = body.get("model") or config.default_model
    system = body.get("system") or ""
    if isinstance(system, list):
        system = "".join(b.get("text", "") if isinstance(b, dict) else str(b) for b in system)
    messages = body.get("messages") or []
    stream = bool(body.get("stream"))
    prompt = _build_prompt_from_messages(messages, system=system)
    prompt_tokens = max(1, len(prompt) // 4)
    msg_id = f"msg_{uuid.uuid4().hex[:24]}"

    if stream:
        async def sse():
            def ev(t, d): return f"event: {t}\ndata: {json.dumps(d)}\n\n"
            yield ev("message_start", {"type": "message_start", "message": {
                "id": msg_id, "type": "message", "role": "assistant", "model": model,
                "content": [], "stop_reason": None, "usage": {"input_tokens": prompt_tokens, "output_tokens": 0}}})
            yield ev("content_block_start", {"type": "content_block_start", "index": 0,
                                             "content_block": {"type": "text", "text": ""}})
            errored = False
            stream_parts = []
            async for delta in _generate_text(prompt, model, req_auth, is_api_key, is_webui):
                if await request.is_disconnected():
                    break   # 客户端已断开/取消：停止消费，关闭到 GitLab 的连接，省额度
                if delta.startswith("\x00ERR"):
                    delta = f"[Proxy Error] {delta[4:]}"; errored = True
                stream_parts.append(delta)
                yield ev("content_block_delta", {"type": "content_block_delta", "index": 0,
                                                 "delta": {"type": "text_delta", "text": delta}})
            yield ev("content_block_stop", {"type": "content_block_stop", "index": 0})
            yield ev("message_delta", {"type": "message_delta",
                                       "delta": {"stop_reason": "end_turn" if not errored else "stop_sequence"},
                                       "usage": {"output_tokens": 1}})
            yield ev("message_stop", {"type": "message_stop"})
            stream_content = "".join(stream_parts)
            await _log_request(_usage_record(
                request, "messages", model, prompt_tokens, max(0, len(stream_content) // 4), stream_content,
                started_at, errored, req_auth, is_api_key, is_webui, True,
            ))
        return StreamingResponse(sse(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"})

    parts, errored = [], False
    async for delta in _generate_text(prompt, model, req_auth, is_api_key, is_webui):
        if await request.is_disconnected():
            break   # 客户端已断开：停止消费，关闭到 GitLab 的连接，省额度
        if delta.startswith("\x00ERR"):
            errored = True; parts = [f"[Proxy Error] {delta[4:]}"]; break
        parts.append(delta)
    content = "".join(parts)
    out_tokens = max(0, len(content) // 4)
    await _log_request(_usage_record(
        request, "messages", model, prompt_tokens, out_tokens, content,
        started_at, errored, req_auth, is_api_key, is_webui, False,
    ))
    return JSONResponse(content={
        "id": msg_id, "type": "message", "role": "assistant", "model": model,
        "content": [{"type": "text", "text": content}],
        "stop_reason": "end_turn" if not errored else "stop_sequence", "stop_sequence": None,
        "usage": {"input_tokens": prompt_tokens, "output_tokens": out_tokens},
    })


# ============================================================
# OpenAI Responses API 兼容 (POST /v1/responses)
# ============================================================

@app.post("/v1/responses")
async def openai_responses(request: Request, authorization: Optional[str] = Header(None)):
    """OpenAI Responses 格式：请求 input(字符串或消息数组)，响应 output blocks。"""
    if not config:
        raise HTTPException(status_code=503, detail="Service not initialized")
    body = await request.json()
    req_auth, is_api_key, is_webui = await _authorize(request, authorization)
    _enforce_rate_limit(request, authorization)
    started_at = time.monotonic()
    model = body.get("model") or config.default_model
    stream = bool(body.get("stream"))
    inp = body.get("input")
    instructions = body.get("instructions") or ""
    # 工具调用模拟(Responses 端点)：tools 在 body 顶层
    resp_tools = body.get("tools")
    emulate_tools = config.tool_emulation_enabled and te.has_tools(resp_tools)
    if emulate_tools and config.tool_emulation_force_model and model != config.tool_emulation_force_model:
        logging.info("[responses] 工具模拟：模型 %s 已强制切换为 %s", model, config.tool_emulation_force_model)
        model = config.tool_emulation_force_model
    if isinstance(inp, str):
        prompt = _build_prompt_from_messages([{"role": "user", "content": inp}], system=instructions,
                                             sanitize=emulate_tools)
    else:
        prompt = _build_prompt_from_messages(_normalize_responses_input(inp or []), system=instructions,
                                             sanitize=emulate_tools)
    if emulate_tools:
        tsp = te.build_tools_system_prompt(resp_tools)
        if tsp:
            # 工具协议放头部(完整定义) + 末尾强提醒(对抗 agent 海量原生提示)
            prompt = f"[System]\n{tsp}\n\n{prompt}{te.build_tools_reminder(resp_tools)}"
    prompt_tokens = max(1, len(prompt) // 4)
    resp_id = f"resp_{uuid.uuid4().hex[:24]}"
    msg_item_id = f"msg_{uuid.uuid4().hex[:20]}"
    created_ts = int(time.time())

    if stream:
        async def sse():
            def ev(t, d): return f"event: {t}\ndata: {json.dumps(d)}\n\n"
            base = {"id": resp_id, "object": "response", "created_at": created_ts, "model": model, "status": "in_progress"}
            yield ev("response.created", {"type": "response.created", "response": base})
            yield ev("response.output_item.added", {"type": "response.output_item.added", "output_index": 0,
                     "item": {"id": msg_item_id, "type": "message", "role": "assistant", "content": []}})
            errored = False
            stream_parts = []
            async for delta in _generate_text(prompt, model, req_auth, is_api_key, is_webui):
                if await request.is_disconnected():
                    break   # 客户端已断开/取消：停止消费，关闭到 GitLab 的连接，省额度
                if delta.startswith("\x00ERR"):
                    delta = f"[Proxy Error] {delta[4:]}"; errored = True
                stream_parts.append(delta)
                # 工具模拟时不能边流边发(<tool_call> 标签需完整解析)，先缓冲，结束统一处理
                if not emulate_tools:
                    yield ev("response.output_text.delta", {"type": "response.output_text.delta",
                             "item_id": msg_item_id, "output_index": 0, "content_index": 0, "delta": delta})
            stream_content = "".join(stream_parts)
            if emulate_tools and not errored:
                clean, calls = te.parse_tool_calls(stream_content)
                _tool_debug("responses/stream", prompt, stream_content, calls)
                if clean:
                    yield ev("response.output_text.delta", {"type": "response.output_text.delta",
                             "item_id": msg_item_id, "output_index": 0, "content_index": 0, "delta": clean})
                for c in (calls or []):
                    fn = c["function"]
                    yield ev("response.output_item.added", {"type": "response.output_item.added",
                             "output_index": 0, "item": {"id": f"fc_{uuid.uuid4().hex[:20]}",
                             "type": "function_call", "call_id": c["id"],
                             "name": fn["name"], "arguments": fn["arguments"]}})
            done = {**base, "status": "incomplete" if errored else "completed"}
            yield ev("response.completed", {"type": "response.completed", "response": done})
            await _log_request(_usage_record(
                request, "responses", model, prompt_tokens, max(0, len(stream_content) // 4), stream_content,
                started_at, errored, req_auth, is_api_key, is_webui, True,
            ))
        return StreamingResponse(sse(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"})

    parts, errored = [], False
    async for delta in _generate_text(prompt, model, req_auth, is_api_key, is_webui):
        if await request.is_disconnected():
            break   # 客户端已断开：停止消费，关闭到 GitLab 的连接，省额度
        if delta.startswith("\x00ERR"):
            errored = True; parts = [f"[Proxy Error] {delta[4:]}"]; break
        parts.append(delta)
    content = "".join(parts)
    out_tokens = max(0, len(content) // 4)
    await _log_request(_usage_record(
        request, "responses", model, prompt_tokens, out_tokens, content,
        started_at, errored, req_auth, is_api_key, is_webui, False,
    ))
    # 工具模拟：解析出工具调用 → 输出 function_call item(Responses 格式)
    tool_output_items = []
    status = "incomplete" if errored else "completed"
    if emulate_tools and not errored:
        clean, calls = te.parse_tool_calls(content)
        _tool_debug("responses", prompt, content, calls)
        if calls:
            content = clean
            for c in calls:
                fn = c["function"]
                tool_output_items.append({
                    "id": f"fc_{uuid.uuid4().hex[:20]}", "type": "function_call",
                    "call_id": c["id"], "name": fn["name"], "arguments": fn["arguments"],
                })
    output = []
    if content:
        output.append({"id": msg_item_id, "type": "message", "role": "assistant",
                       "content": [{"type": "output_text", "text": content, "annotations": []}]})
    output.extend(tool_output_items)
    return JSONResponse(content={
        "id": resp_id, "object": "response", "created_at": created_ts, "model": model,
        "status": status,
        "output": output,
        "output_text": content,
        "usage": {"input_tokens": prompt_tokens, "output_tokens": out_tokens,
                  "total_tokens": prompt_tokens + out_tokens},
    })


@app.post("/v1/embeddings")
async def embeddings(request: Request, authorization: Optional[str] = Header(None)):
    """OpenAI Embeddings 端点占位。

    GitLab Duo Chat 不提供 embedding 能力，但很多客户端(知识库/RAG/OpenWebUI 等)
    会探测此端点。返回明确的 501 + OpenAI 风格错误体，让客户端快速失败并给出有用信息，
    而不是收到 404 / 连接错误后反复重试。
    """
    return JSONResponse(
        status_code=501,
        content={"error": {
            "message": "DuoGate 不支持 embeddings：GitLab Duo Chat 仅提供对话能力，"
                       "不暴露向量嵌入接口。请为 embedding 单独配置其它服务。",
            "type": "not_implemented",
            "code": "embeddings_unsupported",
        }},
    )


@app.post("/v1/accounts/switch")
async def switch_account(request: Request):
    global config
    # 该端点会替换全局认证(劫持代理)，必须要求 WebUI 管理令牌
    await _require_webui(request)
    body = await request.json()
    auth_type = body.get("auth_type", "cookie")
    auth_value = body.get("auth_value", "")
    if not auth_value:
        raise HTTPException(status_code=400, detail="auth_value required")

    config.auth_type = auth_type
    config.auth_value = auth_value
    await _audit(request, "account.switch", auth_type=auth_type)

    return {
        "status": "ok",
        "message": f"Account switched (auth_type={auth_type})",
        "auth_preview": auth_value[:20] + "..." if len(auth_value) > 20 else auth_value,
    }


@app.get("/v1/accounts/info")
async def account_info(request: Request):
    if not config:
        raise HTTPException(status_code=503, detail="Service not initialized")
    await _require_webui(request)
    # 可用模型: 优先动态拉取的真实列表，否则 config
    avail = [m["ref"] for m in _live_models] if _live_models else list(config.models.keys())
    return {
        "transport": "纯 HTTP/WS（无浏览器）",
        "base_url": config.gitlab_base_url,
        "default_model": config.default_model,
        "openai_endpoint": f"http://localhost:{config.port}/v1",
        "tls_verify": config.tls_verify,
        "models_cached": bool(_live_models),
        "available_models": avail,
    }


class DefaultModelReq(BaseModel):
    model: str


def _persist_config_values(updates: Dict[str, Dict[str, Any]]) -> bool:
    """把若干 section.key 写回 config.yaml(保留其它内容)。updates={section:{key:val}}。

    用于让 WebUI 的开关在重启后仍生效。失败返回 False(不影响运行时已生效的改动)。
    """
    try:
        raw = {}
        if CONFIG_PATH.exists():
            raw = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
        for section, kv in updates.items():
            sec = raw.get(section)
            if not isinstance(sec, dict):
                sec = {}
            sec.update(kv)
            raw[section] = sec
        CONFIG_PATH.write_text(
            yaml.safe_dump(raw, allow_unicode=True, sort_keys=False, default_flow_style=False),
            encoding="utf-8",
        )
        return True
    except Exception:
        logging.exception("failed to persist config.yaml")
        return False


@app.put("/v1/config/default-model")
async def set_default_model(req: DefaultModelReq, request: Request):
    """修改默认模型（运行时生效，不写回 config.yaml）。"""
    await _require_webui(request)
    if not req.model.strip():
        raise HTTPException(status_code=400, detail="model required")
    config.default_model = req.model.strip()
    await _audit(request, "config.default_model", model=config.default_model)
    return {"status": "ok", "default_model": config.default_model}


@app.get("/v1/config/chat")
async def get_chat_config(request: Request):
    """读取对话相关运行时配置(供设置页展示)。"""
    await _require_webui(request)
    return {
        "tool_emulation_enabled": config.tool_emulation_enabled,
        "max_history_turns": config.chat_max_history_turns,
        "max_history_chars": config.chat_max_history_chars,
    }


@app.put("/v1/config/chat")
async def put_chat_config(request: Request):
    """更新对话配置(运行时立即生效 + 写回 config.yaml 以便重启保留)。"""
    await _require_webui(request)
    body = await request.json()
    changed = {}
    if "tool_emulation_enabled" in body:
        config.tool_emulation_enabled = bool(body["tool_emulation_enabled"])
        changed["tool_emulation_enabled"] = config.tool_emulation_enabled
    if "max_history_turns" in body and body["max_history_turns"] is not None:
        config.chat_max_history_turns = max(0, int(body["max_history_turns"]))
        changed["max_history_turns"] = config.chat_max_history_turns
    if "max_history_chars" in body and body["max_history_chars"] is not None:
        config.chat_max_history_chars = max(0, int(body["max_history_chars"]))
        changed["max_history_chars"] = config.chat_max_history_chars
    persisted = _persist_config_values({"chat": changed}) if changed else False
    await _audit(request, "config.chat", **changed)
    return {"status": "ok", "persisted": persisted,
            "tool_emulation_enabled": config.tool_emulation_enabled,
            "max_history_turns": config.chat_max_history_turns,
            "max_history_chars": config.chat_max_history_chars}


# ============================================================
# Account Pool Management API
# ============================================================

def _check_webui_token(request: Request) -> bool:
    """Verify WebUI management token from the X-WebUI-Token header.

    仅认 header，不再支持 ?token= query 参数(避免 token 进 access log/浏览器历史)。
    """
    if not config:
        return False
    token = request.headers.get("x-webui-token") or ""
    return secrets.compare_digest(token, config.webui_token)


async def _require_webui(request: Request):
    ip = request.client.host if request.client else "unknown"
    retry = auth_guard.locked_for(ip)
    if retry > 0:
        raise HTTPException(status_code=429, detail=f"认证失败次数过多，请约 {int(retry)+1}s 后重试",
                            headers={"Retry-After": str(int(retry) + 1)})
    if not _check_webui_token(request):
        auth_guard.record_failure(ip)
        raise HTTPException(status_code=401, detail="Invalid or missing WebUI token")
    auth_guard.record_success(ip)
    return True


@app.get("/v1/accounts/pool")
async def pool_list(request: Request):
    """List all accounts in the pool."""
    await _require_webui(request)
    return {"accounts": await pool.list_all(mask=True)}


@app.get("/v1/accounts/pool/summary")
async def pool_summary(request: Request):
    """Pool-level statistics."""
    await _require_webui(request)
    return await pool.get_summary()


@app.get("/v1/accounts/pool/config")
async def pool_get_config(request: Request):
    await _require_webui(request)
    return await pool.get_config()


@app.put("/v1/accounts/pool/config")
async def pool_put_config(request: Request):
    await _require_webui(request)
    body = await request.json()
    await pool.set_config(
        cooldown_seconds=body.get("cooldown_seconds"),
        max_consecutive_failures=body.get("max_consecutive_failures"),
        invalid_on_auth_error=body.get("invalid_on_auth_error"),
    )
    if body.get("strategy"):
        await pool.set_strategy(body["strategy"])
    await _audit(request, "pool.config", strategy=body.get("strategy"),
                 cooldown_seconds=body.get("cooldown_seconds"))
    return {"status": "ok", "config": await pool.get_config()}


@app.post("/v1/accounts/pool")
async def pool_add(request: Request):
    """Add a new account to the pool."""
    await _require_webui(request)
    body = await request.json()
    name = (body.get("name") or "").strip()
    auth_type = (body.get("auth_type") or "cookie").strip()
    auth_value = (body.get("auth_value") or "").strip()
    if not name or not auth_value:
        raise HTTPException(status_code=400, detail="name and auth_value are required")
    if auth_type not in ("cookie", "token", "session", "oauth"):
        raise HTTPException(status_code=400, detail="invalid auth_type")
    acc = await pool.add(
        name=name, auth_type=auth_type, auth_value=auth_value,
        note=body.get("note", ""), enabled=body.get("enabled", True),
        trial_ends_at=float(body.get("trial_ends_at") or 0),
    )
    await _audit(request, "account.add", account_id=acc.id, name=name, auth_type=auth_type)
    return {"status": "ok", "account": acc.to_dict(mask=True)}


@app.get("/v1/accounts/pool/export")
async def pool_export(request: Request, include_secrets: bool = False, ids: Optional[List[str]] = Query(None)):
    """Export account pool data. Secrets are masked unless include_secrets=true."""
    await _require_webui(request)
    accounts = await pool.list_all(mask=not include_secrets)
    raw_ids = []
    for value in ids or []:
        raw_ids.extend(part.strip() for part in value.split(",") if part.strip())
    selected_ids = set(raw_ids)
    if selected_ids:
        accounts = [a for a in accounts if a.get("id") in selected_ids]
    pool_cfg = await pool.get_config()
    return {
        "version": 1,
        "include_secrets": include_secrets,
        "selected_ids": raw_ids,
        "config": {
            "strategy": pool_cfg.get("strategy"),
            "cooldown_seconds": pool_cfg.get("cooldown_seconds"),
            "max_consecutive_failures": pool_cfg.get("max_consecutive_failures"),
            "invalid_on_auth_error": pool_cfg.get("invalid_on_auth_error"),
        },
        "accounts": accounts,
    }


@app.post("/v1/accounts/pool/import")
async def pool_import(request: Request):
    """Import account pool data from exported JSON or a raw account array."""
    await _require_webui(request)
    body = await request.json()
    items = body.get("accounts") if isinstance(body, dict) else body
    if not isinstance(items, list):
        raise HTTPException(status_code=400, detail="accounts array required")

    existing = await pool.list_all(mask=False)
    existing_keys = {
        (
            (a.get("name") or "").strip(),
            (a.get("auth_type") or "cookie").strip(),
            (a.get("auth_value") or "").strip(),
        )
        for a in existing
    }
    results = []
    created = 0
    skipped = 0
    failed = 0
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            failed += 1
            results.append({"index": idx, "status": "error", "error": "item must be object"})
            continue
        name = (item.get("name") or f"imported-{idx + 1}").strip()
        auth_type = (item.get("auth_type") or "cookie").strip()
        auth_value = (item.get("auth_value") or "").strip()
        if not auth_value or "*" in auth_value or "..." in auth_value:
            failed += 1
            results.append({"index": idx, "name": name, "status": "error", "error": "auth_value required; masked exports cannot be imported"})
            continue
        if auth_type not in ("cookie", "token", "session", "oauth"):
            failed += 1
            results.append({"index": idx, "name": name, "status": "error", "error": "invalid auth_type"})
            continue
        key = (name, auth_type, auth_value)
        if key in existing_keys:
            skipped += 1
            results.append({"index": idx, "name": name, "status": "skipped", "reason": "duplicate"})
            continue
        acc = await pool.add(
            name=name,
            auth_type=auth_type,
            auth_value=auth_value,
            note=item.get("note", ""),
            enabled=item.get("enabled", True),
            trial_ends_at=float(item.get("trial_ends_at") or 0),
        )
        existing_keys.add(key)
        created += 1
        results.append({"index": idx, "name": name, "status": "created", "account_id": acc.id})

    await _audit(request, "account.import", created=created, skipped=skipped, failed=failed)
    return {
        "status": "ok",
        "created": created,
        "skipped": skipped,
        "failed": failed,
        "results": results,
    }


@app.get("/v1/accounts/pool/token")
async def pool_get_token(request: Request):
    """Return the current WebUI token (used by the UI to bootstrap)."""
    await _require_webui(request)
    return {"token": config.webui_token, "pool_enabled": config.pool_enabled}


@app.get("/v1/accounts/pool/{account_id}")
async def pool_get(account_id: str, request: Request):
    await _require_webui(request)
    acc = await pool.get(account_id)
    if not acc:
        raise HTTPException(status_code=404, detail="account not found")
    return {"account": acc.to_dict(mask=True)}


@app.put("/v1/accounts/pool/{account_id}")
async def pool_update(account_id: str, request: Request):
    await _require_webui(request)
    body = await request.json()
    acc = await pool.update(account_id, **body)
    if not acc:
        raise HTTPException(status_code=404, detail="account not found")
    await _audit(request, "account.update", account_id=account_id,
                 fields=[k for k in body.keys() if k != "auth_value"])
    return {"status": "ok", "account": acc.to_dict(mask=True)}


@app.delete("/v1/accounts/pool/{account_id}")
async def pool_delete(account_id: str, request: Request):
    await _require_webui(request)
    ok = await pool.delete(account_id)
    if not ok:
        raise HTTPException(status_code=404, detail="account not found")
    await _audit(request, "account.delete", account_id=account_id)
    return {"status": "ok", "deleted": account_id}


@app.post("/v1/accounts/pool/{account_id}/reset")
async def pool_reset(account_id: str, request: Request):
    """Reset an account to active status (clear cooldown/invalid)."""
    await _require_webui(request)
    acc = await pool.reset_status(account_id)
    if not acc:
        raise HTTPException(status_code=404, detail="account not found")
    await _audit(request, "account.reset", account_id=account_id)
    return {"status": "ok", "account": acc.to_dict(mask=True)}


async def _probe_account(acc, mark: bool = True) -> Dict[str, Any]:
    """GET /api/v4/user 探活一个账号；mark=True 时把结果上报给池(成功重置、失败计数/失效)。"""
    base = config.gitlab_base_url.rstrip("/")
    headers = {"User-Agent": "GitLab-Duo-Proxy/2.0"}
    if acc.auth_type == "cookie":
        headers["Cookie"] = acc.auth_value
    elif acc.auth_type == "token":
        headers["PRIVATE-TOKEN"] = acc.auth_value
    elif acc.auth_type == "session":
        headers["Cookie"] = f"_gitlab_session={acc.auth_value}"
    elif acc.auth_type == "oauth":
        headers["Authorization"] = f"Bearer {acc.auth_value}"
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True, verify=config.tls_verify) as http:
            resp = await http.get(f"{base}/api/v4/user", headers=headers)
        if resp.status_code == 200:
            u = resp.json()
            if mark:
                # 探活成功：先尝试恢复被系统自动判失效的账号，再正常上报成功
                recovered = await pool.mark_recovered(acc.id)
                await pool.report_success(acc.id)
                if recovered:
                    return {"status": "ok", "recovered": True, "account_id": acc.id, "name": acc.name,
                            "user": {"id": u.get("id"), "username": u.get("username"),
                                     "name": u.get("name"), "state": u.get("state")}}
            return {"status": "ok", "account_id": acc.id, "name": acc.name,
                    "user": {"id": u.get("id"), "username": u.get("username"),
                             "name": u.get("name"), "state": u.get("state")}}
        if mark:
            await pool.report_failure(acc.id, f"HTTP {resp.status_code}")
        return {"status": "fail", "account_id": acc.id, "name": acc.name,
                "http_code": resp.status_code, "detail": resp.text[:200]}
    except Exception as e:
        if mark:
            await pool.report_failure(acc.id, str(e))
        return {"status": "error", "account_id": acc.id, "name": acc.name, "detail": str(e)}


async def _health_check_all() -> List[Dict]:
    """批量探活池中所有账号。"""
    results = []
    for a in await pool.list_all(mask=True):
        acc = await pool.get(a["id"])
        if acc:
            results.append(await _probe_account(acc))
    return results


async def _health_loop():
    """后台定期探活循环(可选，由 config.pool_health_interval 控制)。"""
    interval = max(60, config.pool_health_interval)
    while True:
        await asyncio.sleep(interval)
        try:
            res = await _health_check_all()
            bad = [r for r in res if r.get("status") != "ok"]
            recovered = [r for r in res if r.get("recovered")]
            logging.info("[pool] 定期健康检查完成：%d 账号，%d 个异常，%d 个自动恢复",
                         len(res), len(bad), len(recovered))
        except Exception:
            logging.exception("[pool] health loop error")


@app.post("/v1/accounts/pool/{account_id}/test")
async def pool_test(account_id: str, request: Request):
    """Test a single account by calling GitLab /api/v4/user."""
    await _require_webui(request)
    acc = await pool.get(account_id)
    if not acc:
        raise HTTPException(status_code=404, detail="account not found")
    return await _probe_account(acc)


@app.post("/v1/accounts/pool/health-check")
async def pool_health_check(request: Request):
    """批量探活所有账号，自动标记失效，返回逐账号结果 + 池汇总。"""
    await _require_webui(request)
    results = await _health_check_all()
    return {"results": results, "summary": await pool.get_summary()}


async def _query_one_credit(acc) -> tuple:
    """查单个账号余额，返回 (account_id, data)。"""
    try:
        duo = DuoAgentClient(acc.auth_value, base_url=config.gitlab_base_url,
                             tls_verify=config.tls_verify, auth_type=acc.auth_type)
        return acc.id, await duo.get_credits()
    except Exception as e:
        return acc.id, {"error": str(e)[:120]}


_CREDIT_AUTH_ERR_HINTS = ("namespace", "认证", "未认证", "401", "403", "csrf",
                          "unauthorized", "forbidden", "sign_in", "group")


async def _sync_credits_to_pool(account_id: str, data: Any) -> None:
    """把额度查询结果同步进账号池，让 is_available 能据此判定可用性。

    - 查到数值 → 更新额度(<=0 视为耗尽)，并清除旧的查询错误
    - 查询失败且像认证类错误(拿不到 namespace / 401 等) → 标记 credits_error(不可用)
    - 其它瞬时错误(网络等) → 不动，避免误判好账号
    """
    if not (pool and isinstance(data, dict)):
        return
    err = data.get("error")
    if err is None:
        rem = data.get("remaining")
        if isinstance(rem, (int, float)):
            await pool.set_credits(account_id, float(rem))
    else:
        low = str(err).lower()
        if any(h in low for h in _CREDIT_AUTH_ERR_HINTS):
            await pool.set_credits(account_id, None, error=str(err)[:120])


@app.post("/v1/accounts/pool/credits")
async def pool_credits(request: Request, force: bool = False):
    """查询所有账号的 credits 余额。并发查询 + 5分钟缓存。

    - 默认走缓存(命中则秒回)；缓存未命中/过期的账号才真查
    - ?force=true 强制全部刷新(忽略缓存)
    """
    await _require_webui(request)
    now = time.time()
    accounts = []
    for a in await pool.list_all(mask=True):
        acc = await pool.get(a["id"])
        if acc:
            accounts.append(acc)

    out = {}
    to_query = []
    for acc in accounts:
        ent = _credits_cache.get(acc.id)
        if not force and ent and (now - ent["ts"] < CREDITS_TTL):
            out[acc.id] = ent["data"]      # 缓存命中
            await _sync_credits_to_pool(acc.id, ent["data"])
        else:
            to_query.append(acc)

    # 未命中的并发查询
    if to_query:
        results = await asyncio.gather(*[_query_one_credit(a) for a in to_query])
        for aid, data in results:
            out[aid] = data
            _credits_cache[aid] = {"data": data, "ts": now}
            await _sync_credits_to_pool(aid, data)

    return {"credits": out, "cached": len(accounts) - len(to_query), "queried": len(to_query)}


@app.post("/v1/accounts/pool/{account_id}/credits")
async def pool_account_credits(account_id: str, request: Request):
    """查询单个账号的 credits 余额。"""
    await _require_webui(request)
    acc = await pool.get(account_id)
    if not acc:
        raise HTTPException(status_code=404, detail="account not found")
    try:
        duo = DuoAgentClient(acc.auth_value, base_url=config.gitlab_base_url,
                             tls_verify=config.tls_verify, auth_type=acc.auth_type)
        data = await duo.get_credits()
        _credits_cache[account_id] = {"data": data, "ts": time.time()}   # 同步缓存
        await _sync_credits_to_pool(account_id, data)
        return {"account_id": account_id, "credits": data}
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"查询失败: {e}")


@app.get("/v1/usage/summary")
async def usage_summary(request: Request, days: int = 7, limit: int = 100):
    await _require_webui(request)
    if not request_log:
        return {"days": days, "total_requests": 0, "success": 0, "failed": 0, "recent": []}
    return await request_log.summary(days=days, recent_limit=limit)


@app.get("/v1/usage/recent")
async def usage_recent(request: Request, limit: int = 100):
    await _require_webui(request)
    if not request_log:
        return {"items": []}
    return {"items": await request_log.recent(limit=limit)}


@app.delete("/v1/usage/logs")
async def usage_clear(request: Request):
    """清空全部请求日志。"""
    await _require_webui(request)
    if not request_log:
        return {"status": "ok", "cleared": 0}
    count = await request_log.clear()
    await _audit(request, "usage.clear_logs", cleared=count)
    return {"status": "ok", "cleared": count}


def _trial_days_left(acc: Dict[str, Any]) -> Optional[float]:
    """估算试用剩余天数：优先 trial_ends_at，否则按 created_at + 30 天估算。"""
    ends = acc.get("trial_ends_at") or 0
    if not ends:
        created = acc.get("created_at") or 0
        if not created:
            return None
        ends = created + 30 * 86400
    return round((ends - time.time()) / 86400, 1)


@app.get("/v1/overview")
async def overview(request: Request):
    """总览聚合：池健康 + 今日/近7天用量 + 各账号额度/试用 + 预警。供 WebUI 首页一屏展示。"""
    await _require_webui(request)
    pool_summary = await pool.get_summary() if pool else {}
    usage_7d = await request_log.summary(days=7, recent_limit=8) if request_log else {}
    usage_1d = await request_log.summary(days=1, recent_limit=1) if request_log else {}

    accounts = await pool.list_all(mask=True) if pool else []
    total_credits = 0.0
    credits_known = False
    acct_brief = []
    alerts = []
    low_credit = []      # 余额不足/耗尽的账号名(合并成一条预警，避免账号多时刷屏)
    expiring = []        # 试用即将到期的账号名
    invalid = []         # 已失效的账号名
    for a in accounts:
        ent = _credits_cache.get(a["id"])
        cred = (ent or {}).get("data") if ent else None
        remaining = (cred or {}).get("remaining") if isinstance(cred, dict) else None
        if isinstance(remaining, (int, float)):
            total_credits += remaining
            credits_known = True
            if remaining < 50:
                low_credit.append(a["name"])
        days_left = _trial_days_left(a)
        if days_left is not None and 0 <= days_left <= 3:
            expiring.append(a["name"])
        if a.get("status") == "invalid":
            invalid.append(a["name"])
        acct_brief.append({
            "id": a["id"], "name": a["name"], "status": a["status"],
            "auth_type": a["auth_type"], "in_flight": a.get("in_flight", 0),
            "credits_remaining": remaining, "trial_days_left": days_left,
        })

    # 把同类预警合并成一条汇总(超过 3 个只列前 3 个 + “等 N 个”)
    def _summarize(names: List[str], max_show: int = 3) -> str:
        if len(names) <= max_show:
            return "、".join(names)
        return "、".join(names[:max_show]) + f" 等 {len(names)} 个"

    if invalid:
        alerts.append({"level": "error",
                       "msg": f"{len(invalid)} 个账号已失效，请更新凭据：{_summarize(invalid)}"})
    if low_credit:
        alerts.append({"level": "warn",
                       "msg": f"{len(low_credit)} 个账号额度不足(<50)：{_summarize(low_credit)}"})
    if expiring:
        alerts.append({"level": "warn",
                       "msg": f"{len(expiring)} 个账号试用即将到期：{_summarize(expiring)}"})

    active = (pool_summary.get("by_status", {}) or {}).get("active", 0)
    if pool and accounts and active == 0:
        alerts.insert(0, {"level": "error", "account": None,
                          "msg": "账号池中没有可用账号，所有请求将失败"})

    return {
        "pool": pool_summary,
        "usage_today": {"requests": usage_1d.get("total_requests", 0),
                        "success": usage_1d.get("success", 0),
                        "failed": usage_1d.get("failed", 0)},
        "usage_7d": {
            "requests": usage_7d.get("total_requests", 0),
            "success_rate": usage_7d.get("success_rate", 0.0),
            "avg_latency_ms": usage_7d.get("avg_latency_ms", 0.0),
            "tokens": usage_7d.get("tokens", {}),
            "series": usage_7d.get("series", []),
            "by_model": usage_7d.get("by_model", [])[:5],
            "recent": usage_7d.get("recent", []),
        },
        "credits": {"total_remaining": round(total_credits, 2) if credits_known else None,
                    "known": credits_known},
        "accounts": acct_brief,
        "alerts": alerts,
    }


@app.get("/v1/audit/recent")
async def audit_recent(request: Request, limit: int = 100):
    """最近的管理操作审计记录。"""
    await _require_webui(request)
    if not audit_log:
        return {"items": []}
    return {"items": await audit_log.recent(limit=limit)}


@app.delete("/v1/audit/logs")
async def audit_clear(request: Request):
    """清空全部审计日志。"""
    await _require_webui(request)
    if not audit_log:
        return {"status": "ok", "cleared": 0}
    count = await audit_log.clear()
    # 清空本身也记一条审计(作为清空后的第一条),便于追溯谁清的
    await _audit(request, "audit.clear_logs", cleared=count)
    return {"status": "ok", "cleared": count}


@app.get("/metrics")
async def metrics(request: Request):
    """Prometheus 文本格式指标。用 WebUI token 鉴权(Prometheus 可在 scrape 配置里带 header)。"""
    await _require_webui(request)
    lines = []

    def emit(name, value, help_text="", typ="gauge", labels=""):
        if help_text:
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {typ}")
        lines.append(f"{name}{labels} {value}")

    ps = await pool.get_summary() if pool else {}
    by_status = ps.get("by_status", {}) or {}
    lines.append("# HELP duogate_accounts Account count by status")
    lines.append("# TYPE duogate_accounts gauge")
    for st, n in by_status.items():
        lines.append(f'duogate_accounts{{status="{st}"}} {n}')
    emit("duogate_accounts_total", ps.get("total_accounts", 0), "Total accounts")
    emit("duogate_pool_in_flight", ps.get("in_flight", 0), "In-flight pool requests")
    emit("duogate_pool_requests_total", ps.get("total_requests", 0), "Pool total requests", "counter")
    emit("duogate_pool_success_total", ps.get("total_success", 0), "Pool success", "counter")
    emit("duogate_pool_failure_total", ps.get("total_failure", 0), "Pool failures", "counter")
    emit("duogate_pool_success_rate", ps.get("success_rate", 0.0), "Pool success rate %")

    us = await request_log.summary(days=1, recent_limit=1) if request_log else {}
    emit("duogate_requests_today", us.get("total_requests", 0), "Requests in last 24h")
    emit("duogate_success_rate_today", us.get("success_rate", 0.0), "Success rate % last 24h")

    lines.append("# HELP duogate_account_credits_remaining Cached remaining credits")
    lines.append("# TYPE duogate_account_credits_remaining gauge")
    for aid, ent in _credits_cache.items():
        rem = (ent.get("data") or {}).get("remaining")
        if isinstance(rem, (int, float)):
            lines.append(f'duogate_account_credits_remaining{{account="{aid}"}} {rem}')

    from fastapi.responses import PlainTextResponse
    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


async def shutdown():
    pass


# ============================================================
# API Key Management
# ============================================================

@app.get("/v1/api-keys")
async def api_keys_list(request: Request):
    """列出所有 API 密钥。"""
    await _require_webui(request)
    return {"keys": await api_key_mgr.list_all_full()}


@app.get("/v1/api-keys/{key_id}/reveal")
async def api_keys_reveal(key_id: str, request: Request):
    """返回明文完整密钥(本地自用，需 WebUI token)。"""
    await _require_webui(request)
    full = await api_key_mgr.reveal(key_id)
    if not full:
        raise HTTPException(status_code=404, detail="密钥不存在或为旧版(无明文记录，请重新生成)")
    return {"key": full}


@app.post("/v1/api-keys")
async def api_keys_create(request: Request):
    """生成新的 API 密钥。返回原始密钥（仅此一次可见）。

    可选 body: quota(总请求数上限, 0=不限)、expires_in_days(N 天后过期)
    或 expires_at(绝对 unix ts)。
    """
    await _require_webui(request)
    body = await request.json()
    name = (body.get("name") or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="name required")
    expires_at = _resolve_expiry(body)
    raw_key = await api_key_mgr.create(
        name=name, note=body.get("note", ""),
        quota=int(body.get("quota") or 0), expires_at=expires_at,
    )
    await _audit(request, "apikey.create", name=name, quota=int(body.get("quota") or 0))
    return {"status": "ok", "key": raw_key, "message": "请立即复制保存，关闭后无法再次查看完整密钥"}


@app.delete("/v1/api-keys/{key_id}")
async def api_keys_revoke(key_id: str, request: Request):
    """吊销（禁用）API 密钥。"""
    await _require_webui(request)
    ok = await api_key_mgr.revoke(key_id)
    if not ok:
        raise HTTPException(status_code=404, detail="key not found")
    await _audit(request, "apikey.revoke", key_id=key_id)
    return {"status": "ok", "revoked": key_id}


@app.delete("/v1/api-keys/{key_id}/remove")
async def api_keys_remove(key_id: str, request: Request):
    """彻底删除 API 密钥（从存储移除）。"""
    await _require_webui(request)
    ok = await api_key_mgr.remove(key_id)
    if not ok:
        raise HTTPException(status_code=404, detail="key not found")
    await _audit(request, "apikey.remove", key_id=key_id)
    return {"status": "ok", "deleted": key_id}


@app.put("/v1/api-keys/{key_id}")
async def api_keys_rename(key_id: str, request: Request):
    await _require_webui(request)
    body = await request.json()
    name = (body.get("name") or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="name required")
    ok = await api_key_mgr.rename(key_id, name)
    if not ok:
        raise HTTPException(status_code=404, detail="key not found")
    return {"status": "ok", "renamed": key_id}


@app.put("/v1/api-keys/{key_id}/limits")
async def api_keys_set_limits(key_id: str, request: Request):
    """更新密钥的配额/有效期。

    body: quota(可选, 0=不限)、expires_in_days(可选, 0=永不过期) 或 expires_at(可选)。
    缺省项不改动。
    """
    await _require_webui(request)
    body = await request.json()
    quota = None if body.get("quota") is None else max(0, int(body.get("quota")))
    expires_at = None
    if "expires_in_days" in body or "expires_at" in body:
        expires_at = _resolve_expiry(body)
    ok = await api_key_mgr.set_limits(key_id, quota=quota, expires_at=expires_at)
    if not ok:
        raise HTTPException(status_code=404, detail="key not found")
    return {"status": "ok", "updated": key_id}


# ============================================================
# WebUI (Claude-style)
# ============================================================

@app.get("/web", response_class=HTMLResponse)
@app.get("/web/", response_class=HTMLResponse)
async def webui_index():
    index = WEB_DIR / "index.html"
    if not index.exists():
        return HTMLResponse("<h1>WebUI not built</h1><p>web/index.html missing</p>", status_code=404)
    return HTMLResponse(index.read_text(encoding="utf-8"))


if WEB_DIR.exists():
    app.mount("/web/static", StaticFiles(directory=str(WEB_DIR)), name="web-static")


if __name__ == "__main__":
    import uvicorn
    cfg = load_config()
    uvicorn.run(app, host=cfg.host, port=cfg.port)
