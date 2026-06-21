#!/usr/bin/env python3
"""
GitLab Duo Agent (Chat) — 纯 Python 客户端 (httpx + websockets, 无浏览器)
========================================================================

完整逆向并实测可用的 GitLab Duo Chat 驱动, 彻底替代 Playwright/Chromium。

链路 (全部 cookie 认证):
  1. CSRF       : GET HTML 页 (Accept: text/html) 解析 meta[name=csrf-token]
  2. namespaceId: query currentUser.groups 第一个 group gid
  3. 创建 workflow: mutation createAiDuoWorkflow(goal, namespaceId, ...) -> workflow id
  4. 点火+接收 : 连 wss://.../api/v4/ai/duo_workflows/ws, 发 startRequest 帧,
                 收 newCheckpoint 帧 -> checkpoint.channel_values.ui_chat_log 里 agent 消息

对外提供 chat_stream() -> 逐段 yield OpenAI 兼容 SSE 字符串, 可直接接入 server.py。

两个必须规避的坑:
  - 每个请求显式带完整 cookie (httpx cookie jar 不保留手填的 _gitlab_session)
  - 取 CSRF 必须 Accept: text/html (application/json 会 500)
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
import uuid
from typing import AsyncGenerator, Optional
from urllib.parse import urlparse

logger = logging.getLogger("duo_ws_client")

DEFAULT_MODEL = "claude_haiku_4_5_20251001"
_META_TTL = 600  # csrf/namespace 跨请求缓存秒数(同一账号 session 内复用)
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36")

CREATE_WORKFLOW = (
    "mutation createAiDuoWorkflow($namespaceId: NamespaceID, $goal: String!, "
    "$workflowDefinition: String!, $agentPrivileges: [Int!], $preApprovedAgentPrivileges: [Int!]) {"
    " aiDuoWorkflowCreate(input: {namespaceId: $namespaceId, environment: WEB, goal: $goal, "
    "workflowDefinition: $workflowDefinition, agentPrivileges: $agentPrivileges, "
    "preApprovedAgentPrivileges: $preApprovedAgentPrivileges}) { workflow { id } errors } }"
)
NAMESPACE_QUERY = "query duoNs{currentUser{groups(first:1){nodes{id fullPath}}}}"

CREDITS_QUERY = (
    "query getTrialUsersUsage($namespacePath: ID, $first: Int) {"
    " trialUsage(namespacePath: $namespacePath) {"
    " usersUsage { users(first: $first) {"
    " nodes { username usage { totalCredits creditsUsed } } } } } }"
)

AVAILABLE_MODELS_QUERY = (
    "query getAiChatAvailableModels($namespaceId: GroupID) {"
    " aiChatAvailableModels(namespaceId: $namespaceId) {"
    " defaultModel { name ref modelProvider }"
    " selectableModels { name ref modelProvider modelDescription costIndicator } } }"
)


def _sse(completion_id: str, created: int, model: str,
         delta: str = "", finish: Optional[str] = None, role: bool = False) -> str:
    d = {}
    if role:
        d["role"] = "assistant"
    if delta:
        d["content"] = delta
    payload = {
        "id": completion_id, "object": "chat.completion.chunk",
        "created": created, "model": model,
        "choices": [{"index": 0, "delta": d, "finish_reason": finish}],
    }
    return f"data: {json.dumps(payload)}\n\n"


class DuoAgentClient:
    """纯 HTTP/WS 的 GitLab Duo Chat 客户端。

    支持两种认证:
      - cookie (默认): _gitlab_session + cf_clearance，需取 CSRF，几天~两周过期
      - token: Personal Access Token (glpat-xxx)，走 Authorization 头，无需 CSRF，最长一年
    """

    _meta_cache: Dict[str, dict] = {}   # auth hash -> {csrf, ns, ts}，跨请求复用

    def __init__(self, auth_value: str, base_url: str = "https://gitlab.com",
                 model_identifier: str = DEFAULT_MODEL, tls_verify: bool = True,
                 timeout: int = 120, auth_type: str = "cookie"):
        self.auth_value = auth_value
        self.auth_type = (auth_type or "cookie").lower()
        self.is_token = self.auth_type in ("token", "oauth")
        # 向后兼容: 旧代码用 self.cookie 访问
        self.cookie = auth_value
        self.base_url = base_url.rstrip("/")
        self.model_identifier = model_identifier
        self.tls_verify = tls_verify
        self.timeout = timeout
        self._csrf = ""
        self._ns_id = ""
        self._ns_path = ""

    @property
    def _ws_base(self) -> str:
        host = urlparse(self.base_url).netloc
        scheme = "wss" if self.base_url.startswith("https") else "ws"
        return f"{scheme}://{host}"

    def _headers(self, accept: str, csrf: bool = False) -> dict:
        h = {
            "Accept": accept, "User-Agent": UA, "Origin": self.base_url,
            "Referer": f"{self.base_url}/",
            "X-Gitlab-Feature-Category": "duo_agent_platform",
            "X-Gitlab-Interface": "duo_chat", "X-Gitlab-Client-Type": "web_browser",
        }
        if self.is_token:
            # token 认证：走 Authorization，无需 cookie/CSRF
            h["Authorization"] = f"Bearer {self.auth_value}"
        else:
            h["Cookie"] = self.auth_value
            if csrf and self._csrf:
                h["X-Csrf-Token"] = self._csrf
        return h

    async def _refresh_csrf(self, client) -> None:
        if self.is_token:
            return   # token 认证不需要 CSRF
        r = await client.get(self.base_url + "/dashboard/home",
                             headers=self._headers("text/html,application/xhtml+xml"))
        m = re.search(r'name="csrf-token"\s+content="([^"]+)"', r.text)
        if not m:
            raise RuntimeError(f"取 CSRF 失败 (HTTP {r.status_code})")
        self._csrf = m.group(1)

    async def _gql(self, client, query: str, variables: Optional[dict] = None) -> dict:
        op = re.search(r'(?:query|mutation)\s+(\w+)', query)
        payload = {"query": query}
        if op:
            payload["operationName"] = op.group(1)
        if variables is not None:
            payload["variables"] = variables
        r = await client.post(self.base_url + "/api/graphql", json=payload,
                             headers={**self._headers("*/*", csrf=True),
                                      "Content-Type": "application/json"})
        return r.json()

    async def _ensure_namespace(self, client) -> str:
        if self._ns_id:
            return self._ns_id
        d = await self._gql(client, NAMESPACE_QUERY)
        nodes = ((((d.get("data") or {}).get("currentUser") or {}).get("groups") or {}).get("nodes")) or []
        if not nodes:
            raise RuntimeError("拿不到 namespace (账号无可用 group / 未认证)")
        self._ns_id = nodes[0]["id"]
        self._ns_path = nodes[0].get("fullPath", "")
        return self._ns_id

    async def get_credits(self) -> dict:
        """查询该账号的 GitLab Duo 试用 credits 用量。

        返回 {"total": float, "used": float, "remaining": float}；非试用/查不到返回 None 字段。
        """
        import httpx
        async with httpx.AsyncClient(timeout=30, follow_redirects=True, verify=self.tls_verify) as client:
            await self._prepare(client)
            if not self._ns_path:
                await self._ensure_namespace(client)
            d = await self._gql(client, CREDITS_QUERY, {"namespacePath": self._ns_path, "first": 20})
        users = (((((d.get("data") or {}).get("trialUsage") or {}).get("usersUsage") or {})
                  .get("users") or {}).get("nodes")) or []
        total = used = None
        for u in users:
            usage = u.get("usage") or {}
            # 多用户时取本账号(第一个即当前用户的 group owner)
            total = usage.get("totalCredits")
            used = usage.get("creditsUsed")
            break
        remaining = (round(total - used, 2) if (total is not None and used is not None) else None)
        return {"total": total, "used": used, "remaining": remaining}

    async def list_models(self) -> dict:
        """拉取该账号在 GitLab Duo 真实可用的模型列表。

        返回 {"default": ref, "models": [{"name","ref","provider","description","cost"}...]}。
        ref 即 WebSocket 的 user_selected_model_identifier，可直接作为 OpenAI model 名使用。
        """
        import httpx
        async with httpx.AsyncClient(timeout=30, follow_redirects=True, verify=self.tls_verify) as client:
            await self._prepare(client)
            d = await self._gql(client, AVAILABLE_MODELS_QUERY, {"namespaceId": self._ns_id})
        am = (d.get("data") or {}).get("aiChatAvailableModels") or {}
        if not am and d.get("errors"):
            raise RuntimeError(f"拉取模型失败: {json.dumps(d, ensure_ascii=False)[:300]}")
        out = []
        for m in (am.get("selectableModels") or []):
            out.append({
                "name": m.get("name"), "ref": m.get("ref"),
                "provider": m.get("modelProvider"),
                "description": m.get("modelDescription"), "cost": m.get("costIndicator"),
            })
        return {"default": (am.get("defaultModel") or {}).get("ref"), "models": out}

    def _cache_key(self) -> str:
        import hashlib
        return hashlib.sha256(self.cookie.encode()).hexdigest()[:16]

    async def _prepare(self, client) -> None:
        """取 csrf + namespace，跨请求缓存(同账号 session 内复用，省去每次 GET dashboard + currentUser)。"""
        key = self._cache_key()
        ent = DuoAgentClient._meta_cache.get(key)
        if ent and (time.time() - ent["ts"]) < _META_TTL:
            self._csrf, self._ns_id, self._ns_path = ent["csrf"], ent["ns"], ent.get("ns_path", "")
            return
        await self._refresh_csrf(client)
        ns = await self._ensure_namespace(client)
        DuoAgentClient._meta_cache[key] = {"csrf": self._csrf, "ns": ns,
                                           "ns_path": self._ns_path, "ts": time.time()}

    def _invalidate(self) -> None:
        DuoAgentClient._meta_cache.pop(self._cache_key(), None)

    # 关键: createAiDuoWorkflow 的 goal 有 16384 上限，但 WS startRequest 的 goal 无此限制。
    # 故创建时只用占位短文本，真正的(可能很长的)内容通过 WS 发送。实测 WS 可发 48000+ 字符。
    CREATE_GOAL_PLACEHOLDER = "chat session"

    async def _create_workflow(self, client) -> str:
        ns = self._ns_id or await self._ensure_namespace(client)
        d = await self._gql(client, CREATE_WORKFLOW, {
            "goal": self.CREATE_GOAL_PLACEHOLDER, "workflowDefinition": "chat",
            "agentPrivileges": [2, 3, 7], "preApprovedAgentPrivileges": [2],
            "namespaceId": ns,
        })
        node = ((d.get("data") or {}).get("aiDuoWorkflowCreate") or {})
        wf = node.get("workflow")
        if not wf or node.get("errors"):
            raise RuntimeError(f"创建 workflow 失败: {json.dumps(d, ensure_ascii=False)[:300]}")
        return wf["id"].rsplit("/", 1)[-1]

    @staticmethod
    def _latest_agent_text(checkpoint_str: str) -> str:
        """从 newCheckpoint.checkpoint(JSON 字符串)取 agent 累计文本。

        注意：Duo 的 ui_chat_log 在多步(工具往返)时会出现**多条** agent 消息，
        且"最后一条"会随 checkpoint 变化。早期实现只取最后一条、并用全局偏移切片，
        导致：(a) 新出现的较短 agent 消息被整条丢弃；(b) 跨消息切片产生半词错乱
        (如 "xml"+"project"→"xmloject")。

        这里改为**按顺序拼接所有 agent 消息**，得到该轮至今的完整 agent 输出，
        增量发送交由调用方用"公共前缀"判断(见 chat_stream)，对 append / 重置都安全。
        """
        try:
            cp = json.loads(checkpoint_str)
        except Exception:
            return ""
        log = (((cp.get("channel_values") or {}).get("ui_chat_log")) or [])
        parts = [m["content"] for m in log
                 if m.get("message_type") == "agent" and m.get("content")]
        return "\n".join(parts)

    async def chat_stream(self, prompt: str, model_name: str = "") -> AsyncGenerator[str, None]:
        """发送 prompt, 逐段 yield OpenAI 兼容 SSE 字符串(含 [DONE])。"""
        import httpx
        try:
            import websockets
        except ImportError:
            raise RuntimeError("缺少 websockets: pip install websockets")

        if not self.is_token and "cf_clearance" not in self.auth_value:
            logger.warning("[duo] 账号 cookie 不含 cf_clearance，WebSocket 可能被 Cloudflare 拦截；"
                           "建议改用 Personal Access Token(PAT)，或在浏览器抓取含 cf_clearance 的完整 cookie")

        completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
        created = int(time.time())
        out_model = model_name or self.model_identifier
        yield _sse(completion_id, created, out_model, role=True)

        try:
            async with httpx.AsyncClient(timeout=30, follow_redirects=True, verify=self.tls_verify) as client:
                wid = None
                for attempt in range(2):
                    await self._prepare(client)        # csrf + namespace(跨请求缓存)
                    try:
                        wid = await self._create_workflow(client)
                        break
                    except Exception:
                        self._invalidate()             # csrf 可能已过期，清缓存后重取一次
                        if attempt == 1:
                            raise
        except Exception as e:
            es = str(e)
            if "quota" in es.lower() or "配额" in es:
                msg = "[Proxy Error] GitLab Duo 用量配额已耗尽，请更换账号或等待配额刷新"
            elif "csrf" in es.lower() or "403" in es or "sign_in" in es:
                msg = f"[Proxy Error] 账号 cookie 已失效，请重新抓取或改用 Personal Access Token: {es[:120]}"
            else:
                msg = f"[Proxy Error] 准备会话失败: {es[:160]}"
            yield _sse(completion_id, created, out_model, delta=msg, finish="error")
            yield "data: [DONE]\n\n"
            return

        ns_num = self._ns_id.rsplit("/", 1)[-1]
        ws_url = (f"{self._ws_base}/api/v4/ai/duo_workflows/ws"
                  f"?root_namespace_id={ns_num}&namespace_id={ns_num}"
                  f"&user_selected_model_identifier={self.model_identifier}"
                  f"&workflow_definition=chat&workflow_id={wid}&client_type=browser")
        start = {"startRequest": {
            "workflowID": wid, "clientVersion": "1.0", "workflowDefinition": "chat", "goal": prompt,
            "additional_context": [{"category": "orbit_context",
                                    "content": "{\"orbit_enabled\":false}", "metadata": "{}"}],
            "approval": {}, "clientCapabilities": ["incremental_streaming", "web_search"],
            "useOrbit": False,
            "workflowMetadata": "{\"extended_logging\":false,\"is_team_member\":false,"
                                "\"tool_approval_for_session_enabled\":true}",
        }}
        hdr = {"Origin": self.base_url, "User-Agent": UA}
        if self.is_token:
            hdr["Authorization"] = f"Bearer {self.auth_value}"
        else:
            hdr["Cookie"] = self.auth_value

        try:
            conn = websockets.connect(ws_url, additional_headers=hdr, max_size=None,
                                      open_timeout=30, close_timeout=5)
        except TypeError:
            conn = websockets.connect(ws_url, extra_headers=hdr, max_size=None)

        sent = ""   # 已发送给客户端的完整 agent 文本(用前缀比对做安全增量)
        got_any = False
        deadline = time.time() + self.timeout
        try:
            async with conn as ws:
                await ws.send(json.dumps(start))
                while time.time() < deadline:
                    try:
                        # 单次 recv 等待上限取较小值；超时不退出，只要未到总 deadline 就继续等
                        # (Opus 等慢模型首字节可能 >20s，过早 break 会误判"未收到回复")
                        remaining = deadline - time.time()
                        if remaining <= 0:
                            break
                        msg = await asyncio.wait_for(ws.recv(), timeout=min(20, remaining))
                    except asyncio.TimeoutError:
                        continue
                    except Exception:
                        break  # connection closed
                    if isinstance(msg, (bytes, bytearray)):
                        msg = msg.decode("utf-8", "replace")
                    try:
                        frame = json.loads(msg)
                    except Exception:
                        continue
                    ncp = frame.get("newCheckpoint")
                    if not ncp:
                        continue
                    text = self._latest_agent_text(ncp.get("checkpoint", ""))
                    if text and text != sent:
                        if text.startswith(sent):
                            # 正常增长：只发新增尾部
                            delta = text[len(sent):]
                        else:
                            # 内容被重写/重排(非 append)：重新同步，发完整新文本
                            # 避免按旧偏移切片造成半词错乱
                            delta = text
                        if delta:
                            got_any = True
                            yield _sse(completion_id, created, out_model, delta=delta)
                        sent = text
                    status = ncp.get("status", "")
                    if status in ("INPUT_REQUIRED", "COMPLETED", "FINISHED", "FAILED", "ERROR"):
                        break
        except Exception as e:
            if not got_any:
                hint = " (cookie 缺少 cf_clearance，可能被 Cloudflare 拦截)" if (not self.is_token and "cf_clearance" not in self.auth_value) else ""
                yield _sse(completion_id, created, out_model,
                           delta=f"[Proxy Error] WebSocket 连接/通信失败: {e}{hint}", finish="error")
                yield "data: [DONE]\n\n"
                return

        if not got_any:
            yield _sse(completion_id, created, out_model,
                       delta="[Proxy Error] 未收到 AI 回复(账号可能无 Duo 权限或工作流超时)",
                       finish="error")
        else:
            yield _sse(completion_id, created, out_model, finish="stop")
        yield "data: [DONE]\n\n"

    async def chat(self, prompt: str, model_name: str = "") -> str:
        """非流式: 收集完整回复文本。"""
        parts = []
        async for chunk in self.chat_stream(prompt, model_name):
            if chunk.startswith("data: ") and "[DONE]" not in chunk:
                try:
                    delta = json.loads(chunk[6:])["choices"][0]["delta"]
                    if delta.get("content"):
                        parts.append(delta["content"])
                except Exception:
                    pass
        return "".join(parts)


# ---- CLI 自测 ----
def _load_cookie() -> str:
    import os
    from pathlib import Path
    if os.environ.get("GITLAB_COOKIE"):
        return os.environ["GITLAB_COOKIE"]
    ap = Path(__file__).resolve().parent / "accounts.json"
    if ap.exists():
        try:
            for a in json.loads(ap.read_text(encoding="utf-8")).get("accounts", []):
                if a.get("auth_type") == "cookie" and a.get("auth_value"):
                    print(f"[cookie] 用 accounts.json 账号 '{a.get('name')}'")
                    return a["auth_value"]
        except Exception:
            pass
    return ""


async def _main():
    import os
    import sys
    prompt = sys.argv[1] if len(sys.argv) > 1 else "What is 2+2? Reply with only the number."
    cookie = _load_cookie()
    if not cookie:
        print('没找到 cookie。用法: GITLAB_COOKIE="_gitlab_session=..." python duo_ws_client.py "你的问题"')
        sys.exit(1)
    model = os.environ.get("DUO_MODEL", DEFAULT_MODEL)
    client = DuoAgentClient(cookie, model_identifier=model)
    print(f"问: {prompt}\n答: ", end="", flush=True)
    async for chunk in client.chat_stream(prompt):
        if chunk.startswith("data: ") and "[DONE]" not in chunk:
            try:
                delta = json.loads(chunk[6:])["choices"][0]["delta"]
                if delta.get("content"):
                    print(delta["content"], end="", flush=True)
            except Exception:
                pass
    print()


if __name__ == "__main__":
    asyncio.run(_main())
