#!/usr/bin/env python3
"""
GitLab Duo Chat — 纯 HTTP 客户端 (无浏览器)
============================================

实测验证过的纯 httpx 实现, 不需要 Playwright/Chromium:
  - 发送: GraphQL `aiAction` mutation (chat.content + resourceId=用户gid)
  - 接收: 轮询 `aiMessages(requestIds:[...])` 直到 role=ASSISTANT

这是给 server.py 改造用的参考实现, 也可独立运行来验证某账号能否聊。

cookie 来源 (按优先级): --cookie 参数 > 环境变量 GITLAB_COOKIE > accounts.json 第一个 cookie 账号

用法:
    python research/duo_http_chat.py "What is 2+2?"
    GITLAB_COOKIE="_gitlab_session=..." python research/duo_http_chat.py "你好"

三个关键坑 (已在本实现中规避):
  1. 每个请求都显式带完整 cookie (httpx cookie jar 不会保留手动塞进 GET header 的 _gitlab_session)
  2. 取 CSRF 必须用 Accept: text/html (application/json 会让页面返回 500)
  3. aiMessages 的 role 是大写 USER / ASSISTANT
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path

try:
    import httpx
except ImportError:
    print("需要 httpx: pip install httpx")
    sys.exit(1)

ROOT = Path(__file__).resolve().parent.parent


class DuoHttpChat:
    def __init__(self, cookie: str, base_url: str = "https://gitlab.com", tls_verify: bool = True):
        self.cookie = cookie
        self.base_url = base_url.rstrip("/")
        self.tls_verify = tls_verify
        self._csrf = ""
        self._gid = ""
        self._ua = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

    # ---- 底层 ----
    def _headers(self, accept: str, csrf: bool = False) -> dict:
        h = {
            "Accept": accept,
            "User-Agent": self._ua,
            "Origin": self.base_url,
            "Referer": f"{self.base_url}/dashboard/home",
            "Cookie": self.cookie,                      # 坑1: 每次显式带
            "X-Gitlab-Feature-Category": "duo_chat",
        }
        if csrf and self._csrf:
            h["X-Csrf-Token"] = self._csrf
        return h

    def refresh_csrf(self) -> str:
        # 坑2: 必须 Accept: text/html
        r = httpx.get(self.base_url + "/dashboard/home", timeout=30,
                      follow_redirects=True, verify=self.tls_verify,
                      headers=self._headers("text/html,application/xhtml+xml"))
        m = re.search(r'name="csrf-token"\s+content="([^"]+)"', r.text)
        if not m:
            raise RuntimeError(f"取 CSRF 失败 (HTTP {r.status_code}, len={len(r.text)})")
        self._csrf = m.group(1)
        return self._csrf

    def gql(self, query: str, variables: dict | None = None) -> dict:
        op = re.search(r'(?:mutation|query)\s+(\w+)', query)
        payload = {"query": query}
        if op:
            payload["operationName"] = op.group(1)
        if variables is not None:
            payload["variables"] = variables
        r = httpx.post(self.base_url + "/api/graphql", json=payload, timeout=40,
                       follow_redirects=True, verify=self.tls_verify,
                       headers={**self._headers("application/json", csrf=True),
                                "Content-Type": "application/json"})
        return r.json()

    # ---- 业务 ----
    def user_gid(self) -> str:
        if self._gid:
            return self._gid
        d = self.gql("query me{currentUser{id username}}")
        cu = (d.get("data") or {}).get("currentUser")
        if not cu:
            raise RuntimeError(f"未认证 / 拿不到 currentUser: {json.dumps(d, ensure_ascii=False)[:200]}")
        self._gid = cu["id"]
        return self._gid

    def send(self, prompt: str) -> str:
        gid = self.user_gid()
        d = self.gql(
            "mutation duoChat($q:String!,$r:AiModelID){aiAction(input:{chat:{content:$q,resourceId:$r}})"
            "{requestId errors}}",
            {"q": prompt, "r": gid},
        )
        act = (d.get("data") or {}).get("aiAction")
        if not act or act.get("errors"):
            raise RuntimeError(f"发送失败: {json.dumps(d, ensure_ascii=False)[:300]}")
        return act["requestId"]

    def poll_reply(self, request_id: str, timeout: float = 60, interval: float = 1.5) -> str:
        q = ("query aimsgs($rids:[ID!]){aiMessages(requestIds:$rids)"
             "{nodes{requestId role content errors timestamp}}}")
        deadline = time.time() + timeout
        while time.time() < deadline:
            time.sleep(interval)
            d = self.gql(q, {"rids": [request_id]})
            nodes = (((d.get("data") or {}).get("aiMessages") or {}).get("nodes")) or []
            for n in nodes:
                if (n.get("role") or "").upper() == "ASSISTANT" and n.get("content"):
                    return n["content"]                 # 坑3: role 大写
        raise TimeoutError("轮询超时, 未拿到 ASSISTANT 回复")

    def chat(self, prompt: str, timeout: float = 60) -> str:
        self.refresh_csrf()
        rid = self.send(prompt)
        return self.poll_reply(rid, timeout=timeout)


def _load_cookie(cli: str = "") -> str:
    if cli:
        return cli
    if os.environ.get("GITLAB_COOKIE"):
        return os.environ["GITLAB_COOKIE"]
    ap = ROOT / "accounts.json"
    if ap.exists():
        try:
            data = json.loads(ap.read_text(encoding="utf-8"))
            for a in data.get("accounts", []):
                if a.get("auth_type") == "cookie" and a.get("auth_value"):
                    print(f"[cookie] 用 accounts.json 账号 '{a.get('name')}'")
                    return a["auth_value"]
        except Exception:
            pass
    return ""


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    cli_cookie = ""
    for a in sys.argv[1:]:
        if a.startswith("--cookie="):
            cli_cookie = a.split("=", 1)[1]
    prompt = args[0] if args else "Reply with exactly one word: pong"

    cookie = _load_cookie(cli_cookie)
    if not cookie:
        print('没找到 cookie。用法: GITLAB_COOKIE="_gitlab_session=..." '
              'python research/duo_http_chat.py "你的问题"')
        sys.exit(1)

    base = os.environ.get("GITLAB_BASE_URL", "https://gitlab.com")
    verify = os.environ.get("GITLAB_TLS_VERIFY", "true").lower() in ("1", "true", "yes", "on")
    client = DuoHttpChat(cookie, base_url=base, tls_verify=verify)

    print(f"问: {prompt}")
    try:
        reply = client.chat(prompt)
    except Exception as e:
        print(f"❌ {e}")
        sys.exit(2)

    print(f"\n答: {reply}\n")
    if "subscription" in reply.lower() and "duo" in reply.lower():
        print("⚠️ 这个账号没有 Duo 订阅 —— 链路通了, 但拿不到真实 AI 回答。请换有订阅的账号。")
    else:
        print("✅ 纯 HTTP 端到端成功, 这个账号能正常用 Duo Chat。")


if __name__ == "__main__":
    main()
