#!/usr/bin/env python3
"""
GitLab Duo 发送接口探针
========================

目的: 验证"发送消息"能否纯 HTTP 完成 (从而去掉 Playwright/Chromium)。

做三件事:
  1. 拿 CSRF token (GET 页面解析 meta)
  2. GraphQL introspection — 直接问服务端有哪些 mutation 名字含 duo/workflow/chat/ai
  3. 把候选发送 mutation 逐个真实打一遍, 打印原始返回

cookie 来源 (按优先级):
  1. 环境变量 GITLAB_COOKIE
  2. accounts.json 里第一个 cookie 账号
  3. config.yaml 的 gitlab.auth_value

不打印 cookie 本身; 只打印各接口的真实响应。

用法:
    python research/probe_send.py
    GITLAB_COOKIE="_gitlab_session=..." python research/probe_send.py
"""

import asyncio
import json
import os
import re
import sys
from pathlib import Path

try:
    import httpx
except ImportError:
    print("需要 httpx: pip install httpx")
    sys.exit(1)

ROOT = Path(__file__).resolve().parent.parent
BASE = os.environ.get("GITLAB_BASE_URL", "https://gitlab.com").rstrip("/")
VERIFY = os.environ.get("GITLAB_TLS_VERIFY", "true").lower() in ("1", "true", "yes", "on")


def load_cookie() -> str:
    # 1. env
    c = os.environ.get("GITLAB_COOKIE")
    if c:
        print("[cookie] 来源: 环境变量 GITLAB_COOKIE")
        return c
    # 2. accounts.json
    ap = ROOT / "accounts.json"
    if ap.exists():
        try:
            data = json.loads(ap.read_text(encoding="utf-8"))
            for a in data.get("accounts", []):
                if a.get("auth_type") == "cookie" and a.get("auth_value"):
                    print(f"[cookie] 来源: accounts.json 账号 '{a.get('name')}'")
                    return a["auth_value"]
        except Exception as e:
            print(f"[cookie] 读取 accounts.json 失败: {e}")
    # 3. config.yaml
    cp = ROOT / "config.yaml"
    if cp.exists():
        try:
            import yaml
            cfg = yaml.safe_load(cp.read_text(encoding="utf-8")) or {}
            v = (cfg.get("gitlab") or {}).get("auth_value", "")
            if v and "YOUR_SESSION_HERE" not in v:
                print("[cookie] 来源: config.yaml gitlab.auth_value")
                return v
        except Exception as e:
            print(f"[cookie] 读取 config.yaml 失败: {e}")
    return ""


def base_headers(cookie: str, csrf: str = "") -> dict:
    h = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Origin": BASE,
        "Referer": f"{BASE}/dashboard/home",
        "X-Gitlab-Feature-Category": "duo_agent_platform",
        "Cookie": cookie,
    }
    if csrf:
        h["X-Csrf-Token"] = csrf
    return h


async def fetch_csrf(client: httpx.AsyncClient, cookie: str) -> str:
    for path in ("/dashboard/home", "/-/duo_chat", "/"):
        try:
            r = await client.get(BASE + path, headers=base_headers(cookie))
            m = re.search(r'name="csrf-token"\s+content="([^"]+)"', r.text)
            if m:
                print(f"[csrf] 从 {path} 取到 (HTTP {r.status_code})")
                return m.group(1)
            print(f"[csrf] {path} HTTP {r.status_code}, 页面无 csrf meta "
                  f"(len={len(r.text)})")
        except Exception as e:
            print(f"[csrf] {path} 异常: {e}")
    return ""


async def gql(client, cookie, csrf, operation, query, variables=None):
    payload = {"operationName": operation, "query": query}
    if variables is not None:
        payload["variables"] = variables
    r = await client.post(BASE + "/api/graphql", json=payload,
                          headers=base_headers(cookie, csrf))
    try:
        return r.status_code, r.json()
    except Exception:
        return r.status_code, {"_raw": r.text[:500]}


INTROSPECT = """
query probeMutations {
  __schema {
    mutationType {
      fields { name description }
    }
  }
}
"""


async def run():
    cookie = load_cookie()
    if not cookie:
        print("\n❌ 没找到可用 cookie。请用环境变量提供:")
        print('   GITLAB_COOKIE="_gitlab_session=..." python research/probe_send.py')
        print("   或在 WebUI/accounts.json 里先加一个 cookie 账号。")
        return

    async with httpx.AsyncClient(timeout=30, follow_redirects=True, verify=VERIFY) as client:
        print(f"\n=== 目标: {BASE}  TLS verify={VERIFY} ===\n")

        # 0. 先确认 cookie 有效
        try:
            r = await client.get(BASE + "/api/v4/user", headers=base_headers(cookie))
            if r.status_code == 200:
                u = r.json()
                print(f"[auth] cookie 有效: user={u.get('username')} (id={u.get('id')})")
            else:
                print(f"[auth] /api/v4/user HTTP {r.status_code} — cookie 可能无效或需 cf_clearance")
        except Exception as e:
            print(f"[auth] 检查异常: {e}")

        csrf = await fetch_csrf(client, cookie)
        if not csrf:
            print("[csrf] ⚠️ 未取到 CSRF token, mutation 大概率会 403; 继续尝试...")

        # 1. introspection: 列出相关 mutation 真名
        print("\n--- introspection: 含 duo/workflow/chat/ai 的 mutation ---")
        code, data = await gql(client, cookie, csrf, "probeMutations", INTROSPECT)
        mtype = (((data or {}).get("data") or {}).get("__schema") or {}).get("mutationType")
        if mtype and mtype.get("fields"):
            hits = [f for f in mtype["fields"]
                    if re.search(r"duo|workflow|chat|ai", f["name"], re.I)]
            for f in hits:
                print(f"  • {f['name']}  — {f.get('description') or ''}")
            if not hits:
                print("  (没有名字匹配的 mutation)")
            print(f"  [introspection 可用, mutation 总数={len(mtype['fields'])}]")
        else:
            print(f"  introspection 不可用 (HTTP {code}): "
                  f"{json.dumps(data, ensure_ascii=False)[:300]}")

        # 2. 逐个尝试候选发送 mutation
        prompt = "Reply with the single word: pong"
        candidates = [
            ("aiAction_chat",
             "mutation a($q:String!){aiAction(input:{chat:{content:$q}}){requestId errors}}",
             {"q": prompt}),
            ("aiAction_question",
             "mutation a($q:String!){aiAction(input:{question:$q}){requestId errors}}",
             {"q": prompt}),
            ("duoWorkflowCreate",
             "mutation a($g:String!){aiDuoWorkflowCreate(input:{goal:$g,workflowDefinition:\"chat\"}){workflow{id status} errors}}",
             {"g": prompt}),
        ]
        print("\n--- 候选发送 mutation 实测 ---")
        for name, q, v in candidates:
            try:
                code, data = await gql(client, cookie, csrf, name, q, v)
                snippet = json.dumps(data, ensure_ascii=False)
                if len(snippet) > 400:
                    snippet = snippet[:400] + "…"
                print(f"\n[{name}] HTTP {code}\n  {snippet}")
            except Exception as e:
                print(f"\n[{name}] 异常: {e}")

        print("\n=== 探针结束 ===")
        print("看上面: introspection 列出的真实 mutation 名字最关键 —")
        print("有了真名+参数, 发送就能纯 HTTP 实现, 不再需要 Chromium。")


if __name__ == "__main__":
    asyncio.run(run())
