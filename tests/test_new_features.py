"""新增能力的测试：日志轮转/时间序列、API key 即时落盘、账号并发上限与自动恢复、
新端点(embeddings/overview/metrics/audit)。无网络。"""
import asyncio
import json
import time

import pytest
from fastapi.testclient import TestClient

import server
from account_pool import AccountPool
from api_keys import ApiKeyManager
from request_log import RequestLogStore
from server import AppConfig


# ---------------- request_log: 时间序列 + 轮转 ----------------

def test_summary_has_daily_series(tmp_path):
    async def go():
        store = RequestLogStore(tmp_path / "r.jsonl")
        await store.append({"success": True, "total_tokens": 10, "duration_ms": 5})
        s = await store.summary(days=7)
        assert len(s["series"]) == 7
        assert sum(d["requests"] for d in s["series"]) == 1
        # 当天桶应记到这条
        assert s["series"][-1]["requests"] == 1
    asyncio.run(go())


def test_log_rotation_caps_lines(tmp_path):
    async def go():
        store = RequestLogStore(tmp_path / "r.jsonl", max_lines=1000, check_every=50)
        for _ in range(1300):
            await store.append({"success": True})
        # 轮转后行数应被限制在 max_lines 附近(不会无限增长)
        lines = (tmp_path / "r.jsonl").read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) <= 1000
    asyncio.run(go())


def test_summary_cache_reuses_until_file_changes(tmp_path):
    async def go():
        store = RequestLogStore(tmp_path / "r.jsonl")
        await store.append({"success": True})
        s1 = await store.summary(days=1)
        assert store._rows_cache is not None
        # 不写新内容时再读，命中缓存(对象级缓存被复用)
        cached_obj = store._rows_cache
        await store.summary(days=1)
        assert store._rows_cache is cached_obj
        assert s1["total_requests"] == 1
    asyncio.run(go())


# ---------------- api_keys: 每次落盘 ----------------

def test_api_key_usage_persisted_each_call(tmp_path):
    async def go():
        path = tmp_path / "keys.json"
        mgr = ApiKeyManager(path)
        raw = await mgr.create("k")
        await mgr.report_usage(raw)   # 只调用一次也要落盘
        data = json.loads(path.read_text(encoding="utf-8"))
        assert data["keys"][0]["request_count"] == 1
    asyncio.run(go())


# ---------------- account_pool: 并发上限 + 自动恢复 ----------------

def test_concurrency_cap_blocks_when_full(tmp_path):
    async def go():
        pool = AccountPool(tmp_path / "a.json", max_concurrent_per_account=1)
        a = await pool.add("a", "token", "glpat-a")
        first = await pool.acquire()
        assert first is not None and first.id == a.id
        # 唯一账号已满载(in_flight=1，cap=1)，再 acquire 应拿不到
        assert await pool.acquire() is None
        await pool.release(a.id)
        assert await pool.acquire() is not None
    asyncio.run(go())


def test_depleted_credits_unavailable(tmp_path):
    async def go():
        pool = AccountPool(tmp_path / "a.json")
        a = await pool.add("a", "token", "glpat-a")
        # 额度未知 → 可用
        assert (await pool.acquire()) is not None
        await pool.release(a.id)
        # 额度查到为 0 → 不可用，acquire 拿不到
        await pool.set_credits(a.id, 0.0)
        acc = await pool.get(a.id)
        assert acc.is_available(__import__("time").time()) is False
        assert acc.is_depleted() is True
        assert (await pool.acquire()) is None
        # 额度恢复 → 重新可用
        await pool.set_credits(a.id, 10.0)
        assert (await pool.acquire()) is not None
    asyncio.run(go())


def test_auto_disabled_recovery(tmp_path):
    async def go():
        pool = AccountPool(tmp_path / "a.json", max_consecutive_failures=1, invalid_on_auth_error=True)
        a = await pool.add("a", "token", "glpat-a")
        await pool.report_failure(a.id, "401 unauthorized")
        acc = await pool.get(a.id)
        assert acc.status == "invalid" and acc.auto_disabled is True
        # 在自动失效列表中
        assert [x.id for x in await pool.list_auto_disabled()] == [a.id]
        # 探活恢复
        rec = await pool.mark_recovered(a.id)
        assert rec is not None
        acc = await pool.get(a.id)
        assert acc.status == "active" and acc.enabled is True and acc.auto_disabled is False
    asyncio.run(go())


def test_manual_disable_not_auto_recovered(tmp_path):
    async def go():
        pool = AccountPool(tmp_path / "a.json")
        a = await pool.add("a", "token", "glpat-a")
        await pool.set_enabled(a.id, False)   # 用户手动停用
        acc = await pool.get(a.id)
        assert acc.status == "disabled" and acc.auto_disabled is False
        assert await pool.list_auto_disabled() == []
        assert await pool.mark_recovered(a.id) is None   # 手动停用不会被自动恢复
    asyncio.run(go())


# ---------------- 新端点 ----------------

@pytest.fixture()
def client(tmp_path):
    server.config = AppConfig(
        webui_token="test-webui-token",
        pool_enabled=True,
        default_model="test-model",
        models={"test-model": {"identifier": "test_model"}},
        rate_limit_enabled=False,
    )
    server.pool = AccountPool(tmp_path / "accounts.json")
    server.api_key_mgr = ApiKeyManager(tmp_path / "api_keys.json")
    server.request_log = RequestLogStore(tmp_path / "request_logs.jsonl")
    server.audit_log = RequestLogStore(tmp_path / "audit_log.jsonl")
    server.rate_limiter = None
    server._credits_cache = {}
    return TestClient(server.app)


HDR = {"X-WebUI-Token": "test-webui-token"}


def test_embeddings_returns_501(client):
    r = client.post("/v1/embeddings", json={"input": "hi", "model": "x"})
    assert r.status_code == 501
    assert r.json()["error"]["code"] == "embeddings_unsupported"


def test_overview_requires_token_and_returns_structure(client):
    assert client.get("/v1/overview").status_code == 401
    r = client.get("/v1/overview", headers=HDR)
    assert r.status_code == 200
    body = r.json()
    for k in ("pool", "usage_today", "usage_7d", "credits", "accounts", "alerts"):
        assert k in body
    assert "series" in body["usage_7d"]


def test_metrics_endpoint(client):
    assert client.get("/metrics").status_code == 401
    r = client.get("/metrics", headers=HDR)
    assert r.status_code == 200
    assert "duogate_accounts_total" in r.text


def test_audit_log_records_account_add(client):
    client.post("/v1/accounts/pool", headers=HDR,
                json={"name": "x", "auth_type": "token", "auth_value": "glpat-x"})
    r = client.get("/v1/audit/recent", headers=HDR)
    assert r.status_code == 200
    items = r.json()["items"]
    assert any(i.get("action") == "account.add" and i.get("name") == "x" for i in items)


def test_overview_alerts_on_no_active_accounts(client):
    # 加一个被禁用的账号 → 无可用账号 → 应产生 error 级预警
    client.post("/v1/accounts/pool", headers=HDR,
                json={"name": "x", "auth_type": "token", "auth_value": "glpat-x", "enabled": False})
    body = client.get("/v1/overview", headers=HDR).json()
    assert any(a["level"] == "error" for a in body["alerts"])
