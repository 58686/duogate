"""账号池调度/冷却/失效逻辑的单元测试。无网络，纯内存 + 临时文件。"""
import asyncio
import time

from account_pool import AccountPool


def _pool(tmp_path, **kw):
    return AccountPool(storage_path=tmp_path / "accounts.json", **kw)


def test_add_and_acquire(tmp_path):
    async def go():
        pool = _pool(tmp_path)
        acc = await pool.add(name="a", auth_type="cookie", auth_value="_gitlab_session=x")
        got = await pool.acquire()
        assert got is not None and got.id == acc.id
        # acquire 记账：in_flight + total_requests 各 +1
        assert got.in_flight == 1
        assert got.stats.total_requests == 1
    asyncio.run(go())


def test_round_robin_alternates(tmp_path):
    async def go():
        pool = _pool(tmp_path, strategy="round_robin")
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        b = await pool.add(name="b", auth_type="cookie", auth_value="vb")
        picks = [(await pool.acquire()).id for _ in range(4)]
        # 轮询应在两账号间交替
        assert picks == [a.id, b.id, a.id, b.id]
    asyncio.run(go())


def test_acquire_exclude(tmp_path):
    async def go():
        pool = _pool(tmp_path)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        b = await pool.add(name="b", auth_type="cookie", auth_value="vb")
        got = await pool.acquire(exclude=[a.id])
        assert got.id == b.id
    asyncio.run(go())


def test_cooldown_after_max_failures(tmp_path):
    async def go():
        pool = _pool(tmp_path, max_consecutive_failures=3, cooldown_seconds=60,
                     invalid_on_auth_error=False)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        for _ in range(3):
            await pool.report_failure(a.id, "boom")
        acc = await pool.get(a.id)
        assert acc.status == "cooldown"
        assert acc.cooldown_until > time.time()
        # 冷却中不可用 → 池里唯一账号时 acquire 返回 None
        assert await pool.acquire() is None
    asyncio.run(go())


def test_auth_error_marks_invalid(tmp_path):
    async def go():
        pool = _pool(tmp_path, invalid_on_auth_error=True)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        await pool.report_failure(a.id, "401 unauthorized")
        acc = await pool.get(a.id)
        assert acc.status == "invalid"
        assert acc.enabled is False
        assert await pool.acquire() is None
    asyncio.run(go())


def test_quota_error_long_cooldown(tmp_path):
    async def go():
        pool = _pool(tmp_path, cooldown_seconds=60)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        await pool.report_failure(a.id, "quota exceeded")
        acc = await pool.get(a.id)
        assert acc.status == "cooldown"
        # 配额耗尽应远长于普通冷却(实现里至少 6 小时)
        assert acc.cooldown_until > time.time() + 3600
    asyncio.run(go())


def test_cooldown_expiry_reactivates(tmp_path):
    async def go():
        pool = _pool(tmp_path, max_consecutive_failures=1, cooldown_seconds=60,
                     invalid_on_auth_error=False)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        await pool.report_failure(a.id, "boom")
        acc = await pool.get(a.id)
        assert acc.status == "cooldown"
        # 把冷却时间拨到过去，acquire 应自动复活
        acc.cooldown_until = time.time() - 1
        got = await pool.acquire()
        assert got is not None and got.id == a.id
        assert got.status == "active"
    asyncio.run(go())


def test_report_success_resets_failures(tmp_path):
    async def go():
        pool = _pool(tmp_path, max_consecutive_failures=3, invalid_on_auth_error=False)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        await pool.report_failure(a.id, "boom")
        await pool.report_failure(a.id, "boom")
        await pool.report_success(a.id)
        acc = await pool.get(a.id)
        assert acc.stats.consecutive_failures == 0
        assert acc.stats.last_error == ""
        assert acc.status == "active"
    asyncio.run(go())


def test_summary_success_rate(tmp_path):
    async def go():
        pool = _pool(tmp_path, invalid_on_auth_error=False, max_consecutive_failures=10)
        a = await pool.add(name="a", auth_type="cookie", auth_value="va")
        await pool.report_success(a.id)
        await pool.report_success(a.id)
        await pool.report_failure(a.id, "boom")
        s = await pool.get_summary()
        assert s["total_success"] == 2
        assert s["total_failure"] == 1
        # 2/(2+1) ≈ 66.67
        assert abs(s["success_rate"] - 66.67) < 0.1
    asyncio.run(go())


def test_persistence_roundtrip(tmp_path):
    async def go():
        path = tmp_path / "accounts.json"
        pool = AccountPool(storage_path=path)
        a = await pool.add(name="a", auth_type="cookie", auth_value="secret-cookie")
        # 新实例从磁盘加载应能恢复
        pool2 = AccountPool(storage_path=path)
        await pool2.load()
        acc = await pool2.get(a.id)
        assert acc is not None
        assert acc.name == "a"
        assert acc.auth_value == "secret-cookie"
    asyncio.run(go())
