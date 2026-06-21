"""API 密钥生成/验证/吊销/删除/持久化的单元测试。"""
import asyncio

from api_keys import ApiKeyManager


def test_create_and_verify(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1")
        assert raw.startswith("sk-")
        k = await mgr.verify(raw)
        assert k is not None and k.name == "app1" and k.enabled
    asyncio.run(go())


def test_verify_rejects_bad_keys(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        await mgr.create("app1")
        assert await mgr.verify("sk-deadbeef") is None   # 格式对但不存在
        assert await mgr.verify("not-a-key") is None      # 无 sk- 前缀
        assert await mgr.verify("") is None
    asyncio.run(go())


def test_revoke_disables_but_keeps(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1")
        k = await mgr.verify(raw)
        assert await mgr.revoke(k.id) is True
        again = await mgr.verify(raw)
        # 吊销后仍能查到对象，但 enabled=False(由调用方据此拒绝)
        assert again is not None and again.enabled is False
    asyncio.run(go())


def test_remove_deletes(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1")
        k = await mgr.verify(raw)
        assert await mgr.remove(k.id) is True
        assert await mgr.verify(raw) is None
        assert await mgr.remove("nope") is False
    asyncio.run(go())


def test_new_keys_are_hash_only_and_rename(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1")
        k = await mgr.verify(raw)
        assert await mgr.reveal(k.id) is None
        assert await mgr.rename(k.id, "app1-renamed") is True
        info = await mgr.get(k.id)
        assert info["name"] == "app1-renamed"
    asyncio.run(go())


def test_legacy_reveal_still_supported(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1")
        k = await mgr.verify(raw)
        k.key_full = raw
        await mgr.rename(k.id, "app1")

        mgr2 = ApiKeyManager(tmp_path / "keys.json")
        await mgr2.load()
        assert await mgr2.reveal(k.id) == raw
    asyncio.run(go())


def test_report_usage_counts(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1")
        for _ in range(5):
            await mgr.report_usage(raw)
        k = await mgr.verify(raw)
        assert k.request_count == 5
    asyncio.run(go())


def test_persistence_roundtrip(tmp_path):
    async def go():
        path = tmp_path / "keys.json"
        mgr = ApiKeyManager(path)
        raw = await mgr.create("app1")
        assert raw not in path.read_text(encoding="utf-8")
        mgr2 = ApiKeyManager(path)
        await mgr2.load()
        k = await mgr2.verify(raw)
        assert k is not None and k.name == "app1"
    asyncio.run(go())


def test_quota_logic():
    import time as _t
    from api_keys import ApiKey
    k = ApiKey(id="x", name="n", key_hash="h", prefix="sk-...", quota=2)
    assert not k.quota_exceeded()
    k.request_count = 2
    assert k.quota_exceeded()
    assert not k.is_valid()
    # quota=0 表示不限
    k2 = ApiKey(id="y", name="n", key_hash="h2", prefix="sk-...", quota=0)
    k2.request_count = 9999
    assert not k2.quota_exceeded() and k2.is_valid()


def test_expiry_logic():
    import time as _t
    from api_keys import ApiKey
    past = _t.time() - 10
    future = _t.time() + 1000
    k = ApiKey(id="x", name="n", key_hash="h", prefix="sk-...", expires_at=past)
    assert k.is_expired() and not k.is_valid()
    k2 = ApiKey(id="y", name="n", key_hash="h2", prefix="sk-...", expires_at=future)
    assert not k2.is_expired() and k2.is_valid()
    # expires_at=0 表示永不过期
    k3 = ApiKey(id="z", name="n", key_hash="h3", prefix="sk-...", expires_at=0)
    assert not k3.is_expired()


def test_create_with_limits_and_set_limits(tmp_path):
    async def go():
        mgr = ApiKeyManager(tmp_path / "keys.json")
        raw = await mgr.create("app1", quota=5, expires_at=0)
        k = await mgr.verify(raw)
        assert k.quota == 5
        # 更新配额与有效期
        assert await mgr.set_limits(k.id, quota=10) is True
        k = await mgr.verify(raw)
        assert k.quota == 10
        assert await mgr.set_limits("nonexistent", quota=1) is False
    asyncio.run(go())


def test_limits_persist(tmp_path):
    async def go():
        path = tmp_path / "keys.json"
        mgr = ApiKeyManager(path)
        raw = await mgr.create("app1", quota=7)
        k = await mgr.verify(raw)
        await mgr.set_limits(k.id, expires_at=12345.0)
        # 重新加载应保留 quota/expires_at，且不被派生字段污染
        mgr2 = ApiKeyManager(path)
        await mgr2.load()
        k2 = await mgr2.verify(raw)
        assert k2.quota == 7
        assert k2.expires_at == 12345.0
    asyncio.run(go())
