"""server.py 纯函数测试：prompt 拼装 与 模型标识解析。"""
import server
from server import AppConfig


def test_build_prompt_roles():
    msgs = [
        {"role": "system", "content": "be brief"},
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "hello"},
        {"role": "user", "content": "2+2?"},
    ]
    out = server._build_prompt_from_messages(msgs)
    assert "[System]\nbe brief" in out
    assert "[Assistant]\nhello" in out
    assert "hi" in out and "2+2?" in out
    # user 内容不加角色前缀
    assert "[User]" not in out


def test_build_prompt_with_system_arg():
    out = server._build_prompt_from_messages([{"role": "user", "content": "x"}], system="SYS")
    assert out.startswith("[System]\nSYS")


def test_build_prompt_flattens_content_blocks():
    msgs = [{"role": "user", "content": [
        {"type": "text", "text": "foo"},
        {"type": "text", "text": "bar"},
    ]}]
    out = server._build_prompt_from_messages(msgs)
    assert "foobar" in out


def test_is_weak_token():
    # 弱：太短或常见弱口令
    assert server._is_weak_token("123456")
    assert server._is_weak_token("admin")
    assert server._is_weak_token("short")
    assert server._is_weak_token("")
    assert server._is_weak_token("Admin")          # 大小写不敏感
    # 强：长随机串
    assert not server._is_weak_token("a-long-random-token-xyz")
    assert not server._is_weak_token("k9Lm2Qp7Rt4Wz")


def test_rate_limiter_disabled_when_limit_zero():
    rl = server.RateLimiter(limit=0)
    for i in range(100):
        ok, retry = rl.allow("k", now=float(i))
        assert ok and retry == 0.0


def test_rate_limiter_blocks_over_limit():
    rl = server.RateLimiter(limit=2, window=60.0)
    assert rl.allow("k", now=0.0)[0] is True
    assert rl.allow("k", now=1.0)[0] is True
    ok, retry = rl.allow("k", now=2.0)        # 第 3 次超限
    assert ok is False
    assert retry > 0
    # 不同 key 互不影响
    assert rl.allow("other", now=2.0)[0] is True


def test_rate_limiter_window_slides():
    rl = server.RateLimiter(limit=1, window=10.0)
    assert rl.allow("k", now=0.0)[0] is True
    assert rl.allow("k", now=5.0)[0] is False   # 窗口内，拒绝
    assert rl.allow("k", now=11.0)[0] is True   # 超过窗口，放行


def test_resolve_model_identifier(monkeypatch):
    monkeypatch.setattr(server, "config", AppConfig(models={
        "claude-opus": {"identifier": "claude_opus_4_8"},
    }))
    # 1) 命中配置 → 用其 identifier
    assert server._resolve_model_identifier("claude-opus") == "claude_opus_4_8"
    # 2) 名字本身像 GitLab identifier(含下划线、无 / 和 .) → 透传
    assert server._resolve_model_identifier("gpt_5_mini") == "gpt_5_mini"
    # 3) 既不在配置又不像 identifier → 回退默认
    assert server._resolve_model_identifier("gpt-4o") == server.DEFAULT_DUO_MODEL
    assert server._resolve_model_identifier("") == server.DEFAULT_DUO_MODEL
