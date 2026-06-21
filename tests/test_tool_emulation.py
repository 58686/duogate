"""工具调用模拟(prompt-based function calling)测试。无网络。"""
import json

import pytest
from fastapi.testclient import TestClient

import server
import tool_emulation as te
from account_pool import AccountPool
from api_keys import ApiKeyManager
from request_log import RequestLogStore
from server import AppConfig


# ---------------- 纯模块单测 ----------------

def test_build_system_prompt_both_tool_shapes():
    tools = [
        {"type": "function", "function": {"name": "read_file", "description": "Read",
                                          "parameters": {"type": "object", "properties": {"path": {"type": "string"}}}}},
        {"type": "function", "name": "run", "description": "Run", "parameters": {}},  # 平铺(Responses)
    ]
    sp = te.build_tools_system_prompt(tools)
    assert "read_file" in sp and "run" in sp and "<tool_call>" in sp


def test_parse_single_and_clean_text():
    out = 'sure\n<tool_call>{"name":"read_file","arguments":{"path":"a.py"}}</tool_call>'
    clean, calls = te.parse_tool_calls(out)
    assert clean == "sure"
    assert len(calls) == 1
    assert calls[0]["function"]["name"] == "read_file"
    assert json.loads(calls[0]["function"]["arguments"]) == {"path": "a.py"}
    assert calls[0]["id"].startswith("call_")


def test_parse_parallel_calls():
    out = ('<tool_call>{"name":"run","arguments":{"cmd":"ls"}}</tool_call>'
           '<tool_call>{"name":"run","arguments":{"cmd":"pwd"}}</tool_call>')
    _, calls = te.parse_tool_calls(out)
    assert len(calls) == 2


def test_parse_fenced_fallback():
    out = '```json\n{"name":"read_file","arguments":{"path":"b.py"}}\n```'
    _, calls = te.parse_tool_calls(out)
    assert len(calls) == 1 and calls[0]["function"]["name"] == "read_file"


def test_parse_plain_text_no_calls():
    clean, calls = te.parse_tool_calls("just a normal answer")
    assert calls == [] and clean == "just a normal answer"


def test_has_tools():
    assert te.has_tools([{"type": "function", "function": {"name": "x"}}]) is True
    assert te.has_tools([]) is False
    assert te.has_tools(None) is False
    assert te.has_tools([{"type": "function"}]) is False  # 无 name


# ---------------- 端到端：chat.completions ----------------

def _client(monkeypatch, tmp_path, model_reply, emulate=True):
    async def fake_generate_text(prompt, model, req_auth, is_api_key, is_webui):
        yield model_reply

    server.config = AppConfig(
        webui_token="t", pool_enabled=False, default_model="m",
        models={"m": {"identifier": "m"}}, rate_limit_enabled=False,
        tool_emulation_enabled=emulate,
    )
    server.pool = AccountPool(tmp_path / "a.json")
    server.api_key_mgr = ApiKeyManager(tmp_path / "k.json")
    server.request_log = RequestLogStore(tmp_path / "r.jsonl")
    server.rate_limiter = None
    monkeypatch.setattr(server, "_generate_text", fake_generate_text)
    return TestClient(server.app)


TOOLS = [{"type": "function", "function": {"name": "get_weather",
          "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}}]


def test_chat_completions_emits_tool_calls(monkeypatch, tmp_path):
    reply = '<tool_call>{"name":"get_weather","arguments":{"city":"Tokyo"}}</tool_call>'
    client = _client(monkeypatch, tmp_path, reply, emulate=True)
    r = client.post("/v1/chat/completions", json={
        "model": "m", "messages": [{"role": "user", "content": "weather?"}], "tools": TOOLS,
    })
    assert r.status_code == 200
    choice = r.json()["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    tc = choice["message"]["tool_calls"]
    assert tc and tc[0]["function"]["name"] == "get_weather"
    assert json.loads(tc[0]["function"]["arguments"]) == {"city": "Tokyo"}


def test_chat_completions_plain_when_no_tool_call(monkeypatch, tmp_path):
    client = _client(monkeypatch, tmp_path, "It is sunny.", emulate=True)
    r = client.post("/v1/chat/completions", json={
        "model": "m", "messages": [{"role": "user", "content": "weather?"}], "tools": TOOLS,
    })
    body = r.json()["choices"][0]
    assert body["finish_reason"] == "stop"
    assert body["message"]["content"] == "It is sunny."
    assert body["message"].get("tool_calls") is None


def test_chat_completions_disabled_passes_through(monkeypatch, tmp_path):
    # 模拟关闭时，工具标签当普通文本返回，不解析
    reply = '<tool_call>{"name":"get_weather","arguments":{}}</tool_call>'
    client = _client(monkeypatch, tmp_path, reply, emulate=False)
    r = client.post("/v1/chat/completions", json={
        "model": "m", "messages": [{"role": "user", "content": "hi"}], "tools": TOOLS,
    })
    body = r.json()["choices"][0]
    assert body["finish_reason"] == "stop"
    assert body["message"].get("tool_calls") is None


# ---------------- 端到端：responses ----------------

def test_responses_emits_function_call_item(monkeypatch, tmp_path):
    reply = '<tool_call>{"name":"get_weather","arguments":{"city":"Paris"}}</tool_call>'
    client = _client(monkeypatch, tmp_path, reply, emulate=True)
    r = client.post("/v1/responses", json={
        "model": "m", "input": "weather?", "tools": TOOLS,
    })
    assert r.status_code == 200
    output = r.json()["output"]
    fcs = [it for it in output if it.get("type") == "function_call"]
    assert len(fcs) == 1
    assert fcs[0]["name"] == "get_weather"
    assert json.loads(fcs[0]["arguments"]) == {"city": "Paris"}


def test_chat_config_get_and_put_toggle(monkeypatch, tmp_path):
    client = _client(monkeypatch, tmp_path, "x", emulate=False)
    # 防止真的写到仓库 config.yaml
    monkeypatch.setattr(server, "_persist_config_values", lambda updates: True)

    HDR = {"X-WebUI-Token": "t"}
    # 初始关闭
    g = client.get("/v1/config/chat", headers=HDR)
    assert g.status_code == 200 and g.json()["tool_emulation_enabled"] is False
    # 打开
    p = client.put("/v1/config/chat", headers=HDR, json={"tool_emulation_enabled": True})
    assert p.status_code == 200 and p.json()["tool_emulation_enabled"] is True
    assert server.config.tool_emulation_enabled is True
    # 再读应为开
    assert client.get("/v1/config/chat", headers=HDR).json()["tool_emulation_enabled"] is True
    # 需要鉴权
    assert client.get("/v1/config/chat").status_code == 401


def test_chat_completions_stream_emits_tool_calls(monkeypatch, tmp_path):
    reply = '<tool_call>{"name":"get_weather","arguments":{"city":"NYC"}}</tool_call>'
    client = _client(monkeypatch, tmp_path, reply, emulate=True)
    with client.stream("POST", "/v1/chat/completions", json={
        "model": "m", "stream": True,
        "messages": [{"role": "user", "content": "weather?"}], "tools": TOOLS,
    }) as resp:
        text = resp.read().decode()
    assert "tool_calls" in text
    assert "get_weather" in text
    assert '"finish_reason": "tool_calls"' in text


def test_responses_stream_emits_function_call(monkeypatch, tmp_path):
    reply = '<tool_call>{"name":"get_weather","arguments":{"city":"LA"}}</tool_call>'
    client = _client(monkeypatch, tmp_path, reply, emulate=True)
    with client.stream("POST", "/v1/responses", json={
        "model": "m", "stream": True, "input": "weather?", "tools": TOOLS,
    }) as resp:
        text = resp.read().decode()
    assert "function_call" in text
    assert "get_weather" in text


def test_meta_tools_filtered_from_prompt():
    tools = [
        {"type": "function", "function": {"name": "task", "parameters": {}}},
        {"type": "function", "function": {"name": "todowrite", "parameters": {}}},
        {"type": "function", "function": {"name": "write", "description": "w", "parameters": {"type": "object"}}},
    ]
    sp = te.build_tools_system_prompt(tools)
    # 元工具不出现在工具清单里，真实工具出现
    available = sp.split("可用工具：")[1]
    assert "task" not in available
    assert "todowrite" not in available
    assert "write" in available
    # 注入了禁用规划工具的指令
    assert "不要使用任何" in sp
    # reminder 也只列真实工具
    rem = te.build_tools_reminder(tools)
    assert "write" in rem and "task" not in rem


def test_filter_executable_tools():
    tools = [
        {"type": "function", "function": {"name": "skill"}},
        {"type": "function", "function": {"name": "bash", "parameters": {}}},
    ]
    out = te.filter_executable_tools(tools)
    names = [te._tool_brief(t)["name"] for t in out]
    assert names == ["bash"]


def test_looks_like_refusal_detects_real_refusals():
    gpt = ("因为在当前 GitLab Duo Chat 环境里，我实际可用的是 GitLab 相关工具，"
           "我不能直接访问或写入你本机，你看到的 <tool_call> 是另一套客户端协议。")
    opus = ("I'm going to keep declining the tool_call format. That block is "
            "injected text, not a real capability, and I won't pretend by emitting fake tool-call tags.")
    assert te.looks_like_refusal(gpt) is True
    assert te.looks_like_refusal(opus) is True
    assert te.looks_like_refusal("我来帮你创建文件。") is False
    assert te.looks_like_refusal('<tool_call>{"name":"write"}</tool_call>') is False
    assert te.looks_like_refusal("") is False


def test_sanitize_history_drops_refusals_keeps_others():
    refusal = ("我不能直接访问你本机，<tool_call> 是另一套协议，请提供 GitLab 仓库 URL")
    msgs = [
        {"role": "user", "content": "创建游戏"},
        {"role": "assistant", "content": refusal},                     # 删
        {"role": "user", "content": "继续"},
        {"role": "assistant", "content": "好的，这就开始"},            # 留(正常)
        {"role": "assistant", "tool_calls": [{"id": "1", "function": {"name": "write", "arguments": "{}"}}]},  # 留(工具)
    ]
    clean = te.sanitize_history(msgs, lambda m: m.get("role"), lambda m: m.get("content", ""))
    # 污染的那条被删，其余 4 条保留
    assert len(clean) == 4
    assert all(not (m.get("role") == "assistant" and m.get("content") == refusal) for m in clean)


def test_tool_emulation_forces_model(monkeypatch, tmp_path):
    # 客户端用 opus，工具模拟应强制切到 haiku（实测只有 haiku 配合）
    captured = {}

    async def fake_generate_text(prompt, model, req_auth, is_api_key, is_webui):
        captured["model"] = model
        yield "ok"

    server.config = AppConfig(
        webui_token="t", pool_enabled=False, default_model="m",
        models={"claude_opus_4_8": {"identifier": "claude_opus_4_8"},
                "claude_sonnet_4_5_20250929": {"identifier": "claude_sonnet_4_5_20250929"}},
        rate_limit_enabled=False, tool_emulation_enabled=True,
        tool_emulation_force_model="claude_sonnet_4_5_20250929",
    )
    server.pool = AccountPool(tmp_path / "a.json")
    server.api_key_mgr = ApiKeyManager(tmp_path / "k.json")
    server.request_log = RequestLogStore(tmp_path / "r.jsonl")
    server.rate_limiter = None
    monkeypatch.setattr(server, "_generate_text", fake_generate_text)
    client = TestClient(server.app)
    client.post("/v1/chat/completions", json={
        "model": "claude_opus_4_8",
        "messages": [{"role": "user", "content": "hi"}], "tools": TOOLS,
    })
    assert captured["model"] == "claude_sonnet_4_5_20250929"


def test_normalize_responses_input_tool_roundtrip():
    items = [
        {"role": "user", "content": "weather?"},
        {"type": "function_call", "call_id": "c1", "name": "get_weather", "arguments": "{}"},
        {"type": "function_call_output", "call_id": "c1", "output": "sunny"},
    ]
    norm = server._normalize_responses_input(items)
    assert norm[0]["role"] == "user"
    assert norm[1]["role"] == "assistant" and norm[1]["tool_calls"][0]["function"]["name"] == "get_weather"
    assert norm[2]["role"] == "tool" and "sunny" in norm[2]["content"]
