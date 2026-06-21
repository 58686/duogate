"""duo_ws_client 的纯函数测试：agent 文本拼接 + 增量发送正确性。无网络。"""
import json

from duo_ws_client import DuoAgentClient


def _cp(messages):
    return json.dumps({"channel_values": {"ui_chat_log": messages}})


def _simulate_stream(checkpoints):
    """复刻 chat_stream 里的增量发送逻辑，返回逐段 delta 列表。"""
    sent = ""
    out = []
    for c in checkpoints:
        text = DuoAgentClient._latest_agent_text(c)
        if text and text != sent:
            delta = text[len(sent):] if text.startswith(sent) else text
            if delta:
                out.append(delta)
            sent = text
    return out


def test_latest_agent_text_concatenates_all_agent_messages():
    cp = _cp([
        {"message_type": "agent", "content": "first"},
        {"message_type": "user", "content": "ignored"},
        {"message_type": "agent", "content": "second"},
    ])
    assert DuoAgentClient._latest_agent_text(cp) == "first\nsecond"


def test_latest_agent_text_empty_on_bad_json():
    assert DuoAgentClient._latest_agent_text("not json") == ""
    assert DuoAgentClient._latest_agent_text(_cp([])) == ""


def test_incremental_append_emits_only_new_tail():
    seq = [
        _cp([{"message_type": "agent", "content": "making index"}]),
        _cp([{"message_type": "agent", "content": "making index.html file"}]),
    ]
    assert _simulate_stream(seq) == ["making index", ".html file"]


def test_new_short_agent_message_not_lost():
    # 回归：工具往返后出现的第二条(较短)agent 消息，之前会被整条丢弃
    seq = [
        _cp([{"message_type": "agent", "content": "making index.html file"}]),
        _cp([{"message_type": "agent", "content": "making index.html file"},
             {"message_type": "agent", "content": "done"}]),
    ]
    full = "".join(_simulate_stream(seq))
    assert "done" in full


def test_content_reset_resyncs_without_corruption():
    # 回归：内容被重写(非 append)时，不按旧偏移切片，避免 "xml"+"project"→"xmloject"
    seq = [
        _cp([{"message_type": "agent", "content": "use <xml>"}]),
        _cp([{"message_type": "agent", "content": "totally different project text"}]),
    ]
    chunks = _simulate_stream(seq)
    # 第二段应是完整新文本，而不是从偏移切出的半截
    assert chunks[-1] == "totally different project text"
