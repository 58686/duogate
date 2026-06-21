import asyncio
import json

import pytest
from fastapi.testclient import TestClient

import server
from account_pool import AccountPool
from api_keys import ApiKeyManager
from request_log import RequestLogStore
from server import AppConfig


class FakeDuoClient:
    failures = {}

    def __init__(self, auth_value, **kwargs):
        self.auth_value = auth_value

    async def chat_stream(self, prompt, model_name=""):
        if self.failures.get(self.auth_value):
            raise RuntimeError(self.failures[self.auth_value])
        payload = {
            "choices": [
                {"delta": {"content": f"reply:{self.auth_value}"}, "finish_reason": None}
            ]
        }
        yield "data: " + json.dumps(payload)
        yield "data: [DONE]"


@pytest.fixture()
def client(monkeypatch, tmp_path):
    async def fake_generate_text(prompt, model, req_auth, is_api_key, is_webui):
        yield "hello "
        yield "world"

    server.config = AppConfig(
        auth_value="dummy-auth",
        webui_token="test-webui-token",
        pool_enabled=False,
        default_model="test-model",
        models={"test-model": {"identifier": "test_model"}},
        rate_limit_enabled=False,
    )
    server.pool = AccountPool(tmp_path / "accounts.json")
    server.api_key_mgr = ApiKeyManager(tmp_path / "api_keys.json")
    server.request_log = RequestLogStore(tmp_path / "request_logs.jsonl")
    server.rate_limiter = None
    monkeypatch.setattr(server, "_generate_text", fake_generate_text)
    return TestClient(server.app)


def test_chat_completions_non_stream(client):
    resp = client.post(
        "/v1/chat/completions",
        json={"model": "test-model", "messages": [{"role": "user", "content": "hi"}]},
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["object"] == "chat.completion"
    assert body["model"] == "test-model"
    assert body["choices"][0]["message"]["content"] == "hello world"
    assert body["choices"][0]["finish_reason"] == "stop"
    assert body["usage"]["total_tokens"] >= 1


def test_chat_completions_stream(client):
    with client.stream(
        "POST",
        "/v1/chat/completions",
        json={
            "model": "test-model",
            "stream": True,
            "messages": [{"role": "user", "content": "hi"}],
        },
    ) as resp:
        text = resp.read().decode()

    assert resp.status_code == 200
    assert "text/event-stream" in resp.headers["content-type"]
    assert '"role": "assistant"' in text
    assert '"content": "hello "' in text
    assert '"content": "world"' in text
    assert "data: [DONE]" in text


def test_anthropic_messages_non_stream(client):
    resp = client.post(
        "/v1/messages",
        json={
            "model": "test-model",
            "system": "be brief",
            "messages": [{"role": "user", "content": "hi"}],
        },
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["type"] == "message"
    assert body["role"] == "assistant"
    assert body["content"] == [{"type": "text", "text": "hello world"}]
    assert body["stop_reason"] == "end_turn"


def test_responses_non_stream(client):
    resp = client.post(
        "/v1/responses",
        json={"model": "test-model", "input": "hi"},
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["object"] == "response"
    assert body["status"] == "completed"
    assert body["output_text"] == "hello world"
    assert body["output"][0]["content"][0]["text"] == "hello world"


def test_webui_token_required_for_management(client):
    assert client.get("/v1/accounts/pool").status_code == 401

    resp = client.get("/v1/accounts/pool", headers={"X-WebUI-Token": "test-webui-token"})

    assert resp.status_code == 200
    assert resp.json() == {"accounts": []}


def test_api_key_quota_and_revoke(client):
    raw_key = asyncio.run(server.api_key_mgr.create("limited", quota=1))

    first = client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}"},
        json={"messages": [{"role": "user", "content": "hi"}]},
    )
    second = client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}"},
        json={"messages": [{"role": "user", "content": "hi again"}]},
    )

    assert first.status_code == 200
    assert second.status_code == 429

    key = asyncio.run(server.api_key_mgr.verify(raw_key))
    asyncio.run(server.api_key_mgr.revoke(key.id))
    revoked = client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}"},
        json={"messages": [{"role": "user", "content": "hi"}]},
    )

    assert revoked.status_code == 401


def test_api_key_create_is_one_time_visible(client):
    created = client.post(
        "/v1/api-keys",
        headers={"X-WebUI-Token": "test-webui-token"},
        json={"name": "app"},
    )
    assert created.status_code == 200
    raw_key = created.json()["key"]
    key_obj = asyncio.run(server.api_key_mgr.verify(raw_key))

    listed = client.get("/v1/api-keys", headers={"X-WebUI-Token": "test-webui-token"})
    reveal = client.get(
        f"/v1/api-keys/{key_obj.id}/reveal",
        headers={"X-WebUI-Token": "test-webui-token"},
    )

    assert raw_key.startswith("sk-")
    assert raw_key not in (server.api_key_mgr.storage_path.read_text(encoding="utf-8"))
    assert listed.status_code == 200
    assert listed.json()["keys"][0]["has_full_key"] is False
    assert reveal.status_code == 404


def test_account_pool_retries_after_failure(monkeypatch, tmp_path):
    async def run():
        server.config = AppConfig(
            webui_token="test-webui-token",
            pool_enabled=True,
            allow_anonymous_pool=True,
            pool_retry_count=2,
            pool_max_failures=1,
            pool_cooldown_seconds=60,
            default_model="test-model",
            models={"test-model": {"identifier": "test_model"}},
        )
        server.pool = AccountPool(
            tmp_path / "accounts.json",
            max_consecutive_failures=1,
            invalid_on_auth_error=False,
        )
        server.api_key_mgr = ApiKeyManager(tmp_path / "api_keys.json")
        server.rate_limiter = None
        await server.pool.add("bad", "token", "bad-auth")
        good = await server.pool.add("good", "token", "good-auth")

        FakeDuoClient.failures = {"bad-auth": "temporary failure"}
        monkeypatch.setattr(server, "DuoAgentClient", FakeDuoClient)

        chunks = [
            chunk async for chunk in server._generate_text("hi", "test-model", None, False, False)
        ]
        bad = (await server.pool.list_all(mask=False))[0]

        assert chunks == ["reply:good-auth"]
        assert bad["status"] == "cooldown"
        assert bad["stats"]["failure_count"] == 1
        assert (await server.pool.get(good.id)).stats.success_count == 1

    asyncio.run(run())


def test_account_pool_export_masks_secrets_by_default(client):
    asyncio.run(server.pool.add("primary", "token", "glpat-secret", note="n1"))

    masked = client.get(
        "/v1/accounts/pool/export",
        headers={"X-WebUI-Token": "test-webui-token"},
    )
    full = client.get(
        "/v1/accounts/pool/export?include_secrets=true",
        headers={"X-WebUI-Token": "test-webui-token"},
    )

    assert masked.status_code == 200
    assert masked.json()["accounts"][0]["auth_value"] != "glpat-secret"
    assert full.status_code == 200
    assert full.json()["accounts"][0]["auth_value"] == "glpat-secret"


def test_account_pool_export_selected_ids_with_full_secrets(client):
    first = asyncio.run(server.pool.add("first", "token", "glpat-first"))
    asyncio.run(server.pool.add("second", "token", "glpat-second"))

    resp = client.get(
        f"/v1/accounts/pool/export?include_secrets=true&ids={first.id}",
        headers={"X-WebUI-Token": "test-webui-token"},
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["selected_ids"] == [first.id]
    assert [a["name"] for a in body["accounts"]] == ["first"]
    assert body["accounts"][0]["auth_value"] == "glpat-first"


def test_account_pool_import_creates_skips_and_rejects_masked(client):
    payload = {
        "accounts": [
            {"name": "a", "auth_type": "token", "auth_value": "glpat-a", "note": "one"},
            {"name": "a", "auth_type": "token", "auth_value": "glpat-a"},
            {"name": "masked", "auth_type": "token", "auth_value": "glpat-abc...xyz"},
            {"name": "bad", "auth_type": "bad", "auth_value": "x"},
        ]
    }

    imported = client.post(
        "/v1/accounts/pool/import",
        headers={"X-WebUI-Token": "test-webui-token"},
        json=payload,
    )
    listed = client.get("/v1/accounts/pool", headers={"X-WebUI-Token": "test-webui-token"})

    assert imported.status_code == 200
    body = imported.json()
    assert body["created"] == 1
    assert body["skipped"] == 1
    assert body["failed"] == 2
    assert [a["name"] for a in listed.json()["accounts"]] == ["a"]


def test_account_pool_token_route_is_not_shadowed(client):
    resp = client.get(
        "/v1/accounts/pool/token",
        headers={"X-WebUI-Token": "test-webui-token"},
    )

    assert resp.status_code == 200
    assert resp.json()["token"] == "test-webui-token"


def test_usage_summary_records_chat_requests(client):
    resp = client.post(
        "/v1/chat/completions",
        headers={"X-WebUI-Token": "test-webui-token"},
        json={"model": "test-model", "messages": [{"role": "user", "content": "hello"}]},
    )
    summary = client.get(
        "/v1/usage/summary?days=7&limit=10",
        headers={"X-WebUI-Token": "test-webui-token"},
    )

    assert resp.status_code == 200
    assert summary.status_code == 200
    body = summary.json()
    assert body["total_requests"] == 1
    assert body["success"] == 1
    assert body["failed"] == 0
    assert body["tokens"]["total"] >= 1
    assert body["by_endpoint"][0]["name"] == "chat.completions"
    assert body["recent"][0]["model"] == "test-model"


def test_usage_summary_requires_webui_token(client):
    resp = client.get("/v1/usage/summary")

    assert resp.status_code == 401
