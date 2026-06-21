#!/usr/bin/env python3
"""
GitLab Duo Proxy — API Key Management
======================================

生成、存储、验证 API 密钥，方便各类客户端接入（如 OpenWebUI、ChatBox 等）。

用法:
    mgr = ApiKeyManager(Path("api_keys.json"))
    await mgr.load()
    key = await mgr.create("my-app")         # 生成返回: "sk-xxxx"
    ok = await mgr.verify("sk-xxxx")         # True/False
    await mgr.report_usage("sk-xxxx")        # 更新使用统计
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

from storage_utils import atomic_write_json
from crypto_utils import decrypt as _decrypt, encrypt as _encrypt

logger = logging.getLogger("api_keys")


@dataclass
class ApiKey:
    id: str
    name: str
    key_hash: str   # SHA256，用于验证
    prefix: str     # sk- 前缀 + 前8位
    enabled: bool = True
    request_count: int = 0
    created_at: float = field(default_factory=time.time)
    last_used_at: float = 0.0
    note: str = ""
    key_full: str = ""   # Legacy plaintext key, only present for older persisted records.
    quota: int = 0       # 总请求数上限；0=不限
    expires_at: float = 0.0   # 过期 unix ts；0=永不过期

    def is_expired(self, now: Optional[float] = None) -> bool:
        if not self.expires_at:
            return False
        return (now or time.time()) >= self.expires_at

    def quota_exceeded(self) -> bool:
        return self.quota > 0 and self.request_count >= self.quota

    def is_valid(self, now: Optional[float] = None) -> bool:
        """可用 = 已启用 且 未过期 且 未超配额。"""
        return self.enabled and not self.is_expired(now) and not self.quota_exceeded()

    def to_dict(self, mask: bool = True) -> Dict:
        d = asdict(self)
        d["has_full_key"] = bool(self.key_full)
        if mask:
            d.pop("key_hash", None)
            d.pop("key_full", None)   # 列表默认不带明文
        # 派生只读字段，方便前端展示
        d["expired"] = self.is_expired()
        d["quota_exceeded"] = self.quota_exceeded()
        return d


class ApiKeyManager:
    """
    线程安全（asyncio.Lock）API 密钥管理器。

    密钥格式: sk-{32位hex随机字符串}
    存储: SHA256 hash (key_hash)，原始密钥仅创建时暴露。
    """

    KEY_PREFIX = "sk-"
    KEY_BYTES = 32

    def __init__(self, storage_path: Path):
        self.storage_path = storage_path
        self._keys: Dict[str, ApiKey] = {}     # key_hash -> ApiKey
        self._id_index: Dict[str, str] = {}    # id -> key_hash
        self._lock = asyncio.Lock()

    # ---- Persistence ----
    async def load(self) -> None:
        async with self._lock:
            if self.storage_path.exists():
                try:
                    raw = json.loads(self.storage_path.read_text(encoding="utf-8"))
                    valid_fields = set(ApiKey.__dataclass_fields__.keys())
                    for item in raw.get("keys", []):
                        kh = item["key_hash"]
                        # 过滤掉持久化里的派生/未知字段(如 expired/quota_exceeded)
                        clean = {k: v for k, v in item.items() if k in valid_fields}
                        if clean.get("key_full"):
                            clean["key_full"] = _decrypt(clean["key_full"])
                        acc = ApiKey(**clean)
                        self._keys[kh] = acc
                        self._id_index[acc.id] = kh
                    logger.info("Loaded %d API keys", len(self._keys))
                except Exception as e:
                    logger.error("Failed to load API keys: %s", e)

    def _save_unlocked(self) -> None:
        items = []
        for k in self._keys.values():
            item = asdict(k)
            if not item.get("key_full"):
                item.pop("key_full", None)
            elif item.get("key_full"):
                item["key_full"] = _encrypt(item["key_full"])   # 落盘加密(未设密钥则直通明文)
            items.append(item)
        data = {
            "keys": items
        }
        atomic_write_json(self.storage_path, data)

    # ---- Key generation ----
    @staticmethod
    def _raw_key() -> str:
        return ApiKeyManager.KEY_PREFIX + secrets.token_hex(ApiKeyManager.KEY_BYTES)

    @staticmethod
    def _hash_key(raw: str) -> str:
        import hashlib
        return hashlib.sha256(raw.encode()).hexdigest()

    async def create(self, name: str, note: str = "", quota: int = 0,
                     expires_at: float = 0.0) -> str:
        """
        生成新 API 密钥。返回原始密钥（仅此一次可见），并存入 hash。

        quota: 总请求数上限(0=不限)；expires_at: 过期 unix ts(0=永不过期)。
        """
        raw = self._raw_key()
        kh = self._hash_key(raw)
        key_id = kh[:12]
        acc = ApiKey(
            id=key_id,
            name=name,
            key_hash=kh,
            prefix=raw[:12] + "...",
            note=note,
            quota=max(0, int(quota or 0)),
            expires_at=max(0.0, float(expires_at or 0.0)),
        )
        async with self._lock:
            self._keys[kh] = acc
            self._id_index[key_id] = kh
            self._save_unlocked()
        logger.info("API key created: id=%s name=%s", key_id, name)
        return raw

    # ---- Verification ----
    async def verify(self, raw: str) -> Optional[ApiKey]:
        """验证密钥，返回对应的 ApiKey 对象（含使用统计），失败返回 None。"""
        if not raw or not raw.startswith(self.KEY_PREFIX):
            return None
        kh = self._hash_key(raw)
        async with self._lock:
            return self._keys.get(kh)

    async def report_usage(self, raw: str) -> None:
        kh = self._hash_key(raw)
        async with self._lock:
            k = self._keys.get(kh)
            if k and k.enabled:
                k.request_count += 1
                k.last_used_at = time.time()
                # 每次都落盘：request_count 关联配额(计费语义)，进程重启绝不能丢计数。
                # 写入是原子的(atomic_write_json)，单 key 文件量很小，IO 成本可忽略。
                self._save_unlocked()

    # ---- Management ----
    async def list_all(self) -> List[Dict]:
        async with self._lock:
            return [k.to_dict(mask=True) for k in self._keys.values() if k.enabled]

    async def list_all_full(self) -> List[Dict]:
        """含 disabled 的全部列表。"""
        async with self._lock:
            return [k.to_dict(mask=True) for k in self._keys.values()]

    async def reveal(self, key_id: str) -> Optional[str]:
        """返回明文完整密钥(本地自用)；老密钥无明文则返回 None。"""
        async with self._lock:
            kh = self._id_index.get(key_id)
            k = self._keys.get(kh) if kh else None
            return (k.key_full or None) if k else None

    async def revoke(self, key_id: str) -> bool:
        async with self._lock:
            kh = self._id_index.get(key_id)
            if not kh:
                return False
            k = self._keys.get(kh)
            if k:
                k.enabled = False
                self._save_unlocked()
            return True

    async def remove(self, key_id: str) -> bool:
        """彻底删除密钥(从存储移除，非仅吊销)。"""
        async with self._lock:
            kh = self._id_index.pop(key_id, None)
            if not kh:
                return False
            self._keys.pop(kh, None)
            self._save_unlocked()
            return True

    async def rename(self, key_id: str, name: str) -> bool:
        async with self._lock:
            kh = self._id_index.get(key_id)
            if not kh:
                return False
            k = self._keys.get(kh)
            if k:
                k.name = name
                self._save_unlocked()
            return True

    async def set_limits(self, key_id: str, quota: Optional[int] = None,
                         expires_at: Optional[float] = None) -> bool:
        """更新密钥的配额/有效期。None 表示不改动该项。"""
        async with self._lock:
            kh = self._id_index.get(key_id)
            if not kh:
                return False
            k = self._keys.get(kh)
            if not k:
                return False
            if quota is not None:
                k.quota = max(0, int(quota))
            if expires_at is not None:
                k.expires_at = max(0.0, float(expires_at))
            self._save_unlocked()
            return True

    async def get(self, key_id: str) -> Optional[Dict]:
        async with self._lock:
            kh = self._id_index.get(key_id)
            k = self._keys.get(kh) if kh else None
            return k.to_dict(mask=True) if k else None
