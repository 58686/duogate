"""
可选的静态加密：保护 accounts.json 里的明文 cookie/PAT。
================================================================

设计目标:
  - 默认不开(向后兼容)：不设 DUOGATE_SECRET_KEY 时，所有函数直通明文，行为同以前。
  - 开启：设置环境变量 DUOGATE_SECRET_KEY（任意长随机串）后，落盘的敏感字段会被
    Fernet(AES-128-CBC + HMAC) 加密，带 "enc:v1:" 前缀；读取时自动解密。
  - 内存中始终是明文（账号要用 cookie/PAT 发请求），只有写文件那一刻才加密。

依赖:
  仅在真正需要加/解密(设了密钥且遇到密文)时才 import cryptography，
  因此未启用加密的部署无需安装该库。启用但未安装会给出清晰报错。
"""

from __future__ import annotations

import base64
import hashlib
import logging
import os
from typing import Optional

logger = logging.getLogger("crypto")

_PREFIX = "enc:v1:"
_ENV = "DUOGATE_SECRET_KEY"


def _derive_key() -> Optional[bytes]:
    """从环境变量密钥派生 32 字节 Fernet 密钥(urlsafe base64)。未设则返回 None。"""
    secret = os.environ.get(_ENV)
    if not secret:
        return None
    digest = hashlib.sha256(secret.encode("utf-8")).digest()  # 32 bytes
    return base64.urlsafe_b64encode(digest)


def encryption_enabled() -> bool:
    return _derive_key() is not None


def is_encrypted(value: str) -> bool:
    return bool(value) and value.startswith(_PREFIX)


def _fernet():
    key = _derive_key()
    if not key:
        return None
    try:
        from cryptography.fernet import Fernet
    except ImportError as e:
        raise RuntimeError(
            "已设置 DUOGATE_SECRET_KEY 但缺少 cryptography 库，无法加/解密。"
            "请 `pip install cryptography`，或取消该环境变量以使用明文存储。"
        ) from e
    return Fernet(key)


def encrypt(value: str) -> str:
    """加密一个明文值。未启用加密、空值、或已是密文时原样返回。"""
    if not value or is_encrypted(value):
        return value
    f = _fernet()
    if f is None:
        return value
    return _PREFIX + f.encrypt(value.encode("utf-8")).decode("ascii")


def decrypt(value: str) -> str:
    """解密一个密文值。非密文原样返回；无法解密(缺密钥/密钥错)时原样返回并告警。"""
    if not is_encrypted(value):
        return value
    f = _fernet()
    if f is None:
        logger.warning("发现加密的凭据，但未设置 %s，无法解密(该账号将不可用)", _ENV)
        return value
    try:
        return f.decrypt(value[len(_PREFIX):].encode("ascii")).decode("utf-8")
    except Exception:
        logger.warning("凭据解密失败(密钥不匹配或数据损坏)")
        return value
