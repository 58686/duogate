#!/usr/bin/env python3
"""
GitLab Duo Chat Proxy — Account Pool
====================================

账号池模块：管理多个 GitLab 账号，提供轮询/随机/最少使用调度策略，
自动失败冷却与重试切换，调用统计，持久化到 accounts.json。

用法:
    pool = AccountPool(Path("accounts.json"))
    await pool.load()
    account = await pool.acquire()          # 取一个可用账号
    await pool.report_success(account.id)   # 上报成功
    await pool.report_failure(account.id, "401 unauthorized")  # 上报失败
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

from storage_utils import atomic_write_json
from crypto_utils import decrypt as _decrypt, encrypt as _encrypt

logger = logging.getLogger("account_pool")


# ============================================================
# Data Models
# ============================================================

@dataclass
class AccountStats:
    total_requests: int = 0
    success_count: int = 0
    failure_count: int = 0
    consecutive_failures: int = 0
    last_used_at: float = 0.0       # unix ts
    last_success_at: float = 0.0
    last_error: str = ""
    last_error_at: float = 0.0


@dataclass
class Account:
    id: str
    name: str
    auth_type: str                  # cookie | token | session | oauth
    auth_value: str
    enabled: bool = True
    status: str = "active"          # active | cooldown | disabled | invalid
    cooldown_until: float = 0.0     # unix ts
    note: str = ""
    created_at: float = field(default_factory=time.time)
    trial_ends_at: float = 0.0      # 试用到期 unix ts；0=未设(用 created_at+30天估算)
    # 单账号并发上限：同时进行的请求数(0=不限)。给账号限速、降低被风控概率。
    max_concurrent: int = 0
    # True=被系统因认证错误自动判失效(可被探活恢复)；False=用户手动停用(不自动恢复)。
    auto_disabled: bool = False
    stats: AccountStats = field(default_factory=AccountStats)

    # in-flight request counter (runtime only, not persisted)
    in_flight: int = field(default=0, repr=False)
    # 最近查到的剩余额度(运行时，不持久化)。None=未知/未查；<=0 视为额度耗尽不可用。
    credits_remaining: Optional[float] = field(default=None, repr=False)
    # 额度查询若失败且是认证类错误(凭据无效)，记在此(运行时，不持久化)。
    # 非空时该账号视为不可用——查不到额度通常意味着 cookie/token 已失效。
    credits_error: Optional[str] = field(default=None, repr=False)

    def to_dict(self, mask: bool = True) -> Dict:
        d = asdict(self)
        # remove runtime-only fields
        d.pop("in_flight", None)
        if mask and d.get("auth_value"):
            d["auth_value"] = self._mask_auth(self.auth_type, d["auth_value"])
        return d

    @staticmethod
    def _mask_auth(auth_type: str, v: str) -> str:
        """生成有意义的认证预览：cookie 取 _gitlab_session 值，token 取前缀。"""
        import re as _re
        if auth_type in ("cookie", "session"):
            m = _re.search(r"_gitlab_session=([^;]+)", v)
            sess = m.group(1) if m else (v.split(";")[0].split("=")[-1] if "=" in v else v)
            sess = sess.strip()
            shown = sess[:14] + "…" if len(sess) > 14 else sess
            return f"_gitlab_session={shown}"
        # token / oauth：保留前缀
        if len(v) > 12:
            return v[:10] + "…" + v[-3:]
        return "***"

    def is_available(self, now: float) -> bool:
        if not self.enabled:
            return False
        if self.status == "disabled" or self.status == "invalid":
            return False
        # 额度查询认证失败(凭据无效) → 不可用
        if self.credits_error:
            return False
        # 额度已明确查到且耗尽(<=0) → 不可用。额度未知(None)不影响判断，
        # 避免额度查询失败/未查时误判好账号。
        if self.credits_remaining is not None and self.credits_remaining <= 0:
            return False
        if self.status == "cooldown" and now < self.cooldown_until:
            return False
        # cooldown expired → reactivate
        if self.status == "cooldown" and now >= self.cooldown_until:
            return True
        return True

    def is_depleted(self) -> bool:
        """额度已明确耗尽(查到且 <=0)。"""
        return self.credits_remaining is not None and self.credits_remaining <= 0

    def has_capacity(self, default_cap: int = 0) -> bool:
        """是否还能接新请求(并发未到上限)。账号自身 max_concurrent 优先，否则用池默认。"""
        cap = self.max_concurrent if self.max_concurrent > 0 else default_cap
        return cap <= 0 or self.in_flight < cap


# ============================================================
# Scheduler
# ============================================================

SCHEDULE_STRATEGIES = ("round_robin", "random", "least_used")


class AccountPool:
    """
    Async-safe account pool with scheduling, cooldown and stats.
    """

    def __init__(
        self,
        storage_path: Path,
        strategy: str = "round_robin",
        cooldown_seconds: int = 60,
        max_consecutive_failures: int = 3,
        invalid_on_auth_error: bool = True,
        max_concurrent_per_account: int = 0,
    ):
        self.storage_path = storage_path
        self.strategy = strategy if strategy in SCHEDULE_STRATEGIES else "round_robin"
        self.cooldown_seconds = cooldown_seconds
        self.max_consecutive_failures = max_consecutive_failures
        self.invalid_on_auth_error = invalid_on_auth_error
        # 池级默认单账号并发上限(0=不限)；账号自身 max_concurrent>0 时覆盖。
        self.max_concurrent_per_account = max(0, int(max_concurrent_per_account))

        self._accounts: Dict[str, Account] = {}
        self._rr_index = 0
        self._lock = asyncio.Lock()
        self._loaded = False

    # ---------------- Persistence ----------------

    async def load(self) -> None:
        if self._loaded:
            return
        async with self._lock:
            if self.storage_path.exists():
                try:
                    raw = json.loads(self.storage_path.read_text(encoding="utf-8"))
                    for item in raw.get("accounts", []):
                        stats_data = item.pop("stats", {}) or {}
                        # 落盘可能是密文(设了 DUOGATE_SECRET_KEY 时)，读入后解密为内存明文
                        if item.get("auth_value"):
                            item["auth_value"] = _decrypt(item["auth_value"])
                        acc = Account(**item)
                        acc.stats = AccountStats(**stats_data)
                        acc.in_flight = 0
                        # reset transient status
                        if acc.status == "cooldown":
                            acc.status = "active"
                            acc.cooldown_until = 0.0
                        self._accounts[acc.id] = acc
                    logger.info("Loaded %d accounts from %s", len(self._accounts), self.storage_path)
                except Exception as e:
                    logger.error("Failed to load accounts: %s", e)
            self._loaded = True

    async def save(self) -> None:
        async with self._lock:
            self._write_unlocked()

    def _write_unlocked(self) -> None:
        def _serialize(a: "Account") -> Dict:
            d = a.to_dict(mask=False)
            d.pop("credits_remaining", None)   # 运行时字段，不持久化(重启后重查)
            d.pop("credits_error", None)
            # 仅落盘时加密 auth_value(未设密钥时 _encrypt 直通明文)；内存仍是明文
            if d.get("auth_value"):
                d["auth_value"] = _encrypt(d["auth_value"])
            d["stats"] = asdict(a.stats)
            return d
        data = {
            "strategy": self.strategy,
            "cooldown_seconds": self.cooldown_seconds,
            "max_consecutive_failures": self.max_consecutive_failures,
            "accounts": [_serialize(a) for a in self._accounts.values()],
        }
        try:
            atomic_write_json(self.storage_path, data)
        except Exception as e:
            logger.error("Failed to save accounts: %s", e)

    # ---------------- CRUD ----------------

    async def add(self, name: str, auth_type: str, auth_value: str,
                  note: str = "", enabled: bool = True, trial_ends_at: float = 0.0) -> Account:
        async with self._lock:
            acc = Account(
                id=uuid.uuid4().hex[:12],
                name=name,
                auth_type=auth_type,
                auth_value=auth_value,
                note=note,
                enabled=enabled,
                trial_ends_at=trial_ends_at or 0.0,
            )
            self._accounts[acc.id] = acc
            self._write_unlocked()
            return acc

    async def update(self, account_id: str, **fields) -> Optional[Account]:
        async with self._lock:
            acc = self._accounts.get(account_id)
            if not acc:
                return None
            for k in ("name", "auth_type", "auth_value", "note", "enabled", "trial_ends_at", "max_concurrent"):
                if k in fields and fields[k] is not None:
                    setattr(acc, k, fields[k])
            # re-validate after value change
            if "auth_value" in fields and fields["auth_value"]:
                if acc.status == "invalid":
                    acc.status = "active"
                acc.stats.consecutive_failures = 0
            self._write_unlocked()
            return acc

    async def delete(self, account_id: str) -> bool:
        async with self._lock:
            if account_id in self._accounts:
                del self._accounts[account_id]
                self._write_unlocked()
                return True
            return False

    async def get(self, account_id: str) -> Optional[Account]:
        async with self._lock:
            return self._accounts.get(account_id)

    async def list_all(self, mask: bool = True) -> List[Dict]:
        async with self._lock:
            return [a.to_dict(mask=mask) for a in self._accounts.values()]

    async def set_enabled(self, account_id: str, enabled: bool) -> Optional[Account]:
        async with self._lock:
            acc = self._accounts.get(account_id)
            if not acc:
                return None
            acc.enabled = enabled
            acc.auto_disabled = False   # 用户手动操作，清除"系统自动停用"标记
            if enabled and acc.status in ("disabled", "invalid"):
                acc.status = "active"
            elif not enabled:
                acc.status = "disabled"
            self._write_unlocked()
            return acc

    async def reset_status(self, account_id: str) -> Optional[Account]:
        async with self._lock:
            acc = self._accounts.get(account_id)
            if not acc:
                return None
            acc.status = "active"
            acc.cooldown_until = 0.0
            acc.stats.consecutive_failures = 0
            acc.enabled = True
            acc.auto_disabled = False
            self._write_unlocked()
            return acc

    async def list_auto_disabled(self) -> List[Account]:
        """返回被系统自动判失效(auto_disabled)的账号，供后台探活尝试恢复。"""
        async with self._lock:
            return [a for a in self._accounts.values()
                    if a.auto_disabled and a.status == "invalid"]

    async def mark_recovered(self, account_id: str) -> Optional[Account]:
        """探活成功后恢复一个被自动判失效的账号；仅对 auto_disabled 生效。"""
        async with self._lock:
            acc = self._accounts.get(account_id)
            if not acc or not acc.auto_disabled:
                return None
            acc.status = "active"
            acc.enabled = True
            acc.auto_disabled = False
            acc.cooldown_until = 0.0
            acc.stats.consecutive_failures = 0
            acc.stats.last_error = ""
            acc.stats.last_error_at = 0.0
            self._write_unlocked()
            logger.info("Account %s 探活成功，已自动恢复", acc.name)
            return acc

    # ---------------- Scheduling ----------------

    async def acquire(self, exclude: Optional[List[str]] = None) -> Optional[Account]:
        """
        Pick the next available account per strategy.
        Returns None if no account is available.
        """
        exclude = exclude or []
        async with self._lock:
            now = time.time()
            # reactivate expired cooldowns
            for acc in self._accounts.values():
                if acc.status == "cooldown" and now >= acc.cooldown_until:
                    acc.status = "active"
                    acc.cooldown_until = 0.0

            candidates = [
                a for a in self._accounts.values()
                if a.id not in exclude and a.is_available(now)
                and a.has_capacity(self.max_concurrent_per_account)
            ]
            if not candidates:
                return None

            if self.strategy == "random":
                import random
                return random.choice(candidates)

            if self.strategy == "least_used":
                # prefer least in-flight, then least total requests
                candidates.sort(key=lambda a: (a.in_flight, a.stats.total_requests))
                chosen = candidates[0]
            else:
                # round robin by order in dict
                order = list(self._accounts.values())
                n = len(order)
                chosen = None
                for i in range(n):
                    idx = (self._rr_index + i) % n
                    cand = order[idx]
                    if cand in candidates:
                        chosen = cand
                        self._rr_index = (idx + 1) % n
                        break
                if chosen is None:
                    chosen = candidates[0]

            chosen.in_flight += 1
            chosen.stats.total_requests += 1
            chosen.stats.last_used_at = now
            return chosen

    async def release(self, account_id: str) -> None:
        async with self._lock:
            acc = self._accounts.get(account_id)
            if acc and acc.in_flight > 0:
                acc.in_flight -= 1

    async def set_credits(self, account_id: str, remaining: Optional[float],
                          error: Optional[str] = None) -> None:
        """更新账号最近查到的剩余额度(影响 is_available：<=0 或查询认证失败视为不可用)。

        查询成功传 remaining；查询认证失败传 error。成功会清除旧 error。
        """
        async with self._lock:
            acc = self._accounts.get(account_id)
            if acc:
                if error:
                    acc.credits_error = error
                else:
                    acc.credits_remaining = remaining
                    acc.credits_error = None

    async def report_success(self, account_id: str) -> None:
        async with self._lock:
            acc = self._accounts.get(account_id)
            if not acc:
                return
            now = time.time()
            if acc.in_flight == 0:
                # 非 acquire 路径(探活/刷新模型)，补记请求数保持统计对称
                acc.stats.total_requests += 1
            acc.stats.success_count += 1
            acc.stats.consecutive_failures = 0
            acc.stats.last_success_at = now
            acc.stats.last_error = ""        # 成功后清掉旧错误，避免活跃账号挂着过期红字
            acc.stats.last_error_at = 0.0
            if acc.status != "active" and acc.enabled:
                acc.status = "active"
                acc.cooldown_until = 0.0
            if acc.in_flight > 0:
                acc.in_flight -= 1
            self._write_unlocked()

    async def report_failure(self, account_id: str, error: str) -> None:
        async with self._lock:
            acc = self._accounts.get(account_id)
            if not acc:
                return
            now = time.time()
            if acc.in_flight == 0:
                acc.stats.total_requests += 1
            acc.stats.failure_count += 1
            acc.stats.consecutive_failures += 1
            acc.stats.last_error = error
            acc.stats.last_error_at = now
            if acc.in_flight > 0:
                acc.in_flight -= 1

            err_lower = error.lower()
            is_auth_err = any(k in err_lower for k in (
                "401", "unauthorized", "forbidden", "403", "csrf", "invalid authentication",
            ))
            is_quota_err = any(k in err_lower for k in ("quota", "配额", "exceeded", "额度"))

            if is_quota_err:
                # 配额耗尽：当月内不会恢复，长时间冷却避免被反复轮询选中
                acc.status = "cooldown"
                acc.cooldown_until = now + max(self.cooldown_seconds, 6 * 3600)
                logger.warning("Account %s 配额耗尽，冷却至下次重试: %s", acc.name, error)
            elif is_auth_err and self.invalid_on_auth_error:
                acc.status = "invalid"
                acc.enabled = False
                acc.auto_disabled = True   # 系统自动判失效，后台探活恢复后可自动重启用
                logger.warning("Account %s marked INVALID (auth error): %s", acc.name, error)
            elif acc.stats.consecutive_failures >= self.max_consecutive_failures:
                acc.status = "cooldown"
                acc.cooldown_until = now + self.cooldown_seconds
                logger.warning("Account %s COOLDOWN after %d failures",
                               acc.name, acc.stats.consecutive_failures)
            self._write_unlocked()

    # ---------------- Pool-level config ----------------

    async def set_strategy(self, strategy: str) -> str:
        async with self._lock:
            if strategy in SCHEDULE_STRATEGIES:
                self.strategy = strategy
                self._write_unlocked()
            return self.strategy

    async def set_config(self, cooldown_seconds: Optional[int] = None,
                         max_consecutive_failures: Optional[int] = None,
                         invalid_on_auth_error: Optional[bool] = None) -> None:
        async with self._lock:
            if cooldown_seconds is not None:
                self.cooldown_seconds = cooldown_seconds
            if max_consecutive_failures is not None:
                self.max_consecutive_failures = max_consecutive_failures
            if invalid_on_auth_error is not None:
                self.invalid_on_auth_error = invalid_on_auth_error
            self._write_unlocked()

    async def get_config(self) -> Dict:
        async with self._lock:
            return {
                "strategy": self.strategy,
                "cooldown_seconds": self.cooldown_seconds,
                "max_consecutive_failures": self.max_consecutive_failures,
                "invalid_on_auth_error": self.invalid_on_auth_error,
                "total_accounts": len(self._accounts),
                "active_accounts": sum(
                    1 for a in self._accounts.values() if a.is_available(time.time())
                ),
            }

    async def get_summary(self) -> Dict:
        async with self._lock:
            now = time.time()
            total_req = sum(a.stats.total_requests for a in self._accounts.values())
            total_succ = sum(a.stats.success_count for a in self._accounts.values())
            total_fail = sum(a.stats.failure_count for a in self._accounts.values())
            # 历史脏数据兜底：请求数不应小于 成功+失败
            total_req = max(total_req, total_succ + total_fail)
            by_status: Dict[str, int] = {}
            for a in self._accounts.values():
                if not a.enabled:
                    st = "disabled"
                elif a.status == "invalid":
                    st = "invalid"
                elif a.credits_error:
                    st = "cred_error"        # 额度查询认证失败：凭据无效，不可用
                elif a.is_depleted():
                    st = "depleted"          # 额度耗尽：算作不可用，单独一类
                elif a.status == "cooldown" and now < a.cooldown_until:
                    st = "cooldown"
                elif a.is_available(now):
                    st = "active"
                else:
                    st = a.status
                by_status[st] = by_status.get(st, 0) + 1
            return {
                "total_accounts": len(self._accounts),
                "by_status": by_status,
                "total_requests": total_req,
                "total_success": total_succ,
                "total_failure": total_fail,
                "in_flight": sum(a.in_flight for a in self._accounts.values()),
                # 成功率按 成功/(成功+失败) 计算，并 clamp 到 [0,100]（防御历史脏数据）
                "success_rate": (
                    round(min(100.0, total_succ / (total_succ + total_fail) * 100), 2)
                    if (total_succ + total_fail) else 0.0
                ),
            }
