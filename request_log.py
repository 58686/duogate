from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional


class RequestLogStore:
    """Append-only JSONL request log with rotation and cached aggregation.

    设计目标(对应"日志无限增长 + summary 全量读"的两个问题):
      - rotation: 活动文件超过 max_lines 时，原子重写为只保留最近 max_lines 行，
        旧记录自然淘汰(用量统计只回看最近 days 天，丢更老的数据无影响)。
      - cache: summary()/recent() 结果按"文件指纹(size+mtime)+参数"缓存，
        文件没变就不重新解析整文件，避免每次刷新用量页都全量读盘。
    """

    def __init__(self, path: Path, max_lines: int = 50000, check_every: int = 200):
        self.path = Path(path)
        self.max_lines = max(1000, int(max_lines))
        self.check_every = max(1, int(check_every))
        self._lock = asyncio.Lock()
        self._appends_since_check = 0
        # 解析缓存：fingerprint -> 解析后的全部行(避免重复 read+json.loads)
        self._rows_cache: Optional[List[Dict[str, Any]]] = None
        self._rows_fp: Optional[tuple] = None

    # ---------------- write ----------------

    async def append(self, record: Dict[str, Any]) -> None:
        entry = {"ts": time.time(), **record}
        line = json.dumps(entry, ensure_ascii=False, separators=(",", ":"))
        async with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as f:
                f.write(line + "\n")
            self._appends_since_check += 1
            if self._appends_since_check >= self.check_every:
                self._appends_since_check = 0
                self._rotate_if_needed_unlocked()

    def _rotate_if_needed_unlocked(self) -> None:
        try:
            if not self.path.exists():
                return
            # 先数换行符(二进制快扫，不解析 JSON)，超过门槛才做完整读+重写
            with self.path.open("rb") as f:
                n_lines = sum(buf.count(b"\n") for buf in iter(lambda: f.read(1 << 20), b""))
            if n_lines <= self.max_lines:
                return
            rows = self._read_all_unlocked()
            if len(rows) <= self.max_lines:
                return
            self._atomic_rewrite_unlocked(rows[-self.max_lines:])
        except Exception:
            pass  # 轮转失败不能影响主流程

    def _atomic_rewrite_unlocked(self, rows: List[Dict[str, Any]]) -> None:
        fd, tmp = tempfile.mkstemp(dir=str(self.path.parent), prefix=self.path.name + ".", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    # ---------------- read (cached) ----------------

    def _fingerprint(self) -> tuple:
        try:
            st = self.path.stat()
            return (st.st_size, st.st_mtime_ns)
        except OSError:
            return (0, 0)

    def _rows_cached_unlocked(self) -> List[Dict[str, Any]]:
        fp = self._fingerprint()
        if self._rows_cache is not None and self._rows_fp == fp:
            return self._rows_cache
        rows = self._read_all_unlocked()
        self._rows_cache = rows
        self._rows_fp = fp
        return rows

    async def recent(self, limit: int = 100) -> List[Dict[str, Any]]:
        limit = max(1, min(int(limit or 100), 1000))
        async with self._lock:
            rows = self._rows_cached_unlocked()
        return rows[-limit:][::-1]

    async def clear(self) -> int:
        """清空全部日志。返回清空前的记录数。"""
        async with self._lock:
            rows = self._rows_cached_unlocked()
            count = len(rows)
            try:
                if self.path.exists():
                    self.path.unlink()
            except OSError:
                # 删不掉就清空内容
                self.path.write_text("", encoding="utf-8")
            self._rows_cache = []
            self._rows_fp = None
            return count

    async def summary(self, days: int = 7, recent_limit: int = 100) -> Dict[str, Any]:
        days = max(1, min(int(days or 7), 90))
        recent_limit = max(1, min(int(recent_limit or 100), 500))
        cutoff = time.time() - days * 86400
        async with self._lock:
            all_rows = self._rows_cached_unlocked()
            rows = [r for r in all_rows if float(r.get("ts") or 0) >= cutoff]

        total = len(rows)
        ok = sum(1 for r in rows if r.get("success") is True)
        failed = total - ok
        total_tokens = sum(int(r.get("total_tokens") or 0) for r in rows)
        prompt_tokens = sum(int(r.get("prompt_tokens") or 0) for r in rows)
        completion_tokens = sum(int(r.get("completion_tokens") or 0) for r in rows)
        latencies = [float(r.get("duration_ms") or 0) for r in rows if r.get("duration_ms") is not None]

        return {
            "days": days,
            "total_requests": total,
            "success": ok,
            "failed": failed,
            "success_rate": round((ok / total * 100), 2) if total else 0.0,
            "avg_latency_ms": round(sum(latencies) / len(latencies), 1) if latencies else 0.0,
            "tokens": {
                "prompt": prompt_tokens,
                "completion": completion_tokens,
                "total": total_tokens,
            },
            "series": self._series(rows, days),
            "by_endpoint": self._group(rows, "endpoint"),
            "by_model": self._group(rows, "model"),
            "by_api_key": self._group(rows, "api_key_label"),
            "by_account": self._group(rows, "account_label"),
            "recent": rows[-recent_limit:][::-1],
        }

    def _read_all_unlocked(self) -> List[Dict[str, Any]]:
        if not self.path.exists():
            return []
        rows: List[Dict[str, Any]] = []
        with self.path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        return rows

    @staticmethod
    def _series(rows: List[Dict[str, Any]], days: int) -> List[Dict[str, Any]]:
        """按天分桶的时间序列，供前端画折线图。返回连续 days 天(含无数据的 0 值天)。"""
        now = time.time()
        day_secs = 86400
        # 桶: 距今第 i 天(0=今天) -> 统计
        buckets: Dict[str, Dict[str, Any]] = {}
        for i in range(days):
            ts = now - i * day_secs
            date = time.strftime("%Y-%m-%d", time.localtime(ts))
            buckets[date] = {"date": date, "requests": 0, "success": 0,
                             "failed": 0, "total_tokens": 0}
        for r in rows:
            date = time.strftime("%Y-%m-%d", time.localtime(float(r.get("ts") or now)))
            b = buckets.get(date)
            if not b:
                continue
            b["requests"] += 1
            if r.get("success") is True:
                b["success"] += 1
            else:
                b["failed"] += 1
            b["total_tokens"] += int(r.get("total_tokens") or 0)
        return sorted(buckets.values(), key=lambda x: x["date"])

    @staticmethod
    def _group(rows: List[Dict[str, Any]], key: str) -> List[Dict[str, Any]]:
        grouped: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            name = str(row.get(key) or "unknown")
            item = grouped.setdefault(
                name,
                {"name": name, "requests": 0, "success": 0, "failed": 0, "total_tokens": 0, "avg_latency_ms": 0.0},
            )
            item["requests"] += 1
            if row.get("success") is True:
                item["success"] += 1
            else:
                item["failed"] += 1
            item["total_tokens"] += int(row.get("total_tokens") or 0)
            item["avg_latency_ms"] += float(row.get("duration_ms") or 0)
        out = []
        for item in grouped.values():
            if item["requests"]:
                item["avg_latency_ms"] = round(item["avg_latency_ms"] / item["requests"], 1)
            out.append(item)
        out.sort(key=lambda x: x["requests"], reverse=True)
        return out
