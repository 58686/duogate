import hashlib
import time
from collections import deque
from typing import Dict, Optional


class RateLimiter:
    """Simple in-memory sliding-window rate limiter for a single process."""

    def __init__(self, limit: int, window: float = 60.0):
        self.limit = limit
        self.window = window
        self._hits: Dict[str, deque] = {}

    def allow(self, key: str, now: Optional[float] = None) -> tuple:
        """Return (allowed, retry_after_seconds)."""
        if self.limit <= 0:
            return True, 0.0
        if now is None:
            now = time.monotonic()
        dq = self._hits.setdefault(key, deque())
        cutoff = now - self.window
        while dq and dq[0] <= cutoff:
            dq.popleft()
        if len(dq) >= self.limit:
            return False, max(0.0, self.window - (now - dq[0]))
        dq.append(now)
        return True, 0.0


def rate_limit_key(client_host: str, authorization: Optional[str]) -> str:
    """Use credential hash when present, otherwise source IP."""
    if authorization:
        return "k:" + hashlib.sha256(authorization.encode()).hexdigest()[:16]
    return "ip:" + (client_host or "unknown")
