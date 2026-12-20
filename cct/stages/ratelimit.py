"""Rate limiting: a token bucket for request pacing and a persistent quota ledger.

Both read their numbers from the platform rules file; nothing is hard-coded here.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from cct.core.rules import Limits
from cct.core.state import StateStore


class QuotaExhausted(Exception):
    """Raised when spending would exceed the daily quota; collectors stop and checkpoint."""

    def __init__(self, bucket: str, used: int, limit: int) -> None:
        super().__init__(f"quota bucket {bucket!r} exhausted ({used}/{limit})")
        self.bucket = bucket
        self.used = used
        self.limit = limit


class TokenBucket:
    """Async token bucket: `rate` tokens/second, burst up to `capacity`."""

    def __init__(
        self,
        rate: float,
        capacity: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], object] = asyncio.sleep,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be > 0")
        self.rate = rate
        self.capacity = capacity if capacity is not None else max(rate, 1.0)
        self._tokens = self.capacity
        self._clock = clock
        self._sleep = sleep
        self._last = clock()
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        now = self._clock()
        self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
        self._last = now

    async def acquire(self, tokens: float = 1.0) -> None:
        async with self._lock:
            while True:
                self._refill()
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return
                wait = (tokens - self._tokens) / self.rate
                result = self._sleep(wait)
                if asyncio.iscoroutine(result):
                    await result


def account_fingerprint(secret: str) -> str:
    """Stable non-reversible label for an API key/account, safe to store and log."""
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()[:12]


class QuotaLedger:
    """Tracks quota units per (platform, account, quota-day, bucket) in the state store.

    limits.period_quotas adds weekly/monthly call buckets (keyed by period start date).

    Units come from limits.method_costs and count against daily_quota_units; methods listed in
    limits.separate_buckets count calls against their own daily bucket. A safety margin keeps
    a reserve for deletion checks.
    """

    def __init__(
        self,
        platform: str,
        account: str,
        limits: Limits,
        state: StateStore,
        safety_margin: float = 0.05,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.platform = platform
        self.account = account
        self.limits = limits
        self.state = state
        self.safety_margin = safety_margin
        self._tz = ZoneInfo(limits.quota_reset_timezone)
        self._now = now or (lambda: datetime.now(self._tz))

    def quota_day(self) -> date:
        return self._now().astimezone(self._tz).date()

    def _period_start(self, period: str) -> date:
        day = self.quota_day()
        if period == "week":
            return day - timedelta(days=day.weekday())
        return day.replace(day=1)

    def _buckets_for(self, method: str) -> list[tuple[date, str, int, int]]:
        """(ledger day, bucket, cost, limit) for every bucket this call counts against."""
        buckets: list[tuple[date, str, int, int]] = []
        day = self.quota_day()
        lim = self.limits
        if method in lim.separate_buckets:
            buckets.append((day, method, 1, lim.separate_buckets[method]))
        elif method in lim.method_costs:
            if lim.daily_quota_units is None:
                raise KeyError(f"{self.platform} rules define method costs but no daily quota")
            buckets.append((day, "units", lim.method_costs[method], lim.daily_quota_units))
        elif lim.method_costs or lim.separate_buckets or not lim.period_quotas:
            # Platforms with per-method costs must list every method (fail closed).
            raise KeyError(f"no cost for method {method!r} in {self.platform} rules (fail closed)")
        for period, limit in sorted(lim.period_quotas.items()):
            buckets.append((self._period_start(period), f"calls:{period}", 1, limit))
        return buckets

    def _usable(self, limit: int) -> int:
        return int(limit * (1 - self.safety_margin))

    def remaining(self, method: str) -> int:
        return min(
            self._usable(limit) - self.state.quota_used(self.platform, self.account, d, bucket)
            for d, bucket, _, limit in self._buckets_for(method)
        )

    def spend(self, method: str) -> int:
        """Charge one call of `method` to every applicable bucket; all-or-nothing."""
        buckets = self._buckets_for(method)
        for d, bucket, cost, limit in buckets:
            used = self.state.quota_used(self.platform, self.account, d, bucket)
            if used + cost > self._usable(limit):
                raise QuotaExhausted(bucket, used, self._usable(limit))
        for d, bucket, cost, _ in buckets:
            self.state.quota_add(self.platform, self.account, d, bucket, cost)
        return buckets[0][2]
