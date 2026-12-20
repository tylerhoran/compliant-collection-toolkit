"""Wikimedia Analytics API (AQS) collector: daily per-article pageview counts.

- Endpoint: /metrics/pageviews/per-article/{project}/{access}/{agent}/{article}/daily/{start}/{end}
- No credentials, but the Wikimedia User-Agent policy requires a descriptive User-Agent with
  contact information. It is read from CCT_WIKIMEDIA_USER_AGENT; the collector refuses to run
  without it. No contact details are embedded in code.
- Records are aggregate counts (no data about individual people).
- Long windows are split into yearly segments; a per-article checkpoint stores the last date
  fully collected so interrupted runs resume where they stopped.
- Requests are serial and paced by limits.requests_per_second; 429/503 honor Retry-After.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator, Callable
from datetime import date, timedelta
from typing import Any, ClassVar
from urllib.parse import quote

import httpx

from cct.collectors.base import CollectorEnv, CollectorUnavailable, utcnow
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import TokenBucket

API_BASE = "https://wikimedia.org/api/rest_v1/metrics/pageviews"
USER_AGENT_ENV = "CCT_WIKIMEDIA_USER_AGENT"
# "These endpoints serve data starting on July 1, 2015." (Analytics API page views reference)
DATA_START = date(2015, 7, 1)
ACCESS_VALUES = frozenset({"all-access", "desktop", "mobile-app", "mobile-web"})
AGENT_VALUES = frozenset({"all-agents", "user", "spider", "automated"})
# Wait used when a 429/503 carries no Retry-After ("wait at least five seconds").
DEFAULT_RETRY_AFTER = 5.0

logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.wikimedia_pageviews")


class WikimediaAPIError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(f"Wikimedia API {status}: {detail}")
        self.status = status


class RateLimited(Exception):
    pass


def parse_article_target(target: str) -> tuple[str, str]:
    """'en.wikipedia:Climate_change' -> ('en.wikipedia', 'Climate_change').

    The project may be given with or without '.org'. Only the first ':' separates project
    from title, so namespaced titles such as 'Talk:Foo' are preserved.
    """
    project, sep, title = target.partition(":")
    project = project.strip().lower().removesuffix(".org")
    title = title.strip().replace(" ", "_")
    if not sep or not project or not title or "." not in project:
        raise ValueError(f"article target must look like 'en.wikipedia:Title', got {target!r}")
    return project, title


def _yyyymmddhh(d: date) -> str:
    return d.strftime("%Y%m%d") + "00"


def _ts_to_date(ts: str) -> str:
    return f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]}"


def _retry_after(resp: httpx.Response) -> float:
    raw = resp.headers.get("Retry-After")
    try:
        return max(float(raw), 0.0) if raw is not None else DEFAULT_RETRY_AFTER
    except ValueError:
        return DEFAULT_RETRY_AFTER


class WikimediaPageviewsCollector:
    platform: ClassVar[str] = "wikimedia_pageviews"
    name: ClassVar[str] = "wikimedia_pageviews"
    display_name: ClassVar[str] = "Wikimedia pageviews"
    api_name: ClassVar[str] = "Wikimedia Analytics API (pageviews per-article, REST v1)"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "wikimedia-analytics-pageviews-v1"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "pageviews": {
            "project": "string",
            "article": "string",
            "date": "date",
            "granularity": "string",
            "access": "string",
            "agent": "string",
            "views": "int",
        }
    }

    def __init__(
        self,
        user_agent: str,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        requests_per_second: float | None = None,
        access: str = "all-access",
        agent: str = "user",
        segment_days: int = 366,
        max_retries: int = 3,
        sleep: Callable[[float], Any] = asyncio.sleep,
        today: Callable[[], date] = date.today,
    ) -> None:
        if not user_agent or not user_agent.strip():
            raise CollectorUnavailable(
                f"{USER_AGENT_ENV} is not set; Wikimedia's User-Agent policy requires a "
                "descriptive User-Agent with contact information, "
                "e.g. 'project/1.0 (url or email)'"
            )
        if access not in ACCESS_VALUES:
            raise ValueError(f"access must be one of {sorted(ACCESS_VALUES)}")
        if agent not in AGENT_VALUES:
            raise ValueError(f"agent must be one of {sorted(AGENT_VALUES)}")
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self._headers = {"User-Agent": user_agent.strip(), "Accept": "application/json"}
        self.base_url = base_url.rstrip("/")
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.access = access
        self.agent = agent
        self.segment_days = segment_days
        self.max_retries = max_retries
        self._sleep = sleep
        self._today = today

    @classmethod
    def from_env(cls, **kw: Any) -> WikimediaPageviewsCollector:
        ua = os.environ.get(USER_AGENT_ENV, "")
        if not ua.strip():
            raise CollectorUnavailable(f"{USER_AGENT_ENV} is not set")
        return cls(ua, **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> WikimediaPageviewsCollector:
        return cls.from_env(requests_per_second=env.limits.requests_per_second)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _get(self, path: str) -> dict[str, Any] | None:
        """GET a path; returns None on 404 (no data for that article/range)."""
        for attempt in range(self.max_retries + 1):
            if self.bucket:
                await self.bucket.acquire()
            resp = await self._client.get(f"{self.base_url}/{path}", headers=self._headers)
            if resp.status_code == 404:
                return None
            if resp.status_code < 400:
                data: dict[str, Any] = resp.json()
                return data
            if resp.status_code in (429, 503) or resp.status_code >= 500:
                if attempt < self.max_retries:
                    wait = _retry_after(resp) if resp.status_code in (429, 503) else 2.0**attempt
                    res = self._sleep(wait)
                    if asyncio.iscoroutine(res):
                        await res
                    continue
                if resp.status_code == 429:
                    raise RateLimited(f"HTTP 429 after {self.max_retries} retries")
            raise WikimediaAPIError(resp.status_code, _detail(resp))
        raise AssertionError("unreachable")

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        ckpt = Checkpoints(ctx.state, self.platform)
        start, end = source.window.start, source.window.end
        # Daily data for "today" is not complete yet; never request beyond yesterday.
        latest = self._today() - timedelta(days=1)
        for target in source.targets.get("articles", []):
            try:
                project, title = parse_article_target(target)
            except ValueError as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=target,
                        reason="invalid_target",
                        detail=str(exc),
                    )
                )
                continue
            async for item in self._article(project, title, target, start, end, latest, ckpt, ctx):
                yield item

    async def _article(
        self,
        project: str,
        title: str,
        target: str,
        start: date,
        end: date,
        latest: date,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        ck_key = f"{project}:{title}:{self.access}:{self.agent}"
        if start < DATA_START:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=target,
                    reason="before_data_start",
                    detail=f"pageview data starts {DATA_START.isoformat()}",
                    start=start.isoformat(),
                    end=min(end, DATA_START - timedelta(days=1)).isoformat(),
                )
            )
            start = DATA_START
        if end > latest:
            if start <= latest:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=target,
                        reason="not_yet_available",
                        detail="daily counts are published after the day ends",
                        start=(latest + timedelta(days=1)).isoformat(),
                        end=end.isoformat(),
                    )
                )
            end = latest
        done_through = ckpt.get("article_through", ck_key)
        if done_through:
            start = max(start, date.fromisoformat(done_through) + timedelta(days=1))
        article_path = quote(title, safe="")
        seg_start = start
        while seg_start <= end:
            seg_end = min(end, seg_start + timedelta(days=self.segment_days - 1))
            path = (
                f"per-article/{project}/{self.access}/{self.agent}/{article_path}/daily/"
                f"{_yyyymmddhh(seg_start)}/{_yyyymmddhh(seg_end)}"
            )
            try:
                data = await self._get(path)
            except RateLimited as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=target,
                        reason="rate_limited",
                        detail=f"{exc}; rerun to resume",
                        start=seg_start.isoformat(),
                        end=end.isoformat(),
                    )
                )
                return
            except (WikimediaAPIError, httpx.HTTPError) as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=target,
                        reason="api_error",
                        detail=str(exc)[:300],
                        start=seg_start.isoformat(),
                        end=end.isoformat(),
                    )
                )
                return
            if data is None:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=target,
                        reason="no_data",
                        detail="404: article not found or no pageviews recorded in range",
                        start=seg_start.isoformat(),
                        end=seg_end.isoformat(),
                    )
                )
            else:
                for item in data.get("items") or []:
                    rec = self._record(item)
                    if rec is not None and start.isoformat() <= rec["date"] <= end.isoformat():
                        yield rec
            yield ckpt.update("article_through", ck_key, seg_end.isoformat())
            seg_start = seg_end + timedelta(days=1)

    # --------------------------------------------------------------- records
    def _record(self, item: dict[str, Any]) -> Record | None:
        ts = item.get("timestamp")
        if not ts or len(ts) < 8:
            return None
        project = str(item.get("project", ""))
        article = str(item.get("article", ""))
        access = str(item.get("access", self.access))
        agent = str(item.get("agent", self.agent))
        day = _ts_to_date(ts)
        views = item.get("views")
        return {
            TYPE_KEY: "pageviews",
            KEY_KEY: f"wikimedia_pageviews:pageviews:{project}:{article}:{access}:{agent}:{day}",
            COLLECTED_AT_KEY: utcnow(),
            "project": project,
            "article": article,
            "date": day,
            "granularity": item.get("granularity", "daily"),
            "access": access,
            "agent": agent,
            "views": int(views) if views is not None else None,
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Aggregate pageview counts are not deleted on the platform, so every key "exists".

        There is no per-record deletion to honor; this returns set(keys) without any request.
        """
        return set(keys)


def _detail(resp: httpx.Response) -> str:
    try:
        body = resp.json()
        return str(body.get("detail") or body.get("title") or "")[:300]
    except ValueError:
        return resp.text[:300]
