"""Offline demo scenarios: real collectors and real pipeline stages, replayed API responses.

A scenario pairs a demo project spec with a collector factory whose HTTP client uses an
`httpx.MockTransport`. Every request is answered from bundled, synthetic response files under
`cct/demo/data/<platform>/`; an unmatched request fails the demo. Nothing can reach the network,
and no credentials are needed or read.

Demos exist to show what the toolkit does. They are not collections: the data is synthetic,
and the runner labels every result as a replay.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from importlib import resources
from typing import Any
from urllib.parse import parse_qsl

import httpx

from cct.core.rules import PlatformRules
from cct.core.state import StateStore

# Query parameters never shown in the demo's request log.
_SECRET_PARAMS = re.compile(
    r"^(key|api_?key|access_?token|token|client_?secret|secret|password|auth)$", re.I
)

Handler = Callable[[httpx.Request], httpx.Response]


class DemoNetworkBlocked(RuntimeError):
    """A demo collector made a request no replay route answers."""


def data(platform: str, name: str) -> Any:
    """Load a bundled demo response file (JSON) for `platform`."""
    ref = resources.files("cct.demo").joinpath("data", platform, name)
    return json.loads(ref.read_text(encoding="utf-8"))


def data_path(platform: str, name: str) -> str:
    """Filesystem path of a bundled demo file (for file-based collectors such as imports)."""
    return str(resources.files("cct.demo").joinpath("data", platform, name))


@dataclass
class Call:
    method: str
    url: str
    status: int
    body: str = ""


@dataclass
class Replay:
    """Route table for a MockTransport. Routes match method + a regex on the URL path."""

    platform: str
    routes: list[tuple[str, re.Pattern[str], Handler]] = field(default_factory=list)
    calls: list[Call] = field(default_factory=list)

    def route(self, method: str, path: str, handler: Handler | Any) -> Replay:
        """Add a route. `handler` is a callable(request) -> Response, or a JSON body to return."""
        if not callable(handler):
            body = handler

            def handler(_req: httpx.Request, _body: Any = body) -> httpx.Response:
                return httpx.Response(200, json=_body)

        self.routes.append((method.upper(), re.compile(path), handler))
        return self

    def _handle(self, request: httpx.Request) -> httpx.Response:
        for method, pattern, handler in self.routes:
            if request.method == method and pattern.search(request.url.path):
                resp = handler(request)
                self.calls.append(
                    Call(
                        request.method,
                        _safe_url(request.url),
                        resp.status_code,
                        _body_summary(request),
                    )
                )
                return resp
        self.calls.append(Call(request.method, _safe_url(request.url), 599))
        raise DemoNetworkBlocked(f"no demo response for {request.method} {request.url.path}")

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=self.transport())


def _safe_url(url: httpx.URL) -> str:
    """Readable URL for the demo log, with secret-looking query values replaced."""
    params = [
        f"{k}={'[redacted]' if _SECRET_PARAMS.search(k) else v}"
        for k, v in parse_qsl(url.query.decode(), keep_blank_values=True)
    ]
    q = "?" + "&".join(params) if params else ""
    return f"{url.host}{url.path}{q}"


def _body_summary(request: httpx.Request) -> str:
    """Short, secret-free summary of a JSON or form request body (e.g. paging fields)."""
    raw = request.content
    if not raw:
        return ""
    try:
        body = json.loads(raw)
    except ValueError:
        body = dict(parse_qsl(raw.decode(errors="replace")))
    if not isinstance(body, dict):
        return ""
    parts = [
        f"{k}={'[redacted]' if _SECRET_PARAMS.search(k) else json.dumps(v, default=str)[:60]}"
        for k, v in body.items()
    ]
    return ", ".join(parts)[:240]


async def no_sleep(_seconds: float) -> None:
    """Demo replays skip waits (rate-limit pacing is still configured, just not slept)."""
    return None


DemoFactory = Callable[[PlatformRules, StateStore, Replay], Awaitable[Any]]


@dataclass
class DemoScenario:
    """One demo: a spec (as a dict, outputs filled in by the runner) and a collector factory.

    `make_collector(rules, state, replay)` must build the platform's real catalog collector,
    wired to `replay.client()` (or another in-memory source), with waits disabled.
    """

    platform: str
    title: str
    summary: str
    spec: dict[str, Any]
    make_collector: DemoFactory
    replay_routes: Callable[[Replay], None] = lambda r: None
    highlights: list[str] = field(default_factory=list)
