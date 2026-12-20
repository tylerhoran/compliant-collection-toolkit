"""Resumable cursors. Collectors read with `get` and yield `update(...)` to advance.

Cursor updates are committed by the pipeline only after preceding records are written.
"""

from __future__ import annotations

from typing import Any

from cct.core.pipeline import CursorUpdate
from cct.core.state import StateStore


class Checkpoints:
    def __init__(self, state: StateStore, platform: str) -> None:
        self.state = state
        self.platform = platform

    def scope(self, name: str) -> str:
        return f"{self.platform}:{name}"

    def get(self, name: str, key: str, default: Any = None) -> Any:
        value = self.state.get_checkpoint(self.scope(name), key)
        return default if value is None else value

    def update(self, name: str, key: str, value: Any) -> CursorUpdate:
        return CursorUpdate(self.scope(name), key, value)
