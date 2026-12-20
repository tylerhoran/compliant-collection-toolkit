"""Load credentials from a local `.env` file (gitignored) into the environment.

Only lines of the form `NAME=value` (optionally prefixed with `export`) are read. Variables
already set to a non-empty value win, so a shell export always overrides the file (an empty
export, e.g. `ANTHROPIC_API_KEY=`, does not block the file). Values are
never logged or printed. Set CCT_NO_DOTENV=1 to skip the file (the test suite does).
"""

from __future__ import annotations

import os
import re
from pathlib import Path

_LINE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$")


def load_dotenv(path: Path | None = None) -> list[str]:
    """Set missing env vars from `path` (default: ./.env). Returns the names that were set."""
    if path is None and os.environ.get("CCT_NO_DOTENV"):
        return []
    path = path or Path.cwd() / ".env"
    if not path.is_file():
        return []
    loaded: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = _LINE.match(line)
        if not m:
            continue
        name, value = m.group(1), m.group(2)
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        if value and not os.environ.get(name):
            os.environ[name] = value
            loaded.append(name)
    return loaded
