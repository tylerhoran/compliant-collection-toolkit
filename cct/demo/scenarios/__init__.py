"""Demo scenario registry. Each module in this package exposes `SCENARIOS: list[DemoScenario]`.

Modules are discovered automatically, so adding a demo means adding a module here plus its
response files under `cct/demo/data/<platform>/`.
"""

from __future__ import annotations

import importlib
import pkgutil

from cct.demo.base import DemoScenario


def load_scenarios() -> dict[str, DemoScenario]:
    found: dict[str, DemoScenario] = {}
    for mod in sorted(pkgutil.iter_modules(__path__), key=lambda m: m.name):
        module = importlib.import_module(f"{__name__}.{mod.name}")
        for sc in getattr(module, "SCENARIOS", []):
            if sc.platform in found:
                raise ValueError(f"duplicate demo scenario for {sc.platform}")
            found[sc.platform] = sc
    return found
