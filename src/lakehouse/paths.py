"""Lakehouse locations.

Fabric: notebooks attached to a lakehouse see `Files/` (raw landing zone) and `Tables/` (managed Delta)
under the default lakehouse mount. Locally the same layout lives under ./data/lakehouse.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class LakehousePaths:
    root: str

    @property
    def landing(self) -> str:  # raw CSV/JSON drops (Fabric: Files/landing)
        return f"{self.root}/Files/landing"

    def table(self, layer: str, name: str) -> str:  # Delta tables (Fabric: Tables/<layer>_<name>)
        return f"{self.root}/Tables/{layer}_{name}"


def default_paths() -> LakehousePaths:
    # In Fabric the default lakehouse is mounted at /lakehouse/default; abfss:// paths also work.
    if os.path.isdir("/lakehouse/default"):
        return LakehousePaths("/lakehouse/default")
    root = os.environ.get("LAKEHOUSE_ROOT", str(Path.cwd() / "data" / "lakehouse"))
    return LakehousePaths(root)
