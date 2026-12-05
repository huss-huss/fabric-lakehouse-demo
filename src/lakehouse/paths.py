"""Lakehouse locations.

Fabric: a notebook's default lakehouse is reachable from Spark with relative paths (`Files/...`, `Tables/...`)
and from plain Python file APIs under the `/lakehouse/default` mount. Locally both views are ./data/lakehouse.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

FABRIC_MOUNT = "/lakehouse/default"


@dataclass(frozen=True)
class LakehousePaths:
    root: str  # Spark root; "" means the notebook's default lakehouse in Fabric
    fs_root: str | None = None  # the same place for os/open(); defaults to root

    def _spark(self, *parts: str) -> str:
        return "/".join([self.root, *parts]) if self.root else "/".join(parts)

    @property
    def landing(self) -> str:  # raw CSV/JSON drops, as Spark sees them
        return self._spark("Files", "landing")

    @property
    def fs_landing(self) -> str:  # same folder for Python file APIs
        return f"{self.fs_root or self.root}/Files/landing"

    def table(self, layer: str, name: str) -> str:  # Delta tables (lakehouse: Tables/<layer>_<name>)
        return self._spark("Tables", f"{layer}_{name}")


def default_paths() -> LakehousePaths:
    if os.path.isdir(FABRIC_MOUNT):
        return LakehousePaths("", FABRIC_MOUNT)
    root = os.environ.get("LAKEHOUSE_ROOT", str(Path.cwd() / "data" / "lakehouse"))
    return LakehousePaths(root)
