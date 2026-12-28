from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "conf" / "pipeline.yml"


@dataclass(frozen=True)
class PipelineConfig:
    base_path: str
    landing_path: str
    table_format: str = "delta"
    layers: dict[str, str] = field(
        default_factory=lambda: {"bronze": "bronze", "silver": "silver", "gold": "gold", "ops": "ops"}
    )
    max_quarantine_ratio: float = 0.05

    def path(self, layer: str, table: str) -> str:
        return f"{self.base_path.rstrip('/')}/{self.layers[layer]}/{table}"

    @property
    def landing(self) -> str:
        return f"{self.base_path.rstrip('/')}/{self.landing_path}"


def load_config(path: str | Path | None = None) -> PipelineConfig:
    """Read conf/pipeline.yml and apply environment overrides."""
    with open(path or DEFAULT_CONFIG, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    storage = raw["storage"]
    account = os.getenv("SC_STORAGE_ACCOUNT", storage["storage_account"])
    container = os.getenv("SC_CONTAINER", storage["container"])
    base_path = os.getenv("SC_BASE_PATH", storage.get("base_path") or "")
    if not base_path:
        base_path = f"abfss://{container}@{account}.dfs.core.windows.net"

    return PipelineConfig(
        base_path=base_path,
        landing_path=raw["source"]["landing_path"],
        table_format=os.getenv("SC_TABLE_FORMAT", storage.get("table_format", "delta")),
        layers=raw["layers"],
        max_quarantine_ratio=float(raw["quality"]["max_quarantine_ratio"]),
    )
