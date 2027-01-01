from __future__ import annotations
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
import yaml

@dataclass
class TableConfig:
    table: str | None = None
    path: str | None = None
    key_columns: list[str] = field(default_factory=list)

@dataclass
class ApplicationConfig:
    application: str
    databases: list[str] = field(default_factory=list)
    roots: list[str] = field(default_factory=list)
    tables: list[TableConfig] = field(default_factory=list)
    candidate_window_minutes: int = 15
    max_changed_rows: int = 10000


def load_application(name: str, config_dir: str = "config/applications") -> ApplicationConfig:
    path = Path(config_dir) / f"{name}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"Application config not found: {path}")
    raw: dict[str, Any] = yaml.safe_load(path.read_text()) or {}
    if raw.get("application") != name:
        raise ValueError(f"Config application must equal {name!r}")
    tables=[]
    for item in raw.get("tables", []) or []:
        if isinstance(item, str):
            tables.append(TableConfig(table=item))
        elif isinstance(item, dict):
            tables.append(TableConfig(table=item.get("table"), path=item.get("path"), key_columns=list(item.get("key_columns", []) or [])))
    return ApplicationConfig(
        application=name,
        databases=list(raw.get("databases", []) or []),
        roots=list(raw.get("roots", []) or []),
        tables=tables,
        candidate_window_minutes=int(raw.get("candidate_window_minutes", 15)),
        max_changed_rows=int(raw.get("max_changed_rows", 10000)),
    )
