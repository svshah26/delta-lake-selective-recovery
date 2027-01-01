from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any

@dataclass
class RecoveryResult:
    status: str
    run_id: str
    scope_type: str
    tables_discovered: int = 0
    candidate_events: int = 0
    confirmed_roots: int = 0
    recovered_tables: list[str] = field(default_factory=list)
    abstained_tables: list[str] = field(default_factory=list)
    report_path: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
