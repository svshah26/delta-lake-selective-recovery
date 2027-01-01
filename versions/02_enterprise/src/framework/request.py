from __future__ import annotations
from dataclasses import dataclass, field
from typing import Optional

@dataclass(frozen=True)
class RecoveryRequest:
    estimated_fault_time: str
    table: Optional[str] = None
    database: Optional[str] = None
    roots: tuple[str, ...] = field(default_factory=tuple)
    application: Optional[str] = None
    dry_run: bool = False

    def validate(self) -> None:
        scopes = int(bool(self.table)) + int(bool(self.database)) + int(bool(self.roots)) + int(bool(self.application))
        if scopes != 1:
            raise ValueError("Specify exactly one scope: table, database, roots, or application.")
        if not self.estimated_fault_time:
            raise ValueError("estimated_fault_time is required")
