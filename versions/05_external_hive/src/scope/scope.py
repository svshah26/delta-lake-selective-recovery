from __future__ import annotations
from dataclasses import dataclass, field

@dataclass(frozen=True)
class DeltaTarget:
    identifier: str
    kind: str  # table | path
    key_columns: tuple[str, ...] = field(default_factory=tuple)

    @property
    def display_name(self): return self.identifier
