from __future__ import annotations
from dataclasses import dataclass
from typing import Any
@dataclass
class RecoveryPlan:
    target: Any
    root_version: int
    key_columns: tuple[str,...]
    changes: list[Any]
    action: str="RESTORE_ROOT_PREIMAGE"
