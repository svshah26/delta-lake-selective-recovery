from dataclasses import dataclass
from typing import List, Optional
from src.decision_engine.engine import Decision

@dataclass(frozen=True)
class RecoveryAction:
    event_id: str
    decision: Decision
    reason: str
    rule_id: Optional[str] = None

class RecoveryPlan:
    def __init__(self): self.actions: List[RecoveryAction] = []
    def add(self, action: RecoveryAction) -> None: self.actions.append(action)
