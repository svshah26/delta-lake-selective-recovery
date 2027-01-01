from dataclasses import dataclass
from enum import Enum
from typing import Optional

class HumanDecision(str, Enum):
    APPROVE_REPLAY = "APPROVE_REPLAY"
    REJECT_REPLAY = "REJECT_REPLAY"
    REQUIRE_RECOMPUTE = "REQUIRE_RECOMPUTE"

@dataclass(frozen=True)
class ReviewDecision:
    event_id: str
    decision: HumanDecision
    reviewer: str
    reason: str
    reviewed_at: Optional[str] = None
