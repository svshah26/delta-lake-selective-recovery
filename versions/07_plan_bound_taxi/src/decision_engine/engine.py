from dataclasses import dataclass
from enum import Enum
from typing import Optional, Set
from src.lineage.metadata import EventMetadata

class Decision(str, Enum):
    EXCLUDE = "EXCLUDE"
    SAFE_REPLAY = "SAFE_REPLAY"
    RECOMPUTE = "RECOMPUTE"
    ABSTAIN = "ABSTAIN"

@dataclass
class CausalState:
    known_taint: Set[str]
    uncertain: Set[str]

class DecisionEngine:
    """
    Fault-origin-neutral decision engine.

    A root is excluded because it was explicitly CONFIRMED as the recovery root,
    not because its actor happens to be "deployment".
    """
    def classify(
        self,
        event: EventMetadata,
        state: CausalState,
        confirmed_root_event_id: Optional[str] = None,
    ) -> Decision:
        if confirmed_root_event_id and event.event_id == confirmed_root_event_id:
            state.known_taint.update(event.write_set)
            state.uncertain.difference_update(event.write_set)
            return Decision.EXCLUDE

        # Incomplete evidence must propagate uncertainty,
        # even when the affected entities are already tainted.
        if event.lineage_status != "complete" or not event.write_set:
            state.uncertain.update(event.write_set)
            return Decision.ABSTAIN

        # Uncertainty takes precedence over known taint.
        # A previously uncertain target cannot be assumed
        # to be fully repaired by an unverified overwrite.
        if (event.read_set | event.write_set) & state.uncertain:
            state.uncertain.update(event.write_set)
            return Decision.ABSTAIN

        # Recompute only when the available dependency
        # evidence is complete and not uncertain.
        if event.read_set & state.known_taint:
            state.known_taint.update(event.write_set)
            return Decision.RECOMPUTE

        # An independent write can still conflict with recovery
        # when its target overlaps an already tainted entity.
        # SAFE_REPLAY is a no-op during recovery, so preservation
        # cannot be guaranteed for an overlapping write.
        if event.write_set & state.known_taint:
            state.uncertain.update(event.write_set)
            return Decision.ABSTAIN

        return Decision.SAFE_REPLAY
