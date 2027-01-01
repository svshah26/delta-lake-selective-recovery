from dataclasses import dataclass
from typing import FrozenSet, Optional

@dataclass(frozen=True)
class EventMetadata:
    event_id: Optional[str]
    deployment_id: Optional[str]
    actor: Optional[str]
    phase: Optional[str]
    lineage_status: Optional[str]
    read_set: FrozenSet[str]
    write_set: FrozenSet[str]
    rule: Optional[str]
    raw: str

def _items(value: Optional[str]) -> FrozenSet[str]:
    if not value: return frozenset()
    return frozenset(x.strip() for x in value.split(",") if x.strip())

def parse_user_metadata(raw: Optional[str]) -> EventMetadata:
    text = raw or ""
    kv = {}
    for token in text.split(";"):
        if "=" in token:
            k, v = token.split("=", 1); kv[k.strip()] = v.strip()
    return EventMetadata(kv.get("event_id"), kv.get("deployment_id"), kv.get("actor"), kv.get("phase"),
                         kv.get("lineage_status"), _items(kv.get("read_set")), _items(kv.get("write_set")),
                         kv.get("rule"), text)
