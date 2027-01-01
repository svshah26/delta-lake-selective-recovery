from dataclasses import dataclass
from datetime import datetime
from typing import List, Optional, Sequence, Set
from pyspark.sql import SparkSession
from src.cdf.history_reader import read_history
from src.lineage.graph import CausalGraph
from src.lineage.metadata import EventMetadata, parse_user_metadata

@dataclass(frozen=True)
class CommitEvidence:
    table_name: str
    version: int
    timestamp: object
    operation: Optional[str]
    user_metadata: Optional[str]
    event: EventMetadata

@dataclass(frozen=True)
class FaultCandidate:
    table_name: str
    version: int
    timestamp: object
    operation: Optional[str]
    event_id: Optional[str]
    actor: Optional[str]
    write_set: frozenset[str]
    user_metadata: Optional[str]
    distance_seconds: float

@dataclass
class ImpactScope:
    root: FaultCandidate
    root_entities: Set[str]
    impacted_entities: Set[str]
    impacted_tables: Set[str]
    causal_events: List[CommitEvidence]
    graph: CausalGraph

def is_fault_root_eligible(event: EventMetadata) -> bool:
    """
    Return whether an event is eligible to be presented as an original
    incident fault-root candidate.

    Framework-generated recovery commits remain available in Delta history
    for audit/provenance purposes, but are not original incident events.
    """
    return (event.actor or "").strip().lower() != "recovery"


def _full(database, table):
    return f"`{database}`.`{table}`"

def _ts(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    return datetime.fromisoformat(str(value).replace("Z","+00:00")).replace(tzinfo=None)

def history_evidence(spark: SparkSession, database: str, table: str):
    out=[]
    for row in read_history(spark,_full(database,table)).collect():
        d=row.asDict(recursive=True)
        raw=d.get("userMetadata")
        out.append(CommitEvidence(table,int(d["version"]),d.get("timestamp"),
                                  d.get("operation"),raw,parse_user_metadata(raw)))
    return out

def find_fault_candidates(spark, database, starting_table, suspected_time, window_minutes=30):
    suspected=_ts(suspected_time); window=window_minutes*60; out=[]
    for x in history_evidence(spark,database,starting_table):
        if x.timestamp is None: continue
        distance=abs((_ts(x.timestamp)-suspected).total_seconds())
        if distance>window or not x.event.write_set: continue
        if not is_fault_root_eligible(x.event): continue
        if (x.operation or "").upper()=="CREATE TABLE" and not x.event.write_set: continue
        out.append(FaultCandidate(starting_table,x.version,x.timestamp,x.operation,
                                  x.event.event_id,x.event.actor,x.event.write_set,
                                  x.user_metadata,distance))
    return sorted(out,key=lambda x:(x.distance_seconds,-x.version))

def discover_impact_scope(spark, database, root, tables: Sequence[str]):
    evidence=[]
    for table in tables:
        evidence.extend(history_evidence(spark,database,table))
    graph=CausalGraph(); causal=[]; root_time=_ts(root.timestamp)
    for x in evidence:
        operation = (x.operation or "").strip().upper()

        # Delta OPTIMIZE reorganizes physical storage.
        # It does not represent a logical business update.
        if operation == "OPTIMIZE":
            continue

        # Without a timestamp, the event cannot safely
        # be positioned relative to the incident.
        if x.timestamp is None:
            raise ValueError(
                f"ABSTAIN: Missing timestamp for "
                f"{x.table_name}:V{x.version}"
            )

        # Earlier events are outside this incident window.
        if _ts(x.timestamp) < root_time:
            continue

        # Recovery requires sufficient lineage evidence
        # for relevant commits within the declared scope.
        if not x.event.event_id:
            raise ValueError(
                f"ABSTAIN: Missing event ID for "
                f"{x.table_name}:V{x.version}"
            )

        if not x.event.write_set:
            raise ValueError(
                f"ABSTAIN: Missing write set for "
                f"{x.table_name}:V{x.version}"
            )

        if x.event.lineage_status != "complete":
            raise ValueError(
                f"ABSTAIN: Incomplete lineage for "
                f"{x.table_name}:V{x.version}"
            )

        graph.add_event(x.event)
        causal.append(x)
    roots=set(root.write_set)
    impacted=graph.descendants(roots)
    impacted_tables={e.split(":",1)[0] for e in impacted if ":" in e}
    return ImpactScope(root,roots,impacted,impacted_tables,causal,graph)
