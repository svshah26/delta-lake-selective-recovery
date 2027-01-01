from src.lineage.graph import CausalGraph
from src.lineage.metadata import parse_user_metadata
from src.decision_engine.engine import CausalState,Decision,DecisionEngine

def main():
    raws=[
      "event_id=ROOT;actor=deployment;lineage_status=complete;write_set=e2e_members:1002",
      "event_id=E1;actor=business;lineage_status=complete;read_set=e2e_members:1002;write_set=e2e_orders:5001",
      "event_id=E2;actor=business;lineage_status=complete;read_set=e2e_orders:5001;write_set=e2e_payments:7001",
      "event_id=E3;actor=business;lineage_status=complete;read_set=e2e_members:1002,e2e_payments:7001;write_set=e2e_account_summary:9001",
      "event_id=SAFE;actor=business;lineage_status=complete;read_set=e2e_other:1;write_set=e2e_other:2"]
    events=[parse_user_metadata(x) for x in raws]
    g=CausalGraph()
    for e in events:g.add_event(e)
    expected={"e2e_members:1002","e2e_orders:5001","e2e_payments:7001","e2e_account_summary:9001"}
    assert g.descendants({"e2e_members:1002"})==expected
    eng=DecisionEngine(); state=CausalState(set(),set())
    ds=[eng.classify(e,state,confirmed_root_event_id="ROOT") for e in events[:4]]
    assert ds==[Decision.EXCLUDE,Decision.RECOMPUTE,Decision.RECOMPUTE,Decision.RECOMPUTE]
    assert state.known_taint==expected
    print("DISCOVERY LOGIC RESULT : PASS")
if __name__=="__main__":main()
