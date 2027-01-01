from src.lineage.metadata import parse_user_metadata
from src.decision_engine.engine import DecisionEngine, CausalState, Decision

def main():
    engine = DecisionEngine(); state = CausalState(set(), set())
    dep = parse_user_metadata("event_id=ROOT;deployment_id=D1;actor=deployment;lineage_status=complete;write_set=mt_members:1002")
    assert engine.classify(dep, state, confirmed_root_event_id="ROOT") == Decision.EXCLUDE
    e1 = parse_user_metadata("event_id=E1;actor=business;lineage_status=complete;read_set=mt_members:1002;write_set=mt_orders:5001;rule=r1")
    assert engine.classify(e1, state) == Decision.RECOMPUTE
    e2 = parse_user_metadata("event_id=E2;actor=business;lineage_status=complete;read_set=mt_orders:5001;write_set=mt_payments:7001;rule=r2")
    assert engine.classify(e2, state) == Decision.RECOMPUTE
    e3 = parse_user_metadata("event_id=E3;actor=business;lineage_status=complete;read_set=mt_members:1002,mt_payments:7001;write_set=mt_account_summary:9001;rule=r3")
    assert engine.classify(e3, state) == Decision.RECOMPUTE
    expected = {"mt_members:1002","mt_orders:5001","mt_payments:7001","mt_account_summary:9001"}
    assert state.known_taint == expected
    print("CORE LOGIC RESULT : PASS")
if __name__ == "__main__": main()
