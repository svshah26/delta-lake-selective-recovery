from src.decision_engine.engine import CausalState,Decision,DecisionEngine
from src.lineage.metadata import parse_user_metadata

def main():
    engine=DecisionEngine()

    # A pipeline event can be the confirmed root.
    pipeline=parse_user_metadata(
      "event_id=PIPE_BAD;actor=pipeline;lineage_status=complete;"
      "write_set=t:1")
    state=CausalState(set(),set())
    assert engine.classify(pipeline,state,confirmed_root_event_id="PIPE_BAD")==Decision.EXCLUDE
    assert state.known_taint=={"t:1"}

    # A manual update can also be the confirmed root.
    manual=parse_user_metadata(
      "event_id=MANUAL_BAD;actor=manual;lineage_status=complete;"
      "write_set=t:2")
    state=CausalState(set(),set())
    assert engine.classify(manual,state,confirmed_root_event_id="MANUAL_BAD")==Decision.EXCLUDE

    # Deployment actor is NOT automatically excluded anymore.
    deployment=parse_user_metadata(
      "event_id=DEPLOY_NOT_ROOT;actor=deployment;lineage_status=complete;"
      "read_set=x:1;write_set=x:2")
    state=CausalState(set(),set())
    assert engine.classify(deployment,state,confirmed_root_event_id="OTHER")==Decision.SAFE_REPLAY

    # Confirmed root taint drives downstream recomputation.
    child=parse_user_metadata(
      "event_id=CHILD;actor=business;lineage_status=complete;"
      "read_set=t:1;write_set=u:1")
    state=CausalState({"t:1"},set())
    assert engine.classify(child,state,confirmed_root_event_id="PIPE_BAD")==Decision.RECOMPUTE
    assert "u:1" in state.known_taint

    print("CONFIRMED-ROOT ENGINE RESULT : PASS")
if __name__=="__main__":main()
