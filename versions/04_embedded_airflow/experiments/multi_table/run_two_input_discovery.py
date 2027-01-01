import argparse,json
from datetime import datetime
from pathlib import Path
from src.discovery.fault_scope import find_fault_candidates,discover_impact_scope
from src.discovery.impact_report import build_impact_report,print_impact_report
from src.discovery.table_discovery import discover_tables,describe_table
from src.spark_session import create_spark_session

DB="delta_recovery_research"
EXPECTED={"e2e_members","e2e_orders","e2e_payments","e2e_account_summary"}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--starting-table",required=True)
    p.add_argument("--suspected-time",required=True)
    p.add_argument("--window-minutes",type=int,default=30)
    a=p.parse_args(); suspected=datetime.fromisoformat(a.suspected_time)
    spark=create_spark_session("TwoInputFaultScopeDiscovery")
    spark.sparkContext.setLogLevel("WARN")
    try:
        print("\n========== TWO-INPUT FAULT-SCOPE DISCOVERY ==========")
        print("Operator input #1 :",a.starting_table)
        print("Operator input #2 :",suspected)

        tables=[]
        for item in discover_tables(spark,DB):
            name=item["table_name"]
            if not name.startswith("e2e_") or name.startswith("e2e_recovered_"): continue
            try:
                if str(describe_table(spark,DB,name).get("format","")).lower()=="delta":
                    tables.append(name)
            except Exception: pass
        print("\nCatalog Delta application tables discovered:")
        for x in sorted(tables): print("  -",x)

        candidates=find_fault_candidates(spark,DB,a.starting_table,suspected,a.window_minutes)
        print("\nCandidate commits near suspected time:")
        if not candidates: raise AssertionError("No candidate commits found.")
        for i,c in enumerate(candidates,1):
            print(f"  [{i}] table={c.table_name} version={c.version} time={c.timestamp} "
                  f"event={c.event_id} actor={c.actor} distance_seconds={c.distance_seconds:.3f}")

        # Controlled ground-truth experiment only. Proximity is not semantic proof of fault.
        root=candidates[0]
        print("\nControlled-test root confirmation :",root.event_id)
        print("NOTE: production workflow requires operator/business confirmation.")

        scope=discover_impact_scope(spark,DB,root,tables)
        print("\nAutomatically derived impact scope:")
        print_impact_report(scope)
        actual=set(scope.impacted_tables)
        exact=actual==EXPECTED
        print("\nExpected impacted tables :",sorted(EXPECTED))
        print("Actual impacted tables   :",sorted(actual))
        print("Exact impact-scope match :","PASS" if exact else "FAIL")
        if not exact: raise AssertionError((EXPECTED,actual))

        report=build_impact_report(scope)
        report.update({"operator_inputs":{"starting_table":a.starting_table,
                       "suspected_time":a.suspected_time},
                       "candidate_count":len(candidates),
                       "candidate_event_ids":[c.event_id for c in candidates],
                       "controlled_root_confirmation":True,
                       "exact_impact_scope_match":exact})
        out=Path("results/two_input_discovery"); out.mkdir(parents=True,exist_ok=True)
        path=out/"result.json"; path.write_text(json.dumps(report,indent=2,default=str))
        print("Evidence file            :",path)
        print("\n==================================================")
        print(" TWO-INPUT DISCOVERY RESULT : PASS")
        print("==================================================")
    finally: spark.stop()

if __name__=="__main__": main()
