"""Verify actual Airflow task states, output descriptive paired results."""
import json,sqlite3,sys
from pathlib import Path
from experiments.final.model import TASKS

def verify(run):
    db=run/"airflow"/"airflow.db"
    result=json.loads((run/"final_result.json").read_text())
    with sqlite3.connect(db) as con:
        dag=con.execute("SELECT run_id,state FROM dag_run WHERE dag_id=?",("delta_phase5_validation",)).fetchall()
        if len(dag)!=1:raise RuntimeError(f"Expected one DAG run, got {dag}")
        run_id,state=dag[0]
        rows=con.execute("SELECT task_id,state FROM task_instance WHERE dag_id=? AND run_id=?",("delta_phase5_validation",run_id)).fetchall()
    states=dict(rows)
    evidence={t:json.loads((run/"task_evidence"/(t+".json")).read_text())["status"] for t in TASKS}
    report={"dag_run_id":run_id,"dag_state":state,"task_states":states,"task_evidence_states":evidence,"result":result}
    (run/"airflow_task_states.json").write_text(json.dumps(report,indent=2))
    if state!="success" or set(states)!=set(TASKS) or any(v!="success" for v in states.values()) or any(v!="PASS" for v in evidence.values()) or result["status"]!="PASS":
        raise RuntimeError(f"Airflow run not fully validated: {states}")
    return report
if __name__=="__main__":
    run=Path(sys.argv[1])
    variants=sys.argv[2:]
    values=[verify(run/v) for v in variants]
    summary={"status":"PASS","runs":values,"comparison_note":"Single paired DAG runs are descriptive, not statistically significant."}
    if len(values)==2:
        r,p=[next(x["result"] for x in values if x["result"]["variant"]==v) for v in ("reference","parallel")]
        summary["descriptive_change_pct"]={k:100*(r[k]-p[k])/r[k] for k in ("recovery_seconds","snapshot_seconds") if r[k]>0}
        if r["snapshot_calls"]!=p["snapshot_calls"]:raise RuntimeError("Full snapshot counts differ")
    (run/"summary.json").write_text(json.dumps(summary,indent=2))
    print(json.dumps(summary,indent=2))
