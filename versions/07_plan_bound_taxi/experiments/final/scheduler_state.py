"""Read-only checks on the new, isolated Airflow SQLite database."""
import json, sqlite3, sys, time, os
from pathlib import Path

DAG="delta_phase5_validation"
RID="delta_external_scheduler_validation"
def query(db,sql,params):
    with sqlite3.connect(f"file:{db}?mode=ro",uri=True,timeout=20) as con:
        con.row_factory=sqlite3.Row
        return [dict(r) for r in con.execute(sql,params)]

def main():
    run=Path(sys.argv[1]); mode=sys.argv[2]; db=run/"airflow"/"airflow.db"
    if mode=="registered":
        pid=int(sys.argv[3])
        for _ in range(60):
            os.kill(pid,0)
            if query(db,"SELECT dag_id FROM dag WHERE dag_id=?",(DAG,)):
                print("Research DAG registered by scheduler",flush=True);return
            time.sleep(5)
        raise RuntimeError("DAG registration timed out; inspect scheduler log locally")
    if mode=="wait":
        pid=int(sys.argv[3])
        for _ in range(540):
            os.kill(pid,0)
            a=query(db,"SELECT state FROM dag_run WHERE dag_id=? AND run_id=?",(DAG,RID))
            states=query(db,"SELECT task_id,state FROM task_instance WHERE dag_id=? AND run_id=? ORDER BY task_id",(DAG,RID))
            state=a[0]["state"] if a else "waiting"
            counts={}
            for row in states: counts[str(row["state"])]=counts.get(str(row["state"]),0)+1
            print("DAG status:",state,"tasks:",counts,flush=True)
            (run/"scheduler_progress.json").write_text(json.dumps({"dag_id":DAG,"run_id":RID,"state":state,"tasks":states},indent=2))
            if state=="success":return
            if state=="failed":raise RuntimeError("DAG failed; inspect task logs locally")
            time.sleep(10)
        raise RuntimeError("DAG execution timed out")
    if mode=="evidence":
        from experiments.final.model import TASKS
        dag=query(db,"SELECT dag_id,run_id,state,start_date,end_date FROM dag_run WHERE dag_id=? AND run_id=?",(DAG,RID))
        tasks=query(db,"SELECT task_id,state,start_date,end_date,try_number,hostname FROM task_instance WHERE dag_id=? AND run_id=? ORDER BY task_id",(DAG,RID))
        if len(dag)!=1 or dag[0]["state"]!="success" or set(x["task_id"] for x in tasks)!=set(TASKS) or any(x["state"]!="success" for x in tasks):
            raise RuntimeError("Scheduler evidence incomplete")
        evidence=[json.loads((run/"task_evidence"/(t+".json")).read_text())["data"]["catalog_evidence"] for t in TASKS]
        namespaces={e["namespace"] for e in evidence}
        if any(not e["postgresql_metastore_configuration_verified"] or e["catalog"]!="hive" for e in evidence) or len(namespaces)!=1:
            raise RuntimeError("External catalog evidence inconsistent")
        if not all(e["namespace_existed_before_task"]==(t!="ingest") for t,e in zip(TASKS,evidence)):
            raise RuntimeError("Persistent namespace was not observed by all tasks")
        (run/"scheduler_evidence.json").write_text(json.dumps({"dag":dag[0],"tasks":tasks,"catalog_checks":len(evidence),"namespace":next(iter(namespaces)),
            "mode":"actual local scheduler with SequentialExecutor; no distributed execution claim"},indent=2))
        print("Scheduler and external metastore evidence: PASS",flush=True);return
    raise ValueError(mode)

if __name__=="__main__":main()
