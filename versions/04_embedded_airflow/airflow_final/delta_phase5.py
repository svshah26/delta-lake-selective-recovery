"""Airflow 2.10.x local research DAG; requires the isolated runner environment."""
import os,shlex
from datetime import datetime, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator
from experiments.final.model import DERIVED

python=os.environ.get("DELTA_PHASE5_PYTHON","")
script=os.environ.get("DELTA_PHASE5_TASK","")
def op(name):
    command=" ".join(shlex.quote(x) for x in (python,script,name)) if python and script else "echo 'Missing research runner environment' >&2; exit 2"
    return BashOperator(task_id=name,bash_command=command,do_xcom_push=False)
with DAG("delta_phase5_validation",start_date=datetime(2026,1,1,tzinfo=timezone.utc),
         schedule=None,catchup=False,max_active_runs=1,max_active_tasks=1,default_args={"retries":0},
         tags=["delta","research","local-validation"]) as dag:
    ingest=op("ingest")
    clean={t:op("clean_"+t) for t in DERIVED}
    fault={t:op("fault_"+t) for t in DERIVED}
    inject=op("inject_fault")
    late=op("ingest_late"); recover=op("recover"); validate=op("validate")
    for root,group in [(ingest,clean),(inject,fault)]:
        root >> [group["fare_calc"],group["tip_calc"]]
        [group["fare_calc"],group["tip_calc"]] >> group["reconciliation"]
        group["reconciliation"] >> group["quality"]
        [group["reconciliation"],group["quality"]] >> group["report"]
    clean["report"] >> inject
    fault["report"] >> late >> recover >> validate
