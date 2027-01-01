"""Optional manual Airflow orchestration; not needed by the shell runner.

Airflow and the Delta environment must be provisioned independently.
The task is intentionally one synthetic quick experiment run, not a production
repair DAG and not an assertion of production-wide writer isolation.
"""
import os
import shlex
from datetime import datetime, timezone
from pathlib import Path

from airflow import DAG
try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator

root = os.environ.get("DELTA_ADVANCED_ROOT", "").strip()
python = os.environ.get("DELTA_ADVANCED_PYTHON", "").strip()

# Fail at task execution if the operator has not configured the separate runner.
command = (
    "test -x " + shlex.quote(python) +
    " && test -f " + shlex.quote(str(Path(root)/"run_advanced_experiments.sh")) +
    " && PYTHON=" + shlex.quote(python) +
    " bash " + shlex.quote(str(Path(root)/"run_advanced_experiments.sh")) + " quick"
) if root and python else "echo 'Configure DELTA_ADVANCED_ROOT and DELTA_ADVANCED_PYTHON' >&2; exit 2"

with DAG(dag_id="delta_advanced_validation",start_date=datetime(2027,1,1,tzinfo=timezone.utc),
         schedule=None,catchup=False,max_active_runs=1,default_args={"retries":0},
         tags=["delta","research","synthetic"]) as dag:
    BashOperator(task_id="run_synthetic_validation",bash_command=command)
