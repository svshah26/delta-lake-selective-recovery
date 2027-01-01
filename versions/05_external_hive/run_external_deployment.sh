#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${DELTA_PYTHON:-$(command -v python)}"
AF="${AIRFLOW_BIN:-$(command -v airflow)}"
SOURCE="${TAXI_PARQUET:-$HOME/data/yellow_tripdata_2024-01.parquet}"
test -x "$PY"; test -x "$AF"; test -s "$SOURCE"; : "${HIVE_SITE_XML:?Set absolute path to isolated research hive-site.xml}"; test -r "$HIVE_SITE_XML"
export PYTHONPATH="$ROOT:$ROOT/experiments/benchmarks"
"$PY" -c 'import pyspark,delta;from importlib.metadata import version;assert pyspark.__version__=="4.1.1" and version("delta-spark")=="4.3.1"'
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RUN="$ROOT/runs/${STAMP}_external_$$"
export DELTA_EXTERNAL_DB="delta_research_$(date -u +%Y%m%d_%H%M%S)_$$"
: "${DELTA_HIVE_HOST:?Set the isolated PostgreSQL metastore host}"
: "${DELTA_HIVE_PORT:=5432}"
: "${DELTA_HIVE_DATABASE:?Set the isolated metastore database}"
export DELTA_HIVE_HOST DELTA_HIVE_PORT DELTA_HIVE_DATABASE
export DELTA_PHASE5_RUN="$RUN/reference" DELTA_PHASE5_VARIANT=reference
export DELTA_PHASE5_ROWS=100000 DELTA_PHASE5_FAULTS=100
export DELTA_PHASE5_SOURCE="$(realpath "$SOURCE")" DELTA_PHASE5_PYTHON="$PY" DELTA_PHASE5_TASK="$ROOT/experiments/final/task_external.py"
mkdir -p "$DELTA_PHASE5_RUN/task_evidence" "$RUN/logs"
touch "$DELTA_PHASE5_RUN/RUN_MARKER"
echo RUNNING > "$RUN/status.txt"
SCHED_PID=""
cleanup() {
    rc=$?
    if [[ -n "$SCHED_PID" ]]; then
        kill "$SCHED_PID" 2>/dev/null || true
        wait "$SCHED_PID" 2>/dev/null || true
    fi
    if ((rc)); then echo "FAILED ($rc)" > "$RUN/status.txt"; fi
    echo "Evidence directory: $RUN"
    echo "Research namespace retained: $DELTA_EXTERNAL_DB"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
# Use the verified venv Spark, not /opt/spark's binaries or spark-env.sh.
unset SPARK_CONF_DIR SPARK_DIST_CLASSPATH CLASSPATH PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET PYSPARK_SUBMIT_ARGS
export SPARK_HOME="$("$PY" -c 'import pathlib,pyspark;print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_CONF_DIR="$RUN/private_conf"
mkdir -m 700 "$SPARK_CONF_DIR"
ln -s "$HIVE_SITE_XML" "$SPARK_CONF_DIR/hive-site.xml"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$PY" TZ=UTC
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-6g} pyspark-shell"
export AIRFLOW_HOME="$DELTA_PHASE5_RUN/airflow" AIRFLOW_CONFIG="$DELTA_PHASE5_RUN/airflow/airflow.cfg"
mkdir -p "$AIRFLOW_HOME"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/airflow_final"
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__PARALLELISM=1 AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=False
export AIRFLOW__LOGGING__BASE_LOG_FOLDER="$AIRFLOW_HOME/logs"
# Never run against an existing Airflow DB.
test ! -e "$AIRFLOW_HOME/airflow.db"
{
 echo "UTC start: $(date -u --iso-8601=seconds)"
 "$AF" version
 "$PY" --version
 "$PY" -m pip show pyspark delta-spark
 java -version
 free -h
 df -hT "$RUN"
} > "$RUN/environment.txt" 2>&1
"$PY" - "$RUN" <<'PYCODE'
import hashlib,json,os,sys
from pathlib import Path
p=Path(os.environ["DELTA_PHASE5_SOURCE"])
with p.open("rb") as f:
    assert f.read(4)==b"PAR1"
    f.seek(-4,2);assert f.read()==b"PAR1"
with p.open("rb") as f: digest=hashlib.file_digest(f,"sha256").hexdigest()
(Path(sys.argv[1])/"source_manifest.json").write_text(json.dumps({"filename":p.name,"size_bytes":p.stat().st_size,"sha256":digest,
 "source":"Reused prior Phase 5 public TLC source; verify hash before comparison"},indent=2))
PYCODE
"$AF" db migrate > "$RUN/logs/airflow_db.log" 2>&1
"$AF" scheduler > "$RUN/logs/scheduler.log" 2>&1 &
SCHED_PID=$!
STATE="$ROOT/experiments/final/scheduler_state.py"
"$PY" "$STATE" "$DELTA_PHASE5_RUN" registered "$SCHED_PID"
"$AF" dags unpause delta_phase5_validation
"$AF" dags trigger delta_phase5_validation --run-id delta_external_scheduler_validation
"$PY" "$STATE" "$DELTA_PHASE5_RUN" wait "$SCHED_PID" | tee "$RUN/logs/progress.log"
"$PY" "$ROOT/experiments/final/summarize.py" "$RUN" reference | tee "$RUN/logs/final_summary.log"
"$PY" "$STATE" "$DELTA_PHASE5_RUN" evidence
echo PASS > "$RUN/status.txt"
echo "External Hive + scheduler validation complete."
