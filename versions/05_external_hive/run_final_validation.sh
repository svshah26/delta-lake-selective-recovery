#!/usr/bin/env bash
# Local research only: no production Airflow, catalog, or data modified.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE="${1:-standard}"
case "$PROFILE" in quick|standard) ;; *) echo "Usage: bash $0 [quick|standard]"; exit 2;; esac
# Do not resolve the venv python symlink: it must retain its venv identity.
DELTA_PYTHON="${PYTHON:-$(command -v python)}"
DELTA_PYTHON="$(realpath -s "$DELTA_PYTHON")"
"$DELTA_PYTHON" -c 'import pyspark,delta,pytest,yaml; from importlib.metadata import version; assert pyspark.__version__=="4.1.1" and version("delta-spark")=="4.3.1"'
RUN="$ROOT/runs/$(date -u +%Y%m%dT%H%M%SZ)_phase5_${PROFILE}_$$"
mkdir -p "$RUN/logs"
printf 'RUNNING\n' > "$RUN/status.txt"
trap 'rc=$?; if ((rc)); then printf "FAILED (%s)\n" "$rc" > "$RUN/status.txt"; echo "Stopped; evidence retained: $RUN"; fi' EXIT
export PYTHONPATH="$ROOT:$ROOT/experiments/benchmarks"
unset SPARK_CONF_DIR SPARK_DIST_CLASSPATH CLASSPATH PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET
export SPARK_HOME="$("$DELTA_PYTHON" -c 'import pathlib,pyspark;print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$DELTA_PYTHON" TZ=UTC
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-6g} pyspark-shell"
export DELTA_PHASE5_PYTHON="$DELTA_PYTHON" DELTA_PHASE5_TASK="$ROOT/experiments/final/task.py"
export DELTA_PHASE5_ROWS="${TAXI_ROWS:-100000}" DELTA_PHASE5_FAULTS="${FAULT_ROWS:-100}"
if [[ "$PROFILE" == quick ]]; then
 export DELTA_PHASE5_ROWS="${TAXI_ROWS:-10000}" DELTA_PHASE5_FAULTS="${FAULT_ROWS:-10}"
fi
"$DELTA_PYTHON" -c 'import os;from experiments.final.model import fault_ids;fault_ids(int(os.environ["DELTA_PHASE5_ROWS"]),int(os.environ["DELTA_PHASE5_FAULTS"]))'
stage() {
 local name="$1";shift
 echo "===== $name ====="
 "$@" 2>&1 | tee "$RUN/logs/$name.log"
 printf '%s\t%s\n' "$(date -u --iso-8601=seconds)" "$name" >> "$RUN/completed_stages.tsv"
}
{
 date -u --iso-8601=seconds; echo "Profile: $PROFILE"; echo "Rows: $DELTA_PHASE5_ROWS; faults: $DELTA_PHASE5_FAULTS"
 "$DELTA_PYTHON" --version; "$DELTA_PYTHON" -m pip show pyspark delta-spark pytest
 java -version; free -h; df -hT "$RUN"; lscpu | grep -E 'Model name|^CPU\(s\):' || true
} > "$RUN/environment.txt" 2>&1
stage unit_tests "$DELTA_PYTHON" -m pytest -v "$ROOT/tests/test_regression_pytest.py" "$ROOT"/tests/test_phase1_*.py "$ROOT"/tests/test_phase2_*.py "$ROOT/tests/test_enterprise_model.py" "$ROOT/tests/test_advanced_graph.py" "$ROOT/tests/test_final_model.py"
# Airflow is deliberately isolated from the existing research venv.
# Use only for local research, no webserver or externally reachable service.
AIRFLOW_VENV="$ROOT/.airflow_venv"
if [[ ! -x "$AIRFLOW_VENV/bin/airflow" ]]; then
 python3.12 -m venv "$AIRFLOW_VENV"
 stage install_airflow "$AIRFLOW_VENV/bin/python" -m pip install 'apache-airflow==2.10.5' --constraint 'https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt'
fi
AIRFLOW="$AIRFLOW_VENV/bin/airflow"
"$AIRFLOW_VENV/bin/python" -c 'from importlib.metadata import version; assert version("apache-airflow")=="2.10.5"'
"$AIRFLOW_VENV/bin/python" -m pip freeze > "$RUN/airflow_dependencies.txt"
if [[ -n "${TAXI_PARQUET:-}" ]]; then
 SOURCE="$(realpath "$TAXI_PARQUET")"
 test -f "$SOURCE"
else
 mkdir -p "$ROOT/data"
 SOURCE="$ROOT/data/yellow_tripdata_2024-01.parquet"
 if [[ ! -s "$SOURCE" ]]; then
  stage download_taxi curl --fail --location --retry 3 --connect-timeout 30 --max-time 600 -o "$SOURCE.part" https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
  mv "$SOURCE.part" "$SOURCE"
 fi
fi
# Verify parquet magic and manifest by streaming hash, before any mutation.
"$DELTA_PYTHON" - "$SOURCE" "$RUN" <<'PYMANIFEST'
import hashlib,json,sys,os
from pathlib import Path
p=Path(sys.argv[1]);run=Path(sys.argv[2])
with p.open("rb") as f:
 assert f.read(4)==b"PAR1","Input is not a Parquet file"
 f.seek(-4,2);assert f.read()==b"PAR1","Truncated or invalid Parquet input"
with p.open("rb") as f: digest=hashlib.file_digest(f,"sha256").hexdigest()
(run/"source_manifest.json").write_text(json.dumps({"filename":p.name,"size_bytes":p.stat().st_size,"sha256":digest,
 "source":("operator-provided local parquet; provenance must be confirmed" if os.environ.get("TAXI_PARQUET") else "NYC TLC January 2024 yellow taxi public parquet"),"official_page":"https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"},indent=2))
PYMANIFEST
export DELTA_PHASE5_SOURCE="$SOURCE"
variants=(reference parallel)
if [[ "$PROFILE" == quick ]]; then variants=(reference); fi
# Separate Derby and Airflow SQLite databases for each complete DAG.
for variant in "${variants[@]}"; do
 export DELTA_PHASE5_VARIANT="$variant" DELTA_PHASE5_RUN="$RUN/$variant"
 mkdir -p "$DELTA_PHASE5_RUN/task_evidence"
 touch "$DELTA_PHASE5_RUN/RUN_MARKER"
 export AIRFLOW_HOME="$DELTA_PHASE5_RUN/airflow"
 mkdir -p "$AIRFLOW_HOME"
 export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
 export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
 export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/airflow_final"
 export AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__EXECUTOR=SequentialExecutor
 export AIRFLOW__CORE__PARALLELISM=1 AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=False
 export AIRFLOW__LOGGING__BASE_LOG_FOLDER="$AIRFLOW_HOME/logs"
 stage "${variant}_airflow_db" "$AIRFLOW" db migrate
 stage "${variant}_dag" "$AIRFLOW" dags test delta_phase5_validation 2027-01-01T00:00:00+00:00
 # Assert actual recorded Airflow task states immediately.
 stage "${variant}_verification" "$DELTA_PYTHON" "$ROOT/experiments/final/summarize.py" "$RUN" "$variant"
done
stage final_summary "$DELTA_PYTHON" "$ROOT/experiments/final/summarize.py" "$RUN" "${variants[@]}"
printf 'PASS\n' > "$RUN/status.txt"
echo "All requested final stages completed. Evidence: $RUN"
