#!/usr/bin/env bash
# The original enterprise directory and results are never modified.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE="${1:-standard}"
case "$PROFILE" in quick|standard) ;; *) echo "Usage: $0 [quick|standard]"; exit 2;; esac
PYTHON="${PYTHON:-$(command -v python)}"
"$PYTHON" -c 'import pyspark,delta,pytest,yaml; from importlib.metadata import version; assert pyspark.__version__=="4.1.1" and version("delta-spark")=="4.3.1"' || { echo "Activate your original Delta project virtual environment."; exit 1; }
unset SPARK_CONF_DIR SPARK_DIST_CLASSPATH PYSPARK_SUBMIT_ARGS CLASSPATH PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET PYTHONPATH
export SPARK_HOME="$("$PYTHON" -c 'import pathlib,pyspark;print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$PYTHON" PYTHONPATH="$ROOT:$ROOT/experiments/benchmarks"
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-6g} pyspark-shell"
RUN="$ROOT/runs/$(date -u +%Y%m%dT%H%M%SZ)_advanced_${PROFILE}_$$"
mkdir -p "$RUN/logs"; cd "$RUN"
printf 'RUNNING\n' > status.txt
trap 'rc=$?; if ((rc)); then printf "FAILED (%s)\n" "$rc" > "$RUN/status.txt"; echo "Stopped; evidence retained: $RUN"; fi' EXIT
{
 date -u --iso-8601=seconds; echo "Profile: $PROFILE"
 "$PYTHON" --version; "$PYTHON" -m pip show pyspark delta-spark pytest
 java -version; free -h; df -hT "$RUN"; lscpu | grep -E 'Model name|^CPU\(s\):' || true
} > environment.txt 2>&1
stage() {
 local name="$1"; shift; echo "===== $name ====="
 "$@" 2>&1 | tee "logs/$name.log"
 printf '%s\t%s\n' "$(date -u --iso-8601=seconds)" "$name" >> completed_stages.tsv
}
stage unit_tests "$PYTHON" -m pytest -v "$ROOT/tests/test_regression_pytest.py" "$ROOT"/tests/test_phase1_*.py "$ROOT"/tests/test_phase2_*.py "$ROOT/tests/test_enterprise_model.py" "$ROOT/tests/test_advanced_graph.py"
BENCH="$ROOT/experiments/advanced/run_advanced.py"
stage safety "$PYTHON" "$BENCH" --profile "$PROFILE" --stage safety --min-free-gib "${MIN_FREE_GIB:-25}" --out safety
stage profile "$PYTHON" "$BENCH" --profile "$PROFILE" --stage profile --min-free-gib "${MIN_FREE_GIB:-25}" --out profiling
printf 'PASS\n' > status.txt
echo "All requested advanced stages completed. Evidence: $RUN"
