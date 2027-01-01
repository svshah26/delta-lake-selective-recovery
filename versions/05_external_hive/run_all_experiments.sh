#!/usr/bin/env bash
# Run from a newly extracted copy; no changes to the original project.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE="${1:-standard}"
case "$PROFILE" in
  quick) SIZES="10000"; TRIALS=1 ;;
  standard) SIZES="10000,100000,1000000"; TRIALS=3 ;;
  large) SIZES="10000,100000,1000000,10000000"; TRIALS=3 ;;
  validation-only) SIZES=""; TRIALS=0 ;;
  *) echo "Usage: $0 [quick|standard|large|validation-only]"; exit 2 ;;
esac
PYTHON="${PYTHON:-$(command -v python)}"
"$PYTHON" -c 'import pyspark, delta, pytest, yaml; assert pyspark.__version__ == "4.1.1"; from importlib.metadata import version; assert version("delta-spark") == "4.3.1"' || {
    echo "Activate the original Delta project virtual environment (Spark 4.1.1 / Delta 4.3.1), or install requirements.txt in a new venv." >&2
    exit 1
}
unset SPARK_CONF_DIR SPARK_DIST_CLASSPATH PYSPARK_SUBMIT_ARGS CLASSPATH PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET PYTHONPATH
export SPARK_HOME="$("$PYTHON" -c 'import pyspark,pathlib;print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PYTHON"
export PYTHONPATH="$ROOT"
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-6g} pyspark-shell"
RUN="$ROOT/runs/$(date -u +%Y%m%dT%H%M%SZ)_${PROFILE}_$$"
mkdir -p "$RUN/logs" "$RUN/results/phase1_safety"
cd "$RUN"
printf 'RUNNING\n' > status.txt
trap 'rc=$?; if (( rc )); then printf "FAILED (%s)\n" "$rc" > "$RUN/status.txt"; echo "Stopped; evidence retained: $RUN"; fi' EXIT
{
    echo "UTC start: $(date -u --iso-8601=seconds)"
    echo "Profile: $PROFILE"
    echo "Python: $PYTHON"
    echo "Spark home: $SPARK_HOME"
    "$PYTHON" --version
    "$PYTHON" -m pip show pyspark delta-spark pytest PyYAML
    java -version
    free -h
    df -hT "$RUN"
    lscpu | grep -E 'Model name|^CPU\(s\):' || true
} > environment.txt 2>&1
stage() {
    local name="$1"; shift
    echo "===== $name ====="
    "$@" 2>&1 | tee "logs/$name.log"
    printf '%s\t%s\n' "$(date -u --iso-8601=seconds)" "$name" >> completed_stages.tsv
}
stage unit_tests "$PYTHON" -m pytest -v "$ROOT/tests/test_regression_pytest.py" "$ROOT"/tests/test_phase1_*.py "$ROOT"/tests/test_phase2_*.py
for test in test_real_historical_conflicts test_real_multitable_recovery test_real_partial_failure test_real_bounded_cdf test_real_key_fence; do
    stage "$test" "$PYTHON" "$ROOT/experiments/validation/$test.py"
done
if [[ -n "$SIZES" ]]; then
    stage comparative_benchmark "$PYTHON" "$ROOT/experiments/benchmarks/run_comparison.py" \
        --sizes "${BENCH_SIZES:-$SIZES}" --trials "${BENCH_TRIALS:-$TRIALS}" \
        --fault-rows "${FAULT_ROWS:-10}" --min-free-gib "${MIN_FREE_GIB:-25}" --out benchmark
fi
printf 'PASS\n' > status.txt
echo "All requested stages completed. Evidence: $RUN"
