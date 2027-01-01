#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${DELTA_PYTHON:-$(command -v python)}"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)_$$"
RUN="$ROOT/runs/$RUN_ID"
EVIDENCE="$RUN/evidence"
ARCHIVE="$HOME/delta_plan_driven_results_$RUN_ID.tar.gz"
mkdir -p "$EVIDENCE" "$RUN/warehouse" "$RUN/spark-conf"
finish() {
    rc=$?
    trap - EXIT
    printf 'exit_code=%s\n' "$rc" > "$EVIDENCE/status.txt"
    if [[ -d "$RUN/experiment_outputs" ]]; then
        cp -r "$RUN/experiment_outputs" "$EVIDENCE/"
    fi
    tar -czf "$ARCHIVE" -C "$RUN" evidence
    echo "Evidence archive: $ARCHIVE"
    exit "$rc"
}
trap finish EXIT
unset PYTHONPATH SPARK_CONF_DIR SPARK_DIST_CLASSPATH CLASSPATH PYSPARK_SUBMIT_ARGS PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET
export SPARK_HOME="$("$PY" -c 'import pyspark,pathlib; print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_CONF_DIR="$RUN/spark-conf"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$PY" PYTHONPATH="$ROOT"
export PYTHONDONTWRITEBYTECODE=1
cd "$RUN"
{
    "$PY" --version
    "$PY" -c 'import pyspark,delta,pytest,yaml; from importlib.metadata import version; print("Spark",pyspark.__version__,"Delta",version("delta-spark")); assert pyspark.__version__=="4.1.1" and version("delta-spark")=="4.3.1"'
    java -version
    df -hT "$RUN"
    free -h
} 2>&1 | tee "$EVIDENCE/environment.log"
"$PY" -m pytest -p no:cacheprovider -v "$ROOT/tests/test_regression_pytest.py" "$ROOT"/tests/test_phase1_*.py "$ROOT"/tests/test_phase2_*.py "$ROOT/tests/test_enterprise_model.py" "$ROOT/tests/test_advanced_graph.py" "$ROOT/tests/test_final_model.py" "$ROOT"/tests/test_plan_bound_*.py 2>&1 | tee "$EVIDENCE/tests.log"
"$PY" "$ROOT/experiments/validation/run_plan_bound_experiment.py" --output "$EVIDENCE/scenario_results.json" --warehouse "$RUN/warehouse" 2>&1 | tee "$EVIDENCE/experiment.log"
