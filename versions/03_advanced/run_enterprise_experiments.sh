#!/usr/bin/env bash
# Fresh run directory; only synthetic tables. Stop at the first failed stage.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE="${1:-standard}"
case "$PROFILE" in
 quick|standard|large) ;;
 *) echo "Usage: $0 [quick|standard|large]"; exit 2 ;;
esac
PYTHON="${PYTHON:-$(command -v python)}"
"$PYTHON" -c 'import pyspark,delta,pytest,yaml; from importlib.metadata import version; assert pyspark.__version__=="4.1.1" and version("delta-spark")=="4.3.1"' || {
 echo "Activate the existing Delta project virtual environment."; exit 1;
}
unset SPARK_CONF_DIR SPARK_DIST_CLASSPATH PYSPARK_SUBMIT_ARGS CLASSPATH PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET PYTHONPATH
export SPARK_HOME="$("$PYTHON" -c 'import pyspark,pathlib;print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PYTHON"
export PYTHONPATH="$ROOT:$ROOT/experiments/benchmarks"
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-6g} pyspark-shell"
RUN="$ROOT/runs/$(date -u +%Y%m%dT%H%M%SZ)_enterprise_${PROFILE}_$$"
mkdir -p "$RUN/logs"
cd "$RUN"
printf 'RUNNING\n' > status.txt
trap 'rc=$?; if ((rc)); then printf "FAILED (%s)\n" "$rc" > "$RUN/status.txt"; echo "Stopped; evidence retained: $RUN"; fi' EXIT
{
 echo "UTC start: $(date -u --iso-8601=seconds)"
 echo "Profile: $PROFILE"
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
BENCH="$ROOT/experiments/benchmarks/run_enterprise.py"
FREE_GIB="${MIN_FREE_GIB:-25}"
stage unit_tests "$PYTHON" -m pytest -v "$ROOT/tests/test_regression_pytest.py" "$ROOT"/tests/test_phase1_*.py "$ROOT"/tests/test_phase2_*.py "$ROOT/tests/test_enterprise_model.py"
# Pilot exercises all methods, actual Delta SQL and negative deployment gates before scale-up.
stage pilot "$PYTHON" "$BENCH" --sizes 10000 --faults 10 --trials 1 --catalog in-memory --check-isolation --min-free-gib "$FREE_GIB" --out pilot
if [[ "$PROFILE" != quick ]]; then
 SIZES="100000,1000000"
 [[ "$PROFILE" == large ]] && SIZES="100000,1000000,10000000"
 stage enterprise "$PYTHON" "$BENCH" --sizes "${ENT_SIZES:-$SIZES}" --faults "${ENT_FAULTS:-10,100,500}" --trials "${ENT_TRIALS:-3}" --catalog in-memory --min-free-gib "$FREE_GIB" --out enterprise
fi
# Separate isolated Hive/Derby catalog, same local Spark engine. A pilot, not a cross-platform test.
if [[ "${SKIP_HIVE:-0}" != 1 ]]; then
 stage hive_catalog_pilot "$PYTHON" "$BENCH" --sizes 10000 --faults 10 --trials 1 --catalog hive --check-isolation --min-free-gib "$FREE_GIB" --out hive
else
 echo "Hive pilot explicitly skipped" | tee logs/hive_catalog_skipped.log
fi
printf 'PASS\n' > status.txt
echo "All requested enterprise stages completed. Evidence: $RUN"
