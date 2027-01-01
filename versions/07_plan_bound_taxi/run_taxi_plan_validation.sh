#!/usr/bin/env bash
# Final targeted public-data experiment. No new software installation.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${DELTA_PYTHON:-$(command -v python)}"
SOURCE="${TAXI_PARQUET:-$HOME/data/yellow_tripdata_2024-01.parquet}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)_$$"
RUN="$ROOT/runs/$STAMP"
EVIDENCE="$RUN/evidence"
ARCHIVE="$HOME/delta_taxi_plan_results_$STAMP.tar.gz"
mkdir -p "$EVIDENCE" "$RUN/spark-conf"
finish() {
    rc=$?
    trap - EXIT
    printf 'exit_code=%s\n' "$rc" > "$EVIDENCE/status.txt"
    # Only evidence, not warehouses, temporary configuration or raw/seed data.
    for i in 1 2 3; do
        if [[ -d "$RUN/trial_$i/experiment_outputs" ]]; then
            mkdir -p "$EVIDENCE/trial_$i"
            cp -r "$RUN/trial_$i/experiment_outputs" "$EVIDENCE/trial_$i/"
        fi
    done
    tar -czf "$ARCHIVE" -C "$RUN" evidence
    echo "Evidence archive: $ARCHIVE"
    exit "$rc"
}
trap finish EXIT
trap 'exit 130' INT TERM
test -x "$PY" || { echo "Python executable missing: $PY"; exit 2; }
test -s "$SOURCE" || { echo "Taxi source missing: $SOURCE. Set TAXI_PARQUET to its existing location."; exit 2; }
SOURCE="$(realpath "$SOURCE")"
unset PYTHONPATH SPARK_CONF_DIR SPARK_DIST_CLASSPATH CLASSPATH PYSPARK_SUBMIT_ARGS PYSPARK_GATEWAY_PORT PYSPARK_GATEWAY_SECRET
export SPARK_HOME="$("$PY" -c 'import pyspark,pathlib; print(pathlib.Path(pyspark.__file__).parent)')"
export SPARK_CONF_DIR="$RUN/spark-conf"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$PY" PYTHONPATH="$ROOT" PYTHONDONTWRITEBYTECODE=1 TZ=UTC
export PYSPARK_SUBMIT_ARGS="--driver-memory 6g pyspark-shell"
cd "$RUN"
{
    "$PY" --version
    "$PY" -c 'import pyspark,delta,pytest,yaml; from importlib.metadata import version; print("Spark",pyspark.__version__,"Delta",version("delta-spark")); assert pyspark.__version__=="4.1.1" and version("delta-spark")=="4.3.1"'
    java -version
    df -hT "$RUN"
    free -h
    lscpu | grep -E 'Model name|^CPU\(s\):'
} 2>&1 | tee "$EVIDENCE/environment.log"
"$PY" - "$SOURCE" "$EVIDENCE/source_manifest.json" <<'PY'
import hashlib,json,sys
from pathlib import Path
p=Path(sys.argv[1])
with p.open("rb") as f: digest=hashlib.file_digest(f,"sha256").hexdigest()
expected="c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
data={"filename":p.name,"size_bytes":p.stat().st_size,"sha256":digest,"previous_experiment_sha256":expected,
      "match":digest==expected,"source":"NYC TLC January 2024 Yellow Taxi public parquet",
      "official_page":"https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"}
Path(sys.argv[2]).write_text(json.dumps(data,indent=2))
if digest!=expected: raise SystemExit("STOP: Taxi parquet differs from the earlier experiments.")
print("Original taxi source verified.")
PY
"$PY" -m pytest -p no:cacheprovider -v "$ROOT/tests/test_regression_pytest.py" "$ROOT"/tests/test_phase1_*.py "$ROOT"/tests/test_phase2_*.py "$ROOT/tests/test_enterprise_model.py" "$ROOT/tests/test_advanced_graph.py" "$ROOT/tests/test_final_model.py" "$ROOT"/tests/test_plan_bound_*.py "$ROOT/tests/test_taxi_plan_model.py" 2>&1 | tee "$EVIDENCE/tests.log"
status=0
for i in 1 2 3; do
    free_kb="$(df -Pk "$RUN" | awk 'END {print $4}')"
    ((free_kb >= 25*1024*1024)) || { echo "At least 25 GiB free required."; exit 1; }
    WORK="$RUN/trial_$i"
    OUT="$EVIDENCE/trial_$i"
    mkdir -p "$WORK" "$OUT"
    SEED=$((20270110+i))
    echo "===== NYC Taxi run $i/3; seed=$SEED ====="
    if ! (cd "$WORK"; "$PY" "$ROOT/experiments/final/run_taxi_plan_validation.py" --source "$SOURCE" --seed "$SEED" --work "$WORK" --evidence "$OUT") 2>&1 | tee "$OUT/run.log"; then
        status=1
        echo "Trial $i failed; evidence retained. Continuing other isolated trials."
    fi
done
"$PY" - "$EVIDENCE" <<'PY'
import json,sys,statistics
from pathlib import Path
p=Path(sys.argv[1]); trials=[]
for i in range(1,4):
    f=p/f"trial_{i}"/"scenario.json"
    if f.is_file():
        r=json.loads(f.read_text())
        trials.append({"trial":i,"seed":r["seed"],"result":r.get("result","INCOMPLETE"),
                       "recovery_seconds":r.get("recovery_seconds"),"checks":r.get("checks",{})})
    else: trials.append({"trial":i,"result":"MISSING"})
good=all(r["result"]=="PASS" and r.get("checks") and all(r["checks"].values()) for r in trials)
summary={"status":"PASS" if good else "FAIL","trials":trials,"successful_runs":sum(r["result"]=="PASS" for r in trials)}
if good:
    ms=[r["recovery_seconds"] for r in trials]
    summary.update(mean_seconds=statistics.mean(ms),median_seconds=statistics.median(ms),sample_sd_seconds=statistics.stdev(ms))
(p/"summary.json").write_text(json.dumps(summary,indent=2))
print(json.dumps(summary,indent=2))
sys.exit(0 if good else 1)
PY
exit "$status"
