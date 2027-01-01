#!/usr/bin/env bash
# Repeat the already validated external deployment twice in fresh namespaces.
# Execute on research-host. No installs, no edits to existing source or Hive data.
set -Eeuo pipefail
ROOT="${1:-$HOME/delta_research_external_deployment}"
ROOT="$(cd "$ROOT" && pwd)"
PY="${DELTA_PYTHON:-$(command -v python)}"
SOURCE="${TAXI_PARQUET:-$HOME/data/yellow_tripdata_2024-01.parquet}"
test -f "$ROOT/run_external_deployment.sh"
test -x "$PY"
test -s "$SOURCE"
export TAXI_PARQUET="$SOURCE"
export DELTA_PYTHON="$PY"
"$PY" - "$SOURCE" <<'PY'
import hashlib,sys
with open(sys.argv[1],"rb") as f:
    digest=hashlib.file_digest(f,"sha256").hexdigest()
expected="c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
if digest!=expected: raise SystemExit("Source SHA-256 differs from the original run. Stop.")
print("Original TLC dataset verified.")
PY
stamp="$(date -u +%Y%m%dT%H%M%SZ)_$$"
EVIDENCE="$HOME/delta_external_repeats_$stamp"
ARCHIVE="$EVIDENCE.tar.gz"
mkdir -m 700 "$EVIDENCE"
mkdir -p "$ROOT/runs"
# Always preserve results, including a failed or interrupted repetition.
finish() {
    rc=$?
    if ((rc)); then printf 'STOPPED (exit %s)\n' "$rc" > "$EVIDENCE/status.txt"; fi
    tar -czf "$ARCHIVE" -C "$EVIDENCE" . || { echo "Packaging failed; evidence retained at $EVIDENCE"; exit 1; }
    echo "Evidence: $ARCHIVE"
}
trap finish EXIT
trap 'exit 130' INT TERM
echo RUNNING > "$EVIDENCE/status.txt"
cd "$ROOT"
for i in 1 2; do
    free_kb="$(df -Pk "$ROOT" | awk 'END {print $4}')"
    ((free_kb >= 25*1024*1024)) || { echo "Need at least 25 GiB free; stopping."; exit 1; }
    # Track the exact new directory without reusing old data.
    before="$(mktemp)"; after="$(mktemp)"
    find "$ROOT/runs" -mindepth 1 -maxdepth 1 -type d -name '*_external_*' | sort > "$before"
    echo "REPETITION $i / 2"
    rc=0
    bash "$ROOT/run_external_deployment.sh" || rc=$?
    find "$ROOT/runs" -mindepth 1 -maxdepth 1 -type d -name '*_external_*' | sort > "$after"
    mapfile -t new_runs < <(comm -13 "$before" "$after")
    rm -f "$before" "$after"
    if ((${#new_runs[@]} != 1)); then
        echo "Cannot uniquely identify new run; no existing run altered."
        exit 1
    fi
    RUN="${new_runs[0]}"
    DEST="$EVIDENCE/repetition_$i"
    mkdir -m 700 "$DEST"
    # Same whitelist as package_external_results.sh. Do not share live configs, passwords,
    # Airflow databases, raw data, or logs. Leave original namespace intact.
    for f in status.txt environment.txt source_manifest.json summary.json        reference/scheduler_progress.json reference/scheduler_evidence.json        reference/airflow_task_states.json reference/final_result.json        reference/recovery.json reference/root.json reference/task_evidence; do
       if [[ -e "$RUN/$f" ]]; then
           mkdir -p "$DEST/$(dirname "$f")"
           cp -a "$RUN/$f" "$DEST/$f"
       fi
    done
    if ((rc)); then echo "Run failed: $RUN. Inspect local logs; evidence archived."; exit "$rc"; fi
    "$PY" - "$DEST" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
s=json.loads((p/"summary.json").read_text())
r=s["runs"][0]
result=r["result"]
scheduler=json.loads((p/"reference/scheduler_evidence.json").read_text())
tasks=scheduler["tasks"]
assert s["status"]=="PASS" and r["dag_state"]=="success"
assert len(r["task_states"])==15 and all(v=="success" for v in r["task_states"].values())
assert len(tasks)==15 and all(t["state"]=="success" and t["try_number"]==1 for t in tasks)
assert result["total_rows"]==600006 and len(result["oracle"])==6
assert all(x["match"] and x["missing"]==0 and x["unexpected"]==0 for x in result["oracle"].values())
assert all(result["checks"].values())
manifest=json.loads((p/"source_manifest.json").read_text())
assert manifest["sha256"]=="c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
print(f"PASS: {result['total_rows']} exact rows; recovery {result['recovery_seconds']:.3f}s; snapshots {result['snapshot_seconds']:.3f}s")
PY
done
echo PASS > "$EVIDENCE/status.txt"
echo "Both new repetitions verified."
