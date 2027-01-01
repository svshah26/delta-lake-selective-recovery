#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN="${1:-$(find "$ROOT/runs" -mindepth 1 -maxdepth 1 -type d -name '*_phase5_*' | sort | tail -1)}"
test -n "$RUN" && test -f "$RUN/status.txt"
# Preserve logs, JSON evidence and source manifest; omit raw data, JVM metastore and
# Airflow configuration/SQLite (may contain local secrets). Exported task states remain.
tar --exclude='*/warehouse' --exclude='*/metastore' --exclude='*/seed' --exclude='*/late_file' \
    --exclude='*/airflow' --exclude='*/derby.log' -czf "$HOME/delta_final_results.tar.gz" -C "$RUN" .
ls -lh "$HOME/delta_final_results.tar.gz"
