#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN="${1:-$(find "$ROOT/runs" -mindepth 1 -maxdepth 1 -type d -name '*_external_*' | sort | tail -1)}"
test -n "$RUN" && test -f "$RUN/status.txt"
# Whitelist structured evidence. Do not include hive-site.xml, Airflow cfg/db,
# raw Delta/parquet data, or unreviewed task logs (may include internal config).
items=(status.txt environment.txt source_manifest.json)
for name in summary.json reference/scheduler_progress.json reference/scheduler_evidence.json reference/airflow_task_states.json reference/final_result.json reference/recovery.json reference/root.json reference/task_evidence; do
 [[ ! -e "$RUN/$name" ]] || items+=("$name")
done
tar -czf "$HOME/delta_external_deployment_results.tar.gz" -C "$RUN" "${items[@]}"
ls -lh "$HOME/delta_external_deployment_results.tar.gz"
