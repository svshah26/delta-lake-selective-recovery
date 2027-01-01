from __future__ import annotations
from datetime import datetime
from pathlib import Path
import json


def write_causal_report(run_id: str, payload: dict, outdir="experiment_outputs") -> str:
    out = Path(outdir); out.mkdir(parents=True, exist_ok=True)
    stem = f"causal_recovery_{datetime.now():%Y%m%d_%H%M%S}_{run_id[:8]}"
    jp, tp = out / f"{stem}.json", out / f"{stem}.txt"
    jp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    lines = ["="*92, "DELTA CAUSAL SELECTIVE RECOVERY — EVIDENCE REPORT", "="*92,
             f"Run ID              : {run_id}", f"Final Status        : {payload.get('status')}",
             f"Database            : {payload.get('database')}", f"Confirmed Root      : {payload.get('root_event_id')}",
             f"Root Table / Version: {payload.get('root_table')} / {payload.get('root_version')}",
             f"Dry Run             : {payload.get('dry_run')}", "", "CAUSAL ACTION PLAN", "-"*92]
    for a in payload.get("actions", []):
        lines.append(f"{a['event_id']:<24} {a['table_name']:<20} {a['decision']:<12} rule={a.get('rule_id')}")
        lines.append(f"  reason: {a.get('reason')}")
    lines += ["", "EXECUTION", "-"*92,
              f"Execution Ready     : {payload.get('execution_ready')}",
              f"Operator Approved   : {payload.get('approved')}",
              f"Executed Events     : {payload.get('executed_events', [])}",
              f"Preserved Events    : {payload.get('preserved_events', [])}",
              f"Validation Failures : {payload.get('validation_failures', [])}",
              f"Error               : {payload.get('error')}",
              f"Timings (seconds)   : {payload.get('timings_seconds', {})}", "", "SAFETY NOTE", "-"*92,
              "Timestamp proximity discovers candidates; operator confirmation establishes the root.",
              "Recovery commits remain auditable and are tagged actor=recovery.",
              "RECOMPUTE executes only trusted RuleRegistry callables.",
              "Multi-table writes are fail-fast but are not globally atomic across Delta tables.", "="*92]
    tp.write_text("\n".join(lines)+"\n", encoding="utf-8")
    return str(tp)
