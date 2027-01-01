from __future__ import annotations

from datetime import datetime
from pathlib import Path
import json


def _value(value):
    if value is None:
        return "NULL"
    return str(value)


def _line(label, value, width=28):
    return f"{label:<{width}}: {_value(value)}"


def _human_report(payload, json_filename):
    lines = []

    lines.extend([
        "=" * 88,
        "DELTA SELECTIVE RECOVERY FRAMEWORK",
        "HUMAN-READABLE EVIDENCE REPORT",
        "=" * 88,
        "",
        "1. RUN INFORMATION",
        "-" * 88,
        _line("Run ID", payload.get("run_id")),
        _line("Final Status", payload.get("status")),
        _line("Scope Type", str(payload.get("scope_type", "")).upper()),
        _line("Tables Discovered", len(payload.get("tables_discovered", []))),
        _line("Machine-Readable Evidence", json_filename),
        "",
    ])

    lines.extend([
        "2. TABLES IN RECOVERY SCOPE",
        "-" * 88,
    ])

    tables = payload.get("tables_discovered", [])
    if tables:
        for i, table in enumerate(tables, 1):
            lines.append(f"  {i}. {table}")
    else:
        lines.append("  None")

    lines.append("")

    candidates = payload.get("candidate_events", [])
    confirmed = {
        (x.get("table"), x.get("version"))
        for x in payload.get("confirmed_roots", [])
    }

    lines.extend([
        "3. CANDIDATE EVENT DISCOVERY",
        "-" * 88,
        _line("Candidate Events Found", len(candidates)),
    ])

    if candidates:
        for i, event in enumerate(candidates, 1):
            is_confirmed = (
                event.get("table"),
                event.get("version"),
            ) in confirmed

            lines.extend([
                "",
                f"  Candidate {i}",
                f"  {'-' * 50}",
                _line("  Table", event.get("table")),
                _line("  Delta Version", event.get("version")),
                _line("  Operation", event.get("operation")),
                _line("  Event Timestamp", event.get("timestamp")),
                _line("  Distance From Input", f"{event.get('distance_seconds')} seconds"),
                _line("  Human Confirmed Root", "YES" if is_confirmed else "NO"),
            ])
    else:
        lines.append("  No candidate events discovered.")

    lines.append("")

    previews = payload.get("details", {}).get("preview", [])

    lines.extend([
        "4. CHANGE DISCOVERY SUMMARY",
        "-" * 88,
    ])

    if not previews:
        lines.append("  No recoverable change preview available.")
    else:
        for i, preview in enumerate(previews, 1):
            lines.extend([
                _line("Table", preview.get("table")),
            ])

            if preview.get("reason"):
                lines.append(_line("Decision", "ABSTAIN"))
                lines.append(_line("Reason", preview.get("reason")))
                lines.append("")
                continue

            lines.extend([
                _line("Root Delta Version", preview.get("version")),
                _line("Changed Records", preview.get("changed_records")),
                _line("Changed Columns", preview.get("changed_columns")),
                _line("Changed Cells", preview.get("changed_cells")),
                "",
            ])

            changes = preview.get("changes", [])
            grouped = {}

            for change in changes:
                key = tuple(change.get("key", []))
                grouped.setdefault(key, []).append(change)

            for record_no, (key, record_changes) in enumerate(grouped.items(), 1):
                key_display = " | ".join(str(x) for x in key)

                lines.extend([
                    f"  RECORD {record_no}",
                    f"  Key: {key_display}",
                    f"  {'-' * 82}",
                    f"  {'COLUMN':<28} {'BEFORE':<22} {'CURRENT':<22} {'PROPOSED':<22}",
                    f"  {'-' * 28} {'-' * 22} {'-' * 22} {'-' * 22}",
                ])

                for change in record_changes:
                    column = str(change.get("column"))
                    before = _value(change.get("before"))
                    current = _value(change.get("current_bad"))

                    lines.append(
                        f"  {column:<28} "
                        f"{before:<22} "
                        f"{current:<22} "
                        f"{before:<22}"
                    )

                lines.append("")

    abstained = payload.get("abstained_tables", [])
    recovered = payload.get("recovered_tables", [])
    status = payload.get("status")

    lines.extend([
        "5. SAFETY AND EXECUTION STATUS",
        "-" * 88,
        _line("Abstained Tables", len(abstained)),
        _line("Recovered Tables", len(recovered)),
    ])

    if status == "PREVIEW":
        lines.extend([
            _line("Execution Mode", "DRY RUN / PREVIEW"),
            _line("Recovery Applied", "NO"),
            _line("Data Mutation By Framework", "NO"),
        ])
    elif status == "NOT_APPLIED":
        lines.extend([
            _line("Execution Mode", "HUMAN REVIEW"),
            _line("Recovery Applied", "NO"),
            _line("Operator Approval", "NOT GRANTED"),
        ])
    elif status == "ABSTAIN":
        lines.extend([
            _line("Execution Mode", "SAFETY ABSTENTION"),
            _line("Recovery Applied", "NO"),
        ])
    else:
        lines.extend([
            _line("Execution Mode", "RECOVERY EXECUTION"),
            _line("Recovery Applied", "YES" if recovered else "NO"),
        ])

    if abstained:
        lines.append("")
        lines.append("  Abstained:")
        for table in abstained:
            lines.append(f"    - {table}")

    if recovered:
        lines.append("")
        lines.append("  Recovered:")
        for table in recovered:
            lines.append(f"    - {table}")

    failures = payload.get("details", {}).get("validation_failures", [])

    lines.extend([
        "",
        "6. VALIDATION",
        "-" * 88,
    ])

    if status == "PREVIEW":
        lines.append("Recovery validation was not executed because this was a dry-run preview.")
    elif status == "NOT_APPLIED":
        lines.append("Recovery validation was not executed because recovery was not approved.")
    elif status == "ABSTAIN":
        lines.append("Recovery validation was not executed because the framework abstained.")
    elif failures:
        lines.append(_line("Validation Result", "FAIL"))
        lines.append(_line("Validation Failures", len(failures)))
        for failure in failures:
            lines.append(f"  - {failure}")
    else:
        lines.append(_line("Validation Result", "PASS"))

    lines.extend([
        "",
        "7. FINAL FRAMEWORK RESULT",
        "-" * 88,
        f"  >>> {status} <<<",
        "",
        "=" * 88,
        "INTERPRETATION",
        "=" * 88,
    ])

    if status == "PREVIEW":
        lines.append(
            "The framework discovered and analyzed the candidate fault and produced a "
            "recovery preview. No recovery changes were applied."
        )
    elif status == "PASS":
        lines.append(
            "The approved selective recovery completed and the framework validation "
            "reported no remaining restoration mismatches."
        )
    elif status == "ABSTAIN":
        lines.append(
            "The framework did not have sufficient supported evidence to perform a "
            "safe recovery and therefore abstained."
        )
    elif status == "NOT_APPLIED":
        lines.append(
            "A recovery plan was available, but execution was not approved by the operator."
        )
    else:
        lines.append(
            "Review the validation and recovery details above before taking further action."
        )

    lines.extend([
        "",
        "NOTE",
        "-" * 88,
        "Candidate discovery identifies plausible data-changing events near the supplied time.",
        "Human confirmation establishes the recovery root; timestamp proximity alone does not",
        "prove that an event is semantically faulty.",
        "",
        "=" * 88,
    ])

    return "\n".join(lines)


def write_report(run_id, payload, outdir="experiment_outputs"):
    output_dir = Path(outdir)
    output_dir.mkdir(parents=True, exist_ok=True)

    stem = f"recovery_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{run_id[:8]}"

    json_path = output_dir / f"{stem}.json"
    txt_path = output_dir / f"{stem}.txt"

    json_path.write_text(
        json.dumps(payload, indent=2, default=str),
        encoding="utf-8",
    )

    txt_path.write_text(
        _human_report(payload, json_path.name),
        encoding="utf-8",
    )

    return str(txt_path)
