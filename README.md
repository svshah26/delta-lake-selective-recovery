# A Deployment-Aware Causal Framework for Safe and Selective Multi-Table Recovery in Delta Lake

Research artifact for manuscript v0.7, Sanket Shah (Independent Researcher).  
**Release candidate 0.1-rc3 — private review, not yet published.**

This is a research prototype, not production disaster-recovery software. It combines Delta Change Data Feed, supplied record-level lineage, historical conflict checks, explicit abstention, and sequential validated repair. It assumes confirmed root faults and externally established writer isolation. It does not guarantee multi-table atomicity, automatic lineage capture, or safe concurrent-writer recovery.

## Contents

- `versions/`: seven separately retained source snapshots for the experiments, rather than one merged implementation. The last version has plan-bound callbacks.
- `evidence/`: nine groups of recorded server-run evidence, including trial-level JSON/CSV, oracle comparisons, CDF footprints, scheduler task-state records, environment summaries and regression transcripts.
- `tools/verify_evidence.py`: offline consistency checks and numerical aggregation. This reads existing evidence; it does not execute Spark.
- `provenance/`: original archive SHA-256s, changed-file hashes, verification report and packaging notes.
- `SHA256SUMS.txt`: integrity manifest for this distribution.
- `REPRODUCE.md`: commands and mapping to manuscript sections.
- `CITATION.cff`: provisional citation metadata; no DOI exists yet.

## Quick start: inspect evidence without Spark

From this directory on Linux with Python 3:
```bash
sha256sum -c SHA256SUMS.txt
python3 tools/verify_evidence.py
```

The main comparative experiment contains 90 main trials and 10 pilots; a native rollback intentionally fails the clean-state oracle because it loses a legitimate change. The three latest plan-bound taxi runs matched all 600,006 expected rows per run (six tables); 54 recorded checks passed. Neither these runs nor the earlier separate Airflow/Hive runs establish general distributed portability.

## Reproduce actual runs

See [REPRODUCE.md](REPRODUCE.md). Use the matching version directory and an isolated research setup; do not run against production. The public taxi data must be obtained separately. No raw input dataset or live database is included.

## Release status

The original run archives remain private. Environment-only substitutions in the release scripts and anonymization of evidence paths/hosts are documented in `provenance/`. Full Spark execution of the release-adjusted scripts has not been repeated; published evidence corresponds to the original executions. The original research source code and scripts are licensed under Apache-2.0 (see LICENSE). Third-party dependencies retain their respective licenses. The NYC TLC source dataset is not redistributed; obtain it from the official provider. The recorded experimental evidence is supplied for research verification; the software license does not grant rights to third-party data. The author confirmed the software license and the package is intended for private repository review before public publication. No DOI has been assigned.
