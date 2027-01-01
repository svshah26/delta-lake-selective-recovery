# Plan-driven recovery validation (targeted reviewer-response experiment)

Run once on research-host with the existing Python 3.12 / Spark 4.1.1 / Delta 4.3.1 environment:
```bash
bash run_plan_driven_validation.sh
```

The runner uses the existing venv without installing packages, copies no Hive credentials,
sets a fresh local Spark configuration and in-memory catalog, and writes uniquely named
synthetic Delta tables beneath a fresh run warehouse. Airflow, external Hive, and prior
experiment results are not modified. If dependencies differ, set DELTA_PYTHON to the
absolute Python executable of the intended venv. Do not run against production data.

## Design

All four cases contain 5,000 records per table in four Delta tables. Cases 1–3 inject
10, 100, and 500 independently sampled noncontiguous root IDs, respectively, with
different deterministic seeds. Dependent outputs use distinct primary keys and
a multi-input summary. Legitimate post-fault changes on two unaffected records must
survive. Case 4 repeats a 100-ID fault with incomplete payment lineage: no mutation
or callback may occur. Fixed seeds make these demonstrations repeatable, not a
statistical estimate across random fault sets.

In the new plan-bound API, callable registration is explicit and checked before
mutation. Existing one-argument trusted callbacks are retained for compatibility.
The new callbacks receive an actual action and derive the affected identifiers
from its write set. They receive no injected ID list, fault size, seed, or retained
clean snapshot. The independent final oracle calculates the entire expected data
state from clean formulas and known valid transactions, after recovery; callback
validators calculate output from current upstream data. The experiment tests
one-to-one synthetic record mappings and accurate supplied metadata; it does not
prove automatic lineage capture, arbitrary mapping correctness, atomic multi-table
recovery, or safety under concurrent writers.

## Evidence

The script saves the unit test transcript, all scenario JSON, execution logs and
any generated recovery reports under runs/<unique-id>/evidence. An archive is
created in the user's home directory, even if a test fails. The warehouse is
excluded. Return the archive for review. PASS is required for all checks in all
four cases; no failed cases may be silently dropped. No manuscript performance
or correctness claim should be updated until the actual Spark results are reviewed.

Local preparation: Python source syntax and shell syntax verified; three pure-Python
registry unit tests passed. Actual Spark/Delta validation and full regression suite
have not been run in the preparation environment (Spark not installed there).
