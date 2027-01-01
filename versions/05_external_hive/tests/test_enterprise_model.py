"""Pure-Python workload specification checks; no Spark JVM required."""
import sqlite3
import unittest
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"experiments"/"benchmarks"))
from enterprise_model import (expected, expected_sql, dependencies, entities, score,
                              total_records, check_design, outcome_ok, MUTABLE)


class ModelTests(unittest.TestCase):
    def test_sql_oracle_agrees_with_independent_line_sums(self):
        conn=sqlite3.connect(":memory:")
        conn.create_function("pmod",2,lambda a,b:a%b)
        try:
            for i in range(220):
                for table in MUTABLE:
                    for fault in (False, True):
                        expr=expected_sql(table,fault,20,60)
                        got=conn.execute(f"SELECT {expr} FROM (SELECT ? AS id)",(i,)).fetchone()[0]
                        self.assertEqual(got,expected(i,fault and 20<=i<60)[table])
        finally:
            conn.close()

    def test_branch_dependency_ids_exact(self):
        self.assertEqual(set(dependencies("order_totals",2,4)),
                         {"members:2","members:3",*entities("order_lines",8,16)})
        self.assertEqual(set(dependencies("payment_totals",2,4)),
                         {"members:2","members:3",*entities("payment_lines",6,12)})
        self.assertEqual(set(dependencies("summary",2,4)),
                         {"order_totals:2","order_totals:3","payment_totals:2","payment_totals:3"})

    def test_total_records(self):
        self.assertEqual(total_records(1_000_000),11_000_000)

    def test_boundary_faults(self):
        check_design(1000,500)
        for n,k in [(1000,501),(500,500),(1000,0),(10_000_001,10)]:
            with self.assertRaises(ValueError):
                check_design(n,k)

    def test_fault_propagates_to_all_four_mutable_tables(self):
        for i in (0,1,97,100000):
            before,after=expected(i),expected(i,True)
            self.assertTrue(all(before[t]!=after[t] for t in MUTABLE))

    def test_correctness_gate_does_not_count_naive_rollback_as_oracle_match(self):
        good=dict(cardinality_ok=True,incorrect_rows=0,legitimate_update_preserved=True,oracle_match=True)
        bad=dict(cardinality_ok=True,incorrect_rows=1,legitimate_update_preserved=False,oracle_match=False)
        self.assertTrue(outcome_ok("native_restore","COMPLETED",bad,True))
        self.assertFalse(outcome_ok("native_restore","COMPLETED",good,True))
        self.assertTrue(outcome_ok("full_rebuild","COMPLETED",good,True))
        self.assertTrue(outcome_ok("selective","PASS",good,True))
        self.assertFalse(outcome_ok("selective","PASS",good,False))
        self.assertFalse(outcome_ok("selective","PASS",bad,True))
        self.assertFalse(outcome_ok("selective","PASS",good,True,False))


if __name__=="__main__":
    unittest.main()
