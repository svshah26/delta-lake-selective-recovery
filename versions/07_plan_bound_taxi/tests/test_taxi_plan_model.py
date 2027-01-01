import unittest
from types import SimpleNamespace
from experiments.final.taxi_plan_model import scope_keys,expected_value

def action(write_set, **kwargs):
    return SimpleNamespace(**dict(dict(table_name="fare_calc",rule_id="rule_fare_calc",decision="RECOMPUTE",write_set=write_set),**kwargs))

class ScopeTests(unittest.TestCase):
    def test_unsorted_noncontiguous(self):
        self.assertEqual(scope_keys(action(["fare_calc:90000","fare_calc:3"]), "fare_calc"),[3,90000])
    def test_malformed_scopes(self):
        for bad in ([],["trips:1"],["fare_calc:-1"],["fare_calc:01"],["fare_calc:100001"],["fare_calc:1","fare_calc:1"],["fare_calc:1 OR 1=1"]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                scope_keys(action(bad),"fare_calc")
    def test_wrong_rule_or_decision(self):
        for x in (action(["fare_calc:1"],rule_id="rule_tip_calc"),action(["fare_calc:1"],decision="SAFE_REPLAY")):
            with self.assertRaises(ValueError): scope_keys(x,"fare_calc")
    def test_independent_formulas(self):
        data={"trips":{7:{"fare_cents":1234,"tip_cents":200,"zone":9,"distance_milli":500}},
              "fare_calc":{7:{"value":1254}},"tip_calc":{7:{"value":323}},
              "reconciliation":{7:{"value":1577}},"quality":{7:{"value":2077}}}
        self.assertEqual([expected_value(t,7,data) for t in ["fare_calc","tip_calc","reconciliation","quality","report"]],[1254,323,1577,2077,5231])
