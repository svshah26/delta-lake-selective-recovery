import unittest
from types import SimpleNamespace
from src.recovery.rule_registry import RuleRegistry

class PlanBoundTests(unittest.TestCase):
    def test_registry_explicit_plan_binding(self):
        r=RuleRegistry()
        a=SimpleNamespace(rule_id="r", write_set=("orders:42",))
        calls=[]
        def fn(spark, action): calls.append(action.write_set)
        r.register_plan_bound("r",fn,lambda action: bool(action.write_set))
        r.register_validator("r",lambda spark, action: True)
        self.assertTrue(r.is_plan_bound("r"))
        r.validate_scope(a)
        r.get("r")(None,a)
        self.assertEqual(calls,[("orders:42",)])
    def test_invalid_scope_rejected(self):
        r=RuleRegistry()
        r.register_plan_bound("r",lambda spark, action: None,lambda action: False)
        with self.assertRaisesRegex(ValueError,"ABSTAIN"):
            r.validate_scope(SimpleNamespace(rule_id="r"))
    def test_legacy_replacement_clears_binding_and_validator(self):
        r=RuleRegistry()
        r.register_plan_bound("r",lambda spark, action: None,lambda action: True)
        r.register_validator("r",lambda spark, action: True)
        r.register("r",lambda spark: None)
        self.assertFalse(r.is_plan_bound("r"))
        self.assertFalse(r.contains_validator("r"))
        r.validate_scope(SimpleNamespace(rule_id="r"))

if __name__=="__main__":
    unittest.main()
