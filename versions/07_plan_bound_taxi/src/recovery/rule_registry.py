from typing import Callable, Dict

class RuleRegistry:
    """Trusted mapping from rule identifiers to application functions. Never eval metadata strings."""
    def __init__(self):
        self._rules: Dict[str, Callable] = {}
        self._validators: Dict[str, Callable] = {}
        self._scope_validators: Dict[str, Callable] = {}

    def register(self, rule_id: str, fn: Callable) -> None:
        if not rule_id or not callable(fn):
            raise ValueError("Invalid recovery rule")

        # A replaced rule must have its validator registered again.
        self._validators.pop(rule_id, None)
        self._scope_validators.pop(rule_id, None)
        self._rules[rule_id] = fn

    def register_plan_bound(self, rule_id: str, fn: Callable, scope_validator: Callable) -> None:
        """Register a trusted (spark, action) rule with a pure scope precheck."""
        if not callable(scope_validator):
            raise ValueError("Scope validator must be callable")
        self.register(rule_id, fn)
        self._scope_validators[rule_id] = scope_validator

    def is_plan_bound(self, rule_id: str) -> bool:
        return rule_id in self._scope_validators

    def validate_scope(self, action) -> None:
        if self.is_plan_bound(action.rule_id):
            if self._scope_validators[action.rule_id](action) is not True:
                raise ValueError("ABSTAIN: Invalid plan-bound scope")

    def register_validator(
        self,
        rule_id: str,
        validator: Callable,
    ) -> None:
        if rule_id not in self._rules:
            raise KeyError(f"Unregistered rule: {rule_id}")

        if not callable(validator):
            raise ValueError("Validator must be callable")

        if validator is self._rules[rule_id]:
            raise ValueError(
                "Validator must differ from recomputation function"
            )

        self._validators[rule_id] = validator

    def contains_validator(self, rule_id: str) -> bool:
        return rule_id in self._validators

    def get_validator(self, rule_id: str) -> Callable:
        if rule_id not in self._validators:
            raise KeyError(
                f"Missing independent validator: {rule_id}"
            )

        return self._validators[rule_id]

    def contains(self, rule_id: str) -> bool:
        """Return whether a trusted rule is registered without executing it."""
        return rule_id in self._rules

    def ids(self) -> tuple[str, ...]:
        """Return registered trusted rule identifiers without exposing callables."""
        return tuple(sorted(self._rules))

    def get(self, rule_id: str) -> Callable:
        if rule_id not in self._rules: raise KeyError(f"Unregistered recovery rule: {rule_id}")
        return self._rules[rule_id]
