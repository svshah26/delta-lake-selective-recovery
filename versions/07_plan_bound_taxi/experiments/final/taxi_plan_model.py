"""Pure scope/validation logic; independent of Spark, injected IDs, and clean seed."""
import re
from experiments.final.model import DERIVED, DEPS

MAX_DOMAIN_ID=100000
MAX_ACTION_KEYS=1000

def scope_keys(action, table):
    if table not in DERIVED or action.table_name!=table or action.rule_id!="rule_"+table:
        raise ValueError("ABSTAIN: Wrong planned action target or rule")
    if action.decision!="RECOMPUTE" or not action.write_set:
        raise ValueError("ABSTAIN: Missing executable planned write set")
    ids=[]
    for entity in action.write_set:
        match=re.fullmatch(re.escape(table)+r":(0|[1-9][0-9]*)",entity)
        if not match:
            raise ValueError("ABSTAIN: Invalid planned output identity")
        key=int(match.group(1))
        if key>MAX_DOMAIN_ID:
            raise ValueError("ABSTAIN: Planned key outside declared domain")
        ids.append(key)
    if len(ids)>MAX_ACTION_KEYS or len(set(ids))!=len(ids):
        raise ValueError("ABSTAIN: Duplicate or oversized planned scope")
    return sorted(ids)

def expected_value(table, key, inputs):
    # Calculation independent of MERGE SQL; current upstream records only.
    if table=="fare_calc":
        x=inputs["trips"][key]; return x["fare_cents"]+(x["zone"]%7)*10
    if table=="tip_calc":
        x=inputs["trips"][key]; return x["tip_cents"]+x["fare_cents"]//10
    if table=="reconciliation":
        return inputs["fare_calc"][key]["value"]+inputs["tip_calc"][key]["value"]
    if table=="quality":
        return inputs["reconciliation"][key]["value"]+inputs["trips"][key]["distance_milli"]
    if table=="report":
        return 2*inputs["reconciliation"][key]["value"]+inputs["quality"][key]["value"]
    raise ValueError("Unknown table")
