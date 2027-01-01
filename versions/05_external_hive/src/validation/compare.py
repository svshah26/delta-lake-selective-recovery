from typing import Sequence, Dict, Any
from pyspark.sql import DataFrame

def exact_row_match(actual: DataFrame, expected: DataFrame, key_columns: Sequence[str]) -> Dict[str, Any]:
    a = actual.orderBy(*key_columns)
    e = expected.orderBy(*key_columns)
    diff = a.exceptAll(e).count() + e.exceptAll(a).count()
    return {"match": diff == 0, "difference_count": diff, "actual_count": a.count(), "expected_count": e.count()}
