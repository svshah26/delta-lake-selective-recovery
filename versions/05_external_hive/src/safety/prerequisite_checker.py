from __future__ import annotations

def cdf_enabled(spark,target) -> bool:
    try:
        if target.kind=="table": rows=spark.sql(f"SHOW TBLPROPERTIES {target.identifier} ('delta.enableChangeDataFeed')").collect()
        else:
            escaped=target.identifier.replace("'","''")
            detail=spark.sql(f"DESCRIBE DETAIL delta.`{escaped}`").first()
            props=(detail["properties"] or {}) if detail else {}
            return str(props.get("delta.enableChangeDataFeed","false")).lower()=="true"
        return any(str(r.asDict().get("value","")).lower()=="true" for r in rows)
    except Exception: return False
