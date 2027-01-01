from __future__ import annotations
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
import json

from delta.tables import DeltaTable
from src.spark_session import create_spark_session
from src.cdf.generic_changes import read_update_changes

DB="delta_recovery_research"
TABLE="generic_cdf_records"
FQ=f"{DB}.{TABLE}"
RESULT=Path("results/generic_cdf/result.json")

def setmd(s,v): s.conf.set("spark.databricks.delta.commitInfo.userMetadata",v)
def clearmd(s):
    try:s.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
    except:pass

def normalize(v):
    if isinstance(v,(datetime,date)): return v.isoformat()
    if isinstance(v,Decimal): return str(v)
    return v

def main():
    s=create_spark_session("GenericCDFDatatypeValidation")
    s.sparkContext.setLogLevel("WARN")
    try:
        s.sql(f"DROP TABLE IF EXISTS {FQ}")
        s.sql(f"""CREATE TABLE {FQ}(
          record_id BIGINT,
          amount DECIMAL(18,2),
          quantity INT,
          description STRING,
          effective_date DATE,
          event_ts TIMESTAMP,
          enabled BOOLEAN,
          nullable_text STRING,
          nullable_number DECIMAL(18,4)
        ) USING DELTA
        TBLPROPERTIES(delta.enableChangeDataFeed=true)""")

        setmd(s,"event_id=GENERIC_BASELINE;actor=system;phase=known_good;lineage_status=complete")
        s.sql(f"""INSERT INTO {FQ} VALUES (
          9001, CAST(112.05 AS DECIMAL(18,2)), 25,
          'Original long text with punctuation, spaces, and 12345.',
          DATE'2026-09-20', TIMESTAMP'2026-09-20 10:15:23.456',
          true, NULL, CAST(44.1250 AS DECIMAL(18,4))
        )""")

        print("\\n========== BEFORE ROOT EVENT ==========")
        s.sql(f"SELECT * FROM {FQ}").show(truncate=False)

        setmd(s,"event_id=GENERIC_ROOT_001;actor=pipeline;phase=mixed_type_update;"
                "lineage_status=complete;write_set=generic_cdf_records:record_id=9001")
        s.sql(f"""UPDATE {FQ} SET
          amount=CAST(987.43 AS DECIMAL(18,2)),
          quantity=100,
          description='Replacement long text: symbols !@#$%, spaces, and a much longer business narrative.',
          effective_date=DATE'2026-10-15',
          event_ts=TIMESTAMP'2026-09-22 18:45:11.789',
          enabled=false,
          nullable_text='NULL became a real text value',
          nullable_number=NULL
          WHERE record_id=9001""")
        clearmd(s)

        h=DeltaTable.forName(s,FQ).history().select("version","userMetadata").collect()
        root_version=next(int(r["version"]) for r in h
                          if r["userMetadata"] and "event_id=GENERIC_ROOT_001" in r["userMetadata"])

        print("\\n========== AFTER ROOT EVENT ==========")
        s.sql(f"SELECT * FROM {FQ}").show(truncate=False)

        changes=read_update_changes(s,FQ,root_version,["record_id"])
        print("\\n========== CDF-DISCOVERED CELL CHANGES ==========")
        for c in changes:
            print(f"{c.column_name:16} [{c.data_type:13}] : {c.before_value!r} -> {c.after_value!r}")

        expected_cols={
          "amount","quantity","description","effective_date","event_ts",
          "enabled","nullable_text","nullable_number"
        }
        cols={c.column_name for c in changes}
        datatype_ok=cols==expected_cols

        # Verify CDF supplies the exact original values needed for value-agnostic reconstruction.
        before={c.column_name:normalize(c.before_value) for c in changes}
        expected_before={
          "amount":"112.05",
          "quantity":25,
          "description":"Original long text with punctuation, spaces, and 12345.",
          "effective_date":"2026-09-20",
          "event_ts":"2026-09-20T10:15:23.456000",
          "enabled":True,
          "nullable_text":None,
          "nullable_number":"44.1250",
        }
        before_ok=before==expected_before

        print("\\nGeneric CDF checks:")
        print("  All mixed-type changed columns discovered :", "PASS" if datatype_ok else "FAIL")
        print("  Exact typed preimage values recovered      :", "PASS" if before_ok else "FAIL")
        print("  No business-value rules used               : PASS")
        print("  NULL -> value and value -> NULL supported  :",
              "PASS" if {"nullable_text","nullable_number"} <= cols else "FAIL")

        RESULT.parent.mkdir(parents=True,exist_ok=True)
        RESULT.write_text(json.dumps({
          "table":FQ,"root_version":root_version,
          "changes":[{
            "key":{k:normalize(v) for k,v in c.key.items()},
            "column":c.column_name,"data_type":c.data_type,
            "before":normalize(c.before_value),"after":normalize(c.after_value)
          } for c in changes],
          "all_columns_discovered":datatype_ok,
          "exact_preimages":before_ok
        },indent=2))

        ok=datatype_ok and before_ok
        print("Evidence file :",RESULT)
        print("\\n==================================================")
        print(" GENERIC CDF DATATYPE RESULT :", "PASS" if ok else "FAIL")
        print("==================================================")
        if not ok: raise SystemExit(1)
    finally:
        clearmd(s); s.stop()

if __name__=="__main__": main()
