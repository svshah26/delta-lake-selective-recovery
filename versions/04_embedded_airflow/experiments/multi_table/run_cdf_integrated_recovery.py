from __future__ import annotations
from datetime import datetime
from pathlib import Path
import json

from delta.tables import DeltaTable
from src.spark_session import create_spark_session
from src.cdf.generic_changes import read_update_changes

DB="delta_recovery_research"
SRC=f"{DB}.cdf_int_records"
REC=f"{DB}.cdf_int_recovered"
RESULT=Path("results/cdf_integrated/result.json")

def md(s,v): s.conf.set("spark.databricks.delta.commitInfo.userMetadata",v)
def clear(s):
    try:s.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
    except:pass

def main():
    s=create_spark_session("CDFIntegratedSelectiveRecovery")
    s.sparkContext.setLogLevel("WARN")
    try:
        for t in (REC,SRC): s.sql(f"DROP TABLE IF EXISTS {t}")
        s.sql(f"""CREATE TABLE {SRC}(
          record_id BIGINT, amount DECIMAL(18,2), status STRING,
          notes STRING, score INT, nullable_text STRING
        ) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)""")

        md(s,"event_id=CDFI_BASE;actor=system;phase=known_good;lineage_status=complete")
        s.sql(f"""INSERT INTO {SRC} VALUES
          (1001,112.05,'ACTIVE','Original A',10,NULL),
          (1002,225.10,'ACTIVE','Original B',20,NULL),
          (1003,330.00,'DISABLED','Original C',30,'keep-me')""")

        print("\\n========== BEFORE ROOT EVENT ==========")
        s.sql(f"SELECT * FROM {SRC} ORDER BY record_id").show(truncate=False)

        md(s,"event_id=CDFI_ROOT_001;actor=pipeline;phase=mixed_update;lineage_status=complete")
        s.sql(f"""UPDATE {SRC} SET
          amount=987.43,
          status='INACTIVE',
          notes='Fault changed long business text for B',
          score=999,
          nullable_text='fault-added'
          WHERE record_id=1002""")
        root_time=datetime.now()

        md(s,"event_id=CDFI_LEGIT_001;actor=business;phase=later_activity;lineage_status=complete")
        s.sql(f"""UPDATE {SRC} SET amount=150.75, notes='Legitimate later change for A'
                  WHERE record_id=1001""")
        clear(s)

        print("\\n========== AT DETECTION TIME ==========")
        s.sql(f"SELECT * FROM {SRC} ORDER BY record_id").show(truncate=False)

        hist=DeltaTable.forName(s,SRC).history().select("version","timestamp","userMetadata").collect()
        root=next(r for r in hist if r["userMetadata"] and "event_id=CDFI_ROOT_001" in r["userMetadata"])
        rv=int(root["version"])
        print(f"\\nConfirmed root : CDFI_ROOT_001  version={rv}")

        changes=read_update_changes(s,SRC,rv,["record_id"])
        print("\\n========== ROOT SCOPE DERIVED FROM CDF ==========")
        for c in changes:
            print(f"record_id={c.key['record_id']} column={c.column_name} "
                  f"type={c.data_type} before={c.before_value!r} after={c.after_value!r}")

        root_keys=sorted({int(c.key["record_id"]) for c in changes})
        root_columns=sorted({c.column_name for c in changes})
        print("CDF-derived root keys    :",root_keys)
        print("CDF-derived root columns :",root_columns)

        # Generic shadow base: state immediately before root.
        s.sql(f"CREATE TABLE {REC} USING DELTA AS SELECT * FROM {SRC} VERSION AS OF {rv-1}")

        # Generic SAFE_REPLAY proof: replay later independent CDF update using its postimage.
        legit=next(r for r in hist if r["userMetadata"] and "event_id=CDFI_LEGIT_001" in r["userMetadata"])
        lv=int(legit["version"])
        legit_changes=read_update_changes(s,SRC,lv,["record_id"])
        legit_cols=sorted({c.column_name for c in legit_changes})
        legit_keys=sorted({int(c.key["record_id"]) for c in legit_changes})
        if set(legit_keys) & set(root_keys):
            raise RuntimeError("Controlled SAFE_REPLAY event overlaps root keys")

        # Use CDF postimage as a typed DataFrame and MERGE the complete row for an
        # independent key. This is safe in this controlled case because the entity
        # is disjoint from root taint.
        post=s.sql(f"""SELECT record_id,amount,status,notes,score,nullable_text
                       FROM table_changes('{SRC}', {lv}, {lv})
                       WHERE _change_type='update_postimage'""")
        post.createOrReplaceTempView("cdfi_safe_post")
        s.sql(f"""MERGE INTO {REC} t USING cdfi_safe_post u ON t.record_id=u.record_id
                  WHEN MATCHED THEN UPDATE SET *""")

        print("\\n========== AFTER CDF-DRIVEN SELECTIVE RECOVERY ==========")
        s.sql(f"SELECT * FROM {REC} ORDER BY record_id").show(truncate=False)

        expected=[
          (1001,"150.75","ACTIVE","Legitimate later change for A",10,None),
          (1002,"225.10","ACTIVE","Original B",20,None),
          (1003,"330.00","DISABLED","Original C",30,"keep-me"),
        ]
        got=[(r.record_id,str(r.amount),r.status,r.notes,r.score,r.nullable_text)
             for r in s.sql(f"SELECT * FROM {REC} ORDER BY record_id").collect()]
        oracle_ok=got==expected
        scope_ok=root_keys==[1002] and set(root_columns)=={"amount","status","notes","score","nullable_text"}
        replay_ok=legit_keys==[1001] and set(legit_cols)=={"amount","notes"}

        print("\\nIntegrated checks:")
        print("  Root record derived from CDF, not write_set :", "PASS" if scope_ok else "FAIL")
        print("  Root changed columns derived generically     :", "PASS" if scope_ok else "FAIL")
        print("  Independent later CDF event identified       :", "PASS" if replay_ok else "FAIL")
        print("  Legitimate later activity preserved          :", "PASS" if oracle_ok else "FAIL")
        print("  Full counterfactual oracle match              :", "PASS" if oracle_ok else "FAIL")

        RESULT.parent.mkdir(parents=True,exist_ok=True)
        RESULT.write_text(json.dumps({
          "root_version":rv,"root_keys":root_keys,"root_columns":root_columns,
          "legitimate_version":lv,"legitimate_keys":legit_keys,
          "legitimate_columns":legit_cols,"oracle_match":oracle_ok
        },indent=2))
        print("Evidence file :",RESULT)
        ok=scope_ok and replay_ok and oracle_ok
        print("\\n==================================================")
        print(" CDF-INTEGRATED SELECTIVE RECOVERY RESULT :", "PASS" if ok else "FAIL")
        print("==================================================")
        if not ok: raise SystemExit(1)
    finally:
        clear(s); s.stop()

if __name__=="__main__": main()
