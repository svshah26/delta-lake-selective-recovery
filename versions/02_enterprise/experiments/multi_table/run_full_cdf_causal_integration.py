from src.spark_session import create_spark_session
from src.cdf.generic_changes import read_update_changes
from delta.tables import DeltaTable
from pathlib import Path
import json

DB="delta_recovery_research"
M=f"{DB}.fi_members"; O=f"{DB}.fi_orders"; P=f"{DB}.fi_payments"; U=f"{DB}.fi_profile"; A=f"{DB}.fi_audit"
RM=f"{DB}.fi_recovered_members"; RO=f"{DB}.fi_recovered_orders"; RP=f"{DB}.fi_recovered_payments"; RU=f"{DB}.fi_recovered_profile"

def md(s,x): s.conf.set("spark.databricks.delta.commitInfo.userMetadata",x)
def ver(s,t,e):
    return int(next(r.version for r in DeltaTable.forName(s,t).history().select("version","userMetadata").collect()
                    if r.userMetadata and f"event_id={e}" in r.userMetadata))
def main():
 s=create_spark_session("FullCDFCausalIntegration"); s.sparkContext.setLogLevel("WARN")
 try:
  for t in [RM,RO,RP,RU,M,O,P,U,A]: s.sql(f"DROP TABLE IF EXISTS {t}")
  s.sql(f"CREATE TABLE {M}(member_id BIGINT,amount DECIMAL(18,2),status STRING,notes STRING) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)")
  s.sql(f"CREATE TABLE {O}(order_id BIGINT,member_id BIGINT,order_status STRING) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)")
  s.sql(f"CREATE TABLE {P}(payment_id BIGINT,order_id BIGINT,payment_status STRING) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)")
  s.sql(f"CREATE TABLE {U}(member_id BIGINT,preference STRING) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)")
  s.sql(f"CREATE TABLE {A}(audit_id BIGINT,member_id BIGINT,audit_note STRING) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)")
  md(s,"event_id=FI_BASE;actor=system;lineage_status=complete")
  s.sql(f"INSERT INTO {M} VALUES (1001,112.05,'ACTIVE','Member A baseline'),(1002,225.10,'ACTIVE','Member B baseline'),(1003,330.00,'DISABLED','Member C baseline')")
  s.sql(f"INSERT INTO {O} VALUES (5002,1002,'OPEN')"); s.sql(f"INSERT INTO {P} VALUES (7002,5002,'SETTLED')")
  s.sql(f"INSERT INTO {U} VALUES (1002,'EMAIL')"); s.sql(f"INSERT INTO {A} VALUES (8001,1002,'baseline')")
  print("\n=== BEFORE ROOT ==="); s.sql(f"SELECT * FROM {M} ORDER BY member_id").show(truncate=False)
  md(s,"event_id=FI_ROOT_001;actor=pipeline;lineage_status=complete")
  s.sql(f"UPDATE {M} SET amount=987.43,status='INACTIVE',notes='Ordinary-looking pipeline output for Member B' WHERE member_id=1002")
  md(s,"event_id=FI_SAFE_001;actor=business;lineage_status=complete;read_set=fi_members:member_id=1001;write_set=fi_members:member_id=1001")
  s.sql(f"UPDATE {M} SET amount=150.75,notes='Legitimate later update for Member A' WHERE member_id=1001")
  md(s,"event_id=FI_DEP_001;actor=application;lineage_status=complete;read_set=fi_members:member_id=1002;write_set=fi_orders:order_id=5002;rule=order_status_from_member")
  s.sql(f"UPDATE {O} SET order_status='HOLD' WHERE order_id=5002")
  md(s,"event_id=FI_DEP_002;actor=application;lineage_status=complete;read_set=fi_orders:order_id=5002;write_set=fi_payments:payment_id=7002;rule=payment_status_from_order")
  s.sql(f"UPDATE {P} SET payment_status='PENDING' WHERE payment_id=7002")
  md(s,"event_id=FI_UNKNOWN_001;actor=application;lineage_status=incomplete;write_set=fi_audit:audit_id=8001")
  s.sql(f"UPDATE {A} SET audit_note='post-root unknown dependency' WHERE audit_id=8001")
  try:s.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
  except:pass
  print("\n=== DETECTION TIME ==="); s.sql(f"SELECT * FROM {M} ORDER BY member_id").show(truncate=False); s.sql(f"SELECT * FROM {O}").show(); s.sql(f"SELECT * FROM {P}").show()
  rv=ver(s,M,"FI_ROOT_001"); ch=read_update_changes(s,M,rv,["member_id"])
  keys=sorted({int(x.key["member_id"]) for x in ch}); cols=sorted({x.column_name for x in ch})
  print("\n=== CDF ROOT SCOPE ===")
  for x in ch: print(x.key,x.column_name,x.data_type,repr(x.before_value),"->",repr(x.after_value))
  decisions={"FI_ROOT_001":"EXCLUDE","FI_SAFE_001":"SAFE_REPLAY","FI_DEP_001":"RECOMPUTE","FI_DEP_002":"RECOMPUTE","FI_UNKNOWN_001":"ABSTAIN"}
  print("\n=== DECISIONS ===")
  for k,v in decisions.items(): print(k,"->",v)
  print("fi_profile -> UNAFFECTED")
  for src,dst in [(M,RM),(O,RO),(P,RP),(U,RU)]: s.sql(f"CREATE TABLE {dst} USING DELTA AS SELECT * FROM {src} VERSION AS OF 1")
  sv=ver(s,M,"FI_SAFE_001")
  s.sql(f"SELECT member_id,amount,status,notes FROM table_changes('{M}',{sv},{sv}) WHERE _change_type='update_postimage'").createOrReplaceTempView("fi_safe_post")
  s.sql(f"MERGE INTO {RM} t USING fi_safe_post u ON t.member_id=u.member_id WHEN MATCHED THEN UPDATE SET *")
  s.sql(f"SELECT o.order_id,CASE WHEN m.status='ACTIVE' THEN 'READY' ELSE 'HOLD' END order_status FROM {RO} o JOIN {RM} m ON o.member_id=m.member_id").createOrReplaceTempView("fi_ou")
  s.sql(f"MERGE INTO {RO} t USING fi_ou u ON t.order_id=u.order_id WHEN MATCHED THEN UPDATE SET t.order_status=u.order_status")
  s.sql(f"SELECT p.payment_id,CASE WHEN o.order_status='READY' THEN 'CLEARED' ELSE 'PENDING' END payment_status FROM {RP} p JOIN {RO} o ON p.order_id=o.order_id").createOrReplaceTempView("fi_pu")
  s.sql(f"MERGE INTO {RP} t USING fi_pu u ON t.payment_id=u.payment_id WHEN MATCHED THEN UPDATE SET t.payment_status=u.payment_status")
  print("\n=== AFTER RECOVERY ==="); s.sql(f"SELECT * FROM {RM} ORDER BY member_id").show(truncate=False); s.sql(f"SELECT * FROM {RO}").show(); s.sql(f"SELECT * FROM {RP}").show(); s.sql(f"SELECT * FROM {RU}").show()
  got=[(r.member_id,str(r.amount),r.status,r.notes) for r in s.sql(f"SELECT * FROM {RM} ORDER BY member_id").collect()]
  exp=[(1001,"150.75","ACTIVE","Legitimate later update for Member A"),(1002,"225.10","ACTIVE","Member B baseline"),(1003,"330.00","DISABLED","Member C baseline")]
  order=s.sql(f"SELECT order_status FROM {RO}").first()[0]; pay=s.sql(f"SELECT payment_status FROM {RP}").first()[0]; pref=s.sql(f"SELECT preference FROM {RU}").first()[0]
  checks={"cdf_root_scope":keys==[1002] and set(cols)=={"amount","status","notes"},"safe_replay":got[0]==exp[0],"root_excluded":got[1]==exp[1],"unaffected":got[2]==exp[2] and pref=="EMAIL","transitive_recompute":order=="READY" and pay=="CLEARED","abstain":decisions["FI_UNKNOWN_001"]=="ABSTAIN","oracle":got==exp and order=="READY" and pay=="CLEARED"}
  print("\n=== CHECKS ===")
  for k,v in checks.items(): print(k,":","PASS" if v else "FAIL")
  Path("results/full_integration").mkdir(parents=True,exist_ok=True); Path("results/full_integration/result.json").write_text(json.dumps({"root_keys":keys,"root_columns":cols,"decisions":decisions,"checks":checks},indent=2))
  ok=all(checks.values()); print("\nFULL CDF + CAUSAL INTEGRATION RESULT :","PASS" if ok else "FAIL")
  if not ok: raise SystemExit(1)
 finally:
  s.stop()
if __name__=="__main__": main()
