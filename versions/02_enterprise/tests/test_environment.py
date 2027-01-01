from src.spark_session import create_spark_session
from src.discovery.table_discovery import discover_tables

def main():
    spark = create_spark_session("FrameworkBundleValidation")
    try:
        db="delta_recovery_research"; names={x["table_name"] for x in discover_tables(spark,db)}
        required={"mt_members","mt_orders","mt_payments","mt_account_summary"}
        print("Spark version :", spark.version)
        print("Research DB   :", "FOUND" if spark.catalog.databaseExists(db) else "NOT FOUND")
        for t in sorted(required): print(f"{t:25} : {'FOUND' if t in names else 'MISSING'}")
        print("ENVIRONMENT RESULT :", "PASS" if required <= names else "FAIL")
    finally: spark.stop()
if __name__ == "__main__": main()
