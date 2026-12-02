import os
import shutil
from src.config import get_spark_session, LANDING_DIR, LAKEHOUSE_DIR, GOLD_FRAUD_ALERTS_PATH
from src.generate_sample_data import generate_all_sample_data
from src.bronze_ingestion import ingest_to_bronze
from src.silver_cdc_merge import merge_bronze_to_silver
from src.gold_aggregations import build_gold_tables
from src.utils.reconciliation import log_reconciliation_report


def run_pipeline():
    # Clean previous lakehouse output for a fresh reproducible run
    if os.path.exists(LAKEHOUSE_DIR):
        shutil.rmtree(LAKEHOUSE_DIR)

    # Step 1: Generate realistic Day 1 and Day 2 sample files
    generate_all_sample_data()

    spark = get_spark_session()

    # Step 2: Process Day 1 Batch
    print("\n>>> RUNNING DAY 1 BATCH <<<")
    day1_csv = os.path.join(LANDING_DIR, "day1_transactions.csv")
    b1 = ingest_to_bronze(spark, day1_csv, batch_date="2026-12-01")
    s1 = merge_bronze_to_silver(spark, batch_date="2026-12-01")
    log_reconciliation_report(b1, s1)

    # Step 3: Process Day 2 Incremental Batch (New rows + CDC updates)
    print(">>> RUNNING DAY 2 INCREMENTAL BATCH <<<")
    day2_csv = os.path.join(LANDING_DIR, "day2_transactions.csv")
    b2 = ingest_to_bronze(spark, day2_csv, batch_date="2026-12-02")
    s2 = merge_bronze_to_silver(spark, batch_date="2026-12-02")
    log_reconciliation_report(b2, s2)

    # Step 4: Build Gold Aggregations & Fraud Alerts
    print(">>> BUILDING GOLD LAYER TABLES <<<")
    gold_metrics = build_gold_tables(spark)
    print(f"[GOLD] Daily Account Summary Rows : {gold_metrics['gold_summary_rows']}")
    print(f"[GOLD] Fraud Velocity Alerts      : {gold_metrics['fraud_alerts_triggered']}")

    print("\nSample Fraud Velocity Alerts:")
    spark.read.format("delta").load(GOLD_FRAUD_ALERTS_PATH).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    run_pipeline()
