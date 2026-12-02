import os
import shutil
import pytest
from pyspark.sql import functions as F
from src.config import get_spark_session, LAKEHOUSE_DIR, BRONZE_TXN_PATH, QUARANTINE_TXN_PATH, SILVER_TXN_PATH
from src.bronze_ingestion import ingest_to_bronze
from src.silver_cdc_merge import merge_bronze_to_silver


@pytest.fixture(scope="module")
def spark():
    spark_session = get_spark_session("TestBankingMedallionCDC")
    yield spark_session
    spark_session.stop()


def test_quarantine_and_deduplication(spark, tmp_path):
    # Clean lakehouse directory before test
    if os.path.exists(LAKEHOUSE_DIR):
        shutil.rmtree(LAKEHOUSE_DIR)

    # Create a small controlled test CSV with:
    # - 2 duplicate rows for TXN_1 (different timestamps, latest should win)
    # - 1 corrupt row with negative amount (should go to quarantine)
    test_csv = tmp_path / "test_txns.csv"
    test_csv.write_text(
        "txn_id,account_id,customer_id,amount,txn_type,merchant_category,status,updated_at\n"
        "TXN_1,ACC_01,CUST_01,1000.0,DEBIT,RETAIL,PENDING,2026-12-01 10:00:00\n"
        "TXN_1,ACC_01,CUST_01,1000.0,DEBIT,RETAIL,COMPLETED,2026-12-01 10:05:00\n"
        "TXN_BAD,ACC_02,CUST_02,-250.0,DEBIT,RETAIL,COMPLETED,2026-12-01 10:10:00\n",
        encoding="utf-8"
    )

    # Run Bronze ingestion
    bronze_stats = ingest_to_bronze(spark, str(test_csv), batch_date="2026-12-01")
    assert bronze_stats["landing_count"] == 3
    assert bronze_stats["bronze_valid_count"] == 2
    assert bronze_stats["quarantine_count"] == 1

    # Verify Quarantine reason
    quarantine_df = spark.read.format("delta").load(QUARANTINE_TXN_PATH)
    assert quarantine_df.collect()[0]["reject_reason"] == "INVALID_OR_NEGATIVE_AMOUNT"

    # Run Silver deduplication & merge
    silver_stats = merge_bronze_to_silver(spark, batch_date="2026-12-01")
    assert silver_stats["dedup_staged_count"] == 1
    assert silver_stats["inserted"] == 1

    # Verify latest status ('COMPLETED') won over 'PENDING'
    silver_row = spark.read.format("delta").load(SILVER_TXN_PATH).collect()[0]
    assert silver_row["txn_id"] == "TXN_1"
    assert silver_row["status"] == "COMPLETED"
