import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.config import RAW_TXN_SCHEMA, BRONZE_TXN_PATH, QUARANTINE_TXN_PATH


def ingest_to_bronze(spark: SparkSession, csv_path: str, batch_date: str) -> dict:
    raw_df = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(RAW_TXN_SCHEMA)
        .csv(csv_path)
    )

    total_landing = raw_df.count()

    # Data Quality Validation Rules
    valid_condition = (
        F.col("_corrupt_record").isNull() &
        F.col("txn_id").isNotNull() & (F.trim(F.col("txn_id")) != "") &
        F.col("account_id").isNotNull() & (F.trim(F.col("account_id")) != "") &
        F.col("amount").isNotNull() & (F.col("amount") > 0)
    )

    valid_df = (
        raw_df.filter(valid_condition)
        .drop("_corrupt_record")
        .withColumn("updated_at", F.to_timestamp("updated_at", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("batch_date", F.lit(batch_date))
        .withColumn("source_file", F.lit(os.path.basename(csv_path)))
    )

    quarantine_df = (
        raw_df.filter(~valid_condition)
        .withColumn(
            "reject_reason",
            F.when(F.col("_corrupt_record").isNotNull(), "CORRUPT_FORMAT_OR_TYPE")
            .when(F.col("txn_id").isNull() | (F.trim(F.col("txn_id")) == ""), "MISSING_TXN_ID")
            .when(F.col("account_id").isNull() | (F.trim(F.col("account_id")) == ""), "MISSING_ACCOUNT_ID")
            .when(F.col("amount").isNull() | (F.col("amount") <= 0), "INVALID_OR_NEGATIVE_AMOUNT")
            .otherwise("UNKNOWN_DQ_ERROR")
        )
        .withColumn("quarantined_ts", F.current_timestamp())
        .withColumn("batch_date", F.lit(batch_date))
    )

    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()

    # Write valid records to Bronze Delta table partitioned by batch_date
    (
        valid_df.write
        .format("delta")
        .mode("append")
        .partitionBy("batch_date")
        .save(BRONZE_TXN_PATH)
    )

    # Write bad records to Quarantine Delta table
    if quarantine_count > 0:
        (
            quarantine_df.write
            .format("delta")
            .mode("append")
            .save(QUARANTINE_TXN_PATH)
        )

    return {
        "batch_date": batch_date,
        "landing_count": total_landing,
        "bronze_valid_count": valid_count,
        "quarantine_count": quarantine_count
    }
