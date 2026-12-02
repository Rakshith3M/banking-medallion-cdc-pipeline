import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.config import (
    LANDING_DIR, CUSTOMERS_SCHEMA, SILVER_TXN_PATH,
    GOLD_ACCOUNT_SUMMARY_PATH, GOLD_FRAUD_ALERTS_PATH
)


def build_gold_tables(spark: SparkSession) -> dict:
    silver_df = spark.read.format("delta").load(SILVER_TXN_PATH)
    customers_df = (
        spark.read
        .schema(CUSTOMERS_SCHEMA)
        .json(os.path.join(LANDING_DIR, "customers.json"))
    )

    # Broadcast join small customer dimension table with large transactions table
    enriched_df = silver_df.join(
        F.broadcast(customers_df),
        on="customer_id",
        how="left"
    )

    # Gold Table 1: Daily Account Summary
    account_summary_df = (
        enriched_df
        .withColumn("txn_date", F.to_date("updated_at"))
        .groupBy("txn_date", "account_id", "customer_id", "name", "risk_tier", "city")
        .agg(
            F.count("txn_id").alias("total_txns"),
            F.sum(F.when(F.col("txn_type") == "CREDIT", F.col("amount")).otherwise(0)).alias("total_credits"),
            F.sum(F.when(F.col("txn_type") == "DEBIT", F.col("amount")).otherwise(0)).alias("total_debits")
        )
        .withColumn("net_flow", F.round(F.col("total_credits") - F.col("total_debits"), 2))
    )

    (
        account_summary_df.write
        .format("delta")
        .mode("overwrite")
        .save(GOLD_ACCOUNT_SUMMARY_PATH)
    )

    # Gold Table 2: Fraud Velocity Alerts (3+ txns totaling > 100,000 within 10 mins)
    velocity_window = (
        Window.partitionBy("account_id")
        .orderBy(F.col("updated_at").cast("long"))
        .rangeBetween(-600, 0)  # 600 seconds = 10 minutes
    )

    fraud_alerts_df = (
        enriched_df
        .withColumn("txns_in_10m", F.count("txn_id").over(velocity_window))
        .withColumn("amount_in_10m", F.sum("amount").over(velocity_window))
        .filter((F.col("txns_in_10m") >= 3) & (F.col("amount_in_10m") > 100000))
        .select(
            "txn_id", "account_id", "customer_id", "name", "risk_tier",
            "amount", "updated_at", "txns_in_10m", "amount_in_10m"
        )
    )

    (
        fraud_alerts_df.write
        .format("delta")
        .mode("overwrite")
        .save(GOLD_FRAUD_ALERTS_PATH)
    )

    return {
        "gold_summary_rows": account_summary_df.count(),
        "fraud_alerts_triggered": fraud_alerts_df.count()
    }
