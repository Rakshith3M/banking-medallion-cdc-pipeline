import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)
from delta import configure_spark_with_delta_pip

# Base directories
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LANDING_DIR = os.path.join(BASE_DIR, "data", "landing")
LAKEHOUSE_DIR = os.path.join(BASE_DIR, "data", "lakehouse")

BRONZE_TXN_PATH = os.path.join(LAKEHOUSE_DIR, "bronze", "transactions")
QUARANTINE_TXN_PATH = os.path.join(LAKEHOUSE_DIR, "quarantine", "transactions")
SILVER_TXN_PATH = os.path.join(LAKEHOUSE_DIR, "silver", "transactions")
GOLD_ACCOUNT_SUMMARY_PATH = os.path.join(LAKEHOUSE_DIR, "gold", "daily_account_summary")
GOLD_FRAUD_ALERTS_PATH = os.path.join(LAKEHOUSE_DIR, "gold", "fraud_velocity_alerts")

# Explicit schema for raw transactions (includes _corrupt_record for bad rows)
RAW_TXN_SCHEMA = StructType([
    StructField("txn_id", StringType(), True),
    StructField("account_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("txn_type", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("status", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("risk_tier", StringType(), True),
    StructField("city", StringType(), True)
])


def get_spark_session(app_name: str = "BankingMedallionCDC") -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
