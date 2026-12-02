from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from src.config import BRONZE_TXN_PATH, SILVER_TXN_PATH


def merge_bronze_to_silver(spark: SparkSession, batch_date: str) -> dict:
    # 1. Read only the current batch from Bronze using partition pruning
    bronze_batch_df = (
        spark.read.format("delta")
        .load(BRONZE_TXN_PATH)
        .filter(F.col("batch_date") == batch_date)
    )

    # 2. Deduplicate within batch: keep latest updated_at per txn_id
    window_spec = Window.partitionBy("txn_id").orderBy(F.col("updated_at").desc())
    dedup_df = (
        bronze_batch_df
        .withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # 3. Compute xxhash64 row hash for change detection
    staged_df = dedup_df.withColumn(
        "row_hash",
        F.xxhash64("account_id", "customer_id", "amount", "txn_type", "merchant_category", "status")
    ).withColumn("silver_updated_ts", F.current_timestamp())

    staged_count = staged_df.count()

    # 4. Perform Delta Lake MERGE (CDC Upsert)
    if not DeltaTable.isDeltaTable(spark, SILVER_TXN_PATH):
        (
            staged_df.write
            .format("delta")
            .mode("overwrite")
            .save(SILVER_TXN_PATH)
        )
        operation_stats = {"inserted": staged_count, "updated": 0}
    else:
        silver_table = DeltaTable.forPath(spark, SILVER_TXN_PATH)
        (
            silver_table.alias("target")
            .merge(
                staged_df.alias("source"),
                "target.txn_id = source.txn_id"
            )
            .whenMatchedUpdateAll(condition="target.row_hash != source.row_hash")
            .whenNotMatchedInsertAll()
            .execute()
        )
        # Fetch Delta commit metrics
        history = silver_table.history(1).select("operationMetrics").collect()[0][0]
        operation_stats = {
            "inserted": int(history.get("numTargetRowsInserted", 0)),
            "updated": int(history.get("numTargetRowsUpdated", 0))
        }

    total_silver = spark.read.format("delta").load(SILVER_TXN_PATH).count()
    return {
        "batch_date": batch_date,
        "dedup_staged_count": staged_count,
        "inserted": operation_stats["inserted"],
        "updated": operation_stats["updated"],
        "total_silver_count": total_silver
    }
