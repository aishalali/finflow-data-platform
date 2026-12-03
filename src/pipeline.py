
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent
INPUT_FILE = BASE_DIR / "data" / "raw" / "transactions.csv"
OUTPUT_DIR = BASE_DIR / "data" / "processed"


def run_pipeline():
    spark = (
        SparkSession.builder
        .appName("FinFlow-Financial-Pipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        # Step 1: Load raw financial transactions
        print("Loading financial transactions...")

        df = spark.read.option("header", True).csv(
            str(INPUT_FILE)
        )

        # Step 2: Convert fields to appropriate data types
        df = df.withColumn(
            "amount_value",
            F.expr("try_cast(amount AS DECIMAL(12,2))")
        )

        df = df.withColumn(
            "parsed_date",
            F.expr(
                "try_to_timestamp("
                "transaction_date, 'yyyy-MM-dd HH:mm:ss')"
            )
        )

        # Step 3: Identify duplicate transaction IDs
        duplicate_window = Window.partitionBy("transaction_id")

        df = df.withColumn(
            "duplicate_count",
            F.count("*").over(duplicate_window)
        )

        # Step 4: Identify data quality issues
        df = df.withColumn(
            "rejection_reason",
            F.concat_ws(
                "; ",
                F.when(
                    F.col("account_id").isNull()
                    | (F.trim(F.col("account_id")) == ""),
                    "Missing account ID"
                ),
                F.when(
                    F.col("amount_value").isNull()
                    | (F.col("amount_value") <= 0),
                    "Invalid amount"
                ),
                F.when(
                    F.col("parsed_date").isNull(),
                    "Invalid transaction date"
                ),
                F.when(
                    F.col("duplicate_count") > 1,
                    "Duplicate transaction ID"
                )
            )
        )

        # Step 5: Separate valid and rejected transactions
        valid_df = df.filter(
            F.col("rejection_reason") == ""
        )

        rejected_df = df.filter(
            F.col("rejection_reason") != ""
        )

        # Step 6: Save processed data
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        valid_df.write.mode("overwrite").parquet(
            str(OUTPUT_DIR / "valid_transactions")
        )

        rejected_df.write.mode("overwrite").parquet(
            str(OUTPUT_DIR / "rejected_transactions")
        )

        # Step 7: Display processing results
        total = df.count()
        valid = valid_df.count()
        rejected = rejected_df.count()

        print("\nFINFLOW PIPELINE RESULTS")
        print("------------------------")
        print(f"Total records:    {total}")
        print(f"Valid records:    {valid}")
        print(f"Rejected records: {rejected}")
        print(f"Saved to: {OUTPUT_DIR}")

        print("\nREJECTED TRANSACTIONS:")
        rejected_df.select(
            "transaction_id",
            "rejection_reason"
        ).show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    run_pipeline()
