
from pathlib import Path
from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parent.parent
INPUT_DIR = BASE_DIR / "data" / "processed" / "valid_transactions"


def generate_report():
    spark = (
        SparkSession.builder
        .appName("FinFlow-Reporting")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        # Read the cleaned transactions
        df = spark.read.parquet(str(INPUT_DIR))

        # Make the DataFrame available to SQL
        df.createOrReplaceTempView("transactions")

        # Report 1: Overall transaction summary
        print("\nOVERALL TRANSACTION SUMMARY")

        spark.sql("""
            SELECT
                COUNT(*) AS total_transactions,
                ROUND(SUM(amount_value), 2) AS total_amount
            FROM transactions
        """).show()

        # Report 2: Transaction amounts by type
        print("\nTRANSACTIONS BY TYPE")

        spark.sql("""
            SELECT
                transaction_type,
                COUNT(*) AS transaction_count,
                ROUND(SUM(amount_value), 2) AS total_amount
            FROM transactions
            GROUP BY transaction_type
            ORDER BY transaction_count DESC
        """).show()

        # Report 3: Most active accounts
        print("\nTOP 10 MOST ACTIVE ACCOUNTS")

        spark.sql("""
            SELECT
                account_id,
                COUNT(*) AS transaction_count
            FROM transactions
            GROUP BY account_id
            ORDER BY transaction_count DESC, account_id
            LIMIT 10
        """).show()

    finally:
        spark.stop()


if __name__ == "__main__":
    generate_report()
