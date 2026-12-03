
from pathlib import Path
import csv
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parent.parent
RAW_FILE = BASE_DIR / "data" / "raw" / "transactions.csv"
PROCESSED_DIR = BASE_DIR / "data" / "processed"


def run_quality_checks():
    spark = (
        SparkSession.builder
        .appName("FinFlow-Quality-Monitor")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        valid = spark.read.parquet(
            str(PROCESSED_DIR / "valid_transactions")
        )

        rejected = spark.read.parquet(
            str(PROCESSED_DIR / "rejected_transactions")
        )

        with RAW_FILE.open(newline="") as file:
            raw_count = sum(1 for _ in csv.DictReader(file))

        valid_count = valid.count()
        rejected_count = rejected.count()

        duplicate_count = (
            valid.groupBy("transaction_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        invalid_amount_count = valid.filter(
            F.col("amount_value").isNull()
            | (F.col("amount_value") <= 0)
        ).count()

        missing_account_count = valid.filter(
            F.col("account_id").isNull()
            | (F.trim(F.col("account_id")) == "")
        ).count()

        invalid_date_count = valid.filter(
            F.col("parsed_date").isNull()
        ).count()

        checks = {
            "Record reconciliation":
                raw_count == valid_count + rejected_count,
            "No duplicate valid transactions":
                duplicate_count == 0,
            "All valid amounts positive":
                invalid_amount_count == 0,
            "No missing account IDs":
                missing_account_count == 0,
            "All valid dates parsed":
                invalid_date_count == 0,
        }

        print("\nFINFLOW DATA QUALITY REPORT")
        print("=" * 45)

        print(f"Raw records:      {raw_count}")
        print(f"Valid records:    {valid_count}")
        print(f"Rejected records: {rejected_count}")

        print("\nQUALITY CHECK RESULTS")

        for name, passed in checks.items():
            status = "PASS" if passed else "FAIL"
            print(f"[{status}] {name}")

        all_passed = all(checks.values())

        print("\nOVERALL STATUS:",
              "PASS" if all_passed else "FAIL")

        return all_passed

    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        success = run_quality_checks()
        sys.exit(0 if success else 1)
    except Exception as error:
        print(f"QUALITY CHECK ERROR: {error}")
        sys.exit(1)

