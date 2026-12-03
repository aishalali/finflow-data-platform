
import csv

from pyspark.sql import SparkSession

from src import pipeline


def test_pipeline_validation(tmp_path, monkeypatch):
    input_file = tmp_path / "transactions.csv"
    output_dir = tmp_path / "processed"

    records = [
        ["TXN001", "ACC001", "100.00", "2026-12-01 10:00:00", "deposit"],
        ["TXN002", "", "50.00", "2026-12-01 10:00:00", "payment"],
        ["TXN003", "ACC003", "-20.00", "2026-12-01 10:00:00", "payment"],
        ["TXN004", "ACC004", "30.00", "not-a-date", "transfer"],
        ["TXN005", "ACC005", "75.00", "2026-12-01 10:00:00", "deposit"],
        ["TXN005", "ACC005", "75.00", "2026-12-01 10:00:00", "deposit"],
    ]

    with input_file.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([
            "transaction_id", "account_id", "amount",
            "transaction_date", "transaction_type"
        ])
        writer.writerows(records)

    monkeypatch.setattr(pipeline, "INPUT_FILE", input_file)
    monkeypatch.setattr(pipeline, "OUTPUT_DIR", output_dir)

    # Run the real pipeline using temporary test data.
    pipeline.run_pipeline()

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("FinFlow-Tests")
        .getOrCreate()
    )

    try:
        valid = spark.read.parquet(str(output_dir / "valid_transactions"))
        rejected = spark.read.parquet(str(output_dir / "rejected_transactions"))

        assert valid.count() == 1
        assert rejected.count() == 5

        valid_ids = [row.transaction_id for row in valid.collect()]
        assert valid_ids == ["TXN001"]

        reasons = {
            row.transaction_id: row.rejection_reason
            for row in rejected.select(
                "transaction_id", "rejection_reason"
            ).collect()
        }

        assert "Missing account ID" in reasons["TXN002"]
        assert "Invalid amount" in reasons["TXN003"]
        assert "Invalid transaction date" in reasons["TXN004"]
        assert "Duplicate transaction ID" in reasons["TXN005"]

    finally:
        spark.stop()

