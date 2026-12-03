
# FinFlow — Financial Data Pipeline & Reliability Monitor

A Python and Apache Spark data engineering project that processes simulated financial transactions, detects data quality issues, and generates transaction reports.

## Overview

FinFlow demonstrates a financial data processing workflow with automated validation, data quality monitoring, and testing.

The pipeline:
1. Generates synthetic financial transaction data.
2. Loads transaction records using PySpark.
3. Validates account IDs, amounts, and transaction dates.
4. Detects duplicate transaction IDs.
5. Separates valid and rejected records.
6. Saves processed datasets in Parquet format.
7. Generates transaction summaries and account activity reports.
8. Runs automated tests and data quality checks.

## Technologies

- Python 3.13
- Apache Spark / PySpark
- Spark SQL
- Pytest
- GitHub Actions
- Faker

## Project Structure

```text
finflow-data-platform/
├── .github/
│   └── workflows/
│       └── tests.yml
├── data/
│   ├── raw/
│   └── processed/
├── src/
│   ├── generate_data.py
│   ├── pipeline.py
│   ├── reporting.py
│   └── quality_checks.py
├── tests/
│   └── test_pipeline.py
└── README.md
```

## Getting Started

Create and activate a Python virtual environment:

```bash
python3.13 -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
pip install pyspark pytest Faker
```

A compatible Java installation is required to run Spark.

## Run FinFlow

Generate sample transactions:

```bash
python src/generate_data.py
```

Process transactions:

```bash
python src/pipeline.py
```

Run data quality checks:

```bash
python src/quality_checks.py
```

Generate reports:

```bash
python src/reporting.py
```

## Automated Testing

Run:

```bash
python -m pytest tests/ -v
```

The integration test checks:
- Valid transaction processing
- Missing account IDs
- Invalid transaction amounts
- Invalid transaction dates
- Duplicate transaction detection
- Separation of valid and rejected data

GitHub Actions is configured to run automated tests on pushes and pull requests.

## Data Quality Monitoring

FinFlow verifies:
- Raw record counts reconcile with processed outputs.
- Valid transactions have unique transaction IDs.
- Transaction amounts are positive.
- Account IDs are present.
- Transaction dates are valid.

Quality check failures produce a nonzero exit status.

## Sample Results

The pipeline processed a simulated dataset of 10,000 transactions.

The reporting output included:
- 9,995 valid transactions
- $24,880,018.75 in valid transaction value
- Transaction counts and amounts grouped by type
- Top 10 most active accounts

All automated validation and data quality checks passed in local testing.

## Future Improvements

- Automated pipeline scheduling
- Configurable data quality thresholds
- Pipeline execution metrics and alerts
- Database storage and query optimization

## Notes

All financial transactions are synthetic and used exclusively for demonstration purposes.

