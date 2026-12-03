
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

# Project settings
random.seed(42)

OUTPUT_FILE = Path(__file__).resolve().parent.parent / "data" / "raw" / "transactions.csv"

NUM_TRANSACTIONS = 10000
NUM_ACCOUNTS = 500

TRANSACTION_TYPES = ["deposit", "withdrawal", "transfer", "payment"]


def generate_transactions():
    transactions = []

    for i in range(1, NUM_TRANSACTIONS + 1):
        transaction_id = f"TXN{i:06d}"
        account_id = f"ACC{random.randint(1, NUM_ACCOUNTS):04d}"
        transaction_type = random.choice(TRANSACTION_TYPES)

        amount = round(random.uniform(5, 5000), 2)

        transaction_date = datetime(2026, 1, 1) + timedelta(
            days=random.randint(0, 330),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59)
        )

        transactions.append({
            "transaction_id": transaction_id,
            "account_id": account_id,
            "transaction_type": transaction_type,
            "amount": amount,
            "transaction_date": transaction_date.strftime("%Y-%m-%d %H:%M:%S")
        })

    # Insert deliberately invalid records for testing
    transactions[50]["account_id"] = ""
    transactions[150]["amount"] = -500
    transactions[250]["transaction_date"] = "invalid-date"
    transactions[350]["transaction_id"] = transactions[349]["transaction_id"]

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(OUTPUT_FILE, "w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=[
            "transaction_id",
            "account_id",
            "transaction_type",
            "amount",
            "transaction_date"
        ])

        writer.writeheader()
        writer.writerows(transactions)

    print(f"Generated {len(transactions)} transactions.")
    print(f"Saved to: {OUTPUT_FILE}")
    print("Inserted 4 deliberately invalid records.")


if __name__ == "__main__":
    generate_transactions()
