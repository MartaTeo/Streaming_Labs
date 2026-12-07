# Write your csv to json transformation code here 
import csv
import json
from pathlib import Path
from typing import Iterator


def iter_transaction_json(csv_path: Path) -> Iterator[str]:
    """Yield one JSON message per row in the transactions CSV."""
    with csv_path.open(encoding="utf-8", newline="") as csv_file:
        for row in csv.DictReader(csv_file):
            transaction = {
                "transaction_id": int(row["transaction_id"]),
                "user_id": int(row["user_id"]),
                "amount": float(row["amount"]),
                "timestamp": row["timestamp"],
            }
            yield json.dumps(transaction, allow_nan=False)