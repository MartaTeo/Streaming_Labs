#write your json producer code here
import csv
import json
import math
from datetime import datetime
from pathlib import Path
from time import sleep

from kafka import KafkaProducer


CSV_PATH = (
    Path(__file__).resolve().parent.parent
    / "csv_lab"
    / "data"
    / "transactions.csv"
)
TOPIC = "transactions-json"
BOOTSTRAP_SERVERS = "localhost:19092"


def transaction_event(row):
    amount = float(row["amount"])
    if not math.isfinite(amount):
        raise ValueError("amount must be finite")

    timestamp = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")

    return {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": amount,
        "timestamp": timestamp.isoformat(),
    }


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda event: json.dumps(event, allow_nan=False).encode("utf-8"),
    )

    try:
        with CSV_PATH.open(encoding="utf-8", newline="") as csv_file:
            reader = csv.DictReader(csv_file)

            for row in reader:
                try:
                    event = transaction_event(row)
                except (KeyError, TypeError, ValueError) as error:
                    print(f"Skipping CSV line {reader.line_num}: {error}")
                    continue

                metadata = producer.send(TOPIC, value=event).get(timeout=10)
                print(
                    f"Sent transaction {event['transaction_id']} "
                    f"to partition {metadata.partition}, offset {metadata.offset}"
                )
                sleep(0.2)
    finally:
        producer.close()


if __name__ == "__main__":
    main()