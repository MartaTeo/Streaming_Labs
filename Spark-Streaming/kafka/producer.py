# Write your kafka producer code here
import os
from pathlib import Path

from kafka import KafkaProducer

from utils.schema import iter_transaction_json


def main() -> None:
    csv_path = Path(__file__).resolve().parents[1] / "data" / "transactions.csv"
    producer = KafkaProducer(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda message: message.encode("utf-8"),
    )

    sent = 0
    try:
        for message in iter_transaction_json(csv_path):
            producer.send("transactions", value=message).get(timeout=10)
            sent += 1
    finally:
        producer.close()

    print(f"Published {sent} transactions.")


if __name__ == "__main__":
    main()