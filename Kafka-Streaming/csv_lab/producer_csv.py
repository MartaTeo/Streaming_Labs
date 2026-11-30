#Write your csv producer code here
from pathlib import Path
from time import sleep

from kafka import KafkaProducer


CSV_PATH = Path(__file__).resolve().parent / "data" / "transactions.csv"
TOPIC = "transactions-csv"


def main():
    producer = KafkaProducer(bootstrap_servers="localhost:19092")

    try:
        with CSV_PATH.open(encoding="utf-8") as csv_file:
            next(csv_file)  

            for line in csv_file:
                row = line.rstrip("\r\n")
                metadata = producer.send(TOPIC, value=row.encode("utf-8")).get(
                    timeout=10
                )
                print(f"Sent to partition {metadata.partition}, offset {metadata.offset}: {row}")
                sleep(0.2)
    finally:
        producer.close()


if __name__ == "__main__":
    main()