# Write your csv consumer code here
from kafka import KafkaConsumer


def main():
    consumer = KafkaConsumer(
        "transactions-csv",
        bootstrap_servers="localhost:19092",
        group_id="csv-lab-replay",
        auto_offset_reset="earliest",
    )

    print("Listening on transactions-csv. Press Ctrl+C to stop.")

    try:
        for message in consumer:
            row = message.value.decode("utf-8")
            print(f"Partition {message.partition}, offset {message.offset}: {row}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()