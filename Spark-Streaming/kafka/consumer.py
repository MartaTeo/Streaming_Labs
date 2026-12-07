# Write your kafka consumer debugger code here 
import os

from kafka import KafkaConsumer


def main() -> None:
    consumer = KafkaConsumer(
        "transactions",
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: value.decode("utf-8"),
    )

    try:
        for record in consumer:
            print(f"partition={record.partition} offset={record.offset} {record.value}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()