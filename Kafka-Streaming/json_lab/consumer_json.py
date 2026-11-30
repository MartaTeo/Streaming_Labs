# Write your json consumer code here
import json

from kafka import KafkaConsumer


# TOPIC = "transactions-json"
# GROUP_ID = "json-lab-2"
BOOTSTRAP_SERVERS = "localhost:19092"


TOPIC = "transactions-json-schema-practice"
GROUP_ID = "json-schema-practice"


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
    )

    print(f"Listening on {TOPIC}. Press Ctrl+C to stop.")

    try:
        for message in consumer:
            location = f"partition {message.partition}, offset {message.offset}"

            try:
                event = json.loads(message.value.decode("utf-8"))
                if not isinstance(event, dict):
                    raise ValueError("expected a JSON object")

                transaction_id = event["transaction_id"]
                user_id = event["user_id"]
                amount = event["amount"]
                timestamp = event["timestamp"]
            except (ValueError, KeyError, AttributeError) as error:
                print(f"Skipping malformed event at {location}: {error}")
                continue

            print(
                f"{location}: transaction_id={transaction_id}, "
                f"user_id={user_id}, amount={amount}, timestamp={timestamp}"
            )
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()