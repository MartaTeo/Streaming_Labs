# Kafka Streaming Lab Notes

## CSV

I used one partition to see how Kafka keeps rows in order. The consumer read all 200 rows. Restarting with the same group resumed from the saved offset. A new group replayed the rows from the beginning.

With one partition, only one consumer in the group read messages. With two partitions, each consumer read one. Kafka kept messages in order within each partition.

## JSON

I used integers for IDs, a number for the amount, and a standard date and time format. The consumer accepted an extra `currency` field but skipped an event that was missing `amount`. I sent transactions with amounts of 100 or more to a separate topic.

## Dirty data

The CSV producer sent all 14 rows as written. The JSON producer sent 7 events and skipped 7 rows with missing or invalid values.
