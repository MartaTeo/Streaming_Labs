## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

from pyspark.sql import SparkSession

def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = (
        SparkSession.builder
        .appName("KafkaSparkStreaming")
        .master("local[*]")
        .getOrCreate()
    )


    # TODO 3: Define Kafka connection parameters
    kafka_bootstrap_servers = "kafka:29092"
    kafka_topic = "transactions"


    # TODO 4: Read data from Kafka as a streaming DataFrame
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )


    # TODO 5: Inspect the schema of the streaming DataFrame
    kafka_stream.printSchema()


    # TODO 6: Convert the Kafka message value from bytes to string
    text_stream = kafka_stream.selectExpr("CAST(value AS STRING) AS message")


    # TODO 7: Apply a simple transformation
    filtered_stream = text_stream.filter(
        "CAST(get_json_object(message, '$.amount') AS DOUBLE) > 200"
    )


    # TODO 8: Write the streaming output
    query = (
        filtered_stream.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .start()
    )


    # TODO 9: Keep the streaming query running
    query.awaitTermination()


    # TODO 10: Gracefully stop the Spark session
    spark.stop()


if __name__ == "__main__":
    main()
