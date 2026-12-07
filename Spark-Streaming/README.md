# Lab — Introduction to Spark Streaming

This lab is your **first hands-on introduction to Spark Structured Streaming**.

You will build a simple **Kafka → Spark Streaming pipeline** and apply basic transformations on streaming data.
The goal is to understand how Spark processes streams.


---

## Learning Objectives

By the end of this lab, you should be able to:

- Connect Spark Streaming to Kafka
- Read data continuously from a Kafka topic
- Understand what a streaming DataFrame is
- Apply simple transformations on streaming data
- Write streaming results to an output sink

---

## Concepts Covered

This lab focuses only on the following concepts:

- Kafka → Spark Streaming pipeline
- Spark Structured Streaming
- Streaming DataFrames
- Micro-batch execution model
- Basic transformations (`select`, `filter`)
- Writing streaming outputs


---

# Lab Overview

You will progressively build a streaming application that:

1. Reads events from a Kafka topic
2. Processes them using Spark Streaming
3. Writes the results continuously to an output sink

This lab builds directly on your previous Kafka labs.

---

## Requirements

Make sure you have:

- Docker
- Python 3.9+
- Kafka running via Docker
- Apache Spark available (local or Docker)

---

##  Lab Tasks

### 🔹 Task 1 — Start Kafka and Spark

- Start Kafka using Docker
- Start Spark
- Verify that both systems are running correctly

Goal: understand that **Kafka and Spark are two separate systems**.

---

### 🔹 Task 2 — Create a Spark Streaming Application

- Create a Spark session
- Configure Spark for streaming
- Prepare your application structure

Observe how Spark Streaming applications differ from batch applications.

---

### 🔹 Task 3 — Read Data from Kafka

- Connect Spark Streaming to a Kafka topic
- Read messages as a streaming DataFrame
- Inspect the schema of the streaming DataFrame

Key observation:
Kafka messages appear as rows with binary `key` and `value` columns.

---

### 🔹 Task 4 — Parse and Inspect the Stream

- Convert Kafka message values from bytes to strings
- Inspect incoming events
- Print the stream to the console

First insight:
Spark does not know or care where the data comes from once it is in a DataFrame.

---

### 🔹 Task 5 — Filter the Stream

- Apply one or more filter conditions
- Keep only events that match a criterion

Examples:
- Messages containing a specific keyword
- JSON events with a numeric field above a threshold

Key idea:
Transformations in Spark Streaming are the same as in batch Spark.

---

### 🔹 Task 6 — Write Streaming Results

- Write the processed stream to an output sink:
  - Console
  - Memory
  - File sink
- Observe continuous output over time

Notice how Spark processes data in **micro-batches**.

---

## Reflection Questions

Answer the following questions after completing the lab:

- How is Spark Streaming different from a Kafka consumer?

A standard Kafka consumer just polls messages from a topic and lets you process them one by one in your own loop. That is enough for simple tasks, but as soon as you need to filter, group, or handle high volumes reliably, you end up writing a lot of code...

Spark Streaming works at a higher level by treating the Kafka stream as a continuous table (a streaming DataFrame). Instead of managing raw polling loops, I can write familiar DataFrame operations like select and filter, and Spark handles breaking the stream into micro-batches, distributing the work, and tracking offsets automatically if the job restarts.


- What role does Kafka play in this pipeline?

Kafka acts as the reliable buffer and message broker at the front of the pipeline. Producers send transaction events into a Kafka topic, and Kafka stores them in order on driver for a set retention period.

Working on this setup, the main benefit I see is decoupling: Kafka holds onto the incoming events so that even if my Spark job is slow, restarting, or temporarily down, no messages are lost and Spark can pick right back up where it left off.


- What role does Spark play?

Spark is the computation engine of the pipeline. It connects to the Kafka topic, reads the raw binary messages continuously as a streaming DataFrame, converts the values into strings, parses the JSON, filters for the records we care about (like amounts greater than 200), and writes the output to the sink.

In simple terms, while Kafka handles receiving and holding the data, Spark does all the actual transformation and filtering work on top of it.



- Why separate data storage (Kafka) from computation (Spark)?

Separating storage from computation makes the whole pipeline much more flexible and resilient. If incoming traffic grows, I can scale Kafka to handle more writes without touching the Spark job, or add more Spark resources to handle heavier processing without changing how data is ingested.

It also lets different consumers read the same Kafka topic independently at their own pace. My Spark Streaming job can filter high-value transactions while another service reads the exact same stream to store raw logs, and neither one blocks or breaks the other.


---

## Expected Outcome

After this lab, you should:

- Have a working Kafka → Spark Streaming pipeline
- Understand Spark Streaming at a high level
- Be comfortable reading and transforming streaming data
