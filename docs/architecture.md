# Architecture and delivery boundaries
The local profile keeps development to one Python process and SQLite. The database profile assigns 640 MiB to PostgreSQL and 384 MiB to the API. These are provisional limits for the supplied 16 GB Windows configuration. Measure actual Docker allocation and free host memory with the included PowerShell script.

```mermaid
flowchart TD
  Simulator --> API
  API --> PostgreSQL
  PostgreSQL --> Debezium
  Debezium --> Kafka
  Kafka --> Spark
  Spark --> DeadLetters
  Spark --> Iceberg
  Spark --> ClickHouse
  Iceberg --> ObjectStorage
  ClickHouse --> AnalyticsAPI
  AnalyticsAPI --> Streamlit
  Metrics --> Prometheus
  Prometheus --> Grafana
```

The primary key arbitrates concurrent submissions. The API compares the stored payload after insertion in the same transaction. An equivalent retry returns its original assessment. A conflicting retry rolls back. Index (account,id) supports cursor pagination. Monetary amounts use integer paise. Raw CSV rows and model labels remain outside the operational database.

The implemented CDC path uses PostgreSQL pgoutput and Debezium insert envelopes keyed by event ID. Spark validates the envelope and payment fields, retains raw messages, and publishes invalid rows with their original offsets. It resumes from a configured checkpoint. Explicit schema version negotiation remains pending. Keep raw envelopes in Bronze, canonical transactions in Silver and aggregates in Gold. Independent ClickHouse and Iceberg consumers need idempotent writes and separate checkpoints because their commits cannot share a transaction. Exercise replay after a sink commit and before offset acknowledgment.

Spark 3.5.6 uses spark-sql-kafka-0-10_2.12:3.5.6. Match the Iceberg runtime to Spark 3.5 and Scala 2.12. Check each resolved dependency in a running integration test before declaring the distributed stack compatible.
https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html
https://iceberg.apache.org/multi-engine-support/
