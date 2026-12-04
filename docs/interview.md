# Demonstrating Sentinel
Start the API and submit a fixed seed and start time twice. Open the overview and show that the second run preserves both the committed count and the assessment timestamp. Then run the restart test and explain why the database primary key also protects concurrent writers.

An event ID identifies one business payment. A Kafka offset identifies one broker record within a topic partition. A producer can publish the same payment twice at different offsets. The raw historical table must preserve that evidence while serving queries count the immutable payment once.

The historical dataset contains extreme imbalance and simulated behavior. Explain why validation uses a later time interval than training, why the threshold uses validation only, and why high measured recall still requires checking data-generating assumptions. The baseline uses opening balances only and excludes fraud flags from inputs. A model trained on these payment categories requires a feature mapping and fresh evaluation before use on the independent UPI generator.

Verified portfolio bullets:
- Built and tested a Python payment ingestion API with idempotent submissions, versioned risk evidence and PostgreSQL integration in GitHub Actions.
- Profiled 6.36 million labeled synthetic transactions and evaluated a logistic regression baseline on a chronological holdout of 300,813 transactions.

## Explanation by length

**30 seconds.** Sentinel processes synthetic INR payments through FastAPI, PostgreSQL CDC, Kafka and Spark. Iceberg preserves raw and canonical records while ClickHouse serves analytics. The recovery test interrupts the serving write and verifies that restarting and replay preserve exact totals.

**Two minutes.** Explain why payment UUIDs differ from Kafka offsets. Trace a payment through Bronze, Silver, Gold and ClickHouse. Show the forced failure and checkpoint replay. Finish with the historical feature ablation and how it limits the model claim.

**Five minutes.** Add logical replication, partition ordering, Spark checkpoints, event time and watermarking, catalog versus storage, and ClickHouse replacement. Demonstrate an investigation and explain how the benchmark observes visibility and what limits throughput.

## Practical exercises

- Submit the same UUID and amount twice, then change the amount. Predict the HTTP response and verify the payment count and assessment timestamp.
- Stop ClickHouse during processing in a disposable environment. Inspect Spark logs, restore ClickHouse and restart from the same checkpoint.
- Use delayed events to compare exact financial buckets with watermarked transport windows.
- Retrain without balance equality and explain the differences in average precision, recall and false positives.

[100 project questions and answers](interview-questions.md)
