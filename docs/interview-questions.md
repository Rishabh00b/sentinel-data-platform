# 100 Sentinel interview questions and answers

## Architecture

1. **What does Sentinel do?** It ingests synthetic payments, assesses risk, and produces reconciled operational and historical views.
2. **What owns accepted payments?** PostgreSQL. Downstream stores may lag while Spark catches up.
3. **What does an HTTP success acknowledge?** The transaction was persisted. Kafka and analytical delivery occur asynchronously.
4. **Why offer two data paths?** The live generator exercises infrastructure and faults. PaySim supplies labeled historical examples.
5. **Why split operational and analytical databases?** Point writes and review lookups need different access patterns from large aggregate queries.
6. **Which commits are atomic together?** Each service controls its own transaction. Replay restores consistency across Iceberg and ClickHouse.
7. **Why keep the source identifiers immutable?** They let all stores reconcile against the same business payment.
8. **Why expose a SQLite profile?** It exercises the local request contract and retry behavior with minimal setup.
9. **Where can backlog arise?** Spark source caps, expensive merges and slow ClickHouse inserts can make consumption fall behind.
10. **How do you demonstrate the full path?** Trace one UUID and exact paise from PostgreSQL through Kafka to the canonical lake and serving view.

## Database and API

11. **Why integer paise?** Money can be summed and compared exactly without floating-point rounding.
12. **What arbitrates concurrent submissions?** The UUID primary key decides which insert wins. The API compares the final stored payload.
13. **What happens if a UUID is reused with a new amount?** The API returns 409 and retains the committed transaction.
14. **How do retries preserve the assessment?** The API reads and returns the existing assessment rather than persisting a new timestamp or score.
15. **Why separate reviews from payments?** Review decisions change over time. Append-only records preserve original payment evidence and investigation history.
16. **What does Alembic provide?** Versioned PostgreSQL upgrades including tables, constraints and backfills.
17. **How do entity relationships work?** An account references a customer and a device references an account. A payment relationship links its optional merchant and device.
18. **What does the history index support?** An account filter followed by ordered UUID cursor pagination.
19. **How do roles work?** Distinct API keys grant read or write access to transaction and analytical routes.
20. **How do you validate a migration?** Run it against populated data, reconcile totals, verify new constraints and exercise existing API requests.

## CDC and Kafka

21. **What is CDC?** Capturing committed database changes so downstream systems can react to them.
22. **What does Debezium read?** PostgreSQL changes from the logical replication stream using pgoutput.
23. **What is a logical slot?** A retained PostgreSQL position that protects WAL still needed by the consumer.
24. **What is a publication?** A declaration of tables and change types offered to logical replication.
25. **Why take a snapshot?** It captures preexisting rows and establishes a position for following WAL changes.
26. **What do c and r represent?** A newly created row and a snapshot read respectively.
27. **What does partitioning give Sentinel?** Parallel processing while preserving the ordering of records within each partition.
28. **Is Kafka ordering global?** No. A consumer can see later event times before earlier event times across partitions.
29. **What identifies a broker record?** Topic, partition and offset within one broker deployment.
30. **Why deduplicate by UUID as well as offset?** Republishing the same business event can assign a new broker offset.

## Spark and event time

31. **What is a microbatch?** A finite range of source offsets grouped into a Spark trigger.
32. **What is saved in a checkpoint?** Offsets, batch commit information and state required to resume a query.
33. **What does AvailableNow do?** It processes available records in bounded batches and then exits.
34. **Why cap offsets per trigger?** To limit work per batch. Sustained overload can consequently build Kafka lag.
35. **Why did the temporary view initially fail?** It belonged to the microbatch's session while the merge looked in the driver session.
36. **What does a watermark represent?** A threshold derived from the largest observed event time and an allowed delay.
37. **How do event-time windows help?** They group observations by when events occurred even if arrival order differs.
38. **Can an old payment still change a financial aggregate?** Yes. Gold recomputes the affected canonical bucket even when the transport watermark has moved on.
39. **What does the separate health stream count?** Valid broker observations. A republished payment can appear twice in transport statistics.
40. **How is a future timestamp constrained?** The health stream filters timestamps more than five minutes beyond their Kafka timestamp.

## Iceberg and object storage

41. **What does Bronze keep?** Raw observations, Kafka offsets, parsed fields and an invalid reason when applicable.
42. **What does Silver keep?** One canonical, validated record per business UUID.
43. **What does Gold keep?** Exact totals by UTC five-minute window and payment method.
44. **Why Iceberg?** It adds snapshot metadata, schema identities, manifests and commit semantics over files.
45. **Why Parquet?** Columnar layouts support column pruning, compression and data skipping.
46. **What enables partition pruning?** Predicates on the partition key or a compatible transform let Spark omit unrelated files.
47. **What does the JDBC catalog store?** A mapping from table names to their metadata locations and transactional updates to that mapping.
48. **What does S3FileIO do?** It reads and writes Iceberg storage with the configured S3 endpoint and credentials.
49. **What is time travel?** Reading the data visible at an earlier retained snapshot.
50. **What does compaction change?** Physical file layout. Logical values remain the same and earlier snapshots can retain old files.

## ClickHouse and reconciliation

51. **Why ClickHouse?** It is suited to scanning and grouping rows by analytical dimensions.
52. **What does ReplacingMergeTree do?** It groups replacement candidates by the ORDER BY key during merges.
53. **Why does the view use FINAL?** It applies replacement semantics immediately when querying even if background merges have yet to run.
54. **Does FINAL eliminate physical duplicates?** It yields a logical result. Physical duplicate records can remain on disk until a merge.
55. **Why deliver the stored canonical record on retry?** A republished UUID with different data cannot replace the original serving amount.
56. **How do you reconcile a sink?** Compare exact amount and identity for each payment, or keyed totals after verifying unique UUIDs.
57. **Can equal row counts hide a discrepancy?** Yes. Different payment identities or amounts can still produce the same count.
58. **What happens when the serving store is unavailable?** The analytics endpoint returns 503 and incomplete Spark work can resume later.
59. **What is freshness?** The delay between the source accepting a payment and a sink reflecting it.
60. **What is the cost of separate sinks?** Each has its own failure and recovery boundary. End-to-end replay needs explicit validation.

## Failure recovery

61. **Can foreachBatch rerun a batch?** Yes. Failure before checkpoint acknowledgment can replay the same offsets.
62. **What protects Bronze on replay?** A merge key of topic, partition and offset.
63. **What protects Silver on replay?** A merge keyed by payment UUID.
64. **Why recompute Gold instead of adding?** Recomputation from canonical data avoids inflating totals when a batch runs again.
65. **What failure is forced in CI?** A refused ClickHouse connection after the lake commit.
66. **Why use both a same-checkpoint restart and a fresh replay?** The two cases exercise recovery of an incomplete batch and idempotence across full historical reprocessing.
67. **What goes to the dead-letter topic?** Raw invalid input, original position and the reason it failed validation.
68. **Can the dead-letter record repeat?** Yes. Replays can republish the same key so consumers should deduplicate by source position.
69. **When is a checkpoint unsafe to reuse?** After replacing the broker data or making an incompatible streaming state change.
70. **What if Kafka retention removes offsets?** Restore data from durable sources or start an explicit rebuild with a new checkpoint and documented missing range.

## Monitoring and speed

71. **How is lag sampled?** Spark end offset is compared with latest offset per partition at a progress boundary.
72. **What does observed visibility latency measure?** Elapsed time from HTTP submission until the next poll sees the payment in ClickHouse.
73. **What makes visibility latency approximate?** A payment can become visible between polls. The measured upper bound includes polling delay.
74. **Why report P50, P95 and P99?** They distinguish typical latency from slow tail behavior.
75. **What is the difference between offered and achieved rate?** The former is the scheduled sending rate. The latter is the rate actually observed.
76. **What does the local SQLite test measure?** An isolated API and local database path.
77. **How do you measure serving query latency?** Time an actual ClickHouse query and report the workload and latency distribution.
78. **How do you diagnose slow batches?** Inspect progress durations, offsets, JVM memory, disk utilization and downstream insert times.
79. **Why export real progress metrics?** It lets operators distinguish healthy ingestion from a paused or lagging consumer.
80. **How should you report capacity?** Specify workload, measured rate, runtime environment, latency and errors.

## Fraud and ML

81. **How does live fraud scoring work?** Versioned deterministic rules assign scores and human-readable reasons.
82. **Why keep the historical model separate?** Its features and labels belong to a different data-generating process than the live generator.
83. **Why split chronologically?** It approximates future deployment and avoids training on later outcomes.
84. **How is the decision threshold chosen?** Through the middle validation interval. Metrics are measured on the later holdout.
85. **Why use average precision?** Ranking metrics focused on the rare positive class are more informative than overall accuracy.
86. **What fields are excluded from model inputs?** New balances and both fraud flags. The label is used only as the target.
87. **What is the suspected synthetic shortcut?** Exact equality between amount and opening source balance predicts many simulated frauds.
88. **How much did logistic average precision drop?** From 0.999655 to 0.578592 when the exact equality feature was removed.
89. **How did the ablated Random Forest perform?** Average precision was about 0.876094 on the same temporal holdout.
90. **Can these measurements support real-world accuracy claims?** They cover only PaySim. Real-world accuracy needs representative data and an independent evaluation.

## Testing and operations

91. **Which checks are fast and local?** Python tests for API validation, roles, retries, reviews, totals and restart behavior.
92. **What does Spark runtime CI cover?** Kafka connector loading and repeated Iceberg merge behavior.
93. **What does capture CI cover?** PostgreSQL, Kafka, Iceberg and ClickHouse integration with replay and reconciliation.
94. **How do you debug an empty dashboard?** Check the API and serving profile, query ClickHouse and inspect Spark and Kafka progress backward.
95. **What do you check if the connector task fails?** Connector status, credentials, database connectivity, slot and publication configuration.
96. **How do you investigate a DLQ event?** Confirm its identity, operation, schema, timestamp and amount against the validator.
97. **How do you rehearse schema evolution?** Write initial files, add a nullable field, read old and new rows, and query an earlier snapshot.
98. **How do you review repository history before release?** Scan reachable blobs for common credential formats and restricted files, then review findings and limitations.
99. **Where should an interviewer start in the code?** README, transaction insertion, streaming batch processing, lake merges and the recovery test.
100. **What remains for production?** Proven capacity, secured identities, multi-node durability, measured recovery targets and independently validated fraud features.
