# Demonstrating Sentinel
Start the API and submit a fixed seed and start time twice. Open the overview and show that the second run preserves both the committed count and the assessment timestamp. Then run the restart test and explain why the database primary key also protects concurrent writers.

An event ID identifies one business payment. A Kafka offset identifies one broker record within a topic partition. A producer can publish the same payment twice at different offsets. The raw historical table must preserve that evidence while serving queries count the immutable payment once.

The historical dataset contains extreme imbalance and simulated behavior. Explain why validation uses a later time interval than training, why the threshold uses validation only, and why high measured recall still requires checking data-generating assumptions. The baseline uses opening balances only and excludes fraud flags from inputs. A model trained on these payment categories requires a feature mapping and fresh evaluation before use on the independent UPI generator.

Verified portfolio bullets:
- Built and tested a Python payment ingestion API with idempotent submissions, versioned risk evidence and PostgreSQL integration in GitHub Actions.
- Profiled 6.36 million labeled synthetic transactions and evaluated a logistic regression baseline on a chronological holdout of 300,813 transactions.
